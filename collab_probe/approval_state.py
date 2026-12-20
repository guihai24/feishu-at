"""Host-owned, immutable approval identity in the existing private local ledger.

No model tool or network call is exposed here.
Transport identity belongs to the original process, outside the operation hash.
"""
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass
import threading
from weakref import WeakValueDictionary
from hashlib import sha256
import json
from pathlib import Path
import time
from uuid import NAMESPACE_URL, uuid5

from .ledger import Ledger, LedgerError
from .task_lifecycle import BusinessDeadline


TASK_GRANT_POLICY_VERSION = "ordinary_v1"

# Process-local write authorization and local stop use the same lock across
# Store/Ledger connections. SQLite remains the inter-process claim authority.
_TASK_LOCKS = WeakValueDictionary()
_TASK_LOCKS_LOCK = threading.RLock()
_TASK_DEPTH = threading.local()


class ApprovalInterrupted(RuntimeError):
    """A technical interruption preserves the original pending decision."""


@dataclass(frozen=True)
class ApprovalBinding:
    app_id: str
    origin_chat_id: str
    root_id: str
    task_id: str
    expected_user: str
    attempt: str
    engine_kind: str
    engine_session: str
    process_key: str
    cwd: str
    boundary_json: str
    generation: int = 0


@dataclass(frozen=True)
class ApprovalIntent:
    operation_key: str
    binding: ApprovalBinding
    operation_type: str
    canonical_json: str
    operation_digest: str
    request_id_json: str
    position_json: str
    disclosure_json: str
    title: str
    task_grant_allowed: bool
    provenance: str = "host_v1"


@dataclass(frozen=True)
class ApprovalResolution:
    operation_key: str
    decision: str
    wire_result: dict
    operation_digest: str
    position_json: str
    request_id_json: str
    authority: str = 'human_decision'
    source_operation_key: str | None = None


@dataclass(frozen=True)
class ApprovalWait:
    task: str
    attempt: str
    session: str
    engine_session: str
    process_key: str
    generation: int
    operation_key: str


# Only known Codex approval location metadata is excluded, at its documented
# top-level position. Arbitrary token/time/id names remain operation evidence.
_CODEX_LOCATION_FIELDS = {"threadId", "turnId", "itemId", "approvalId", "startedAtMs"}
_COMMAND_FIELDS = {"kind", "command", "cwd", "commandActions", "environmentId", "reason", "title", "summary",
                   "availableDecisions", "proposedExecpolicyAmendment",
                   "networkApprovalContext", "proposedNetworkPolicyAmendments", "proposedExecPolicyAmendment",
                   "additionalPermissions"}
_FILE_FIELDS = {"cwd", "grantRoot", "reason", "title", "summary"}
_COMMAND_METHOD = "item/commandExecution/requestApproval"
_FILE_METHOD = "item/fileChange/requestApproval"


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _json(value):
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        raise LedgerError("finite approval JSON required") from None


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def _load(text):
    try:
        value = json.loads(text, object_pairs_hook=_unique_object)
        _json(value)
        return value
    except (TypeError, ValueError, RecursionError):
        raise LedgerError("valid private approval JSON required") from None


def _resolved_cwd(cwd):
    if not _text(cwd) or not Path(cwd).is_absolute():
        raise LedgerError("absolute host cwd required")
    try:
        return str(Path(cwd).resolve())
    except (OSError, ValueError, RuntimeError):
        raise LedgerError("resolvable host cwd required") from None


def _boundary(boundary_json):
    value = _load(boundary_json)
    if (not isinstance(value, dict) or not _text(value.get("workspace"))
            or type(value.get("strict_workspace_fence")) is not bool
            or not isinstance(value.get("execution_identity"), dict) or not value["execution_identity"]):
        raise LedgerError("complete host workspace, fence and execution identity required")
    _resolved_cwd(value["workspace"])
    return value


def _command_evidence(params):
    if not _text(params.get("command")) or params.get("kind", "command") != "command":
        return False
    if any(value is not None and not isinstance(value, str) for key, value in params.items()
           if key in {"reason", "title", "summary", "environmentId"}):
        return False
    network = params.get("networkApprovalContext")
    if network is not None and (not isinstance(network, dict) or set(network) != {"host", "protocol"}
                                or not all(_text(value) for value in network.values())):
        return False
    # Retain richer permission proposals privately until their complete schema
    # and effect are supported. They must not inherit command-only eligibility.
    if any(params.get(key) not in (None, [], {}) for key in (
            "proposedNetworkPolicyAmendments", "proposedExecPolicyAmendment", "additionalPermissions")):
        return False
    # Codex >=0.172 includes advisory availableDecisions and proposedExecpolicyAmendment
    # on ordinary command approvals; this host only ever sends single-execution accept/decline.
    exec_amend = params.get("proposedExecpolicyAmendment")
    if exec_amend is not None:
        if not isinstance(exec_amend, list) or any(not isinstance(item, str) for item in exec_amend):
            return False
    avail = params.get("availableDecisions")
    if avail is not None:
        if not isinstance(avail, list) or not avail:
            return False
        has_single_accept = False
        for entry in avail:
            if isinstance(entry, str):
                if entry not in {"accept", "acceptForSession", "decline", "cancel"}:
                    return False
                if entry == "accept":
                    has_single_accept = True
            elif isinstance(entry, dict) and set(entry) == {"acceptWithExecpolicyAmendment"}:
                inner = entry["acceptWithExecpolicyAmendment"]
                if (not isinstance(inner, dict) or set(inner) != {"execpolicy_amendment"}
                        or not isinstance(inner["execpolicy_amendment"], list)
                        or any(not isinstance(s, str) for s in inner["execpolicy_amendment"])):
                    return False
            else:
                return False
        if not has_single_accept:
            return False
    actions = params.get("commandActions")
    if actions is not None:
        if not isinstance(actions, list):
            return False
        shapes = {"unknown": {"type", "command"}, "read": {"type", "command", "path", "name"},
                  "listFiles": {"type", "command", "path"}, "search": {"type", "command", "path", "query"}}
        for action in actions:
            if not isinstance(action, dict) or not isinstance(action.get("type"), str):
                return False
            shape = shapes.get(action["type"])
            if (shape is None or set(action) - shape or not isinstance(action.get("command"), str)
                    or any(value is not None and not isinstance(value, str) for value in action.values())):
                return False
    return True


def _file_evidence(item):
    if (not isinstance(item, dict) or item.get("type") != "fileChange"
            or set(item) - {"type", "id", "changes", "status"}):
        return False
    changes = item.get("changes")
    return isinstance(changes, list) and bool(changes) and all(
        isinstance(change, dict) and not set(change) - {"path", "kind", "diff"}
        and _text(change.get("path")) and isinstance(change.get("diff"), str)
        and isinstance(change.get("kind"), dict) and set(change["kind"]) == {"type"}
        and isinstance(change["kind"]["type"], str) and change["kind"]["type"] in {"add", "update", "delete"}
        for change in changes)


def canonical_operation(method, params, *, cwd, boundary_json, item_context=None):
    """Hash complete operation evidence without rewriting shell strings or arrays.

    Unknown operation fields and incomplete ACP/file evidence are still retained,
    but cannot establish eligibility to reuse a decision in a different process.
    The caller separately retains the original request ID and private request
    context in ApprovalIntent.request_id_json/position_json. The stored evidence
    classification does not prove a live protocol binding or authorize cold
    recovery; those require comparison against an actual request and process.
    """
    if not _text(method) or not isinstance(params, dict) or any(not isinstance(key, str) for key in params):
        raise LedgerError("host method and complete object params required")
    _json(params)
    _json(item_context)
    resolved = _resolved_cwd(cwd)
    boundary = _boundary(boundary_json)
    if "cwd" in params and _resolved_cwd(params["cwd"]) != resolved:
        raise LedgerError("operation cwd differs from host binding")
    location_fields = set()
    if method in {_COMMAND_METHOD, _FILE_METHOD}:
        for key in _CODEX_LOCATION_FIELDS:
            value = params.get(key)
            if ((key == "startedAtMs" and type(value) is int and value >= 0)
                    or (key != "startedAtMs" and isinstance(value, str))
                    or (key == "approvalId" and value is None)):
                location_fields.add(key)
    operation_params = {key: value for key, value in params.items() if key not in location_fields}
    if "cwd" in operation_params:
        operation_params["cwd"] = resolved
    verifiable = False
    if method == _COMMAND_METHOD:
        operation_type = "commandExecution"
        verifiable = not set(operation_params) - _COMMAND_FIELDS and _command_evidence(operation_params)
        if item_context is not None:
            verifiable = verifiable and isinstance(item_context, dict) and item_context.get("type") == "commandExecution"
            if verifiable:
                ctx_str = {"id", "status", "aggregatedOutput", "pluginId", "processId", "scriptPath", "source"}
                ctx_int = {"startedAtMs", "completedAtMs", "durationMs", "exitCode"}
                ctx_allowed = {"type", "command", "cwd", "commandActions"} | ctx_str | ctx_int
                verifiable = (not set(item_context) - ctx_allowed
                              and item_context.get("command") == params["command"]
                              and item_context.get("cwd") in (None, cwd, resolved)
                              and _command_evidence(item_context)
                              and all(value is None or isinstance(value, str) for key, value in item_context.items()
                                      if key in ctx_str)
                              and all(value is None or type(value) is int for key, value in item_context.items()
                                      if key in ctx_int))
    elif method == _FILE_METHOD:
        operation_type = "fileChange"
        verifiable = (not set(operation_params) - _FILE_FIELDS and _file_evidence(item_context)
                      and all(value is None or isinstance(value, str) for value in operation_params.values()))
    else:
        # ACP schemas vary by peer/tool version. Retaining raw evidence does not
        # claim that title, summary, or a path alone describes the whole effect.
        operation_type = "acp" if method == "session/request_permission" else method
    payload = {"operation_type": operation_type, "method": method, "params": operation_params,
               "cwd": resolved, "boundary": boundary, "item_context": item_context,
               "recovery_eligibility": "verifiable_operation" if verifiable else "unverifiable_operation"}
    canonical_json = _json(payload)
    return canonical_json, sha256(canonical_json.encode("utf-8")).hexdigest()


class ApprovalStore:
    """Additive schema and Task1 identity methods, sharing Ledger transactions."""

    def __init__(self, ledger):
        if not isinstance(ledger, Ledger):
            raise LedgerError("actual local Ledger required")
        self.ledger = ledger
        with ledger.transaction():
            path = ledger.db.execute("PRAGMA database_list").fetchone()[2]
        self._gate_database = str(Path(path).resolve()) if path else "memory:" + str(id(ledger.db))
        # execute statements individually: executescript would commit an outer
        # Ledger transaction and break savepoint/rollback semantics.
        statements = (
            """CREATE TABLE IF NOT EXISTS approval_intents (
                operation_key TEXT PRIMARY KEY, app_id TEXT NOT NULL, origin_chat_id TEXT,
                root_id TEXT, task_id TEXT, expected_user TEXT NOT NULL, attempt TEXT,
                engine_kind TEXT, engine_session TEXT, process_key TEXT, generation INTEGER,
                request_id_json TEXT, position_json TEXT, operation_type TEXT, canonical_json TEXT,
                operation_digest TEXT, cwd TEXT, workspace TEXT, boundary_json TEXT,
                disclosure TEXT NOT NULL, title TEXT NOT NULL, task_grant_allowed INTEGER NOT NULL CHECK(task_grant_allowed IN (0,1)),
                intent_version INTEGER NOT NULL, provenance TEXT NOT NULL CHECK(provenance IN ('host_v1','legacy_unverified')),
                recovery_eligibility TEXT NOT NULL CHECK(recovery_eligibility IN ('verifiable_operation','unverifiable_operation')),
                created_at REAL NOT NULL,
                CHECK(provenance='legacy_unverified' OR (origin_chat_id IS NOT NULL AND root_id IS NOT NULL
                    AND task_id IS NOT NULL AND attempt IS NOT NULL AND engine_kind IS NOT NULL
                    AND engine_session IS NOT NULL AND process_key IS NOT NULL AND generation IS NOT NULL
                    AND request_id_json IS NOT NULL AND position_json IS NOT NULL AND operation_type IS NOT NULL
                    AND canonical_json IS NOT NULL AND operation_digest IS NOT NULL AND cwd IS NOT NULL
                    AND workspace IS NOT NULL AND boundary_json IS NOT NULL)),
                CHECK(provenance!='legacy_unverified' OR recovery_eligibility='unverifiable_operation'))""",
            """CREATE TABLE IF NOT EXISTS approval_card_sends (
                operation_key TEXT PRIMARY KEY REFERENCES approval_intents(operation_key),
                receive_id_type TEXT, receive_id TEXT, uuid TEXT,
                state TEXT NOT NULL CHECK(state IN ('not_sent','attempting','delivered','unknown')),
                message_id TEXT UNIQUE, card_chat_id TEXT, owner_claim TEXT, evidence_code TEXT)""",
            """CREATE TABLE IF NOT EXISTS approval_deliveries (
                operation_key TEXT PRIMARY KEY REFERENCES approval_intents(operation_key),
                state TEXT NOT NULL CHECK(state IN ('not_sent','attempting','delivered','unknown')),
                owner_claim TEXT, process_key TEXT, request_id_json TEXT, attempt TEXT, generation INTEGER,
                evidence_code TEXT)""",
            """CREATE TABLE IF NOT EXISTS approval_grants (
                grant_key TEXT PRIMARY KEY, source_operation_key TEXT NOT NULL UNIQUE REFERENCES approval_intents(operation_key),
                app_id TEXT NOT NULL, root_id TEXT NOT NULL, task_id TEXT NOT NULL, expected_user TEXT NOT NULL,
                cwd TEXT NOT NULL, boundary_digest TEXT NOT NULL, policy_version TEXT NOT NULL,
                selected_at REAL NOT NULL, revoked_at REAL, reason TEXT)""",
            """CREATE TABLE IF NOT EXISTS approval_grant_uses (
                operation_key TEXT PRIMARY KEY REFERENCES approval_intents(operation_key),
                source_grant_key TEXT NOT NULL REFERENCES approval_grants(grant_key))""",
            """CREATE TABLE IF NOT EXISTS approval_human_sources (
                app_id TEXT NOT NULL, chat_id TEXT NOT NULL, message_id TEXT NOT NULL, user_id TEXT NOT NULL,
                task_id TEXT NOT NULL, root_id TEXT NOT NULL, event_key TEXT NOT NULL UNIQUE,
                source_kind TEXT NOT NULL, received_at REAL NOT NULL,
                PRIMARY KEY(app_id,chat_id,message_id,user_id))""",
            """CREATE TABLE IF NOT EXISTS approval_task_guards (
                task_id TEXT PRIMARY KEY, app_id TEXT NOT NULL, root_id TEXT NOT NULL, expected_user TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN ('active','terminal')), terminal_reason TEXT,
                business_deadline REAL, deadline_source_app TEXT, deadline_source_user TEXT,
                deadline_source_message TEXT, deadline_source_chat TEXT, version INTEGER NOT NULL DEFAULT 0)""",
            """CREATE TABLE IF NOT EXISTS approval_audit (
                operation_key TEXT NOT NULL REFERENCES approval_intents(operation_key), event_key TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL, actor TEXT NOT NULL, at REAL NOT NULL, evidence_code TEXT NOT NULL)""",
        )
        with ledger.transaction():
            for statement in statements:
                ledger.db.execute(statement)

    def _task_gate_owned(self, task_id):
        return getattr(_TASK_DEPTH, "held", {}).get((self._gate_database, task_id), 0) > 0

    @contextmanager
    def _task_gate(self, task_id):
        gate = getattr(self.ledger, 'execution_gate', None)
        root = gate.root_guard(gate.link_for(task_id)) if gate is not None and self.ledger.local_root_for(task_id) is not None and not self._task_gate_owned(task_id) else nullcontext()
        with root:
            with self._local_task_gate(task_id):
                yield

    @contextmanager
    def _local_task_gate(self, task_id):
        """Host-only lock order: task gate -> Ledger -> BEGIN IMMEDIATE.

        Holding an unrelated outer Ledger transaction cannot authorize entry;
        it would invert the writer's lock order. Identity reads release Ledger
        before acquiring this gate. The lock is synchronization, never evidence.
        """
        key = (self._gate_database, task_id)
        if not self._task_gate_owned(task_id):
            with self.ledger._lock:
                if self.ledger.db.in_transaction:
                    raise LedgerError("task gate must precede Ledger transaction")
        with _TASK_LOCKS_LOCK:
            lock = _TASK_LOCKS.get(key)
            if lock is None:
                lock = threading.RLock()
                _TASK_LOCKS[key] = lock
        with lock:
            held = getattr(_TASK_DEPTH, "held", None)
            if held is None:
                held = _TASK_DEPTH.held = {}
            held[key] = held.get(key, 0) + 1
            try:
                yield
            finally:
                held[key] -= 1
                if not held[key]:
                    del held[key]

    @contextmanager
    def _operation_gate(self, operation_key):
        # Intent ownership is immutable. This read closes before lock admission.
        intent = self.intent(operation_key)
        task_id = intent["task_id"] if intent and intent["task_id"] else "operation:" + str(operation_key)
        with self._task_gate(task_id):
            yield

    def intent(self, operation_key: str) -> dict | None:
        with self.ledger.transaction():
            row = self.ledger.db.execute("SELECT * FROM approval_intents WHERE operation_key=?", (operation_key,)).fetchone()
            return dict(row) if row else None

    def _intent_values(self, intent):
        if not isinstance(intent, ApprovalIntent) or not isinstance(intent.binding, ApprovalBinding):
            raise LedgerError("host-owned ApprovalIntent and ApprovalBinding required")
        binding = asdict(intent.binding)
        if (any(not _text(value) for key, value in binding.items() if key != "generation")
                or type(binding["generation"]) is not int or not 0 <= binding["generation"] <= 2 ** 63 - 1
                or any(not _text(getattr(intent, key)) for key in (
                    "operation_key", "operation_type", "canonical_json", "operation_digest", "request_id_json",
                    "position_json", "disclosure_json", "title"))
                or intent.provenance != "host_v1" or type(intent.task_grant_allowed) is not bool):
            raise LedgerError("complete immutable host approval identity required")
        if not binding["app_id"].startswith("cli_") or not binding["origin_chat_id"].startswith("oc_") or not binding["expected_user"].startswith("ou_"):
            raise LedgerError("official host application, origin chat and human identity required")
        boundary = _boundary(intent.binding.boundary_json)
        if _resolved_cwd(intent.binding.cwd) != intent.binding.cwd:
            raise LedgerError("resolved host cwd required")
        request_id = _load(intent.request_id_json)
        if (not isinstance(request_id, dict) or set(request_id) != {"type", "value"}
                or not ((request_id["type"] == "int" and type(request_id["value"]) is int)
                        or (request_id["type"] == "str" and isinstance(request_id["value"], str)))):
            raise LedgerError("original typed protocol request ID required")
        position, disclosure = _load(intent.position_json), _load(intent.disclosure_json)
        if not isinstance(position, dict) or not position or not isinstance(disclosure, dict):
            raise LedgerError("private request position and disclosure objects required")
        payload = _load(intent.canonical_json)
        if not isinstance(payload, dict) or set(payload) != {"method", "operation_type", "params", "cwd", "boundary", "item_context", "recovery_eligibility"}:
            raise LedgerError("complete canonical operation payload required")
        canonical_json, digest = canonical_operation(payload["method"], payload["params"], cwd=intent.binding.cwd,
                                                       boundary_json=intent.binding.boundary_json, item_context=payload["item_context"])
        if (canonical_json != intent.canonical_json or digest != intent.operation_digest
                or payload["operation_type"] != intent.operation_type):
            raise LedgerError("canonical operation differs from immutable host identity")
        return dict(operation_key=intent.operation_key, **binding, operation_type=intent.operation_type,
                    canonical_json=intent.canonical_json, operation_digest=intent.operation_digest,
                    request_id_json=intent.request_id_json, position_json=intent.position_json,
                    workspace=boundary["workspace"], disclosure=intent.disclosure_json, title=intent.title,
                    task_grant_allowed=int(intent.task_grant_allowed), intent_version=1, provenance=intent.provenance,
                    recovery_eligibility=payload["recovery_eligibility"])

    def put_intent(self, intent: ApprovalIntent) -> dict:
        values = self._intent_values(intent)
        with self.ledger.transaction():
            old = self.intent(intent.operation_key)
            if old:
                if any(old[key] != value for key, value in values.items()):
                    raise LedgerError("immutable approval intent conflict")
                return old
            binding = intent.binding
            guard = self.ledger.db.execute("SELECT * FROM approval_task_guards WHERE task_id=?", (binding.task_id,)).fetchone()
            if guard and (guard["app_id"], guard["root_id"], guard["expected_user"]) != (binding.app_id, binding.root_id, binding.expected_user):
                raise LedgerError("immutable task approval ownership conflict")
            values["created_at"] = time.time()
            columns = ",".join(values)
            self.ledger.db.execute(f"INSERT INTO approval_intents ({columns}) VALUES ({','.join('?' for _ in values)})", tuple(values.values()))
            self.ledger.db.execute("""INSERT INTO approval_card_sends (operation_key,receive_id_type,receive_id,uuid,state)
                                     VALUES (?,?,?,?,'not_sent')""",
                                   (intent.operation_key, "open_id", binding.expected_user,
                                    str(uuid5(NAMESPACE_URL, f"fac-card/1/{binding.app_id}/open_id/{intent.operation_key}"))))
            self.ledger.db.execute("""INSERT INTO approval_deliveries (operation_key,state,process_key,request_id_json,attempt,generation)
                                     VALUES (?,'not_sent',?,?,?,?)""",
                                   (intent.operation_key, binding.process_key, intent.request_id_json, binding.attempt, binding.generation))
            if guard is None:
                self.ledger.db.execute("""INSERT INTO approval_task_guards (task_id,app_id,root_id,expected_user,state,version)
                                         VALUES (?,?,?,?,'active',0)""",
                                       (binding.task_id, binding.app_id, binding.root_id, binding.expected_user))
            return self.intent(intent.operation_key)

    def import_legacy_cards(self, app_id: str) -> list[dict]:
        """Import newly created legacy side records within the caller's app only."""
        if not _text(app_id):
            raise LedgerError("explicit legacy approval application required")
        with self.ledger.transaction():
            exists = self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='approval_cards'").fetchone()
            if not exists:
                return []
            rows = self.ledger.db.execute("""SELECT card.* FROM approval_cards AS card LEFT JOIN approval_intents AS intent
                                             ON card.operation_key=intent.operation_key
                                             WHERE card.app_id=? AND intent.operation_key IS NULL
                                             ORDER BY card.operation_key""", (app_id,)).fetchall()
            for card in rows:
                self.ledger.db.execute("""INSERT INTO approval_intents
                    (operation_key,app_id,expected_user,disclosure,title,task_grant_allowed,intent_version,provenance,recovery_eligibility,created_at)
                    VALUES (?,?,?,?,?,0,1,'legacy_unverified','unverifiable_operation',?)""",
                    (card["operation_key"], card["app_id"], card["expected_user"], card["disclosure"], card["title"], time.time()))
                # A registered card proves its binding, never its original
                # receive_id/UUID, process/request identity, or protocol delivery.
                self.ledger.db.execute("""INSERT INTO approval_card_sends (operation_key,state,message_id,card_chat_id,evidence_code)
                                         VALUES (?,'delivered',?,?,'legacy_registered_card')""",
                                       (card["operation_key"], card["message_id"], card["chat_id"]))
            return [self.intent(card["operation_key"]) for card in rows]

    def bind_card(self, operation_key: str, *, message_id: str, chat_id: str) -> dict:
        """Bind an existing registered card after its producer obtained real IDs."""
        with self.ledger.transaction():
            intent = self.intent(operation_key)
            exists = self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='approval_cards'").fetchone()
            card = self.ledger.db.execute("SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone() if exists else None
            if (intent is None or card is None
                    or (card["message_id"], card["chat_id"], card["app_id"], card["expected_user"], card["title"]) !=
                    (message_id, chat_id, intent["app_id"], intent["expected_user"], intent["title"])
                    or _json(_load(card["disclosure"])) != _json(_load(intent["disclosure"]))):
                raise LedgerError("real approval card differs from immutable intent")
            send = self.ledger.db.execute("SELECT * FROM approval_card_sends WHERE operation_key=?", (operation_key,)).fetchone()
            if send is None or (send["message_id"] is not None and (send["message_id"], send["card_chat_id"]) != (message_id, chat_id)):
                raise LedgerError("immutable approval card binding conflict")
            if send["message_id"] is None:
                self.ledger.db.execute("""UPDATE approval_card_sends SET message_id=?,card_chat_id=?,
                                         state=CASE WHEN state='attempting' THEN state ELSE 'delivered' END,evidence_code='registered_card'
                                         WHERE operation_key=?""", (message_id, chat_id, operation_key))
            return dict(self.ledger.db.execute("SELECT * FROM approval_card_sends WHERE operation_key=?", (operation_key,)).fetchone())


    def card_send(self, operation_key: str) -> dict | None:
        with self.ledger.transaction():
            row = self.ledger.db.execute("SELECT * FROM approval_card_sends WHERE operation_key=?",
                                         (operation_key,)).fetchone()
            return dict(row) if row else None

    def _prepare_card_send(self, operation_key: str, *, app_id: str, expected_user: str,
                           receive_id_type: str, receive_id: str) -> dict:
        """Host-only destination admission, before any claim or SDK side effect.

        A group must be the authenticated intent's origin chat. Ordinary Store
        construction never changes a target or recovers an active owner.
        """
        with self.ledger.transaction():
            intent, send = self.intent(operation_key), self.card_send(operation_key)
            if not intent or not send or intent["provenance"] != "host_v1":
                raise ApprovalInterrupted("blocked_missing_host_intent")
            if (intent["app_id"], intent["expected_user"]) != (app_id, expected_user):
                raise LedgerError("immutable card sender identity conflict")
            allowed = {"open_id": expected_user, "chat_id": intent["origin_chat_id"]}
            if receive_id_type not in allowed or receive_id != allowed[receive_id_type]:
                raise LedgerError("authenticated card destination required")
            if (send["receive_id_type"], send["receive_id"]) == (receive_id_type, receive_id):
                return send
            # Only the initial default DM destination can become the admitted
            # group target, while no SDK call can have happened.
            if (send["state"] != "not_sent" or receive_id_type != "chat_id"
                    or (send["receive_id_type"], send["receive_id"]) != ("open_id", expected_user)):
                raise LedgerError("immutable card destination conflict")
            msg_uuid = str(uuid5(NAMESPACE_URL, f"fac-card/1/{app_id}/{receive_id_type}/{operation_key}"))
            self.ledger.db.execute("""UPDATE approval_card_sends SET receive_id_type=?,receive_id=?,uuid=?
                WHERE operation_key=? AND state='not_sent'""", (receive_id_type, receive_id, msg_uuid, operation_key))
            return self.card_send(operation_key)

    def claim_card_send(self, operation_key: str, *, owner_claim: str) -> bool:
        if not _text(owner_claim):
            raise LedgerError("card sender owner claim required")
        with self.ledger.transaction():
            return self.ledger.db.execute("""UPDATE approval_card_sends SET state='attempting',owner_claim=?
                WHERE operation_key=? AND state='not_sent' AND receive_id_type IN ('open_id','chat_id')
                AND receive_id IS NOT NULL AND uuid IS NOT NULL""", (owner_claim, operation_key)).rowcount == 1

    def finish_card_send(self, operation_key: str, *, owner_claim: str, message_id: str, chat_id: str) -> bool:
        with self.ledger.transaction():
            send = self.card_send(operation_key)
            if not send or send["state"] != "attempting" or send["owner_claim"] != owner_claim:
                return False
            self.bind_card(operation_key, message_id=message_id, chat_id=chat_id)
            return self.ledger.db.execute("""UPDATE approval_card_sends SET state='delivered',evidence_code='sdk_card_delivered'
                WHERE operation_key=? AND state='attempting' AND owner_claim=?""", (operation_key, owner_claim)).rowcount == 1

    def unknown_card_send(self, operation_key: str, *, owner_claim: str, evidence_code: str) -> bool:
        # Evidence is a closed local code, never SDK error text or card input.
        if evidence_code not in {"sdk_create_exception", "sdk_create_rejected", "sdk_response_incomplete", "local_card_bind_failed"}:
            raise LedgerError("sanitized card send evidence required")
        with self.ledger.transaction():
            return self.ledger.db.execute("""UPDATE approval_card_sends SET state='unknown',evidence_code=?
                WHERE operation_key=? AND state='attempting' AND owner_claim=?""", (evidence_code, operation_key, owner_claim)).rowcount == 1

    def _recover_interrupted_card_sends(self, app_id: str, *, lost_owner_claims: set[str]) -> list[dict]:
        """Exclusive host-startup sink after confirming those original owners lost.

        Caller must prove exclusive host ownership and process/claim death. A
        second connection, timeout or ordinary reopen is never that evidence.
        This card-only sink has no protocol recovery or automatic send path.
        """
        if (not _text(app_id) or not app_id.startswith("cli_") or type(lost_owner_claims) is not set
                or any(not _text(owner) for owner in lost_owner_claims)):
            raise LedgerError("explicit confirmed lost card owners required")
        with self.ledger.transaction():
            rows = self.ledger.db.execute("""SELECT send.* FROM approval_card_sends AS send
                JOIN approval_intents AS intent USING(operation_key)
                WHERE intent.app_id=? AND send.state='attempting'""", (app_id,)).fetchall()
            recovered = []
            for row in rows:
                if row["owner_claim"] in lost_owner_claims:
                    self.ledger.db.execute("""UPDATE approval_card_sends SET state='unknown',evidence_code='confirmed_lost_card_owner'
                        WHERE operation_key=? AND state='attempting' AND owner_claim=?""", (row["operation_key"], row["owner_claim"]))
                    recovered.append(self.card_send(row["operation_key"]))
            return recovered

    def delivery(self, operation_key: str) -> dict | None:
        """Read existing delivery facts; Task2 never claims or writes protocol delivery."""
        with self.ledger.transaction():
            row = self.ledger.db.execute("SELECT * FROM approval_deliveries WHERE operation_key=?", (operation_key,)).fetchone()
            return dict(row) if row else None

    def _audit(self, operation_key, event_key, kind, actor, evidence_code):
        return self.ledger.db.execute("""INSERT OR IGNORE INTO approval_audit
            (operation_key,event_key,kind,actor,at,evidence_code) VALUES (?,?,?,?,?,?)""",
            (operation_key, event_key, kind, actor, time.time(), evidence_code)).rowcount == 1

    def _guard(self, task_id):
        row = self.ledger.db.execute("SELECT * FROM approval_task_guards WHERE task_id=?", (task_id,)).fetchone()
        return dict(row) if row else None

    def _owner_is_active(self, guard):
        if not guard or guard["state"] != "active":
            return False
        task = guard["task_id"]
        try:
            stopped = self.ledger.is_task_stopped(task)
        except (ValueError, TypeError, AttributeError):
            return False  # Corrupt ancestry is an unverified owner, never consent.
        if stopped:
            return False
        job = self.ledger.db.execute("SELECT * FROM jobs WHERE task=?", (task,)).fetchone()
        root = self.ledger.root(guard["root_id"])
        if (not job or not root or root["state"] != "pending"
                or job["state"] not in {"pending", "bound", "waiting", "running"}
                or not job["scope"].startswith(guard["app_id"] + ":")):
            return False
        payload = _load(job["payload"])
        if payload.get("root_task_id") != guard["root_id"]:
            return False
        if self.ledger.db.execute("SELECT 1 FROM root_aborts WHERE scope=? AND root=?", (job["scope"], guard["root_id"])).fetchone():
            return False
        execution = self.ledger.db.execute("SELECT state FROM executions WHERE task=?", (task,)).fetchone()
        if execution and execution["state"] == "completed":
            return False
        if root["requester"] == guard["expected_user"]:
            return self.ledger.db.execute("""SELECT 1 FROM approval_human_sources WHERE app_id=? AND user_id=?
                AND task_id=? AND root_id=? AND source_kind IN ('human_root','human_deadline')""",
                (guard["app_id"], guard["expected_user"], task, guard["root_id"])).fetchone() is not None
        if self.ledger.peer_link(task) is not None:
            return self.ledger.db.execute("""SELECT 1 FROM approval_human_sources WHERE app_id=? AND user_id=?
                AND task_id=? AND root_id=? AND source_kind='peer_owner'""",
                (guard["app_id"], guard["expected_user"], task, guard["root_id"])).fetchone() is not None
        return False

    def ensure_peer_owner_approver(
        self,
        task_id: str,
        *,
        app_id: str,
        chat_id: str,
        owner_open_ids: list[str] | set[str] | frozenset[str],
        message_id: str,
    ) -> bool:
        """Eagerly bind single configured human owner as peer_owner on peer task admission (audit + guard)."""
        clean = [u for u in sorted(set(owner_open_ids or ())) if isinstance(u, str) and u.startswith("ou_")]
        if len(clean) != 1:
            return False
        return self._record_peer_owner_approver(
            task_id,
            app_id=app_id,
            chat_id=chat_id,
            user_id=clean[0],
            message_id=message_id,
        )

    def _record_peer_owner_approver(self, task_id: str, *, app_id: str, chat_id: str,
                                    user_id: str, message_id: str) -> bool:
        """Bind a single configured human owner as single-use approver for an authenticated peer task."""
        if not all(_text(v) for v in (task_id, app_id, chat_id, user_id, message_id)) or not user_id.startswith("ou_"):
            return False
        with self.ledger.transaction():
            job = self.ledger.db.execute("SELECT * FROM jobs WHERE task=?", (task_id,)).fetchone()
            channel = self.ledger.root_channel(task_id)
            root = self.ledger.root(task_id)
            link = self.ledger.peer_link(task_id)
            if (not job or not root or not channel or not link
                    or root["state"] != "pending" or root["requester"] == user_id
                    or channel["chat_id"] != chat_id or not job["scope"].startswith(app_id + ":")
                    or channel["source_message_id"] != message_id):
                return False
            payload = _load(job["payload"])
            root_id = payload.get("root_task_id")
            if root_id != task_id:
                return False
            guard = self._guard(task_id)
            if guard and (guard["app_id"], guard["root_id"], guard["expected_user"], guard["state"]) != (app_id, root_id, user_id, "active"):
                return False
            event_key = f"peer-owner:{app_id}:{task_id}:{user_id}"
            self.ledger.db.execute("""INSERT OR IGNORE INTO approval_human_sources
                (app_id,chat_id,message_id,user_id,task_id,root_id,event_key,source_kind,received_at)
                VALUES (?,?,?,?,?,?,?,'peer_owner',?)""",
                (app_id, chat_id, message_id, user_id, task_id, root_id, event_key, time.time()))
            if guard is None:
                self.ledger.db.execute("""INSERT INTO approval_task_guards
                    (task_id,app_id,root_id,expected_user,state) VALUES (?,?,?,?,'active')""",
                    (task_id, app_id, root_id, user_id))
            return True

    def _record_authenticated_human_source(self, task_id: str, *, app_id: str, chat_id: str,
                                           user_id: str, message_id: str, event_key: str, source_kind: str) -> bool:
        """Private router sink, after SDK app/chat/human/allowed-user validation.

        Recheck the accepted message's actual task and owner inside admission.
        A local run_local call by itself never reaches this method.
        """
        if source_kind not in {"human_root", "human_deadline"} or not all(_text(v) for v in
                (task_id, app_id, chat_id, user_id, message_id, event_key)):
            return False
        with self.ledger.transaction():
            job = self.ledger.db.execute("SELECT * FROM jobs WHERE task=?", (task_id,)).fetchone()
            channel = self.ledger.root_channel(task_id)
            root = self.ledger.root(task_id)
            identity = self.ledger.db.execute("SELECT scope FROM runtime_identity").fetchone()
            if (not job or not root or not channel or not identity or identity["scope"].split(":", 1)[0] != app_id
                    or root["requester"] != user_id or root["state"] != "pending"
                    or channel["chat_id"] != chat_id or not job["scope"].startswith(app_id + ":")
                    or (source_kind == "human_root" and channel["source_message_id"] != message_id)
                    or not self.ledger.has_message_receipt(job["scope"], message_id)):
                return False
            payload = _load(job["payload"])
            root_id = payload["root_task_id"]
            if root_id != task_id:
                return False
            guard = self._guard(task_id)
            if guard and (guard["app_id"], guard["root_id"], guard["expected_user"], guard["state"]) != (app_id, root_id, user_id, "active"):
                return False
            values = (app_id, chat_id, message_id, user_id, task_id, root_id, event_key, source_kind)
            old = self.ledger.db.execute("SELECT * FROM approval_human_sources WHERE event_key=? OR (app_id=? AND chat_id=? AND message_id=? AND user_id=?)",
                (event_key, app_id, chat_id, message_id, user_id)).fetchall()
            if old:
                return len(old) == 1 and tuple(old[0][key] for key in
                    ("app_id", "chat_id", "message_id", "user_id", "task_id", "root_id", "event_key", "source_kind")) == values
            self.ledger.db.execute("""INSERT INTO approval_human_sources
                (app_id,chat_id,message_id,user_id,task_id,root_id,event_key,source_kind,received_at)
                VALUES (?,?,?,?,?,?,?,?,?)""", (*values, time.time()))
            if guard is None:
                self.ledger.db.execute("""INSERT INTO approval_task_guards
                    (task_id,app_id,root_id,expected_user,state) VALUES (?,?,?,?,'active')""", (task_id, app_id, root_id, user_id))
            return True

    def _deadline_source(self, guard):
        if not guard or guard["business_deadline"] is None:
            return None
        row = self.ledger.db.execute("""SELECT * FROM approval_human_sources WHERE app_id=? AND chat_id=?
            AND message_id=? AND user_id=? AND task_id=? AND root_id=? AND source_kind IN ('human_root','human_deadline')""",
            (guard["deadline_source_app"], guard["deadline_source_chat"], guard["deadline_source_message"],
             guard["deadline_source_user"], guard["task_id"], guard["root_id"])).fetchone()
        if (not row or guard["deadline_source_app"] != guard["app_id"]
                or guard["deadline_source_user"] != guard["expected_user"]):
            return None
        return dict(row)

    def set_business_deadline(self, task_id: str, deadline: BusinessDeadline) -> bool:
        if not isinstance(deadline, BusinessDeadline):
            return False
        with self.ledger.transaction():
            guard = self._guard(task_id)
            if (not self._owner_is_active(guard) or (guard["app_id"], guard["expected_user"]) !=
                    (deadline.source_app, deadline.source_user)):
                return False
            sources = self.ledger.db.execute("""SELECT * FROM approval_human_sources WHERE task_id=? AND root_id=?
                AND app_id=? AND user_id=? AND message_id=? AND source_kind IN ('human_root','human_deadline')""",
                (task_id, guard["root_id"], deadline.source_app, deadline.source_user, deadline.source_message)).fetchall()
            if len(sources) != 1:
                return False
            source = sources[0]
            current = guard["business_deadline"]
            fields = (deadline.source_app, deadline.source_user, deadline.source_message, source["chat_id"])
            if current is not None:
                if deadline.at > current:
                    return False
                if deadline.at == current:
                    return self._deadline_source(guard) is not None and fields == tuple(guard[k] for k in
                        ("deadline_source_app", "deadline_source_user", "deadline_source_message", "deadline_source_chat"))
            exists = self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='approval_cards'").fetchone()
            if exists:
                cards = self.ledger.db.execute("""SELECT c.operation_key FROM approval_cards c JOIN approval_intents i USING(operation_key)
                    WHERE i.task_id=? AND c.state='pending'""", (task_id,)).fetchall()
                if cards:
                    for card in cards:
                        self._audit(card["operation_key"], "deadline-change:" + sha256(_json([task_id, deadline.at, *fields]).encode()).hexdigest(),
                                    "blocked", deadline.source_user, "deadline_change_requires_delivered_disclosure")
                    return False
            self.ledger.db.execute("""UPDATE approval_task_guards SET business_deadline=?,deadline_source_app=?,
                deadline_source_user=?,deadline_source_message=?,deadline_source_chat=?,version=version+1
                WHERE task_id=? AND state='active'""", (deadline.at, *fields, task_id))
            return True

    def bound_business_deadline(self, operation_key: str) -> BusinessDeadline | None:
        with self.ledger.transaction():
            intent = self.intent(operation_key)
            guard = self._guard(intent["task_id"]) if intent else None
            if not self._deadline_source(guard):
                return None
            return BusinessDeadline(guard["business_deadline"], guard["deadline_source_app"],
                                    guard["deadline_source_user"], guard["deadline_source_message"])

    def stop_task(self, task_id: str, *, reason: str) -> bool:
        if not _text(reason):
            raise LedgerError("explicit host stop reason required")
        with self._task_gate(task_id), self.ledger.transaction():
            changed = self.ledger.db.execute("""UPDATE approval_task_guards SET state='terminal',terminal_reason=?,version=version+1
                WHERE task_id=? AND state='active'""", (reason, task_id)).rowcount
            if changed:
                self.ledger.db.execute("""UPDATE approval_deliveries SET state='unknown',evidence_code='stop_pending'
                    WHERE operation_key IN (SELECT operation_key FROM approval_intents WHERE task_id=?)
                    AND state='attempting' AND evidence_code='write_authorized'""", (task_id,))
                self.ledger.db.execute("UPDATE approval_grants SET revoked_at=?,reason=? WHERE task_id=? AND revoked_at IS NULL",
                                       (time.time(), reason, task_id))
                for row in self.ledger.db.execute("SELECT operation_key FROM approval_intents WHERE task_id=?", (task_id,)).fetchall():
                    self._audit(row["operation_key"], "stop:" + row["operation_key"], "stop", "host", reason)
            return bool(changed)

    def _reconcile_shared_decision(self, card):
        """Preserve an existing text first decision, without issuing a new approval."""
        if card["state"] != "pending" or not self.ledger.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='decision_channel_decisions'").fetchone():
            return
        shared = self.ledger.db.execute("SELECT * FROM decision_channel_decisions WHERE key=?", (card["operation_key"],)).fetchone()
        if not shared or shared["decision"] not in {"confirmed", "declined"}:
            return
        prior = dict(shared)
        self.import_legacy_cards(card["app_id"])
        changed = self.ledger.db.execute("""UPDATE approval_cards SET state=?,decided_by=?,decided_at_ms=?
            WHERE operation_key=? AND state='pending'""",
            (prior["decision"], prior.get("user"), prior.get("confirmed_at_ms"), card["operation_key"])).rowcount
        if changed:
            self._audit(card["operation_key"], "shared-first:" + card["operation_key"], "reconciled_decision",
                        prior.get("user") or "shared_text_channel", "blocked_shared_text_reconciliation")

    def _expire_card(self, operation_key, now):
        """Reconcile the first human fact before stopping deadline-bound operations."""
        card = self.ledger.db.execute("SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone()
        if not card:
            return False
        self._reconcile_shared_decision(card)
        card = self.ledger.db.execute("SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone()
        if card["business_deadline"] is None or card["business_deadline"] > now:
            return False
        intent = self.intent(operation_key)
        guard = self._guard(intent["task_id"]) if intent else None
        if guard and guard["state"] == "terminal":
            return False  # Reconciliation cannot revive a cancelled or stopped task.
        source = self._deadline_source(guard)
        fields = ("business_deadline", "deadline_source_app", "deadline_source_user", "deadline_source_message", "deadline_source_chat")
        if (not source or not self._owner_is_active(guard) or any(card[k] != guard[k] for k in fields)
                or (card["app_id"], card["expected_user"]) != (intent["app_id"], intent["expected_user"])
                or (guard["app_id"], guard["root_id"], guard["expected_user"]) != (intent["app_id"], intent["root_id"], intent["expected_user"])):
            if intent:
                self._audit(operation_key, "invalid-deadline:" + operation_key, "blocked", "host", "blocked_unverified_deadline_source")
            return False
        changed = self.ledger.db.execute("""UPDATE approval_cards SET state='expired' WHERE operation_key=?
            AND state='pending' AND business_deadline IS NOT NULL AND business_deadline<=?""", (operation_key, now)).rowcount
        # An authenticated deadline stops later execution even when a prior
        # confirmed/declined human fact has just been reconciled onto the card.
        self._audit(operation_key, "deadline:" + operation_key, "deadline", source["user_id"], "business_deadline")
        self.stop_task(intent["task_id"], reason="business_deadline")
        return bool(changed)

    def _task_grant_choice_disclosed(self, card, intent, guard):
        """Authenticate the original disclosed choice independently of activation.

        Cold-blocked execution cannot discard a genuine human decision, but
        cannot activate its expanded task grant either. Missing legacy scope
        and altered/unauthenticated modern scope fail closed.
        """
        if not (intent and guard and intent['provenance'] == 'host_v1'
                and intent['task_grant_allowed'] and card['task_grant_disclosed']
                and _load(intent['disclosure']).get('risk') in {'low', 'medium'}
                and (guard['task_id'], guard['app_id'], guard['root_id'], guard['expected_user']) ==
                    (intent['task_id'], intent['app_id'], intent['root_id'], intent['expected_user'])
                and self._operation_binding_block_reason(intent['operation_key']) is None):
            return False
        job, root = self.ledger.job(intent['task_id']), self.ledger.root(intent['root_id'])
        channel = self.ledger.root_channel(intent['root_id'])
        if (not job or not root or not channel or root['requester'] != intent['expected_user']
                or _load(job['payload']).get('root_task_id') != intent['root_id']
                or not job['scope'].startswith(intent['app_id'] + ':')
                or channel['chat_id'] != intent['origin_chat_id']):
            return False
        return self.ledger.db.execute("""SELECT 1 FROM approval_human_sources
            WHERE task_id=? AND root_id=? AND app_id=? AND user_id=? AND chat_id=?
            AND message_id=? AND source_kind='human_root'""", (intent['task_id'], intent['root_id'],
            intent['app_id'], intent['expected_user'], intent['origin_chat_id'],
            channel['source_message_id'])).fetchone() is not None

    def _grant_allowed(self, card, intent, guard):
        if not (
            intent
            and intent["provenance"] == "host_v1"
            and intent["task_grant_allowed"]
            and card["task_grant_disclosed"]
            and _load(intent["disclosure"]).get("risk") in {"low", "medium"}
            and self._owner_is_active(guard)
        ):
            return False
        from .nuclear_guard import match_nuclear_resource

        if match_nuclear_resource(command=str(intent["canonical_json"] or "")) is not None:
            return False
        return True

    def record_decision(self, operation_key: str, *, decision: str, actor: str,
                        event_key: str, selected_task_grant: bool = False) -> dict:
        if decision not in {"confirmed", "declined"} or not _text(event_key):
            raise LedgerError("explicit human decision and event identity required")
        with self._operation_gate(operation_key), self.ledger.transaction():
            exists = self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='approval_cards'").fetchone()
            card = self.ledger.db.execute("SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone() if exists else None
            if not card or actor != card["expected_user"]:
                raise LedgerError("original card owner required")
            self.import_legacy_cards(card["app_id"])
            intent = self.intent(operation_key)
            guard = self._guard(intent["task_id"]) if intent else None
            binding = self.ledger.db.execute("SELECT * FROM approval_card_sends WHERE operation_key=?", (operation_key,)).fetchone()
            if ((card["app_id"], card["expected_user"]) != (intent["app_id"], intent["expected_user"])
                    or (binding["message_id"] is not None and (binding["message_id"], binding["card_chat_id"]) != (card["message_id"], card["chat_id"]))):
                raise LedgerError("immutable original card binding required")
            self._expire_card(operation_key, time.time())
            card = self.ledger.db.execute("SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone()
            guard = self._guard(intent["task_id"]) if intent else None
            text_first = self.ledger.db.execute("SELECT 1 FROM approval_audit WHERE operation_key=? AND kind='reconciled_decision'",
                                               (operation_key,)).fetchone() is not None
            result = dict(card, changed=False, blocked_reason=None, text_first=text_first)
            if guard and guard["state"] == "terminal":
                self._audit(operation_key, event_key, "late_approval" if decision == "confirmed" else "late_decision",
                            actor, "blocked_terminal_task")
                return dict(result, blocked_reason="blocked_terminal_task")
            if card["state"] != "pending":
                if text_first:
                    result["blocked_reason"] = "blocked_shared_text_reconciliation"
                return result
            if (guard and guard["business_deadline"] is not None and not self._deadline_source(guard)):
                self._audit(operation_key, event_key, "blocked", actor, "blocked_unverified_deadline_source")
                return dict(result, blocked_reason="blocked_unverified_deadline_source")
            # The old original card authenticates a human choice, but its
            # missing persisted scope cannot activate an expanded grant.
            legacy_grant_unverified = bool(selected_task_grant and decision == "confirmed"
                                           and intent["provenance"] == "legacy_unverified")
            if selected_task_grant and not legacy_grant_unverified and (decision != "confirmed" or not self._task_grant_choice_disclosed(card, intent, guard)):
                return dict(result, blocked_reason="blocked_task_grant_not_disclosed")
            blocked = ("legacy_grant_scope_unverified" if legacy_grant_unverified else
                       None if self._owner_is_active(guard) else
                       "blocked_missing_task_guard" if not guard else "blocked_unverified_task_owner")
            if not self._audit(operation_key, event_key, "decision", actor, blocked or "human_decision"):
                return result
            changed = self.ledger.db.execute("""UPDATE approval_cards SET state=?,decided_by=?,decided_at_ms=?,callback_token_sha=?
                WHERE operation_key=? AND state='pending'""", (decision, actor, int(time.time()*1000), sha256(event_key.encode()).hexdigest(), operation_key)).rowcount
            if changed and selected_task_grant and blocked is None and self._grant_allowed(card, intent, guard):
                self.ledger.db.execute("""INSERT OR IGNORE INTO approval_grants
                    (grant_key,source_operation_key,app_id,root_id,task_id,expected_user,cwd,boundary_digest,policy_version,selected_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?)""", ("grant:" + operation_key, operation_key, intent["app_id"], intent["root_id"],
                    intent["task_id"], intent["expected_user"], intent["cwd"], sha256(_json(_boundary(intent["boundary_json"])).encode()).hexdigest(),
                    TASK_GRANT_POLICY_VERSION, time.time()))
            if blocked and binding:
                self.ledger.db.execute("UPDATE approval_card_sends SET evidence_code=? WHERE operation_key=?", (blocked, operation_key))
            return dict(result, state=decision if changed else card["state"], changed=bool(changed),
                        blocked_reason=blocked, text_first=bool(text_first))

    def has_task_grant(self, binding: ApprovalBinding) -> bool:
        if not isinstance(binding, ApprovalBinding):
            return False
        with self.ledger.transaction():
            guard = self._guard(binding.task_id)
            if not self._owner_is_active(guard):
                return False
            deadline = self._deadline_source(guard)
            if guard["business_deadline"] is not None and (deadline is None or time.time() >= guard["business_deadline"]):
                return False
            if (guard["app_id"], guard["root_id"], guard["expected_user"]) != (binding.app_id, binding.root_id, binding.expected_user):
                return False
            return self.ledger.db.execute("""SELECT 1 FROM approval_grants WHERE app_id=? AND root_id=? AND task_id=?
                AND expected_user=? AND cwd=? AND boundary_digest=? AND policy_version=? AND revoked_at IS NULL""",
                (binding.app_id, binding.root_id, binding.task_id, binding.expected_user, binding.cwd,
                 sha256(_json(_boundary(binding.boundary_json)).encode()).hexdigest(), TASK_GRANT_POLICY_VERSION)).fetchone() is not None


    def _decision_block_reason(self, operation_key):
        """Read-only Task2 gate, not a delivery claim or proof of native binding."""
        with self.ledger.transaction():
            intent = self.intent(operation_key)
            if not intent or intent["provenance"] != "host_v1":
                return "blocked_missing_task_guard"
            guard = self._guard(intent["task_id"])
            if not guard:
                return "blocked_missing_task_guard"
            if guard["state"] == "terminal":
                return "blocked_terminal_task"
            if (not self._owner_is_active(guard) or (guard["app_id"], guard["root_id"], guard["expected_user"]) !=
                    (intent["app_id"], intent["root_id"], intent["expected_user"])):
                return "blocked_unverified_task_owner"
            if self.ledger.db.execute("SELECT 1 FROM approval_audit WHERE operation_key=? AND kind='reconciled_decision'",
                                      (operation_key,)).fetchone():
                return "blocked_shared_text_reconciliation"
            if guard["business_deadline"] is not None:
                if self._deadline_source(guard) is None:
                    return "blocked_unverified_deadline_source"
                if time.time() >= guard["business_deadline"]:
                    return "business_deadline"
            card = self.ledger.db.execute("SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone()
            send = self.ledger.db.execute("SELECT * FROM approval_card_sends WHERE operation_key=?", (operation_key,)).fetchone()
            if (not card or not send or (card["app_id"], card["expected_user"], card["message_id"], card["chat_id"]) !=
                    (intent["app_id"], intent["expected_user"], send["message_id"], send["card_chat_id"])
                    or _json(_load(card["disclosure"])) != _json(_load(intent["disclosure"]))):
                return "blocked_unverified_card_binding"
            return None

    def _original_delivery_result(self, intent, decision):
        """Project only a host-bound original request, never cold-reuse permission.

        ACP raw evidence stays unverifiable for cold recovery. Its resident
        response selects one original once option, without invented fallback.
        """
        position = _load(intent["position_json"])
        method, params = position["method"], position["params"]
        if intent["engine_kind"] == "codex" and method in {_COMMAND_METHOD, _FILE_METHOD}:
            return {"decision": "accept" if decision == "confirmed" else "decline"}
        if intent["engine_kind"] == "claude" and method == "claude/can_use_tool":
            tool_input = params.get("input") if isinstance(params.get("input"), dict) else {}
            if decision == "confirmed":
                return {"behavior": "allow", "updatedInput": tool_input}
            return {"behavior": "deny", "message": "用户已拒绝执行该操作。"}
        if intent["engine_kind"] != "acp" or method != "session/request_permission":
            return None
        tool, options = params.get("toolCall"), params.get("options")
        if (not _text(params.get("sessionId")) or not isinstance(tool, dict)
                or not _text(tool.get("toolCallId")) or "rawInput" not in tool or tool["rawInput"] is None
                or not isinstance(options, list) or not options):
            return None
        once, option_ids = {}, set()
        for option in options:
            if (not isinstance(option, dict) or option.get("kind") not in
                    {"allow_once", "reject_once", "allow_always", "reject_always"}
                    or not _text(option.get("optionId")) or option["optionId"] in option_ids):
                return None
            option_ids.add(option["optionId"])
            if option["kind"] in {"allow_once", "reject_once"}:
                if option["kind"] in once:
                    return None
                once[option["kind"]] = option["optionId"]
        if set(once) != {"allow_once", "reject_once"}:
            return None
        return {"outcome": {"outcome": "selected",
            "optionId": once["allow_once" if decision == "confirmed" else "reject_once"]}}

    def _delivery_block_reason(self, operation_key, *, binding=None, operation_digest=None,
                               position_json=None, request_id_json=None):
        """Only called in the gated Ledger transaction; not a public permission API."""
        blocked = self._operation_binding_block_reason(operation_key, binding=binding,
            operation_digest=operation_digest, position_json=position_json, request_id_json=request_id_json)
        if blocked:
            return blocked
        intent = self.intent(operation_key)
        block = self._decision_block_reason(operation_key)
        if block:
            if block == "business_deadline":
                self.stop_task(intent["task_id"], reason="business_deadline")
            return block
        send = self.card_send(operation_key)
        card = self.ledger.db.execute("SELECT * FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone()
        if not send or send["state"] != "delivered":
            return "blocked_unverified_card_delivery"
        if not card or card["state"] not in {"confirmed", "declined"}:
            return "blocked_missing_human_decision"
        if card["decided_by"] != intent["expected_user"]:
            return "blocked_unverified_human_decision"
        if self._original_delivery_result(intent, card["state"]) is None:
            return "blocked_unverified_protocol_result"
        return self._execution_binding_block_reason(intent)

    def _operation_binding_block_reason(self, operation_key, *, binding=None, operation_digest=None,
                                        position_json=None, request_id_json=None):
        intent = self.intent(operation_key)
        if not intent or intent["provenance"] != "host_v1":
            return "blocked_unverified_intent"
        if binding is not None:
            if (not isinstance(binding, ApprovalBinding) or type(binding.generation) is not int
                    or not 0 <= binding.generation <= 2 ** 63 - 1
                    or any(intent[key] != value for key, value in asdict(binding).items())
                    or (intent["operation_digest"], intent["position_json"], intent["request_id_json"]) !=
                       (operation_digest, position_json, request_id_json)):
                return "blocked_request_identity"
        try:
            # Revalidate stored complete evidence and its exact digest. This is
            # not recovery into a new attempt/process or title-only matching.
            self._intent_values(ApprovalIntent(operation_key,
                ApprovalBinding(**{key: intent[key] for key in ApprovalBinding.__dataclass_fields__}),
                intent["operation_type"], intent["canonical_json"], intent["operation_digest"],
                intent["request_id_json"], intent["position_json"], intent["disclosure"], intent["title"],
                bool(intent["task_grant_allowed"]), intent["provenance"]))
            position = _load(intent["position_json"])
            canonical = _load(intent["canonical_json"])
            if (set(position) != {"method", "params"} or position["method"] != canonical["method"]
                    or not isinstance(position["params"], dict)):
                return "blocked_request_position"
            rebuilt, digest = canonical_operation(position["method"], position["params"], cwd=intent["cwd"],
                boundary_json=intent["boundary_json"], item_context=canonical["item_context"])
            if (rebuilt, digest) != (intent["canonical_json"], intent["operation_digest"]):
                return "blocked_request_position"
        except (LedgerError, KeyError, TypeError):
            return "blocked_unverified_intent"
        original_acp = intent["engine_kind"] == "acp" and position["method"] == "session/request_permission"
        original_claude = intent["engine_kind"] == "claude" and position["method"] == "claude/can_use_tool"
        if not original_acp and not original_claude and intent["recovery_eligibility"] != "verifiable_operation":
            return "blocked_unverifiable_operation"
        return None

    def _execution_binding_block_reason(self, intent):
        position = _load(intent['position_json'])
        original_acp = intent['engine_kind'] == 'acp' and position['method'] == 'session/request_permission'
        original_claude = intent['engine_kind'] == 'claude' and position['method'] == 'claude/can_use_tool'
        job = self.ledger.job(intent["task_id"])
        execution = self.ledger.db.execute("SELECT * FROM executions WHERE task=?", (intent["task_id"],)).fetchone()
        session = self.ledger.execution_session(intent["task_id"])
        native_owner = self.ledger.native_session_claim(intent["engine_session"])
        if (not execution or execution["state"] not in {"bound", "waiting"}
                or job["state"] not in {"bound", "waiting"} or execution["attempt"] != intent["attempt"]
                or not session or (session["attempt"], session["host_session"], session["native_session"]) !=
                   (intent["attempt"], job["session"], intent["engine_session"])
                or not native_owner or (native_owner["task"], native_owner["attempt"], native_owner["confirmed"]) !=
                   (intent["task_id"], intent["attempt"], 1)):
            return "blocked_unverified_execution"
        params = position["params"]
        if original_acp or original_claude:
            if params["sessionId"] != session["native_session"]:
                return "blocked_request_session_position"
        elif (not all(_text(params.get(key)) for key in ("threadId", "turnId", "itemId"))
                or params["threadId"] != session["native_session"] or params["turnId"] != session["native_turn"]):
            return "blocked_request_session_position"
        channel = self.ledger.root_channel(intent["root_id"])
        if not channel or channel["chat_id"] != intent["origin_chat_id"]:
            return "blocked_unverified_origin_chat"
        # The shared ledger is a different SQLite file. There is no established
        # synchronized host stop gate in Task4, so peer/shared executions fail
        # closed even if a current shared read or cached ID looks active.
        if (self.ledger.peer_link(intent["task_id"]) or self.ledger.peer_link(intent["root_id"])
                or (channel["thread_key"] or "").startswith("peer:")
                or _load(job["payload"]).get("parent_task_id") is not None):
            return "blocked_shared_stop_sync_unproven"
        return None

    def _blocked_delivery(self, operation_key, owner_claim, reason):
        if self.intent(operation_key):
            event_key = "delivery-block:" + sha256(_json([operation_key, owner_claim, reason]).encode()).hexdigest()
            self._audit(operation_key, event_key, "blocked", "host", reason)
            self.ledger.db.execute("UPDATE approval_deliveries SET evidence_code=? WHERE operation_key=? AND state='not_sent'",
                                   (reason, operation_key))

    def claim_delivery(self, operation_key: str, *, binding: ApprovalBinding,
                       operation_digest: str, position_json: str, request_id_json: str,
                       owner_claim: str) -> bool:
        with self._operation_gate(operation_key), self.ledger.transaction():
            if not _text(owner_claim) or not isinstance(binding, ApprovalBinding):
                self._blocked_delivery(operation_key, None, "blocked_request_identity")
                return False
            try:
                blocked = self._delivery_block_reason(operation_key, binding=binding,
                    operation_digest=operation_digest, position_json=position_json, request_id_json=request_id_json)
            except (LedgerError, KeyError, TypeError, AttributeError):
                blocked = "blocked_unverified_persistent_evidence"
            if blocked:
                self._blocked_delivery(operation_key, owner_claim, blocked)
                return False
            return self.ledger.db.execute("""UPDATE approval_deliveries SET state='attempting',owner_claim=?,
                process_key=?,request_id_json=?,attempt=?,generation=?,evidence_code='delivery_claimed'
                WHERE operation_key=? AND state='not_sent'""", (owner_claim, binding.process_key, request_id_json,
                    binding.attempt, binding.generation, operation_key)).rowcount == 1

    def _grant_operation_allowed(self, intent):
        from .codex_card_runner import CardApprovalBridge
        boundary = _boundary(intent['boundary_json'])
        if boundary.get('unrestricted_allowed_roots'):
            roots = None
        elif isinstance(boundary.get('allowed_roots'), list) and boundary['allowed_roots']:
            roots = tuple(Path(r) for r in boundary['allowed_roots'])
        else:
            roots = (Path(boundary['workspace']),)
        bridge = CardApprovalBridge(None, None, None, allowed_roots=roots,
                                    strict_workspace_fence=boundary['strict_workspace_fence'])
        frame = _load(intent['position_json'])
        canonical = _load(intent['canonical_json'])
        if intent['engine_kind'] == 'codex':
            category, disclosure, title, grant = bridge._classify_codex(intent['task_id'], frame,
                item_context=canonical['item_context'])
        elif intent['engine_kind'] == 'claude':
            from .claude_engine import classify_claude_tool
            params = frame.get('params') or {}
            category, disclosure, title, grant = classify_claude_tool(
                intent['task_id'],
                str(params.get('tool_name') or 'tool'),
                params.get('input') if isinstance(params.get('input'), dict) else {},
                cwd=intent['cwd'],
                allowed_roots=bridge.allowed_roots,
                strict_workspace_fence=bridge.strict_workspace_fence,
                card_title=bridge.card_title,
            )
        else:
            category, disclosure, title, grant = bridge._classify_acp(intent['task_id'], frame, cwd=intent['cwd'])
        return bool(category == 'confirmation' and grant and intent['task_grant_allowed']
                    and disclosure['risk'] in {'low','medium'} and disclosure == _load(intent['disclosure']))

    def _grant_delivery_block_reason(self, operation_key, *, binding=None, operation_digest=None,
                                     position_json=None, request_id_json=None, source_grant_key=None):
        blocked = self._operation_binding_block_reason(operation_key, binding=binding,
            operation_digest=operation_digest, position_json=position_json, request_id_json=request_id_json)
        if blocked:
            return blocked
        intent = self.intent(operation_key)
        blocked = self._execution_binding_block_reason(intent)
        if blocked:
            return blocked
        if not self._grant_operation_allowed(intent):
            return 'blocked_task_grant_risk'
        if binding is None:
            binding = ApprovalBinding(**{k:intent[k] for k in ApprovalBinding.__dataclass_fields__})
        if not self.has_task_grant(binding):
            return 'blocked_current_task_grant'
        use = self.ledger.db.execute('SELECT * FROM approval_grant_uses WHERE operation_key=?', (operation_key,)).fetchone()
        source_grant_key = source_grant_key or (use['source_grant_key'] if use else None)
        grant = self.ledger.db.execute('SELECT * FROM approval_grants WHERE grant_key=?', (source_grant_key,)).fetchone()
        if (not grant or grant['revoked_at'] is not None or grant['policy_version'] != TASK_GRANT_POLICY_VERSION
                or any(grant[k] != intent[k] for k in ('app_id','root_id','task_id','expected_user','cwd'))
                or grant['boundary_digest'] != sha256(_json(_boundary(intent['boundary_json'])).encode()).hexdigest()):
            return 'blocked_grant_source_binding'
        source = self.intent(grant['source_operation_key'])
        human_audit = self.ledger.db.execute("SELECT 1 FROM approval_audit WHERE operation_key=? AND kind='decision' AND actor=? AND evidence_code='human_decision'",
            (grant['source_operation_key'],intent['expected_user'])).fetchone()
        delivery = self.delivery(grant['source_operation_key'])
        card = self.ledger.db.execute('SELECT * FROM approval_cards WHERE operation_key=?', (grant['source_operation_key'],)).fetchone()
        card_send = self.card_send(grant['source_operation_key'])
        if (not source or not human_audit or grant['grant_key'] != 'grant:' + grant['source_operation_key']
                or not delivery or delivery['state'] != 'delivered'
                or delivery['evidence_code'] != 'decision_response_written'
                or not card_send or card_send['state'] != 'delivered'
                or not card or (card_send['message_id'],card_send['card_chat_id']) != (card['message_id'],card['chat_id'])
                or card['state'] != 'confirmed' or not card['task_grant_disclosed']
                or card['decided_by'] != intent['expected_user']
                or not self._grant_allowed(card, source, self._guard(intent['task_id']))
                or any(delivery[k] != source[k] for k in ('process_key','attempt','generation','request_id_json'))
                or self._operation_binding_block_reason(grant['source_operation_key'])
                or self._decision_block_reason(grant['source_operation_key'])):
            return 'blocked_unverified_grant_source'
        return None

    def register_grant_use(self, operation_key, *, binding):
        with self._operation_gate(operation_key), self.ledger.transaction():
            intent = self.intent(operation_key)
            if not intent or not isinstance(binding, ApprovalBinding):
                return None
            grants = self.ledger.db.execute('SELECT * FROM approval_grants WHERE task_id=? AND revoked_at IS NULL ORDER BY selected_at', (binding.task_id,)).fetchall()
            for grant in grants:
                if self._grant_delivery_block_reason(operation_key, binding=binding,
                        operation_digest=intent['operation_digest'], position_json=intent['position_json'],
                        request_id_json=intent['request_id_json'], source_grant_key=grant['grant_key']) is None:
                    prior = self.ledger.db.execute('SELECT source_grant_key FROM approval_grant_uses WHERE operation_key=?', (operation_key,)).fetchone()
                    if prior and prior['source_grant_key'] != grant['grant_key']:
                        return None
                    self.ledger.db.execute('INSERT OR IGNORE INTO approval_grant_uses VALUES (?,?)', (operation_key,grant['grant_key']))
                    return grant['source_operation_key']
            return None

    def claim_grant_delivery(self, operation_key, *, binding, operation_digest, position_json, request_id_json, owner_claim):
        with self._operation_gate(operation_key), self.ledger.transaction():
            if not _text(owner_claim):
                return False
            try:
                block = self._grant_delivery_block_reason(operation_key, binding=binding,
                    operation_digest=operation_digest, position_json=position_json, request_id_json=request_id_json)
            except (LedgerError, KeyError, TypeError, AttributeError):
                block = 'blocked_unverified_persistent_evidence'
            if block:
                self._blocked_delivery(operation_key, owner_claim, block)
                return False
            return self.ledger.db.execute("""UPDATE approval_deliveries SET state='attempting',owner_claim=?,
                process_key=?,request_id_json=?,attempt=?,generation=?,evidence_code='grant_delivery_claimed'
                WHERE operation_key=? AND state='not_sent' AND EXISTS
                (SELECT 1 FROM approval_grant_uses WHERE operation_key=?)""",
                (owner_claim,binding.process_key,request_id_json,binding.attempt,binding.generation,operation_key,operation_key)).rowcount == 1

    @contextmanager
    def _grant_delivery_writer_gate(self, operation_key, *, owner_claim):
        with self._operation_gate(operation_key):
            resolution = None
            with self.ledger.transaction():
                delivery = self.delivery(operation_key)
                intent = self.intent(operation_key)
                if (delivery and intent and delivery['state'] == 'attempting' and delivery['owner_claim'] == owner_claim
                        and delivery['evidence_code'] == 'grant_delivery_claimed'):
                    exact = all(delivery[k] == intent[k] for k in ('process_key','attempt','generation','request_id_json'))
                    block = self._grant_delivery_block_reason(operation_key) if exact else 'blocked_delivery_claim_identity'
                    if block:
                        self._blocked_delivery(operation_key, owner_claim, block)
                    else:
                        source = self.ledger.db.execute('SELECT g.source_operation_key FROM approval_grant_uses u JOIN approval_grants g ON g.grant_key=u.source_grant_key WHERE u.operation_key=?', (operation_key,)).fetchone()
                        resolution = ApprovalResolution(operation_key, 'granted', self._original_delivery_result(intent,'confirmed'),
                            intent['operation_digest'],intent['position_json'],intent['request_id_json'], 'task_grant',source['source_operation_key'])
                        self.ledger.db.execute("UPDATE approval_deliveries SET evidence_code='write_authorized' WHERE operation_key=?", (operation_key,))
            try:
                yield resolution
            except BaseException:
                if resolution is not None:
                    self.unknown_delivery(operation_key, owner_claim=owner_claim, evidence_code='writer_exception')
                raise

    def finish_delivery(self, operation_key: str, *, owner_claim: str) -> bool:
        with self._operation_gate(operation_key), self.ledger.transaction():
            return self.ledger.db.execute("""UPDATE approval_deliveries SET state='delivered',evidence_code='decision_response_written'
                WHERE operation_key=? AND state='attempting' AND owner_claim=?""", (operation_key, owner_claim)).rowcount == 1

    def unknown_delivery(self, operation_key: str, *, owner_claim: str, evidence_code: str) -> bool:
        if evidence_code not in {"writer_exception", "writer_interrupted", "writer_result_unverified", "stop_pending"}:
            raise LedgerError("sanitized delivery evidence required")
        with self._operation_gate(operation_key), self.ledger.transaction():
            return self.ledger.db.execute("""UPDATE approval_deliveries SET state='unknown',evidence_code=?
                WHERE operation_key=? AND state='attempting' AND owner_claim=?""", (evidence_code, operation_key, owner_claim)).rowcount == 1

    @contextmanager
    def _delivery_writer_gate(self, operation_key: str, *, owner_claim: str):
        """Host writer seam for Task6, not native protocol integration.

        Caller retains this gate through the first-byte authorization point and
        write. No I/O occurs in the Ledger transaction. Failure after eligibility
        cannot prove zero bytes and becomes unknown. An authorized write cannot
        be recalled by a later stop; stop_pending records that limit.
        """
        with self._operation_gate(operation_key):
            resolution = None
            with self.ledger.transaction():
                delivery = self.delivery(operation_key)
                if (delivery and delivery["state"] == "attempting" and delivery["owner_claim"] == owner_claim
                        and delivery["evidence_code"] == "delivery_claimed"):
                    intent = self.intent(operation_key)
                    exact_claim = intent and all(delivery[key] == intent[key] for key in
                        ("process_key", "attempt", "generation", "request_id_json"))
                    try:
                        block = self._delivery_block_reason(operation_key) if exact_claim else "blocked_delivery_claim_identity"
                    except (LedgerError, KeyError, TypeError, AttributeError):
                        block = "blocked_unverified_persistent_evidence"
                    if block:
                        self._blocked_delivery(operation_key, owner_claim, block)
                    else:
                        card = self.ledger.db.execute("SELECT state FROM approval_cards WHERE operation_key=?", (operation_key,)).fetchone()
                        resolution = ApprovalResolution(operation_key, card["state"],
                            self._original_delivery_result(intent, card["state"]),
                            intent["operation_digest"], intent["position_json"], intent["request_id_json"])
                        self.ledger.db.execute("UPDATE approval_deliveries SET evidence_code='write_authorized' WHERE operation_key=?",
                                               (operation_key,))
            try:
                yield resolution
            except BaseException:
                if resolution is not None:
                    self.unknown_delivery(operation_key, owner_claim=owner_claim, evidence_code="writer_exception")
                raise

    def recover_interrupted(self, app_id: str) -> list[dict]:
        """Observe durable delivery facts; opening a Store is never owner-death proof.

        Task7 must establish exclusive startup ownership and confirm lost owners
        before calling the private sink. Confirmed/pending cards remain intact.
        """
        if not _text(app_id) or not app_id.startswith("cli_"):
            raise LedgerError("host application required")
        with self.ledger.transaction():
            return [dict(row) for row in self.ledger.db.execute("""SELECT delivery.* FROM approval_deliveries delivery
                JOIN approval_intents intent USING(operation_key) WHERE intent.app_id=?
                AND delivery.state IN ('attempting','unknown')""", (app_id,)).fetchall()]

    def _recover_interrupted_deliveries(self, app_id: str, *, lost_owner_claims: set[str]) -> list[dict]:
        """Exclusive host startup sink; caller proves each listed original owner lost.

        Neither timeouts nor a new handler provide that evidence. Preserve exact
        private request/process identity and never make unknown retryable.
        """
        if (not _text(app_id) or not app_id.startswith("cli_") or type(lost_owner_claims) is not set
                or any(not _text(owner) for owner in lost_owner_claims)):
            raise LedgerError("explicit confirmed lost delivery owners required")
        # Read identity first; each mutation then follows task gate -> Ledger.
        rows = self.recover_interrupted(app_id)
        recovered = []
        for row in rows:
            if row["state"] == "attempting" and row["owner_claim"] in lost_owner_claims:
                with self._operation_gate(row["operation_key"]), self.ledger.transaction():
                    changed = self.ledger.db.execute("""UPDATE approval_deliveries SET state='unknown',evidence_code='confirmed_lost_delivery_owner'
                        WHERE operation_key=? AND state='attempting' AND owner_claim=?""", (row["operation_key"], row["owner_claim"])).rowcount
                    if changed:
                        recovered.append(self.delivery(row["operation_key"]))
        return recovered
