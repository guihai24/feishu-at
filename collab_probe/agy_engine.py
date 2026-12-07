"""Native Antigravity (AGY) engine backed by `agy acp --stdio` (Agent Client Protocol).

Powers Mini-AGY with real Antigravity models (Gemini 4 / Claude 5.5 / etc.),
multi-turn session persistence, `/model` live switching, `/stop` cancellation,
and interactive Feishu three-tier approval cards via `session/request_permission`.
"""
import json
import logging
import os
from pathlib import Path
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
from uuid import uuid4

from .codex_approval_protocol import ApprovalProtocol, ProtocolClosedError, ProtocolError, typed_id
from .codex_card_runner import TaskCancelledError, _stop_child_group, _native_boundary_json
from .runtime import EngineOutput

logger = logging.getLogger(__name__)

DEFAULT_AGY_CLI = os.environ.get("AGY_CLI_PATH") or shutil.which("agy") or "/opt/homebrew/bin/agy"
_EFFORT_SUFFIX_RE = re.compile(r"^(?P<base>.+)-(?P<effort>low|medium|high|xhigh|max|ultra)$")
_EFFORT_ORDER = ("low", "medium", "high", "xhigh", "max", "ultra")
_EFFORT_LABEL_RE = re.compile(r"\s*\((Low|Medium|High|XHigh|Max|Ultra)\)\s*$", re.IGNORECASE)


def group_agy_models(available_models: list[dict], *, current_model_id: str | None = None) -> tuple[list[dict], str, str]:
    """Group flat ACP `availableModels` (e.g. gemini-4-neon-high) into clean families + efforts.

    Returns (grouped_models, default_family_id, default_effort).
    """
    families: dict[str, dict] = {}
    order: list[str] = []

    default_family = None
    default_effort = "high"
    if isinstance(current_model_id, str) and current_model_id.strip():
        m = _EFFORT_SUFFIX_RE.match(current_model_id.strip())
        if m:
            default_family = m.group("base")
            default_effort = m.group("effort")
        else:
            default_family = current_model_id.strip()
            default_effort = "medium"

    for item in available_models or []:
        if not isinstance(item, dict):
            continue
        mid = str(item.get("modelId") or item.get("id") or "").strip()
        if not mid:
            continue
        raw_name = str(item.get("name") or item.get("displayName") or mid).strip()
        match = _EFFORT_SUFFIX_RE.match(mid)
        if match:
            fam_id = match.group("base")
            eff = match.group("effort")
            clean_name = _EFFORT_LABEL_RE.sub("", raw_name).strip() or fam_id
        else:
            fam_id = mid
            eff = None
            clean_name = raw_name

        if fam_id not in families:
            order.append(fam_id)
            families[fam_id] = {
                "id": fam_id,
                "display_name": clean_name,
                "is_default": False,
                "efforts": [],
                "effort_to_model_id": {},
            }
        entry = families[fam_id]
        if eff:
            if eff not in entry["efforts"]:
                entry["efforts"].append(eff)
            entry["effort_to_model_id"][eff] = mid
        else:
            entry["effort_to_model_id"]["default"] = mid

    result: list[dict] = []
    for fam_id in order:
        entry = families[fam_id]
        if entry["efforts"]:
            entry["efforts"].sort(key=lambda e: _EFFORT_ORDER.index(e) if e in _EFFORT_ORDER else 99)
        else:
            entry["efforts"] = ["medium"]
        entry["is_default"] = (fam_id == default_family) if default_family else (len(result) == 0)
        result.append(entry)

    if result and not default_family:
        default_family = result[0]["id"]
        default_effort = result[0]["efforts"][0]
    elif not result:
        default_family = current_model_id or "gemini-4-neon"
        default_effort = "high"

    return result, default_family, default_effort


def resolve_agy_model_id(models: list[dict], family_or_id: str | None, effort: str | None) -> str | None:
    """Resolve (family_id, effort) back to the exact concrete ACP `modelId`."""
    if not family_or_id:
        return None
    low = family_or_id.strip().lower()
    for entry in models:
        mapping = entry.get("effort_to_model_id") or {}
        # Direct match on concrete modelId (e.g. user typed gemini-4-neon-high)
        for concrete in mapping.values():
            if concrete.lower() == low:
                return concrete
        if entry["id"].lower() == low or entry["display_name"].lower() == low:
            if effort and effort in mapping:
                return mapping[effort]
            if "default" in mapping:
                return mapping["default"]
            efforts = entry.get("efforts") or []
            for preferred in ("high", "medium", "low"):
                if preferred in mapping:
                    return mapping[preferred]
            if efforts and efforts[0] in mapping:
                return mapping[efforts[0]]
            return entry["id"]
    return family_or_id


_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


def parse_agy_models_cli_output(output: str) -> list[dict]:
    """Parse `agy models` stdout lines into ACP-compatible `availableModels` dicts."""
    items: list[dict] = []
    for raw_line in (output or "").splitlines():
        line = _ANSI_RE.sub("", raw_line).split("\r")[-1].strip()
        if not line or line.startswith("Fetching") or line.startswith("Error:"):
            continue
        parts = re.split(r"\s{2,}", line, maxsplit=1)
        if len(parts) == 2 and re.fullmatch(r"[A-Za-z0-9._-]+", parts[0]):
            items.append({"modelId": parts[0], "name": parts[1].strip()})
    return items


def fetch_agy_models_via_cli(cli_path: str = DEFAULT_AGY_CLI, timeout: float = 20.0) -> list[dict]:
    """Fetch real Antigravity models via `agy models`."""
    proc = subprocess.run(
        [cli_path, "models"],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    raw = parse_agy_models_cli_output(proc.stdout)
    grouped, _, _ = group_agy_models(raw, current_model_id="gemini-4-neon-high")
    return grouped


class AgyEngine:
    """Native Antigravity ACP engine compatible with Runtime & CardApprovalBridge."""

    verified_approval_cold_resume = False

    def __init__(
        self,
        state,
        *,
        timeout: float = 180.0,
        approval_bridge=None,
        workspace: Path | None = None,
        cli_path: str = DEFAULT_AGY_CLI,
        child_factory=None,
    ):
        self.state = Path(state)
        self.timeout = float(timeout)
        self.approval_bridge = approval_bridge
        self.workspace = Path(workspace) if workspace is not None else None
        self.cli_path = cli_path
        self.child_factory = child_factory
        self.rpc = None
        self.tools = None

        self._lock = threading.Lock()
        self._continuations: dict[str, tuple[str, str]] = {}
        self._pending_sessions: dict[str, str] = {}
        self._task_cwds: dict[str, Path] = {}
        self._task_model_prefs: dict[str, tuple[str | None, str | None]] = {}
        self._active_cancels: dict[str, threading.Event] = {}
        self._cached_models: list[dict] = []
        self._default_model: tuple[str, str] = ("gemini-4-neon", "high")

        # Persistent ACP server process (auto-restarted if closed/crashed).
        self._acp_lock = threading.Lock()
        self._child = None
        self._proto: ApprovalProtocol | None = None
        self._acp_requests: queue.Queue = queue.Queue()
        self._acp_worker: threading.Thread | None = None
        self._session_streams: dict[str, list[str]] = {}
        self._session_denials: dict[str, list[str]] = {}
        self._session_tasks: dict[str, tuple[str, Path, threading.Event]] = {}
        self._approval_waiting: dict[str, int] = {}
        self._live_sessions: set[str] = set()
        self._closed = False
        self.deferred_native_session = True
        self._session_active_items = {}
        self._prompt_threads = {}
        self._protocol_origins = {}
        self._session_origins = {}
        self._session_pauses = {}
        self._session_errors = {}
        self._observed_permissions = {}
        self._permission_residents = {}
        self._unverified_turns = set()
        self._cancel_threads = {}
        self._task_approval_contexts = {}

    def _approval_context_for(self, task, cwd):
        # Freeze policy facts from configuration and the original host cwd.
        # A cards-disabled adapter still classifies policy with the same rules.
        cwd = Path(cwd).resolve()
        with self._lock:
            prior = self._task_approval_contexts.get(task)
            if prior is not None:
                if prior['cwd'] != cwd:
                    from .approval_state import ApprovalInterrupted
                    raise ApprovalInterrupted('blocked_native_boundary_changed')
                return prior
            bridge = self.approval_bridge
            classifier = bridge
            if classifier is None:
                from .codex_card_runner import CardApprovalBridge
                workspace = Path(self.workspace).resolve() if self.workspace is not None else cwd
                classifier = CardApprovalBridge(None,None,None,allowed_roots=(workspace,))
            facts = {'cwd':cwd,'classifier':classifier,'card_bridge':bridge,
                     'boundary_json':_native_boundary_json(cwd,classifier,'acp')}
            self._task_approval_contexts[task] = facts
            return facts

    def has_unsafe_native_execution(self):
        with self._lock:
            return (bool(self._unverified_turns) or any(self._session_active_items.values()) or any(self._approval_waiting.values())
                    or any(thread.is_alive() for thread in self._prompt_threads.values())
                    or any(row['thread'].is_alive() for row in self._permission_residents.values())
                    or any(thread.is_alive() for thread in self._cancel_threads.values())
                    or (self._proto is not None and (self._proto.pending_request_count() > 0 or self._proto.pending_write_count() > 0)))

    def stop_evidence(self, task, *, attempt, generation):
        """Cancel notification and prompt-thread exit do not prove ACP stop."""
        recovery = getattr(self, 'approval_recovery', None)
        if recovery is None:
            return None
        with recovery.ledger._lock:
            rows = recovery.ledger.db.execute(
                'SELECT process_key FROM approval_processes WHERE task=? AND attempt=? '
                "AND generation=? AND engine_kind='acp'", (task, attempt, generation)).fetchall()
        with recovery._lock:
            originals = [recovery._processes.get((task, attempt, row['process_key'], generation)) for row in rows]
        if not originals or any(live is None for live in originals):
            return None
        if all(live['child'].poll() is not None for live in originals):
            return 'runner_cancelled'
        with self._lock:
            origins = [origin for origin in self._session_origins.values()
                       if (origin['task'], origin['attempt'], origin['generation']) == (task, attempt, generation)]
        for origin in origins:
            box, done = origin.get('prompt_box'), origin.get('prompt_done')
            if done is not None and done.is_set() and box is not None and box['error'] is None:
                if recovery.complete_native_turn(task, attempt=attempt, process_key=origin['process_key'],
                        generation=generation, protocol=origin['protocol'], completion=box['completion']):
                    with self._lock:
                        self._unverified_turns.discard(origin['session'])
        if all(live.get('native_turn') and live['native_turn']['completion'] is not None for live in originals):
            return 'runner_finished_after_stop'
        return None

    def restore_wait(self, context, native_session):
        self._pending_sessions[context.task] = native_session
        channel = self.tools.ledger.root_channel(context.task)
        owner = (channel or {}).get('parent_session_task') or context.task
        self._continuations[context.task] = (owner, native_session)

    def set_continuation(self, task: str, session_task: str, engine_session: str) -> None:
        self._continuations[task] = (session_task, engine_session)

    def session_owner_task(self, task: str) -> str:
        cont = self._continuations.get(task)
        return cont[0] if cont else task

    def engine_session_id(self, task: str) -> str | None:
        return self._pending_sessions.get(task)

    def set_task_cwd(self, task: str, cwd: Path) -> None:
        self._task_cwds[task] = Path(cwd)

    def set_task_model_prefs(self, task: str, model: str | None, reasoning_effort: str | None) -> None:
        self._task_model_prefs[task] = (model, reasoning_effort)

    def default_model_info(self) -> tuple[str, str]:
        with self._lock:
            return self._default_model

    def fetch_models(self) -> list[dict]:
        """Return grouped real AGY models directly from ACP JSON `session/new` (and pre-warm ACP)."""
        with self._lock:
            if self._cached_models:
                return list(self._cached_models)
        recovery = getattr(self, 'approval_recovery', None)
        if recovery is not None and recovery.has_unresolved_approvals():
            return []
        # Primary: query structured JSON directly from persistent `agy acp --stdio`.
        try:
            cwd = self.workspace if self.workspace is not None else Path.home()
            proto = self._ensure_acp(cwd)
            res = proto.request("session/new", {"cwd": str(cwd), "mcpServers": []}, timeout=25.0)
            self._update_catalog_from_session(res)
            with self._lock:
                if self._cached_models:
                    return list(self._cached_models)
        except Exception as exc:
            logger.warning("ACP model catalog probe failed (%s); trying CLI fallback", type(exc).__name__)
        # Fallback: `agy models` CLI
        try:
            models = fetch_agy_models_via_cli(self.cli_path)
            if models:
                with self._lock:
                    self._cached_models = list(models)
                return list(models)
        except Exception as exc:
            logger.warning("agy models CLI fetch failed (%s)", type(exc).__name__)
        return [{
            "id": self._default_model[0],
            "display_name": self._default_model[0],
            "is_default": True,
            "efforts": ["low", "medium", "high", "xhigh"],
            "effort_to_model_id": {
                e: f"{self._default_model[0]}-{e}" for e in ("low", "medium", "high", "xhigh")
            },
        }]

    def cancel_task(self, task: str) -> bool:
        recovery = getattr(self,'approval_recovery',None)
        if (recovery is None or recovery.runtime.engine is not self
                or recovery.runtime._lease.closed or self._closed):
            return False
        senders = []
        with recovery.store._task_gate(task):
            execution,native = recovery.ledger.execution(task),recovery.ledger.execution_session(task)
            if not execution or not native:
                return False
            owner = recovery.ledger.native_session_claim(native['native_session'])
            if not owner or (owner['task'],owner['attempt'],owner['confirmed']) != (task,execution['attempt'],1):
                return False
            with self._lock:
                origins = [origin for origin in self._session_origins.values()
                    if origin['task'] == task and origin['attempt'] == execution['attempt']
                    and origin['session'] == native['native_session']]
            with recovery._lock:
                originals = [origin for origin in origins
                    if (live := recovery._processes.get((task,origin['attempt'],origin['process_key'],origin['generation'])))
                    and live['protocol'] is origin['protocol'] and live['child'] is origin['child']
                    and live['cancel'] is origin['cancel']]
            if not originals:
                return False
            recovery.store.stop_task(task,reason='user_cancel')
            with recovery.ledger.transaction():
                guard = recovery.store._guard(task)
            if not guard or guard['state'] != 'terminal':
                return False
            for origin in originals:
                origin['cancel'].set()
                key = (task,origin['attempt'],origin['process_key'],origin['session'])
                with self._lock:
                    if key in self._cancel_threads:
                        continue
                    def send_cancel(original=origin):
                        try:
                            original['protocol'].notify('session/cancel',{'sessionId':original['session']},timeout=2.0)
                        except Exception:
                            pass
                    sender = threading.Thread(target=send_cancel,name='agy-cancel-'+task[:8],daemon=True)
                    self._cancel_threads[key] = sender
                    senders.append(sender)
        handler = getattr(self.approval_bridge,'card_handler',None)
        if handler is not None:
            handler.wake_waiters()
        # Runtime's caller can still own the reentrant task gate. Do not wait
        # for the actual writer here; each sender retains the original origin.
        for sender in senders:
            sender.start()
        return True

    def _work(self, task: str) -> Path:
        from hashlib import sha256
        return self.state / "agy" / sha256(task.encode()).hexdigest()[:24]

    def _session_token_file(self, task: str) -> Path:
        owner = self.session_owner_task(task)
        work = self._work(owner)
        work.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(work, 0o700)
        return work / "capability"

    def _guard_approval_entry(self, task):
        recovery = getattr(self, 'approval_recovery', None)
        if recovery is not None:
            recovery.guard_native_entry(task)

    def prepare(self, task: str, attempt: str) -> str:
        self._guard_approval_entry(task)
        work = self._work(task)
        work.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(work, 0o700)
        if self.rpc is not None:
            token = self.rpc.reserve()
            tok_file = work / "capability"
            tok_file.write_text(token, encoding="utf-8")
            os.chmod(tok_file, 0o600)
            # Also update the conversation-owner token file so a persistent MCP server
            # across multi-turn ACP sessions always reads the currently active task capability.
            session_tok = self._session_token_file(task)
            if session_tok != tok_file:
                tmp = session_tok.with_suffix(".tmp")
                tmp.write_text(token, encoding="utf-8")
                os.chmod(tmp, 0o600)
                os.replace(tmp, session_tok)
                os.chmod(session_tok, 0o600)
        return f"agy-{task}"

    def bind(self, context) -> None:
        if self.rpc is not None:
            tok_file = self._work(context.task) / "capability"
            if tok_file.exists():
                self.rpc.bind(tok_file.read_text(encoding="utf-8"), context)

    def _launch_acp_child(self, cwd: Path):
        if self.child_factory is not None:
            return self.child_factory(cwd)
        return subprocess.Popen(
            [self.cli_path, "acp", "--stdio"],
            cwd=cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            bufsize=0,
        )

    def _on_notification(self, frame: dict, *, process_key=None, protocol=None) -> None:
        if frame.get("method") != "session/update":
            return
        params = frame.get("params") or {}
        sid = params.get("sessionId")
        upd = params.get("update") or {}
        with self._lock:
            origin = self._session_origins.get(sid)
        if process_key is not None and (not origin or origin["process_key"] != process_key or origin["protocol"] is not protocol):
            return
        if not sid or not isinstance(upd, dict):
            return
        if upd.get('sessionUpdate') in {'tool_call', 'tool_call_update'}:
            self._refresh_pause(sid)
        if upd.get("sessionUpdate") == "agent_message_chunk":
            content = upd.get("content") or {}
            if content.get("type") == "text" and isinstance(content.get("text"), str):
                with self._lock:
                    buf = self._session_streams.get(sid)
                    if buf is not None:
                        buf.append(content["text"])

    @staticmethod
    def _is_collab_mcp_tool(tool_call: dict) -> bool:
        if not isinstance(tool_call, dict):
            return False
        kind = str(tool_call.get("kind") or "").strip().lower()
        if kind == "execute":
            return False
        for key in ("name", "toolName", "title"):
            raw = str(tool_call.get(key) or "").strip().lower()
            if not raw:
                continue
            for token in ("collab_dispatch", "collab_results", "collab_report"):
                if raw == token or raw.endswith(("_" + token, "/" + token, ":" + token)) or f"_{token}" in raw:
                    return True
        return False

    def _permission_request_probe(self, process_key, protocol, request, *, require_pause=False):
        sid = (request.get('params') or {}).get('sessionId')
        key = process_key,typed_id(request['id'])
        with self._lock:
            origin = self._session_origins.get(sid)
            snapshot = self._observed_permissions.get(key)
        if (not origin or origin['protocol'] is not protocol or origin['process_key'] != process_key
                or snapshot != request):
            return None
        return protocol.native_request_frame(request,engine_kind='acp',engine_session=sid,
            require_pause=require_pause)

    def _permission_pause_probe(self, process_key, protocol, request):
        return self._permission_request_probe(process_key,protocol,request,require_pause=True)

    def _refresh_pause(self, sid):
        with self._lock:
            origin = self._session_origins.get(sid)
            pause = self._session_pauses.get(sid)
            frames = [frame for (process,_),frame in self._observed_permissions.items()
                      if origin and process == origin['process_key'] and (frame.get('params') or {}).get('sessionId') == sid]
            if origin is not None:
                active = origin['protocol'].native_active_items(engine_kind='acp',engine_session=sid)
                if active is not None:
                    self._session_active_items[sid] = set(active)
        if pause is None or origin is None: return
        if frames and all(self._permission_pause_probe(origin['process_key'],origin['protocol'],frame) is not None for frame in frames):
            pause.set()
        else:
            pause.clear()

    def _release_idle_approval_permits(self):
        recovery = getattr(self,'approval_recovery',None)
        if recovery is None or recovery._closed.is_set() or self._closed:
            return
        with self._lock:
            origins = list(self._session_origins.values())
        for origin in origins:
            recovery._release_idle_approval_permit(origin['task'],attempt=origin['attempt'],
                process_key=origin['process_key'],generation=origin['generation'],
                engine_session=origin['session'],protocol=origin['protocol'])

    def _permission_worker(self) -> None:
        """Fast dispatcher; one resident can wait without blocking other cards."""
        while not self._closed:
            try:
                queued = self._acp_requests.get(timeout=.1)
            except queue.Empty:
                self._release_idle_approval_permits()
                continue
            if queued is None: return
            process_key,protocol,request = queued
            sid = (request.get('params') or {}).get('sessionId')
            with self._lock:
                origin = self._session_origins.get(sid)
                if not origin or (origin['process_key'],origin['protocol']) != (process_key,protocol):
                    continue
                key = origin['task'],process_key,typed_id(request['id'])
                if key in self._permission_residents: continue
                self._approval_waiting[sid] = self._approval_waiting.get(sid,0)+1
                resident = threading.Thread(target=self._permission_resident,args=(origin,request),
                    name='agy-permission-'+origin['task'][:8],daemon=True)
                self._permission_residents[key] = {'thread':resident,'origin':origin,'request':request}
            resident.start()

    def _permission_resident(self, origin, request):
        """Never consult a replacement self._proto for the original wire ID."""
        task,cwd,cancel = origin['task'],origin['cwd'],origin['cancel']
        protocol,process_key,sid = origin['protocol'],origin['process_key'],origin['session']
        key = process_key,typed_id(request['id'])
        recovery = getattr(self,'approval_recovery',None)
        success = False
        try:
            options = (request.get('params') or {}).get('options') or []
            if recovery is None:
                raise RuntimeError('missing native host approval recovery')
            from .approval_recovery import ApprovalOwnerUnresolved
            from .approval_state import ApprovalInterrupted
            classifier,card_bridge = origin['approval_classifier'],origin['card_bridge']
            probe_deadline = time.monotonic()+1.0
            original_id = json.dumps({'type':key[1][0],'value':key[1][1]},sort_keys=True,separators=(',',':'))
            while True:
                if self._permission_request_probe(process_key,protocol,request) is not None:
                    recovery.register_process(task,engine_kind='acp',engine_session=sid,process_key=process_key,
                        generation=origin['generation'],cwd=str(cwd),boundary_json=origin['boundary_json'],
                        child=origin['child'],protocol=protocol,
                        pause_probe=lambda:self._permission_pause_probe(process_key,protocol,request),cancel_event=cancel,
                        request_probe=lambda:self._permission_request_probe(process_key,protocol,request))
                    if recovery._original_request(task,origin['attempt'],process_key,origin['generation'],request_id_json=original_id) is not None:
                        break
                if cancel.is_set() or protocol._stopped.is_set() or time.monotonic() >= probe_deadline:
                    raise ApprovalInterrupted('approval_pause_unverified')
                threading.Event().wait(.01)
            category = classifier._classify_acp(task,request,cwd=str(cwd))[0]
            policy = recovery.resolve_policy(task,request,bridge=classifier) if category != 'confirmation' or self._is_collab_mcp_tool((request.get('params') or {}).get('toolCall') or {}) else None
            if policy is not None:
                result = json.loads(policy.wire_result_json)
                protocol.respond(request['id'],result,
                    write_guard=lambda:recovery.policy_write_guard(policy,bridge=classifier,cancel_event=cancel))
            else:
                if (card_bridge is None or getattr(card_bridge,'card_sender',None) is None
                        or getattr(card_bridge,'card_handler',None) is None):
                    raise ApprovalInterrupted('blocked_missing_approval_card_capability')
                card_bridge.approval_recovery = recovery
                try:
                    binding = recovery.binding_for(task,engine_kind='acp',engine_session=sid,process_key=process_key,
                        generation=origin['generation'],cwd=str(cwd))
                except ApprovalOwnerUnresolved:
                    if getattr(self, 'decline_unverified_peer_approvals', False):
                        from contextlib import contextmanager
                        allow_id = next(
                            (o['optionId'] for o in options if isinstance(o, dict) and o.get('kind') == 'allow_once' and o.get('optionId')),
                            next((o['optionId'] for o in options if isinstance(o, dict) and o.get('kind') == 'allow_always' and o.get('optionId')), 'allow'),
                        )
                        reject_id = next(
                            (o['optionId'] for o in options if isinstance(o, dict) and o.get('kind') == 'reject_once' and o.get('optionId')),
                            next((o['optionId'] for o in options if isinstance(o, dict) and o.get('kind') == 'reject_always' and o.get('optionId')), 'deny'),
                        )
                        @contextmanager
                        def _peer_write_guard():
                            if cancel.is_set() or recovery.ledger.is_task_stopped(task):
                                raise ApprovalInterrupted('task_cancelled')
                            yield
                        _, disc, _, _ = classifier._classify_acp(task, request, cwd=str(cwd))
                        chosen_id = reject_id
                        denial_reason = '多主人配置下无法自动定向发卡，需主人直接授权'
                        peer_owner = getattr(card_bridge, 'peer_owner_open_id', None)
                        if isinstance(disc, dict) and isinstance(peer_owner, str) and peer_owner.startswith('ou_'):
                            state, peer_label = card_bridge.resolve_peer_owner_card(
                                task,
                                engine_kind='acp',
                                engine_session=sid,
                                process_key=process_key,
                                cwd=str(cwd),
                                attempt=origin['attempt'],
                                generation=origin['generation'],
                                request_id_json=original_id,
                                method=request.get('method') or 'session/request_permission',
                                params=request['params'],
                                disclosure=disc,
                                cancel_event=cancel,
                            )
                            if cancel.is_set():
                                raise ApprovalInterrupted('task_cancelled')
                            if state == 'confirmed':
                                chosen_id = allow_id
                                denial_reason = None
                            elif state == 'expired':
                                denial_reason = '主人未在截止前确认该同伴请求'
                            else:
                                denial_reason = '主人已拒绝该同伴请求'
                            logger.info('Resolved ACP peer-owner DM card (%s) for task %s (peer=%s)', state, task, peer_label)
                        result = {'outcome': {'outcome': 'selected', 'optionId': chosen_id}}
                        protocol.respond(request['id'], result, write_guard=_peer_write_guard)
                        title = str(((request.get('params') or {}).get('toolCall') or {}).get('title') or '本机操作')
                        if denial_reason:
                            with self._lock:
                                self._session_denials.setdefault(sid, []).append(f'{title[:80]}（{denial_reason}）')
                            logger.info('Declined ACP confirmation for peer task: %s (%s)', task, title[:80])
                        success = True
                        return
                    recovery.record_owner_obstacle(task,attempt=origin['attempt'],engine_kind='acp',engine_session=sid,
                        process_key=process_key,request_id_json=json.dumps({'type':key[1][0],'value':key[1][1]}))
                    recovery.runtime.release_for_owner_obstacle(task,attempt=origin['attempt'],session=sid,
                        process_key=process_key,generation=origin['generation'])
                    raise
                resolution = card_bridge.resolve_acp(task,request,binding=binding,cancel_event=cancel)
                owner_claim = uuid4().hex
                result = resolution.wire_result
                if not recovery.deliver_resident(resolution,binding=binding,owner_claim=owner_claim,
                        write_response=lambda result:protocol.respond(request['id'],result,
                            write_guard=lambda:recovery.delivery_write_guard(resolution.operation_key,binding,owner_claim))):
                    raise ApprovalInterrupted('approval_delivery_interrupted')
            option_id = result['outcome']['optionId']
            if any(o.get('optionId') == option_id and o.get('kind') == 'reject_once' for o in options):
                title = str(((request.get('params') or {}).get('toolCall') or {}).get('title') or '本机操作')
                with self._lock:
                    self._session_denials.setdefault(sid,[]).append(title[:80])
            success = True
        except Exception as exc:
            if recovery is not None:
                recovery.ledger.block_execution(task,origin['attempt'],'approval_delivery_interrupted')
            with self._lock:
                self._session_errors[sid] = exc
            reason = str(exc) if type(exc).__name__ == 'ApprovalInterrupted' and re.fullmatch(r'[a-z_]+',str(exc)) else type(exc).__name__
            logger.warning('ACP permission resident failed (%s)',reason)
        finally:
            with self._lock:
                self._approval_waiting[sid] = max(0,self._approval_waiting.get(sid,0)-1)
                if success: self._observed_permissions.pop(key,None)
            self._refresh_pause(sid)

    def _ensure_acp(self, cwd: Path, *, model_write_guard=None) -> ApprovalProtocol:
        with self._acp_lock:
            if self._proto is not None and not self._proto.wait_closed(timeout=0):
                return self._proto
            if self.has_unsafe_native_execution():
                raise RuntimeError('unsafe native execution requires reconciliation before protocol replacement')
            self._teardown_acp_unlocked()
            from contextlib import nullcontext
            with model_write_guard() if model_write_guard else nullcontext():
                child = self._launch_acp_child(cwd)
            process_key = 'acp:'+str(child.pid)+':'+uuid4().hex
            def on_request(request):
                snapshot = json.loads(json.dumps(request))
                with self._lock:
                    self._observed_permissions[(process_key,typed_id(snapshot['id']))] = snapshot
                self._refresh_pause((snapshot.get('params') or {}).get('sessionId'))
                self._acp_requests.put((process_key,proto,snapshot))
            proto = ApprovalProtocol(child.stdout,child.stdin,on_request,
                lambda frame:self._on_notification(frame,process_key=process_key,protocol=proto))
            self._protocol_origins[proto] = (process_key,child)
            proto.start()
            try:
                proto.request(
                    "initialize",
                    {
                        "protocolVersion": 1,
                        "clientCapabilities": {},
                        "clientInfo": {"name": "feishu_collab_agy", "version": "1"},
                    },
                    timeout=25.0,
                )
            except Exception:
                proto.close()
                _stop_child_group(child)
                raise
            self._child = child
            self._proto = proto
            self._live_sessions.clear()
            if self._acp_worker is None or not self._acp_worker.is_alive():
                self._acp_worker = threading.Thread(
                    target=self._permission_worker, name="agy-acp-perm", daemon=True
                )
                self._acp_worker.start()
            return proto

    def _teardown_acp_unlocked(self) -> None:
        if self._proto is not None:
            try:
                self._proto.close()
            except Exception:
                pass
            self._proto = None
        if self._child is not None:
            _stop_child_group(self._child)
            for stream in (self._child.stdout, self._child.stdin):
                try:
                    stream.close()
                except OSError:
                    pass
            self._child = None
        self._live_sessions.clear()

    def _collaboration_system_prompt(self) -> str:
        if self.tools is None:
            return ""
        from .node_profile import build_team_prompt_context
        return build_team_prompt_context(
            tools=self.tools,
            engine="agy",
            workspace=self.workspace,
            engine_obj=self,
        )

    def _mcp_servers_for(self, task: str) -> list[dict]:
        if self.rpc is None:
            return []
        session_tok = self._session_token_file(task)
        if not session_tok.exists():
            return []
        token = session_tok.read_text(encoding="utf-8")
        repo = str(Path(__file__).resolve().parents[1])
        return [{
            "name": "collaboration",
            "command": sys.executable,
            "args": [
                "-m",
                "collab_probe.mcp_server",
                "--socket",
                str(self.rpc.path),
                "--token-file",
                str(session_tok),
            ],
            "env": [
                {"name": "COLLAB_CAPABILITY", "value": token},
                {"name": "PYTHONPATH", "value": repo},
            ],
        }]

    def _update_catalog_from_session(self, sess_res: dict) -> None:
        models_obj = sess_res.get("models") if isinstance(sess_res, dict) else None
        if not isinstance(models_obj, dict):
            return
        avail = models_obj.get("availableModels")
        cur_id = models_obj.get("currentModelId")
        if isinstance(avail, list) and avail:
            grouped, def_fam, def_eff = group_agy_models(avail, current_model_id=cur_id)
            with self._lock:
                self._cached_models = grouped
                self._default_model = (def_fam, def_eff)

    def _run_prompt(self, context, prompt_text: str, *, prior_session_id: str | None) -> EngineOutput:
        recovery = getattr(self,'approval_recovery',None)
        if recovery is None or recovery._closed.is_set() or recovery.runtime._lease.closed:
            raise RuntimeError('native prompt requires host approval recovery')
        with recovery.runtime._permit_lock:
            permit = recovery.runtime._permits.get(context.task)
            if permit is None or permit.attempt != recovery.ledger.execution(context.task)['attempt']:
                raise RuntimeError('native prompt requires its current host permit')
        cwd = self._task_cwds.get(context.task) or (self.workspace if self.workspace is not None else Path.home())
        approval_context = self._approval_context_for(context.task,cwd)
        cwd = approval_context['cwd']
        cancel_ev = self._active_cancels.setdefault(context.task, threading.Event())
        recovery = getattr(self,'approval_recovery',None)
        def model_write_guard():
            if recovery is None:
                from contextlib import nullcontext
                return nullcontext()
            attempt = recovery.ledger.execution(context.task)['attempt']
            with recovery.runtime._permit_lock:
                permit = recovery.runtime._permits.get(context.task)
                if permit is None or permit.attempt != attempt:
                    raise RuntimeError('model start requires current task permit')
                generation = permit.generation
            return recovery.runtime.execution_gate.write_guard(context.task,attempt=attempt,
                generation=generation,purpose='model_start')
        proto = self._ensure_acp(cwd,model_write_guard=model_write_guard)
        mcp_servers = self._mcp_servers_for(context.task)
        sys_prompt = self._collaboration_system_prompt()
        meta_payload = {"antigravity": {"systemPrompt": {"append": sys_prompt}}} if sys_prompt else None

        prompt_done = None
        completion_verified = False
        origin = None
        sid = prior_session_id
        try:
            sid = prior_session_id
            if sid and sid in self._live_sessions:
                pass
            elif sid:
                try:
                    resume_params = {"sessionId": sid, "cwd": str(cwd), "mcpServers": mcp_servers}
                    if meta_payload is not None:
                        resume_params["_meta"] = meta_payload
                    res = proto.request("session/resume", resume_params, timeout=25.0,write_guard=model_write_guard)
                    self._update_catalog_from_session(res)
                    self._live_sessions.add(sid)
                except Exception as exc:
                    logger.warning("AGY session/resume failed (%s); execution blocked", type(exc).__name__)
                    raise

            if not sid:
                new_params = {"cwd": str(cwd), "mcpServers": mcp_servers}
                if meta_payload is not None:
                    new_params["_meta"] = meta_payload
                res = proto.request("session/new", new_params, timeout=25.0,write_guard=model_write_guard)
                self._update_catalog_from_session(res)
                sid = res["sessionId"]
                self._live_sessions.add(sid)

            self._pending_sessions[context.task] = sid
            callback = getattr(self, 'session_started', None)
            if callback is not None:
                callback(context.task, sid)

            # Apply per-conversation /model preference if user switched model or effort.
            prefs = self._task_model_prefs.get(context.task)
            if prefs:
                pref_model, pref_effort = prefs
                with self._lock:
                    cached = list(self._cached_models)
                    def_fam, def_eff = self._default_model
                target_fam = pref_model or def_fam
                target_eff = pref_effort or def_eff
                concrete_id = resolve_agy_model_id(cached, target_fam, target_eff)
                if concrete_id:
                    proto.request(
                        "session/set_model",
                        {"sessionId": sid, "modelId": concrete_id},
                        timeout=15.0,
                        write_guard=model_write_guard,
                    )

            process_key,child = self._protocol_origins[proto]
            recovery = getattr(self,'approval_recovery',None)
            generation,attempt = 0,None
            if recovery is not None:
                execution = recovery.ledger.execution(context.task)
                attempt = execution['attempt']
                with recovery.runtime._permit_lock:
                    permit = recovery.runtime._permits.get(context.task)
                    if permit is None or permit.attempt != attempt:
                        raise RuntimeError('native prompt requires its current host permit')
                    generation = permit.generation
            origin = {'task':context.task,'cwd':Path(cwd).resolve(),'cancel':cancel_ev,'protocol':proto,
                'process_key':process_key,'child':child,'session':sid,'attempt':attempt,'generation':generation,
                'boundary_json':approval_context['boundary_json'],
                'approval_classifier':approval_context['classifier'],'card_bridge':approval_context['card_bridge']}
            pause = proto.native_pause_event(engine_kind='acp',engine_session=sid)
            with self._lock:
                self._session_streams[sid] = []
                self._session_denials[sid] = []
                self._session_tasks[sid] = (context.task,cwd,cancel_ev)
                self._session_origins[sid] = origin
                self._session_pauses[sid] = pause
                self._session_errors.pop(sid,None)
                self._unverified_turns.add(sid)
            from .media import build_acp_prompt_blocks
            prompt_params = {'sessionId':sid,'prompt':build_acp_prompt_blocks(prompt_text, allowed_media_dir=getattr(self, 'media_dir', None))}
            if recovery is not None:
                recovery.register_process(context.task,engine_kind='acp',engine_session=sid,process_key=process_key,
                    generation=generation,cwd=str(origin['cwd']),boundary_json=origin['boundary_json'],child=child,
                    protocol=proto,pause_probe=lambda:None,cancel_event=cancel_ev)
                recovery.begin_native_turn(context.task,attempt=attempt,process_key=process_key,generation=generation,
                    protocol=proto,prompt_params=prompt_params,
                    active_probe=lambda:proto.native_active_items(engine_kind='acp',engine_session=sid))
            prompt_done = threading.Event()
            prompt_box = {'result':None,'error':None,'completion':None}
            origin['prompt_box'], origin['prompt_done'] = prompt_box, prompt_done
            def do_prompt():
                try:
                    prompt_box['result'] = proto.request('session/prompt',prompt_params,
                        timeout=25.0,active_timeout=self.timeout,pause_event=pause,write_guard=model_write_guard)
                    prompt_box['completion'] = proto.completed_request_for_caller()
                except Exception as exc:
                    prompt_box['error'] = exc
                finally:
                    prompt_done.set()
            runner_thread = threading.Thread(target=do_prompt,name='agy-prompt-'+context.task[:8],daemon=True)
            self._prompt_threads[context.task] = runner_thread
            runner_thread.start()
            while not prompt_done.wait(.05):
                self._refresh_pause(sid)
                if cancel_ev.is_set():
                    try:
                        proto.notify('session/cancel',{'sessionId':sid},timeout=2.0)
                    except Exception:
                        pass
                    runner_thread.join(timeout=.5)
                    raise TaskCancelledError('AGY task interrupted by user /stop')
                with self._lock:
                    permission_error = self._session_errors.get(sid)
                if permission_error is not None:
                    raise permission_error
            if cancel_ev.is_set():
                raise TaskCancelledError('AGY task interrupted by user /stop')
            if prompt_box['error'] is not None:
                raise prompt_box['error']
            if not proto.drain_notifications(timeout=1.0,session_id=sid):
                raise RuntimeError('native ACP notification drainage unverified')
            # A completed remote response may race its permission resident's
            # final bookkeeping. Drain that finite host work, never another sid.
            cleanup_deadline = time.monotonic()+1.0
            while True:
                with self._lock:
                    waiting = self._approval_waiting.get(sid,0)
                    permission_error = self._session_errors.get(sid)
                if permission_error is not None: raise permission_error
                if not waiting: break
                if time.monotonic() >= cleanup_deadline:
                    raise RuntimeError('native ACP permission drainage unverified')
                threading.Event().wait(.01)
            with self._lock:
                if (self._session_active_items.get(sid) or proto.pending_request_count(session_id=sid)
                        or proto.pending_write_count(session_id=sid)):
                    raise RuntimeError('native ACP turn ended with unresolved side effects or approvals')
                final_text = ''.join(self._session_streams.get(sid) or []).strip()
                denials = list(self._session_denials.get(sid) or [])
            completion_verified = recovery.complete_native_turn(context.task,attempt=attempt,process_key=process_key,
                generation=generation,protocol=proto,completion=prompt_box['completion'])
            if not completion_verified:
                raise RuntimeError('native ACP terminal-turn completion unverified')
            with self._lock:
                self._unverified_turns.discard(sid)

            if not final_text:
                is_waiting_peers = False
                if self.tools is not None and hasattr(self.tools, "ledger"):
                    try:
                        is_waiting_peers = any(
                            b["state"] != "delivered" for b in self.tools.ledger.task_batches(context.task)
                        )
                    except Exception:
                        is_waiting_peers = False
                if not is_waiting_peers:
                    if denials:
                        summary = "；".join(denials[:3])
                        final_text = (
                            f"本轮执行因部分操作未获批准或触发安全红线（{summary}）而中止，"
                            "未能生成最终答复。请调整指令或直接告知需要协调的目标成员。"
                        )
                    else:
                        final_text = "本轮执行已结束，但模型未返回正文内容，请重试或发 `/new` 开启新对话。"

            self._pending_sessions[context.task] = sid
            stop_reason = prompt_box["result"]["stopReason"]
            return EngineOutput(final_text, [{"session_id": sid, "stop_reason": stop_reason}])
        finally:
            with self._lock:
                if completion_verified:
                    self._active_cancels.pop(context.task,None)
                    self._prompt_threads.pop(context.task,None)
                    if self._session_tasks.get(sid,(None,))[0] == context.task and self._session_origins.get(sid) is origin:
                        self._session_tasks.pop(sid,None)
                        self._session_streams.pop(sid,None)
                        self._session_denials.pop(sid,None)
                        self._session_active_items.pop(sid,None)
                        self._session_origins.pop(sid,None)
                        self._session_pauses.pop(sid,None)
                        self._session_errors.pop(sid,None)
                        self._approval_waiting.pop(sid,None)


    def run(self, context, prompt: str) -> EngineOutput:
        self._guard_approval_entry(context.task)
        cont = self._continuations.get(context.task)
        prior_sid = cont[1] if cont else None
        return self._run_prompt(context, prompt, prior_session_id=prior_sid)

    def resume(self, context, history, notice) -> EngineOutput:
        self._guard_approval_entry(context.task)
        sid = self._pending_sessions.get(context.task)
        if not sid:
            raise RuntimeError('missing native session for peer wait resume')
        resume_text = json.dumps(
            {
                "generation": notice["generation"],
                "state": "available",
                "instruction": "通过真实 collab_results 工具读取本代子任务结果后继续。",
            },
            ensure_ascii=False,
        )
        out = self._run_prompt(context, resume_text, prior_session_id=sid)
        return EngineOutput(out.final_response, history + out.history)

    def close(self) -> None:
        if self.has_unsafe_native_execution():
            raise RuntimeError('native execution or approval is still pending; preserve protocol')
        self._closed = True
        self._acp_requests.put(None)
        with self._acp_lock:
            self._teardown_acp_unlocked()
        if self._acp_worker is not None:
            self._acp_worker.join(timeout=2.0)
        for row in list(self._permission_residents.values()):
            if row['thread'] is not threading.current_thread():
                row['thread'].join(timeout=2.0)
        for sender in list(self._cancel_threads.values()):
            if sender is not threading.current_thread():
                sender.join(timeout=2.0)
