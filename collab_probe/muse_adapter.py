"""Serial bearer-claim adapter for Muse's existing message-file / hook channel.

The Ledger's host jobs/sessions are not used. Only its generic transactions,
message receipts, quarantine and durable outgoing transport are reused.
"""
import fcntl
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import secrets
import sys
import time
from types import MappingProxyType
from uuid import NAMESPACE_URL, uuid4, uuid5

from .journal import encode
from .ledger import Ledger, LedgerError
from .muse_api import APIReadError, parse_api_message, verified_ordinary_peer, verified_ordinary_user
from .protocol import Envelope, ProtocolError
from .transport import prepare


class ActiveBridgeConflictError(RuntimeError):
    """Raised fail-closed when legacy `muse_cli ingest` is invoked alongside an active `feishu-at bridge`."""


def _is_flock_held(lock_path: Path) -> bool:
    if not lock_path.is_file():
        return False
    try:
        fh = lock_path.open("a+")
    except OSError:
        return False
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    else:
        fcntl.flock(fh, fcntl.LOCK_UN)
        return False
    finally:
        fh.close()


def check_no_active_bridge_conflict(
    app_id: str,
    state_path: Path,
    *,
    process_lister=None,
) -> None:
    """Fail closed if a live `feishu-at bridge` is active for this state dir or App ID.

    Uses kernel `flock` probes (not stale leftover files) and exact `app_id` process scan.
    """
    parent = Path(state_path).expanduser().resolve().parent
    for candidate in (parent / "bridge.lock", parent / "bridge" / "bridge.lock"):
        if _is_flock_held(candidate):
            msg = (
                f"Active feishu-at bridge holds {candidate}; legacy muse_cli ingest is frozen "
                "and must NOT run alongside feishu-at bridge. Remove collab-ingest-batch.py / muse_cli ingest from your hook."
            )
            print(f"[feishu-at] {msg}", file=sys.stderr)
            raise ActiveBridgeConflictError(msg)

    try:
        from .doctor import _classify_process, _default_process_lister, _read_bridge_proc_app_id

        lister = process_lister or _default_process_lister
        for pid, _, cmd in lister():
            kind, _ = _classify_process(cmd)
            if kind == "feishu-at-bridge":
                proc_aid = _read_bridge_proc_app_id(cmd)
                if proc_aid and proc_aid == app_id:
                    msg = (
                        f"Active feishu-at bridge (PID={pid}) is running for App ID {app_id}; "
                        "legacy muse_cli ingest is frozen and must NOT run alongside feishu-at bridge. "
                        "Remove collab-ingest-batch.py / muse_cli ingest from your hook."
                    )
                    print(f"[feishu-at] {msg}", file=sys.stderr)
                    raise ActiveBridgeConflictError(msg)
    except ActiveBridgeConflictError:
        raise
    except Exception:
        # Never break legacy ingest if ps is unavailable in a minimal test sandbox.
        pass


class MuseAdapter:
    def __init__(self, endpoint, peer_apps, path, *, lease_seconds=900, clock=time.time, feedback_enabled=False, allowed_users=(), acceptance_enabled=False):
        if (set(peer_apps) != set(endpoint.bindings) or peer_apps.get(endpoint.agent) != endpoint.app_id
                or any(not isinstance(v, str) or not v.startswith("cli_") for v in peer_apps.values())
                or len(set(peer_apps.values())) != len(peer_apps)):
            raise ValueError("complete, unambiguous application roster required")
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 86400:
            raise ValueError("claim lease must be 1..86400 seconds")
        if type(feedback_enabled) is not bool:
            raise ValueError('feedback_enabled must be bool')
        if type(acceptance_enabled) is not bool:
            raise ValueError('acceptance_enabled must be bool')
        self.acceptance_enabled = acceptance_enabled
        if not isinstance(allowed_users, (list, tuple, set, frozenset)) or any(
                not isinstance(u, str) or not u.startswith('ou_') or len(u) <= 3 for u in allowed_users):
            raise ValueError('application-scoped human open IDs required')
        self.allowed_users = frozenset(allowed_users)
        self.endpoint = endpoint
        self.peer_apps = MappingProxyType(dict(peer_apps))
        self.clock, self.lease_seconds = clock, lease_seconds
        path = Path(path)
        self.state_path = path
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if path.is_symlink() or path.parent.stat().st_mode & 0o077:
            raise ValueError("private state directory and regular database required")
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        os.fchmod(fd, 0o600)
        os.close(fd)
        self.ledger = Ledger(path)
        try:
            self.ledger.db.executescript("""
                CREATE TABLE IF NOT EXISTS muse_identity (binding TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS muse_tasks (
                    task TEXT PRIMARY KEY, payload TEXT NOT NULL, state TEXT NOT NULL,
                    claim_digest TEXT UNIQUE, expires REAL, report TEXT);
                CREATE UNIQUE INDEX IF NOT EXISTS muse_one_slot ON muse_tasks((1))
                    WHERE state IN ('pending','active','unknown');
                CREATE TABLE IF NOT EXISTS muse_children (
                    task TEXT PRIMARY KEY, parent TEXT NOT NULL REFERENCES muse_tasks(task),
                    assignment TEXT NOT NULL, terminal TEXT, read INTEGER NOT NULL DEFAULT 0);
            """)
            binding = json.dumps({"agent": endpoint.agent, "scope": endpoint.scope,
                                  "bindings": dict(endpoint.bindings), "apps": dict(peer_apps)}, sort_keys=True)
            with self.ledger.transaction():
                old = self.ledger.db.execute("SELECT binding FROM muse_identity").fetchone()
                if old and old["binding"] != binding:
                    raise LedgerError("state belongs to another roster (only delete/recreate an empty state_file if chat_id changed before any task)")
                self.ledger.bind_runtime(endpoint.scope)
                self.ledger.db.execute("INSERT OR IGNORE INTO muse_identity VALUES (?)", (binding,))
                from .muse_acceptance import initialize
                initialize(self, acceptance_enabled)
            if feedback_enabled:
                from .feedback import FeedbackStore
                FeedbackStore(self.ledger, endpoint)
        except BaseException:
            self.ledger.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.ledger.db.close()

    def _expire(self):
        if self.acceptance_enabled:
            self.sweep_acceptances()
        # Commit expiry separately, even when the following tool is rejected.
        with self.ledger.transaction():
            now = self.clock()
            expired = self.ledger.db.execute("SELECT task,expires FROM muse_tasks WHERE state='active' AND expires<=?", (now,)).fetchall()
            self.ledger.db.execute("""UPDATE muse_tasks SET state='unknown',claim_digest=NULL
                WHERE state='active' AND expires<=?""", (now,))
            for row in expired:
                self.ledger._feedback_block(row['task'], 'lease_expired', row['expires'])

    def _bound(self, token):
        if not isinstance(token, str) or not token:
            raise LedgerError("valid bearer claim required")
        digest = sha256(token.encode()).hexdigest()
        row = self.ledger.db.execute("""SELECT * FROM muse_tasks
            WHERE claim_digest=? AND state='active' AND expires>?""", (digest, self.clock())).fetchone()
        if row is None:
            raise LedgerError("claim expired, revoked or reported")
        return row, Envelope(**json.loads(row["payload"]))

    def _store_report(self, assigned, body, kind):
        event = str(uuid5(NAMESPACE_URL, f"muse-report/{self.endpoint.scope}/{assigned.event_id}"))
        envelope = Envelope(event, assigned.task_id, assigned.parent_task_id, assigned.root_task_id,
                            kind, self.endpoint.agent, assigned.from_agent, assigned.from_agent, body)
        self.ledger._queue(envelope, prepare(self.endpoint, envelope))
        self.ledger.db.execute("""UPDATE muse_tasks SET state='report_queued',claim_digest=NULL,
            report=? WHERE task=?""", (encode(envelope), assigned.task_id))
        return envelope

    def _dispatch_in(self, message, envelope):
        with self.ledger.transaction():
            self.ledger.ensure_root_open(self.endpoint.scope, envelope.root_task_id)
            if self.ledger._duplicate(self.endpoint.scope, message, envelope):
                return
            if self.ledger.db.execute("SELECT 1 FROM muse_tasks WHERE task=?", (envelope.task_id,)).fetchone():
                raise LedgerError("assignment task identity conflict")
            busy = self.ledger.db.execute("SELECT 1 FROM muse_tasks WHERE state IN ('pending','active','unknown')").fetchone()
            self.ledger._receipt(self.endpoint.scope, message, envelope)
            self.ledger.db.execute("INSERT INTO muse_tasks(task,payload,state) VALUES (?,?,?)",
                                   (envelope.task_id, encode(envelope), "rejected" if busy else "pending"))
            if busy:
                self._store_report(envelope, "busy: Muse has an active or unresolved collaboration task", "failed")

    def _result_in(self, message, envelope):
        with self.ledger.transaction():
            self.ledger.ensure_root_open(self.endpoint.scope, envelope.root_task_id)
            child = self.ledger.db.execute("SELECT * FROM muse_children WHERE task=?", (envelope.task_id,)).fetchone()
            if child is None:
                raise LedgerError("unassigned child result")
            assigned = Envelope(**json.loads(child["assignment"]))
            if (envelope.parent_task_id, envelope.root_task_id, envelope.from_agent,
                    envelope.to_agent, envelope.reply_to_agent) != (
                        assigned.parent_task_id, assigned.root_task_id, assigned.to_agent,
                        self.endpoint.agent, self.endpoint.agent):
                raise LedgerError("child relationship mismatch")
            if self.ledger._duplicate(self.endpoint.scope, message, envelope):
                return
            if child["terminal"] is not None:
                raise LedgerError("conflicting terminal result")
            self.ledger._receipt(self.endpoint.scope, message, envelope)
            self.ledger.db.execute("UPDATE muse_children SET terminal=? WHERE task=?",
                                   (encode(envelope), envelope.task_id))

    def ingest(self, message_id, api, *, process_lister=None):
        """The api object is bound by installation code, never chosen by the model."""
        if api.app_id != self.endpoint.app_id:
            raise APIReadError("query client application mismatch")
        check_no_active_bridge_conflict(self.endpoint.app_id, self.state_path, process_lister=process_lister)
        # A read failure must not acknowledge the file input or enter ordinary chat.
        response = api.get_message(message_id)
        try:
            envelope = parse_api_message(response, message_id=message_id,
                                         endpoint=self.endpoint, peer_apps=self.peer_apps)
            if envelope is None:
                if self.ledger.feedback is not None:
                    user = verified_ordinary_user(response, message_id=message_id,
                                                  endpoint=self.endpoint, allowed_users=self.allowed_users)
                    if user:
                        self.ledger._feedback('register_ordinary', message_id, user)
                    else:
                        peer = verified_ordinary_peer(response, message_id=message_id,
                                                      endpoint=self.endpoint, peer_apps=self.peer_apps)
                        if peer:
                            self.ledger._feedback('register_ordinary_peer', message_id, peer)
                return "ordinary"
            self._expire()
            if envelope.kind == "dispatch":
                self._dispatch_in(message_id, envelope)
            else:
                self._result_in(message_id, envelope)
            return "consumed"
        except APIReadError:
            raise
        except (ProtocolError, LedgerError) as exc:
            digest = sha256(json.dumps(response, sort_keys=True).encode()).hexdigest()
            self.ledger.quarantine(digest, type(exc).__name__)
            return "quarantined"

    def receipt_metadata(self, message_id: str) -> dict:
        """Project accepted receipt advice in one view, without expiry or ack."""
        from .muse_receipts import project_receipt
        with self.ledger.transaction():
            return project_receipt(self.ledger.db, self.endpoint, self.peer_apps, self.clock, message_id)

    def claim(self):
        """Issue once before handoff. Ambiguous handoff requires explicit recovery."""
        if self.acceptance_enabled:
            raise LedgerError('legacy claim is disabled in two-phase acceptance mode')
        with self.ledger.transaction():
            # Serialize against a mode switch from another live connection.
            if self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name='muse_preparations'").fetchone():
                raise LedgerError('persistent acceptance mode disables legacy claim')
            self._expire()
            row = self.ledger.db.execute("SELECT * FROM muse_tasks WHERE state='pending' ORDER BY rowid LIMIT 1").fetchone()
            if row is None:
                return None
            token = secrets.token_urlsafe(32)
            expires = self.clock() + self.lease_seconds
            self.ledger.db.execute("UPDATE muse_tasks SET state='active',claim_digest=?,expires=? WHERE task=?",
                                   (sha256(token.encode()).hexdigest(), expires, row["task"]))
            assigned = Envelope(**json.loads(row["payload"]))
            self.ledger._feedback_stage(assigned.task_id, 'accepted', 'claim')
            return {"token": token, "expires_at": expires, "task_id": assigned.task_id,
                    "parent_task_id": assigned.parent_task_id, "root_task_id": assigned.root_task_id,
                    "requester": assigned.from_agent, "body": assigned.body}

    def prepare_acceptance(self, message_id, body_sha256):
        from .muse_acceptance import prepare
        return prepare(self, message_id, body_sha256)

    def activate_acceptance(self, token, message_id, body_sha256):
        from .muse_acceptance import activate
        return activate(self, token, message_id, body_sha256)

    def sweep_acceptances(self):
        from .muse_acceptance import sweep
        return sweep(self)

    def dispatch(self, token, target, body):
        self._expire()
        with self.ledger.transaction():
            _, assigned = self._bound(token)
            if target == self.endpoint.agent:
                raise ValueError("serial Muse cannot dispatch to itself")
            envelope = Envelope(str(uuid4()), str(uuid4()), assigned.task_id, assigned.root_task_id,
                                "dispatch", self.endpoint.agent, target, self.endpoint.agent, body)
            request = prepare(self.endpoint, envelope)
            self.ledger.db.execute("INSERT INTO muse_children(task,parent,assignment) VALUES (?,?,?)",
                                   (envelope.task_id, assigned.task_id, encode(envelope)))
            self.ledger._queue(envelope, request)
            self.ledger._feedback_stage(assigned.task_id, 'waiting', envelope.event_id)
            return {"task_id": envelope.task_id, "event_id": envelope.event_id,
                    "to_agent": target, "state": "queued"}

    def results(self, token):
        self._expire()
        with self.ledger.transaction():
            _, assigned = self._bound(token)
            children = self.ledger.db.execute("SELECT * FROM muse_children WHERE parent=? ORDER BY rowid",
                                              (assigned.task_id,)).fetchall()
            self.ledger.db.execute("UPDATE muse_children SET read=1 WHERE parent=? AND terminal IS NOT NULL",
                                   (assigned.task_id,))
            if any(c['terminal'] is None for c in children):
                self.ledger._feedback_stage(assigned.task_id, 'waiting', 'results')
            return {"task_id": assigned.task_id,
                    "state": "completed" if all(c["terminal"] is not None for c in children) else "pending",
                    "results": [json.loads(c["terminal"]) for c in children if c["terminal"]]}

    def report(self, token, body, kind="result"):
        if not isinstance(body, str) or kind not in {"result", "failed"}:
            raise ValueError("terminal text report required")
        self._expire()
        with self.ledger.transaction():
            _, assigned = self._bound(token)
            if self.ledger.db.execute("""SELECT 1 FROM muse_children WHERE parent=?
                AND (terminal IS NULL OR read=0)""", (assigned.task_id,)).fetchone():
                raise LedgerError("read all terminal child results before reporting")
            envelope = self._store_report(assigned, body, kind)
            return {"task_id": envelope.task_id, "event_id": envelope.event_id,
                    "to_agent": envelope.to_agent, "state": "queued"}

    def flush_one(self, sender):
        item = self.ledger.claim_outgoing()
        if item is None:
            return None
        try:
            message = sender.send(item["request"])
            self.ledger.finish_send(item["event_id"], message)
            return message
        except BaseException:
            self.ledger.unknown_send(item["event_id"])
            raise

    def feedback_status(self):
        return {'scope': self.endpoint.scope,
                'items': self.ledger.feedback.items() if self.ledger.feedback is not None else []}

    def feedback_flush_one(self, transport):
        """Explicit host operation: claim exactly one intent before bounded network I/O."""
        from .feedback_transport import FeedbackRejected
        store = self.ledger.feedback
        item = store.claim_one() if store is not None else None
        if item is None:
            return None
        try:
            store.finish(item['key'], transport.send(item))
        except FeedbackRejected as exc:
            store.reject(item['key'], exc.code)
        except Exception as exc:
            store.unknown(item['key'], getattr(exc, 'code', None))
        return {'key': item['key'], 'state': next(i['state'] for i in store.items() if i['key'] == item['key'])}

    def recover(self):
        """Operator only: stop hook and all in-flight commands before calling."""
        with self.ledger.transaction():
            self.ledger.db.execute("UPDATE muse_tasks SET state='unknown',claim_digest=NULL WHERE state='active'")
            self.ledger.recover_interrupted()
            if self.ledger.feedback is not None:
                self.ledger.feedback.recover()

    def status(self):
        self._expire()
        with self.ledger.transaction():
            tasks = [dict(row) for row in self.ledger.db.execute("SELECT task,state FROM muse_tasks ORDER BY rowid")]
            sends = [{"event_id": item["event_id"], "state": item["state"], "message_id": item["message_id"]}
                     for item in self.ledger.outgoing()]
            return {"scope": self.endpoint.scope, "tasks": tasks, "outbox": sends,
                    "quarantined": self.ledger.db.execute("SELECT count(*) FROM quarantine").fetchone()[0]}
