"""Shared local SQLite task ledger for multi-agent group collaboration.

Implements durable waiting, single-flight (chat_id, to_bot) lock,
active call-stack cycle guard + total hop cap, explicit business deadlines,
and fail-closed reply attribution (parent_id -> short task_id -> unmatched; never guesses).
"""
from contextlib import contextmanager
from dataclasses import dataclass
import math
import json
import os
from pathlib import Path
import re
import sqlite3
from threading import RLock
import time
from uuid import uuid4

from .task_lifecycle import BusinessDeadline


TERMINAL_STATES = frozenset({"done", "failed", "timed_out", "cancelled"})
ACTIVE_STATES = frozenset({"pending", "acknowledged", "running", "waiting_user", "waiting_agent", "blocked"})
LIVE_STATES = ACTIVE_STATES | {"queued"}
RUNNING_TARGET_STATES = ACTIVE_STATES
ALL_STATES = LIVE_STATES | TERMINAL_STATES
_LIVE_SQL = "('queued','pending','acknowledged','running','waiting_user','waiting_agent','blocked')"
_ACTIVE_SQL = "('pending','acknowledged','running','waiting_user','waiting_agent','blocked')"

DEFAULT_SHARED_LEDGER_PATH = Path.home() / ".local" / "state" / "fac" / "shared_tasks.sqlite3"
DEFAULT_ACK_TIMEOUT_S = 30.0
DEFAULT_EXEC_TTL_S = 180.0
DEFAULT_MAX_HOPS = 5

_TASK_TAG_RE = re.compile(r"(?:任务\s*|#T)([A-Z0-9]{4,8})(?![A-Z0-9])", re.IGNORECASE)


class SharedLedgerError(ValueError):
    pass


class SingleFlightBusyError(SharedLedgerError):
    pass


class CycleDetectedError(SharedLedgerError):
    pass


class HopLimitExceededError(SharedLedgerError):
    pass


def generate_short_task_id() -> str:
    """Generate a compact human-readable 4-char uppercase alphanumeric ID (e.g. A3F9)."""
    return uuid4().hex[:4].upper()


def extract_short_task_ids(text: str) -> list[str]:
    if not isinstance(text, str) or not text:
        return []
    seen: list[str] = []
    for match in _TASK_TAG_RE.finditer(text):
        tid = match.group(1).upper()
        if tid not in seen:
            seen.append(tid)
    return seen


@dataclass(frozen=True)
class DispatchLease:
    task_id: str
    source_app_id: str
    owner_instance: str
    token: str
    chat_id: str
    to_bot: str


class SharedTaskLedger:
    """Durable multi-process SQLite WAL ledger shared by local gateway nodes."""

    def __init__(self, path: str | Path = DEFAULT_SHARED_LEDGER_PATH):
        self.path = Path(path).expanduser()
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._lock = RLock()
        self.db = sqlite3.connect(str(self.path), check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA busy_timeout=5000")
        try:
            os.chmod(self.path, 0o600)
        except OSError:
            pass
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS shared_tasks (
                task_id TEXT PRIMARY KEY,
                root_id TEXT NOT NULL,
                parent_task_id TEXT,
                chat_id TEXT NOT NULL,
                from_bot TEXT NOT NULL,
                to_bot TEXT NOT NULL,
                from_agent TEXT NOT NULL,
                to_agent TEXT NOT NULL,
                local_child_id TEXT,
                dispatch_message_id TEXT,
                reply_message_id TEXT,
                status TEXT NOT NULL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                ack_deadline REAL NOT NULL,
                expires_at REAL NOT NULL,
                brief_ref TEXT NOT NULL DEFAULT '',
                match_source TEXT NOT NULL DEFAULT '',
                result_body TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_shared_tasks_active
                ON shared_tasks(chat_id, to_bot, status);
            CREATE INDEX IF NOT EXISTS idx_shared_tasks_dispatch_msg
                ON shared_tasks(dispatch_message_id);
            CREATE INDEX IF NOT EXISTS idx_shared_tasks_root
                ON shared_tasks(root_id);
            CREATE TABLE IF NOT EXISTS peer_progress (
                task_id TEXT NOT NULL REFERENCES shared_tasks(task_id),
                message_id TEXT NOT NULL,
                kind TEXT,
                body TEXT NOT NULL,
                created_at REAL NOT NULL,
                UNIQUE(task_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS unmatched_replies (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id TEXT NOT NULL,
                message_id TEXT NOT NULL,
                sender_open_id TEXT NOT NULL,
                peer_alias TEXT NOT NULL,
                parent_id TEXT,
                reason TEXT NOT NULL,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shared_late_results (
                task_id TEXT NOT NULL, message_id TEXT NOT NULL, kind TEXT NOT NULL,
                body TEXT NOT NULL, reason TEXT NOT NULL, created_at REAL NOT NULL,
                PRIMARY KEY(task_id,message_id));
            CREATE TABLE IF NOT EXISTS shared_cancel_events (
                event_key TEXT PRIMARY KEY, source_app_id TEXT NOT NULL, chat_id TEXT NOT NULL,
                root_id TEXT NOT NULL, selected_task_id TEXT, reason TEXT NOT NULL, at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS shared_stop_requests (
                task_id TEXT PRIMARY KEY, event_key TEXT NOT NULL, target_app_id TEXT NOT NULL,
                state TEXT NOT NULL, evidence_message_id TEXT, evidence_code TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS shared_dispatch_enrollments (
                task_id TEXT PRIMARY KEY REFERENCES shared_tasks(task_id),
                source_app_id TEXT NOT NULL, local_child_id TEXT NOT NULL,
                parent_local_task_id TEXT, generation INTEGER, state TEXT NOT NULL,
                ack_timeout_s REAL NOT NULL, exec_ttl_s REAL NOT NULL,
                evidence_code TEXT NOT NULL DEFAULT '');
            CREATE TABLE IF NOT EXISTS shared_dispatch_lease_history (token TEXT PRIMARY KEY, snapshot TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS shared_dispatch_leases (
                task_id TEXT PRIMARY KEY REFERENCES shared_tasks(task_id),
                source_app_id TEXT NOT NULL, owner_instance TEXT NOT NULL,
                token TEXT NOT NULL UNIQUE, chat_id TEXT NOT NULL, to_bot TEXT NOT NULL,
                state TEXT NOT NULL, message_id TEXT, acquired_at REAL NOT NULL, evidence_code TEXT NOT NULL DEFAULT '');
            CREATE TABLE IF NOT EXISTS shared_stop_deliveries (
                task_id TEXT PRIMARY KEY, event_key TEXT NOT NULL,
                state TEXT NOT NULL, message_id TEXT, evidence_code TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS shared_bot_roster (
                app_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL,
                default_alias TEXT NOT NULL,
                chat_ids TEXT NOT NULL DEFAULT '[]',
                profile_json TEXT NOT NULL DEFAULT '',
                is_local_gateway INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS shared_trust_links (
                from_app_id TEXT NOT NULL,
                to_app_id TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (from_app_id, to_app_id, chat_id)
            );
            CREATE TABLE IF NOT EXISTS group_relay_budgets (
                chat_id TEXT PRIMARY KEY,
                last_human_message_id TEXT NOT NULL DEFAULT '',
                last_human_at REAL NOT NULL DEFAULT 0.0,
                relay_count INTEGER NOT NULL DEFAULT 0,
                window_started_at REAL NOT NULL DEFAULT 0.0,
                updated_at REAL NOT NULL DEFAULT 0.0,
                exhausted_notified INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS group_relay_events (
                chat_id TEXT NOT NULL,
                message_id TEXT NOT NULL,
                PRIMARY KEY (chat_id, message_id)
            );
        """)
        # Serialize schema inspection and ALTER across gateway processes. No table
        # rebuild, TTL inference, or rewriting of historic terminal rows.
        self._begin()
        try:
            columns = {row["name"] for row in self.db.execute("PRAGMA table_info(shared_tasks)")}
            additions = {
                "business_deadline": "REAL",
                "deadline_source_app": "TEXT",
                "deadline_source_user": "TEXT",
                "deadline_source_message": "TEXT",
                "health_state": "TEXT NOT NULL DEFAULT 'unknown'",
                "health_reason": "TEXT NOT NULL DEFAULT ''",
                "last_activity_at": "REAL",
                "waiting_reason": "TEXT NOT NULL DEFAULT ''",
                "terminal_reason": "TEXT NOT NULL DEFAULT ''",
                "dispatch_write_state": "TEXT NOT NULL DEFAULT 'unknown'",
                "dispatch_event_id": "TEXT",
            }
            for name, declaration in additions.items():
                if name not in columns:
                    self.db.execute(f"ALTER TABLE shared_tasks ADD COLUMN {name} {declaration}")
            budget_cols = {row["name"] for row in self.db.execute("PRAGMA table_info(group_relay_budgets)")}
            if "exhausted_notified" not in budget_cols:
                self.db.execute("ALTER TABLE group_relay_budgets ADD COLUMN exhausted_notified INTEGER NOT NULL DEFAULT 0")
            roster_cols = {row["name"] for row in self.db.execute("PRAGMA table_info(shared_bot_roster)")}
            if "profile_json" not in roster_cols:
                self.db.execute("ALTER TABLE shared_bot_roster ADD COLUMN profile_json TEXT NOT NULL DEFAULT ''")
            if "is_local_gateway" not in roster_cols:
                self.db.execute("ALTER TABLE shared_bot_roster ADD COLUMN is_local_gateway INTEGER NOT NULL DEFAULT 0")
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            self.db.close()
            raise

    def close(self) -> None:
        with self._lock:
            self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _begin(self):
        self.db.execute("BEGIN IMMEDIATE")

    def _control_subtree_unlocked(self, *, root_id, chat_id, selected_task_id):
        rows = self.db.execute('SELECT task_id,parent_task_id FROM shared_tasks WHERE root_id=? AND chat_id=?', (root_id, chat_id)).fetchall()
        edges = {r['task_id']: r['parent_task_id'] for r in rows}
        if selected_task_id is None:
            selected = set(edges)
        elif selected_task_id not in edges:
            raise SharedLedgerError('selected shared task scope unproven')
        else:
            selected = {selected_task_id}
            while True:
                more = {t for t,p in edges.items() if p in selected}
                if more <= selected: break
                selected |= more
        for task in selected:
            seen, current = set(), task
            while current:
                if current in seen or current not in edges:
                    raise SharedLedgerError('shared parent chain unproven')
                seen.add(current)
                current = edges[current]
        return tuple(sorted(selected))

    def control_subtree(self, *, root_id, chat_id, selected_task_id):
        """WAL deferred read transaction; never competes for a shared write lock."""
        with self._lock:
            self.db.execute('BEGIN')
            try:
                return self._control_subtree_unlocked(root_id=root_id, chat_id=chat_id, selected_task_id=selected_task_id)
            finally:
                self.db.execute('COMMIT')

    @staticmethod
    def _dispatch_stop_state(row):
        return ('not_started' if (row['status']=='queued' and not row['dispatch_message_id']) or (row['status']=='pending' and not row['dispatch_message_id']
                and row['dispatch_write_state']=='not_started' and row['dispatch_event_id']) else 'stop_pending')

    def cancel_tree(self, *, root_id, chat_id, selected_task_id, source_app_id, event_key, reason, now, fence):
        from .task_control import CancelFence
        if (not isinstance(fence, CancelFence) or reason != 'cancelled_by_owner'
                or (fence.shared_root_id,fence.chat_id,fence.selected_shared_task_id,fence.source_app_id,fence.event_key)
                   != (root_id,chat_id,selected_task_id,source_app_id,event_key)):
            raise SharedLedgerError('prepared exact control fence required')
        from .root_control import RootControlJournal
        try:
            RootControlJournal.verify_prepared(Path(self.path).parent / 'root_gates', fence, local_committed=True)
        except (OSError, ValueError, TypeError) as exc:
            raise SharedLedgerError('durable source cancellation proof required') from exc
        with self._lock:
            self._begin()
            try:
                subjects = self._control_subtree_unlocked(root_id=root_id, chat_id=chat_id, selected_task_id=selected_task_id)
                if subjects != fence.subject_shared_task_ids:
                    raise SharedLedgerError('shared subtree differs from durable fence')
                values = (event_key,source_app_id,chat_id,root_id,selected_task_id,reason,float(now))
                prior = self.db.execute('SELECT * FROM shared_cancel_events WHERE event_key=?', (event_key,)).fetchone()
                if prior and tuple(prior)[:6] != values[:6]:
                    raise SharedLedgerError('shared cancel event conflicts')
                self.db.execute('INSERT OR IGNORE INTO shared_cancel_events VALUES (?,?,?,?,?,?,?)', values)
                for task in subjects:
                    row = self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?', (task,)).fetchone()
                    if row['status'] in {'done','failed','timed_out','cancelled'}:
                        continue
                    state = self._dispatch_stop_state(row)
                    self._revoke_unsent_unlocked(task, state)
                    self.db.execute("UPDATE shared_tasks SET status='cancelled',terminal_reason=?,updated_at=? WHERE task_id=?", (reason,float(now),task))
                    self.db.execute('INSERT OR IGNORE INTO shared_stop_requests VALUES (?,?,?,?,NULL,?)',
                        (task,event_key,row['to_bot'],state,'stop_requested' if state=='stop_pending' else 'not_started'))
                    if state=='stop_pending' and row['dispatch_message_id']:
                        self.db.execute("INSERT OR IGNORE INTO shared_stop_deliveries VALUES (?,?,'not_sent',NULL,'stop_requested')",(task,event_key))
                result = tuple(dict(self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?', (t,)).fetchone()) for t in subjects)
                self.db.execute('COMMIT')
                return result
            except BaseException:
                self.db.execute('ROLLBACK')
                raise

    def stop_requests(self, *, target_app_id):
        with self._lock:
            return [dict(r) for r in self.db.execute("SELECT * FROM shared_stop_requests WHERE target_app_id=? AND state='stop_pending' ORDER BY rowid", (target_app_id,)).fetchall()]

    def note_unknown_deadline_dispatch(self, task_id, *, source_app_id, local_child_id):
        """The original source mirrors its durable uncertain dispatch outcome."""
        with self._lock:
            self._begin()
            try:
                changed=self.db.execute("""UPDATE shared_stop_requests SET state='stop_pending',evidence_code='dispatch_unknown'
                    WHERE task_id=? AND event_key=? AND EXISTS (SELECT 1 FROM shared_tasks t
                    WHERE t.task_id=shared_stop_requests.task_id AND t.from_bot=? AND t.local_child_id=?
                    AND t.status='timed_out' AND t.terminal_reason='business_deadline')""",
                    (task_id,'deadline:'+task_id,source_app_id,local_child_id)).rowcount
                self.db.execute('COMMIT');return bool(changed)
            except BaseException:
                self.db.execute('ROLLBACK');raise

    def claim_stop_delivery(self, *, source_app_id):
        with self._lock:
            self._begin()
            try:
                row=self.db.execute("""SELECT t.*,d.event_key FROM shared_tasks t JOIN shared_stop_deliveries d USING(task_id)
                    JOIN shared_stop_requests s USING(task_id) WHERE t.from_bot=? AND d.state='not_sent'
                    AND s.state='stop_pending' AND (t.status='cancelled' OR (t.status='timed_out' AND t.terminal_reason='business_deadline')) ORDER BY d.rowid LIMIT 1""",(source_app_id,)).fetchone()
                if row:
                    self.db.execute("UPDATE shared_stop_deliveries SET state='sending',evidence_code='control_write_claimed' WHERE task_id=? AND state='not_sent'",(row['task_id'],))
                self.db.execute('COMMIT')
                return dict(row) if row else None
            except BaseException:
                self.db.execute('ROLLBACK'); raise

    def finish_stop_delivery(self, task_id, *, event_key, message_id):
        with self._lock:
            self._begin()
            try:
                changed=self.db.execute("UPDATE shared_stop_deliveries SET state=?,message_id=?,evidence_code=? WHERE task_id=? AND event_key=? AND state='sending'",
                    ('sent' if message_id else 'unknown',message_id,'receipt' if message_id else 'delivery_unknown',task_id,event_key)).rowcount
                self.db.execute('COMMIT')
                return bool(changed)
            except BaseException:
                self.db.execute('ROLLBACK'); raise

    def confirm_stop(self, task_id, *, target_app_id, event_key, evidence_message_id, evidence_code):
        if evidence_code not in {'runner_cancelled','runner_finished_after_stop','not_started','verified_stop_reply','operator_verified'}:
            return False
        if evidence_code in {'verified_stop_reply','operator_verified'} and not evidence_message_id:
            return False
        with self._lock:
            self._begin()
            try:
                changed = self.db.execute("""UPDATE shared_stop_requests SET state='stopped',evidence_message_id=?,evidence_code=?
                    WHERE task_id=? AND target_app_id=? AND event_key=? AND state='stop_pending'""",
                    (evidence_message_id,evidence_code,task_id,target_app_id,event_key)).rowcount
                self.db.execute('COMMIT')
                return bool(changed)
            except BaseException:
                self.db.execute('ROLLBACK')
                raise

    def _expire_task_unlocked(self, task_id, now):
        row = self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?', (task_id,)).fetchone()
        if (not row or row['status'] not in LIVE_STATES or row['business_deadline'] is None
                or row['business_deadline'] > now or self._row_deadline(row) is None):
            return None
        event = 'deadline:' + task_id
        state = self._dispatch_stop_state(row)
        self._revoke_unsent_unlocked(task_id, state)
        self.db.execute("UPDATE shared_tasks SET status='timed_out',terminal_reason='business_deadline',updated_at=? WHERE task_id=?",(now,task_id))
        self.db.execute('INSERT OR IGNORE INTO shared_stop_requests VALUES (?,?,?,?,NULL,?)',
            (task_id,event,row['to_bot'],state,'stop_requested' if state=='stop_pending' else 'not_started'))
        if state=='stop_pending' and row['dispatch_message_id']:
            self.db.execute("INSERT OR IGNORE INTO shared_stop_deliveries VALUES (?,?,'not_sent',NULL,'stop_requested')",(task_id,event))
        return {**dict(row),'status':'timed_out','terminal_reason':'business_deadline','updated_at':now}

    def sweep_expired(self, *, now: float | None = None) -> list[dict]:
        """Sweep this thread's owned root, or all roots only outside any gate."""
        ts = time.time() if now is None else float(now)
        from .root_control import RootControlJournal
        from .approval_state import _TASK_DEPTH
        journal=RootControlJournal.for_shared_path(self.path)
        scope=journal.active_scope()
        if scope is None and getattr(_TASK_DEPTH,'held',{}):
            raise SharedLedgerError('global deadline sweep must precede task gates')
        with self._lock:
            self.db.execute('BEGIN')
            try:
                rows = self.db.execute(f"SELECT * FROM shared_tasks WHERE status IN {_LIVE_SQL} AND business_deadline <= ?"
                    + (' AND root_id=? AND chat_id=?' if scope else ''),
                    (ts,*scope) if scope else (ts,)).fetchall()
            finally:
                self.db.execute('COMMIT')
        from .task_control import TaskLink
        expired = []
        for row in rows:
            link = TaskLink(row['local_child_id'] or row['task_id'],row['from_bot'],row['chat_id'],row['root_id'],
                row['root_id'],row['task_id'],row['parent_task_id'],row['from_bot'],row['dispatch_message_id'] or 'unpublished')
            with journal.gate(shared_root_id=row['root_id'],chat_id=row['chat_id']):
                if journal.check(link):
                    continue
                with self._lock:
                    self._begin()
                    try:
                        item = self._expire_task_unlocked(row['task_id'],ts)
                        self.db.execute('COMMIT')
                        if item: expired.append(item)
                    except BaseException:
                        self.db.execute('ROLLBACK');raise
        return expired

    def sweep_unacknowledged(self, *, grace_s: float = 150.0, now: float | None = None) -> list[dict]:
        """Release strictly unacknowledged `pending` dispatches past ack_deadline + grace_s.

        Never touches acknowledged/running/waiting tasks (such as tasks awaiting human approval).
        Prevents silently dropped external-bot dispatches from wedging the single-flight FIFO queue.
        """
        ts = time.time() if now is None else float(now)
        cutoff = ts - max(0.0, float(grace_s))
        released: list[dict] = []
        with self._lock:
            self._begin()
            try:
                rows = self.db.execute(
                    """SELECT * FROM shared_tasks
                       WHERE status='pending' AND last_activity_at IS NULL
                         AND dispatch_message_id IS NOT NULL AND ack_deadline IS NOT NULL
                         AND ack_deadline <= ?""",
                    (cutoff,),
                ).fetchall()
                for row in rows:
                    self.db.execute(
                        """UPDATE shared_tasks
                           SET status='timed_out', terminal_reason='ack_not_observed',
                               health_state='attention', health_reason='ack_not_observed', updated_at=?
                           WHERE task_id=? AND status='pending' AND last_activity_at IS NULL""",
                        (ts, row["task_id"]),
                    )
                    item = dict(row)
                    item.update(status="timed_out", terminal_reason="ack_not_observed", updated_at=ts)
                    released.append(item)
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
        return released

    def sweep_stale_inactive(
        self,
        *,
        stale_after_s: float = 900.0,
        attention_stale_s: float = 180.0,
        now: float | None = None,
    ) -> list[dict]:
        """Release abandoned `pending` dispatches whose activity/TTL stalled without entering terminal state.

        Guards against zombie dispatches (e.g. an external bot replied in an unclassified
        format, setting `last_activity_at` and `health_state='attention'`, then went silent)
        permanently wedging the single-flight FIFO queue for that target bot.
        Never touches `running`, `waiting_for_approval`, `waiting_for_peer`, or freshly active tasks.
        """
        ts = time.time() if now is None else float(now)
        stale_grace = max(0.0, float(stale_after_s))
        attention_grace = max(0.0, float(attention_stale_s))
        released: list[dict] = []
        with self._lock:
            self._begin()
            try:
                rows = self.db.execute(
                    """SELECT * FROM shared_tasks
                       WHERE status='pending' AND dispatch_message_id IS NOT NULL"""
                ).fetchall()
                for row in rows:
                    expires_at = float(row["expires_at"] or 0.0)
                    last_act = float(row["last_activity_at"] or 0.0)
                    updated_at = float(row["updated_at"] or 0.0)
                    latest_signal = max(expires_at, last_act, updated_at)
                    reason = None
                    if row["health_state"] == "attention" and latest_signal > 0 and latest_signal <= ts - attention_grace:
                        reason = "stale_attention_inactive"
                    elif expires_at > 0 and latest_signal <= ts - stale_grace:
                        reason = "stale_pending_inactive"
                    if reason is None:
                        continue
                    changed = self.db.execute(
                        """UPDATE shared_tasks
                           SET status='timed_out', terminal_reason=?,
                               health_state='attention', health_reason=?, updated_at=?
                           WHERE task_id=? AND status='pending'""",
                        (reason, reason, ts, row["task_id"]),
                    ).rowcount
                    if changed:
                        item = dict(row)
                        item.update(status="timed_out", terminal_reason=reason, updated_at=ts)
                        released.append(item)
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
        return released

    def observe_health(self, *, now: float | None = None) -> list[dict]:
        """Observe missing ACK/activity evidence, never infer failure or offline."""
        ts = time.time() if now is None else float(now)
        observed: list[dict] = []
        with self._lock:
            self._begin()
            try:
                rows = self.db.execute(f"SELECT * FROM shared_tasks WHERE status IN {_ACTIVE_SQL}").fetchall()
                for row in rows:
                    if not self._reply_eligible_unlocked(row):
                        continue
                    activity = row["last_activity_at"]
                    if row["health_reason"] == "peer_message_unclassified":
                        state, reason = "attention", "peer_message_unclassified"
                    elif row["status"] == "pending" and ts >= row["ack_deadline"]:
                        state, reason = "attention", "ack_not_observed"
                    elif activity is not None:
                        state, reason = (("attention", "activity_not_observed")
                                         if ts - activity >= DEFAULT_EXEC_TTL_S else ("healthy", "recent_activity"))
                    elif row["status"] == "pending":
                        state, reason = "unknown", "awaiting_ack"
                    elif ts >= row["expires_at"]:
                        state, reason = "attention", "activity_not_observed"
                    elif row["status"] == "acknowledged":
                        state, reason = "healthy", "ack_observed"
                    else:
                        state, reason = "unknown", "awaiting_activity"
                    self.db.execute(
                        f"""UPDATE shared_tasks SET health_state=?, health_reason=?
                            WHERE task_id=? AND status IN {_ACTIVE_SQL}""", (state, reason, row["task_id"]),
                    )
                    item = dict(row)
                    item.update(health_state=state, health_reason=reason)
                    observed.append(item)
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
        return observed

    @staticmethod
    def _row_deadline(row) -> BusinessDeadline | None:
        if row["business_deadline"] is None:
            return None
        return BusinessDeadline(row["business_deadline"], row["deadline_source_app"],
                                row["deadline_source_user"], row["deadline_source_message"])

    def _parent_deadline_unlocked(self, *, root_id, chat_id, parent_task_id) -> BusinessDeadline | None:
        """Fail closed on unknown/mis-scoped ancestry before trusting provenance."""
        earliest = None
        cur, seen = parent_task_id, set()
        while cur:
            if cur in seen:
                raise SharedLedgerError("invalid parent task chain")
            seen.add(cur)
            parent = self.db.execute("SELECT * FROM shared_tasks WHERE task_id=?", (cur,)).fetchone()
            if parent is None or parent["root_id"] != root_id or parent["chat_id"] != chat_id:
                raise SharedLedgerError("parent task scope mismatch")
            value = self._row_deadline(parent)
            if value is not None and (earliest is None or value.at < earliest.at):
                earliest = value
            cur = parent["parent_task_id"]
        return earliest

    @staticmethod
    def _earliest_deadline(*values):
        present = [value for value in values if value is not None]
        return min(present, key=lambda value: value.at) if present else None

    def _write_deadline_unlocked(self, task_id, value):
        self.db.execute(
            f"""UPDATE shared_tasks SET business_deadline=?, deadline_source_app=?,
                deadline_source_user=?, deadline_source_message=?
                WHERE task_id=? AND status IN {_LIVE_SQL}""",
            (value.at, value.source_app, value.source_user, value.source_message, task_id),
        )

    def set_business_deadline(self, task_id: str, deadline: BusinessDeadline) -> bool:
        """For authenticated host routers only; format checks do not authorize users.

        Deadlines can only tighten. In the same transaction all live, same-scope
        descendants inherit the earliest deadline and its unchanged provenance.
        """
        if not isinstance(deadline, BusinessDeadline):
            return False
        try:
            deadline = BusinessDeadline(deadline.at, deadline.source_app, deadline.source_user, deadline.source_message)
        except (TypeError, ValueError, OverflowError):
            return False
        with self._lock:
            self._begin()
            try:
                row = self.db.execute("SELECT * FROM shared_tasks WHERE task_id=?", (task_id,)).fetchone()
                if row is None or row["status"] not in LIVE_STATES:
                    self.db.execute("ROLLBACK")
                    return False
                parent = self._parent_deadline_unlocked(root_id=row["root_id"], chat_id=row["chat_id"],
                                                       parent_task_id=row["parent_task_id"])
                selected = self._earliest_deadline(self._row_deadline(row), parent, deadline)
                self._write_deadline_unlocked(task_id, selected)
                descendants = self.db.execute(
                    """WITH RECURSIVE descendants(task_id) AS (
                        SELECT task_id FROM shared_tasks WHERE parent_task_id=? AND root_id=? AND chat_id=?
                        UNION
                        SELECT t.task_id FROM shared_tasks t JOIN descendants d ON t.parent_task_id=d.task_id
                            WHERE t.root_id=? AND t.chat_id=?
                    ) SELECT t.* FROM shared_tasks t JOIN descendants d ON t.task_id=d.task_id""",
                    (task_id, row["root_id"], row["chat_id"], row["root_id"], row["chat_id"]),
                ).fetchall()
                for child in descendants:
                    if child["status"] in LIVE_STATES:
                        parent_value = self._parent_deadline_unlocked(root_id=child["root_id"], chat_id=child["chat_id"],
                                                                    parent_task_id=child["parent_task_id"])
                        child_value = self._earliest_deadline(self._row_deadline(child), parent_value, selected)
                        self._write_deadline_unlocked(child["task_id"], child_value)
                self.db.execute("COMMIT")
                return True
            except (SharedLedgerError, ValueError):
                self.db.execute("ROLLBACK")
                return False
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def _check_cycle_and_hops_unlocked(
        self,
        *,
        root_id: str,
        parent_task_id: str | None,
        from_bot: str,
        to_bot: str,
        max_hops: int,
        max_depth: int | None = None,
    ) -> None:
        # 1) Total dispatch budget across the entire root task tree.
        total = self.db.execute(
            "SELECT COUNT(1) AS n FROM shared_tasks WHERE root_id=?", (root_id,)
        ).fetchone()["n"]
        if total >= max_hops:
            raise HopLimitExceededError(f"root task {root_id} exceeded max hops ({max_hops})")

        # 2) Active call-stack cycle check & delegation depth: walk ancestors up from parent_task_id.
        # Completed historical nodes are allowed to be revisited (e.g. round-2 review),
        # while active (unreturned) ancestors cannot be re-entered (true deadlock cycle).
        active_stack_bots = {from_bot}
        cur = parent_task_id
        seen_ids: set[str] = set()
        depth = 0
        while cur and cur not in seen_ids:
            seen_ids.add(cur)
            depth += 1
            anc = self.db.execute(
                "SELECT parent_task_id, from_bot, to_bot, status FROM shared_tasks WHERE task_id=?",
                (cur,),
            ).fetchone()
            if anc is None:
                break
            if anc["status"] in LIVE_STATES:
                active_stack_bots.add(anc["from_bot"])
                active_stack_bots.add(anc["to_bot"])
            cur = anc["parent_task_id"]
        if max_depth is not None and depth >= max_depth:
            raise HopLimitExceededError(f"root task {root_id} exceeded max delegation depth ({max_depth})")
        if to_bot in active_stack_bots:
            raise CycleDetectedError(f"active call-stack cycle detected targeting {to_bot}")

    def create_dispatch(
        self,
        *,
        root_id: str,
        parent_task_id: str | None,
        chat_id: str,
        from_bot: str,
        to_bot: str,
        from_agent: str,
        to_agent: str,
        local_child_id: str | None = None,
        dispatch_event_id: str | None = None,
        brief_ref: str = "",
        ack_timeout_s: float = DEFAULT_ACK_TIMEOUT_S,
        exec_ttl_s: float = DEFAULT_EXEC_TTL_S,
        max_hops: int = DEFAULT_MAX_HOPS,
        max_depth: int | None = None,
        task_id: str | None = None,
        business_deadline: BusinessDeadline | None = None,
        now: float | None = None,
    ) -> dict:
        return self._create_dispatch(root_id=root_id, parent_task_id=parent_task_id, chat_id=chat_id, from_bot=from_bot, to_bot=to_bot, from_agent=from_agent, to_agent=to_agent, local_child_id=local_child_id, dispatch_event_id=dispatch_event_id, brief_ref=brief_ref, ack_timeout_s=ack_timeout_s, exec_ttl_s=exec_ttl_s, max_hops=max_hops, max_depth=max_depth, task_id=task_id, business_deadline=business_deadline, now=now)

    def enqueue_dispatch(
        self,
        *,
        root_id: str,
        parent_task_id: str | None,
        chat_id: str,
        from_bot: str,
        to_bot: str,
        from_agent: str,
        to_agent: str,
        local_child_id: str | None = None,
        dispatch_event_id: str | None = None,
        brief_ref: str = "",
        ack_timeout_s: float = DEFAULT_ACK_TIMEOUT_S,
        exec_ttl_s: float = DEFAULT_EXEC_TTL_S,
        max_hops: int = DEFAULT_MAX_HOPS,
        max_depth: int | None = None,
        task_id: str | None = None,
        business_deadline: BusinessDeadline | None = None,
        now: float | None = None,
    ) -> dict:
        """Prepare durable dependencies without taking the remote target slot."""
        if not local_child_id:
            raise SharedLedgerError('queue local child identity required')
        from .root_control import RootControlJournal
        from .task_control import TaskLink
        journal = RootControlJournal.for_shared_path(self.path)
        link = TaskLink(local_child_id, from_bot, chat_id, root_id, root_id,
                        parent_task_id, None, from_bot, dispatch_event_id or 'unpublished')
        with journal.gate(shared_root_id=root_id, chat_id=chat_id):
            if journal.check(link):
                raise SharedLedgerError('queued parent cancelled by owner')
            return self._create_dispatch(root_id=root_id, parent_task_id=parent_task_id, chat_id=chat_id, from_bot=from_bot, to_bot=to_bot, from_agent=from_agent, to_agent=to_agent, local_child_id=local_child_id, dispatch_event_id=dispatch_event_id, brief_ref=brief_ref, ack_timeout_s=ack_timeout_s, exec_ttl_s=exec_ttl_s, max_hops=max_hops, max_depth=max_depth, task_id=task_id, business_deadline=business_deadline, now=now, _queued=True)

    def _create_dispatch(
        self,
        *,
        root_id: str,
        parent_task_id: str | None,
        chat_id: str,
        from_bot: str,
        to_bot: str,
        from_agent: str,
        to_agent: str,
        local_child_id: str | None = None,
        dispatch_event_id: str | None = None,
        brief_ref: str = "",
        ack_timeout_s: float = DEFAULT_ACK_TIMEOUT_S,
        exec_ttl_s: float = DEFAULT_EXEC_TTL_S,
        max_hops: int = DEFAULT_MAX_HOPS,
        max_depth: int | None = None,
        task_id: str | None = None,
        business_deadline: BusinessDeadline | None = None,
        now: float | None = None,
        _queued=False,
    ) -> dict:
        """Atomically enforce cycle guard, hop cap, and (chat_id, to_bot) single-flight lock."""
        if business_deadline is not None:
            if not isinstance(business_deadline, BusinessDeadline):
                raise ValueError("host business deadline metadata required")
            business_deadline = BusinessDeadline(business_deadline.at, business_deadline.source_app,
                                                 business_deadline.source_user, business_deadline.source_message)
        ts = time.time() if now is None else float(now)
        self.sweep_expired(now=ts)
        with self._lock:
            self._begin()
            try:
                if _queued:
                    self._check_uncancelled_unlocked(root_id, chat_id, parent_task_id)
                parent_deadline = self._parent_deadline_unlocked(root_id=root_id, chat_id=chat_id,
                                                                parent_task_id=parent_task_id)
                selected_deadline = self._earliest_deadline(parent_deadline, business_deadline)
                if selected_deadline is not None and selected_deadline.at <= ts:
                    raise SharedLedgerError("business deadline reached before dispatch")
                if parent_task_id is not None and not self.db.execute(
                    f"""SELECT 1 FROM shared_tasks WHERE task_id=? AND root_id=? AND chat_id=?
                        AND status IN {_LIVE_SQL if _queued else _ACTIVE_SQL}""", (parent_task_id, root_id, chat_id),
                ).fetchone():
                    raise SharedLedgerError("direct parent task is not active")
                self._check_cycle_and_hops_unlocked(
                    root_id=root_id,
                    parent_task_id=parent_task_id,
                    from_bot=from_bot,
                    to_bot=to_bot,
                    max_hops=max_hops,
                    max_depth=max_depth,
                )
                busy = self.db.execute(
                    """SELECT task_id, status FROM shared_tasks
                       WHERE chat_id=? AND to_bot=? AND (status IN ('pending','acknowledged','running','waiting_user','waiting_agent','blocked')
                         OR EXISTS (SELECT 1 FROM shared_stop_requests s WHERE s.task_id=shared_tasks.task_id AND s.state='stop_pending'))
                       LIMIT 1""",
                    (chat_id, to_bot),
                ).fetchone()
                if busy is not None and not _queued:
                    raise SingleFlightBusyError(
                        f"target {to_agent} already has active task {busy['task_id']} ({busy['status']}) in this group"
                    )

                tid = (task_id or "").strip().upper()
                if not tid:
                    for _ in range(16):
                        cand = generate_short_task_id()
                        if not self.db.execute("SELECT 1 FROM shared_tasks WHERE task_id=?", (cand,)).fetchone():
                            tid = cand
                            break
                    if not tid:
                        tid = uuid4().hex[:8].upper()

                self.db.execute(
                    """INSERT INTO shared_tasks(
                           task_id, root_id, parent_task_id, chat_id, from_bot, to_bot,
                           from_agent, to_agent, local_child_id, dispatch_message_id, reply_message_id,
                           status, created_at, updated_at, ack_deadline, expires_at,
                           brief_ref, match_source, result_body
                       ) VALUES (?,?,?,?,?,?,?,?,?,NULL,NULL,'pending',?,?,?,?,?,'',NULL)""",
                    (
                        tid,
                        root_id,
                        parent_task_id,
                        chat_id,
                        from_bot,
                        to_bot,
                        from_agent,
                        to_agent,
                        local_child_id,
                        ts,
                        ts,
                        ts + float(ack_timeout_s),
                        ts + float(exec_ttl_s),
                        (brief_ref or "")[:500],
                    ),
                )
                if _queued:
                    self.db.execute("UPDATE shared_tasks SET status='queued',ack_deadline=0,expires_at=0 WHERE task_id=?", (tid,))
                    self.db.execute("INSERT INTO shared_dispatch_enrollments(task_id,source_app_id,local_child_id,state,ack_timeout_s,exec_ttl_s) VALUES (?,?,?,'prepared',?,?)",
                        (tid,from_bot,local_child_id,float(ack_timeout_s),float(exec_ttl_s)))
                if selected_deadline is not None:
                    self._write_deadline_unlocked(tid, selected_deadline)
                if local_child_id and dispatch_event_id:
                    self.db.execute("UPDATE shared_tasks SET dispatch_write_state='not_started',dispatch_event_id=? WHERE task_id=?",
                                    (dispatch_event_id,tid))
                row = dict(self.db.execute("SELECT * FROM shared_tasks WHERE task_id=?", (tid,)).fetchone())
                self.db.execute("COMMIT")
                return row
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def _check_uncancelled_unlocked(self, root, chat, parent):
        ancestors, cur = set(), parent
        while cur:
            if cur in ancestors:
                raise SharedLedgerError('shared parent cycle')
            ancestors.add(cur)
            row = self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?', (cur,)).fetchone()
            if not row or (row['root_id'],row['chat_id']) != (root,chat) or row['status'] not in LIVE_STATES:
                raise SharedLedgerError('shared parent scope or state unproven')
            cur = row['parent_task_id']
        for event in self.db.execute('SELECT selected_task_id FROM shared_cancel_events WHERE root_id=? AND chat_id=?', (root,chat)):
            if event['selected_task_id'] is None or event['selected_task_id'] in ancestors:
                raise SharedLedgerError('shared parent cancelled by owner')

    def _revoke_unsent_unlocked(self, task, stop_state):
        self.db.execute("UPDATE shared_dispatch_enrollments SET state='revoked',evidence_code=? WHERE task_id=?",(stop_state,task))
        if stop_state == 'not_started':
            self.db.execute("UPDATE shared_dispatch_leases SET state='revoked',evidence_code='not_started' WHERE task_id=? AND state='acquired'",(task,))

    def mark_enrolled(self, task_id, *, source_app_id, local_child_id, parent_local_task_id, generation):
        if type(generation) is not int or generation < 1 or not parent_local_task_id:
            return False
        with self._lock:
            self._begin()
            try:
                row=self.db.execute('SELECT * FROM shared_dispatch_enrollments WHERE task_id=?',(task_id,)).fetchone()
                task=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(task_id,)).fetchone()
                valid=bool(row and task and task['status']=='queued'
                    and (row['source_app_id'],row['local_child_id'],task['from_bot'],task['local_child_id'])
                        == (source_app_id,local_child_id,source_app_id,local_child_id)
                    and row['state'] in {'prepared','enrolled'}
                    and (row['parent_local_task_id'] is None or
                        (row['parent_local_task_id'],row['generation']) == (parent_local_task_id,generation)))
                if valid:
                    self.db.execute("UPDATE shared_dispatch_enrollments SET state='enrolled',parent_local_task_id=?,generation=? WHERE task_id=?",
                        (parent_local_task_id,generation,task_id))
                self.db.execute('COMMIT')
                return valid
            except BaseException:
                self.db.execute('ROLLBACK');raise

    def lease(self, task_id):
        with self._lock:
            row=self.db.execute('SELECT * FROM shared_dispatch_leases WHERE task_id=?',(task_id,)).fetchone()
            return dict(row) if row else None

    def _lease_exact_unlocked(self, lease, states):
        if not isinstance(lease, DispatchLease):
            return None
        row=self.db.execute('SELECT * FROM shared_dispatch_leases WHERE task_id=?',(lease.task_id,)).fetchone()
        return row if row and row['state'] in states and all(row[k]==v for k,v in
            ((field,getattr(lease,field)) for field in DispatchLease.__dataclass_fields__)) else None

    def local_child_for_lease(self, lease):
        with self._lock:
            row=self._lease_exact_unlocked(lease,{'acquired','sending','sent','unknown'})
            if row is None: return None
            task=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(lease.task_id,)).fetchone()
            enrollment=self.db.execute('SELECT * FROM shared_dispatch_enrollments WHERE task_id=?',(lease.task_id,)).fetchone()
            if not task or not enrollment or (task['from_bot'],task['chat_id'],task['to_bot'],task['local_child_id']) != (
                    lease.source_app_id,lease.chat_id,lease.to_bot,enrollment['local_child_id']):
                return None
            return task['local_child_id']

    def claim_queued(self, *, source_app_id, owner_instance, now):
        """Public standalone selection retains its original strict lease contract."""
        return self._claim_queued(source_app_id=source_app_id,owner_instance=owner_instance,now=now)

    def _claim_queued(self, *, source_app_id, owner_instance, now, eligible_task_ids=None):
        """An optional host-only filter never changes the global per-target FIFO head."""
        if not source_app_id or not owner_instance or not math.isfinite(float(now)):
            return None
        from .root_control import RootControlJournal
        from .task_control import TaskLink
        journal=RootControlJournal.for_shared_path(self.path)
        if journal.active_scope() is not None:
            raise SharedLedgerError('queue scan must precede all root gates')
        self.sweep_expired(now=now)
        with self._lock:
            candidates=[dict(r) for r in self.db.execute("""SELECT t.* FROM shared_tasks t JOIN shared_dispatch_enrollments e USING(task_id)
                WHERE t.status='queued' AND e.state='enrolled' AND t.from_bot=? ORDER BY t.created_at,t.task_id""",(source_app_id,)).fetchall()]
        for row in candidates:
            if eligible_task_ids is not None and row['task_id'] not in eligible_task_ids:
                continue
            link=TaskLink(row['local_child_id'],source_app_id,row['chat_id'],row['root_id'],row['root_id'],
                          row['task_id'],row['parent_task_id'],source_app_id,row['dispatch_event_id'] or 'unpublished')
            with journal.gate(shared_root_id=row['root_id'],chat_id=row['chat_id']):
                if journal.check(link): continue
                with self._lock:
                    self._begin()
                    try:
                        current=self.db.execute("""SELECT t.*,e.ack_timeout_s,e.exec_ttl_s FROM shared_tasks t
                            JOIN shared_dispatch_enrollments e USING(task_id) WHERE t.task_id=? AND t.status='queued'
                            AND e.state='enrolled' AND e.source_app_id=?""",(row['task_id'],source_app_id)).fetchone()
                        if not current:
                            self.db.execute('COMMIT');continue
                        try:
                            self._check_uncancelled_unlocked(current['root_id'],current['chat_id'],current['parent_task_id'])
                            deadline=self._earliest_deadline(self._row_deadline(current),self._parent_deadline_unlocked(
                                root_id=current['root_id'],chat_id=current['chat_id'],parent_task_id=current['parent_task_id']))
                        except SharedLedgerError:
                            self.db.execute('COMMIT');continue
                        if deadline and deadline.at <= now:
                            self._write_deadline_unlocked(current['task_id'],deadline)
                            self._expire_task_unlocked(current['task_id'],now)
                            self.db.execute('COMMIT');continue
                        earlier=self.db.execute("""SELECT t.task_id FROM shared_tasks t JOIN shared_dispatch_enrollments e USING(task_id)
                            WHERE t.chat_id=? AND t.to_bot=? AND t.status='queued' AND e.state='enrolled'
                            ORDER BY t.created_at,t.task_id LIMIT 1""",(current['chat_id'],current['to_bot'])).fetchone()
                        busy=self.db.execute(f"""SELECT 1 FROM shared_tasks t WHERE t.chat_id=? AND t.to_bot=?
                            AND (t.status IN {_ACTIVE_SQL} OR EXISTS (SELECT 1 FROM shared_stop_requests s WHERE s.task_id=t.task_id AND s.state='stop_pending')
                            OR EXISTS (SELECT 1 FROM shared_dispatch_leases l WHERE l.task_id=t.task_id AND l.state IN ('sending','unknown')
                                AND NOT EXISTS (SELECT 1 FROM shared_stop_requests s WHERE s.task_id=t.task_id AND s.state='stopped'))) LIMIT 1""",
                            (current['chat_id'],current['to_bot'])).fetchone()
                        if busy or not earlier or earlier['task_id'] != current['task_id']:
                            self.db.execute('COMMIT');continue
                        lease=DispatchLease(current['task_id'],source_app_id,owner_instance,uuid4().hex,current['chat_id'],current['to_bot'])
                        previous=self.lease(current['task_id'])
                        if previous:
                            if previous['state']!='revoked':
                                self.db.execute('COMMIT');continue
                            self.db.execute('INSERT OR IGNORE INTO shared_dispatch_lease_history VALUES (?,?)',
                                (previous['token'],json.dumps(previous,sort_keys=True)))
                            self.db.execute('DELETE FROM shared_dispatch_leases WHERE task_id=?',(current['task_id'],))
                        self.db.execute("INSERT INTO shared_dispatch_leases(task_id,source_app_id,owner_instance,token,chat_id,to_bot,state,acquired_at) VALUES (?,?,?,?,?,?,'acquired',?)",
                            (*tuple(getattr(lease,k) for k in DispatchLease.__dataclass_fields__),now))
                        self.db.execute("UPDATE shared_tasks SET status='pending',updated_at=?,ack_deadline=?,expires_at=? WHERE task_id=?",
                            (now,now+current['ack_timeout_s'],now+current['exec_ttl_s'],current['task_id']))
                        self.db.execute('COMMIT')
                        return lease
                    except BaseException:
                        self.db.execute('ROLLBACK');raise
        return None

    def _transition_lease(self, lease, *, expected, state, message_id=None, evidence_code=''):
        with self._lock:
            self._begin()
            try:
                row=self._lease_exact_unlocked(lease,expected)
                task=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(lease.task_id,)).fetchone() if row else None
                valid=bool(row and task and (task['from_bot'],task['chat_id'],task['to_bot']) ==
                    (lease.source_app_id,lease.chat_id,lease.to_bot))
                if state=='sending':
                    valid=bool(valid and task['status'] in ACTIVE_STATES and task['dispatch_event_id']
                        and task['dispatch_write_state']=='not_started'
                        and (task['business_deadline'] is None or task['business_deadline'] > time.time()))
                if valid:
                    self.db.execute('UPDATE shared_dispatch_leases SET state=?,message_id=?,evidence_code=? WHERE task_id=?',
                        (state,message_id,evidence_code,lease.task_id))
                    if state=='sending':
                        self.db.execute("UPDATE shared_tasks SET dispatch_write_state='started' WHERE task_id=?",(lease.task_id,))
                    elif state=='sent':
                        self.db.execute('UPDATE shared_tasks SET dispatch_message_id=?,updated_at=? WHERE task_id=?',
                            (message_id,time.time(),lease.task_id))
                self.db.execute('COMMIT')
                return valid
            except BaseException:
                self.db.execute('ROLLBACK');raise

    def begin_dispatch_send(self, lease):
        return self._transition_lease(lease,expected={'acquired'},state='sending',evidence_code='first_byte_authorized')

    def finish_dispatch_send(self, lease, *, message_id):
        if not message_id: return False
        return self._transition_lease(lease,expected={'sending'},state='sent',message_id=message_id,evidence_code='receipt')

    def unknown_dispatch_send(self, lease, *, evidence_code):
        return self._transition_lease(lease,expected={'sending'},state='unknown',evidence_code=evidence_code)

    def _recover_dispatch_receipt(self, lease, *, owner_instance, message_id):
        """Exclusive source startup binds a proven local receipt, without writer reuse."""
        if not owner_instance or not message_id: return False
        with self._lock:
            self._begin()
            try:
                saved=self._lease_exact_unlocked(lease,{'sending'})
                task=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(lease.task_id,)).fetchone() if saved else None
                if not task or task['from_bot']!=lease.source_app_id or task['dispatch_message_id'] not in {None,message_id}:
                    self.db.execute('COMMIT');return False
                self.db.execute('INSERT OR IGNORE INTO shared_dispatch_lease_history VALUES (?,?)',
                    (saved['token'],json.dumps(dict(saved),sort_keys=True)))
                self.db.execute("UPDATE shared_dispatch_leases SET owner_instance=?,state='sent',message_id=?,evidence_code='source_receipt_recovered' WHERE task_id=?",
                    (owner_instance,message_id,lease.task_id))
                self.db.execute('UPDATE shared_tasks SET dispatch_message_id=? WHERE task_id=?',(message_id,lease.task_id))
                self.db.execute('COMMIT');return True
            except BaseException:
                self.db.execute('ROLLBACK');raise

    def _defer_before_first_byte(self, lease):
        """Only the actual source guard's refusal proves an unwritten send."""
        with self._lock:
            self._begin()
            try:
                saved=self._lease_exact_unlocked(lease,{'acquired','sending'})
                row=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(lease.task_id,)).fetchone() if saved else None
                if not row or row['dispatch_message_id']:
                    self.db.execute('COMMIT');return False
                self.db.execute("UPDATE shared_dispatch_leases SET state='revoked',evidence_code='writer_not_started' WHERE task_id=?",(lease.task_id,))
                self.db.execute("UPDATE shared_tasks SET dispatch_write_state='not_started' WHERE task_id=?",(lease.task_id,))
                if row['status'] in ACTIVE_STATES:
                    self.db.execute("UPDATE shared_tasks SET status='queued',ack_deadline=0,expires_at=0 WHERE task_id=?",(lease.task_id,))
                else:
                    self.db.execute("UPDATE shared_stop_requests SET state='not_started',evidence_code='writer_not_started' WHERE task_id=? AND state='stop_pending'",(lease.task_id,))
                self.db.execute('COMMIT');return True
            except BaseException:
                self.db.execute('ROLLBACK');raise

    def _reply_eligible_unlocked(self, row):
        if row['status']=='queued': return False
        lease=self.db.execute('SELECT state FROM shared_dispatch_leases WHERE task_id=?',(row['task_id'],)).fetchone()
        return lease is None or (lease['state']=='sent' and bool(row['dispatch_message_id']))

    def authorize_dispatch_write(self, link, *, event_id):
        """Durable source proof before an existing strict dispatch's first byte."""
        from .root_control import RootControlJournal
        journal=RootControlJournal.for_shared_path(self.path)
        if not journal.held(shared_root_id=link.shared_root_id,chat_id=link.chat_id):
            raise SharedLedgerError('dispatch proof requires original root gate')
        with self._lock:
            self._begin()
            try:
                row=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(link.shared_task_id,)).fetchone()
                if (not row or (row['root_id'],row['chat_id'],row['from_bot'],row['local_child_id'],row['dispatch_event_id']) !=
                        (link.shared_root_id,link.chat_id,link.app_id,link.local_task_id,event_id)
                        or row['status'] not in ACTIVE_STATES
                        or (row['business_deadline'] is not None and row['business_deadline'] <= time.time())
                        or row['dispatch_write_state'] not in {'not_started','started'}):
                    raise SharedLedgerError('original dispatch write proof unverified')
                self.db.execute("UPDATE shared_tasks SET dispatch_write_state='started' WHERE task_id=?",(row['task_id'],))
                self.db.execute('COMMIT')
            except BaseException:
                if self.db.in_transaction:self.db.execute('ROLLBACK')
                raise

    def bind_dispatch_message(self, *, local_child_id: str | None = None, task_id: str | None = None, message_id: str) -> bool:
        if not message_id:
            return False
        with self._lock:
            self._begin()
            try:
                if task_id:
                    cur = self.db.execute(
                        "UPDATE shared_tasks SET dispatch_message_id=?, updated_at=? WHERE task_id=?",
                        (message_id, time.time(), task_id),
                    )
                elif local_child_id:
                    cur = self.db.execute(
                        "UPDATE shared_tasks SET dispatch_message_id=?, updated_at=? WHERE local_child_id=?",
                        (message_id, time.time(), local_child_id),
                    )
                else:
                    self.db.execute("ROLLBACK")
                    return False
                self.db.execute("COMMIT")
                return cur.rowcount > 0
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def acknowledge(self, task_id: str, *, now: float | None = None) -> bool:
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                row=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(task_id,)).fetchone()
                if row is not None and not self._reply_eligible_unlocked(row):
                    self.db.execute('COMMIT');return False
                cur = self.db.execute(
                    """UPDATE shared_tasks SET status='acknowledged', updated_at=? WHERE task_id=? AND status='pending'
                       AND (business_deadline IS NULL OR business_deadline > ?)""",
                    (ts, task_id, ts),
                )
                self.db.execute("COMMIT")
                return cur.rowcount == 1
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def acknowledge_reaction(
        self, *, message_id: str, from_bot: str, to_bot: str,
        action_time: float, now: float | None = None,
    ) -> bool:
        """Atomically acknowledge an OK from the exact target, before any business deadline."""
        try:
            action_ts = float(action_time)
            ts = time.time() if now is None else float(now)
        except (TypeError, ValueError, OverflowError):
            return False
        if not math.isfinite(action_ts) or not math.isfinite(ts):
            return False
        with self._lock:
            self._begin()
            try:
                cur = self.db.execute(
                    """UPDATE shared_tasks SET status='acknowledged', updated_at=?
                       WHERE dispatch_message_id=? AND from_bot=? AND to_bot=?
                         AND status='pending' AND created_at <= ? AND ? <= ?
                         AND (business_deadline IS NULL OR business_deadline > ?)""",
                    (ts, message_id, from_bot, to_bot, action_ts, action_ts, ts, ts),
                )
                self.db.execute("COMMIT")
                return cur.rowcount == 1
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def _set_active_state(self, task_id, *, status, reason, now):
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                cur = self.db.execute(
                    f"""UPDATE shared_tasks SET status=?, waiting_reason=?, updated_at=?
                        WHERE task_id=? AND status IN {_ACTIVE_SQL}
                        AND (business_deadline IS NULL OR business_deadline > ?)""",
                    (status, reason, ts, task_id, ts),
                )
                self.db.execute("COMMIT")
                return cur.rowcount == 1
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def set_waiting(self, task_id: str, *, kind: str, reason: str, now: float | None = None) -> bool:
        if kind not in {"waiting_user", "waiting_agent"} or not isinstance(reason, str) or not reason.strip():
            return False
        return self._set_active_state(task_id, status=kind, reason=reason, now=now)

    def set_blocked(self, task_id: str, *, reason: str, now: float | None = None) -> bool:
        if not isinstance(reason, str) or not reason.strip():
            return False
        return self._set_active_state(task_id, status="blocked", reason=reason, now=now)

    def set_peer_execution_block(self, task_id: str, *, root_id: str, chat_id: str,
                                 from_bot: str, to_bot: str, dispatch_message_id: str,
                                 reason: str, now: float | None = None) -> bool:
        """Apply a host obstacle only to the exact still-active dispatched peer.

        Attribution and status are checked by the same UPDATE, including after
        another connection changes the dispatch binding. Repeated facts are idle.
        """
        values = (task_id, root_id, chat_id, from_bot, to_bot, dispatch_message_id, reason)
        if not all(isinstance(value, str) and value.strip() for value in values):
            return False
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                cur = self.db.execute(
                    f"""UPDATE shared_tasks SET status='blocked', waiting_reason=?, updated_at=?
                        WHERE task_id=? AND root_id=? AND chat_id=? AND from_bot=? AND to_bot=?
                          AND dispatch_message_id=? AND status IN {_ACTIVE_SQL}
                          AND (business_deadline IS NULL OR business_deadline > ?)
                          AND NOT (status='blocked' AND waiting_reason=?)""",
                    (reason, ts, task_id, root_id, chat_id, from_bot, to_bot,
                     dispatch_message_id, ts, reason),
                )
                self.db.execute('COMMIT')
                return cur.rowcount == 1
            except BaseException:
                self.db.execute('ROLLBACK')
                raise

    def mark_running(self, task_id: str, *, extend_ttl_s: float | None = None, now: float | None = None) -> bool:
        """Start/resume active work; the legacy TTL argument never changes a deadline."""
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                row=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(task_id,)).fetchone()
                if row is not None and not self._reply_eligible_unlocked(row):
                    self.db.execute('COMMIT');return False
                cur = self.db.execute(
                    f"""UPDATE shared_tasks SET status='running', waiting_reason='', updated_at=?,
                        last_activity_at=?, health_state='healthy', health_reason='recent_activity'
                        WHERE task_id=? AND status IN {_ACTIVE_SQL}
                        AND (business_deadline IS NULL OR business_deadline > ?)""",
                    (ts, ts, task_id, ts),
                )
                self.db.execute("COMMIT")
                return cur.rowcount == 1
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def heartbeat(self, task_id: str, *, extend_ttl_s: float = DEFAULT_EXEC_TTL_S, now: float | None = None) -> bool:
        """Record activity only, preserving waiting/blocked status and deadlines."""
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                row=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(task_id,)).fetchone()
                if row is not None and not self._reply_eligible_unlocked(row):
                    self.db.execute('COMMIT');return False
                cur = self.db.execute(
                    f"""UPDATE shared_tasks SET last_activity_at=?, health_state='healthy', health_reason='recent_activity'
                        WHERE task_id=? AND status IN {_ACTIVE_SQL}
                        AND (business_deadline IS NULL OR business_deadline > ?)""",
                    (ts, task_id, ts),
                )
                self.db.execute("COMMIT")
                return cur.rowcount == 1
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def cancel(self, task_id: str, *, now: float | None = None) -> bool:
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                row=self.db.execute('SELECT * FROM shared_tasks WHERE task_id=?',(task_id,)).fetchone()
                if row and row['status'] in LIVE_STATES:
                    self._revoke_unsent_unlocked(task_id,self._dispatch_stop_state(row))
                cur = self.db.execute(
                    """UPDATE shared_tasks SET status='cancelled', terminal_reason='cancelled', updated_at=?
                       WHERE task_id=? AND status IN ('queued','pending','acknowledged','running','waiting_user','waiting_agent','blocked')""",
                    (ts, task_id),
                )
                self.db.execute("COMMIT")
                return cur.rowcount == 1
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def timed_out_tasks(self, *, from_bot: str) -> list[dict]:
        """Return durable timeout facts for the owning application's local children.

        Another runtime or reply matcher may have committed the transition;
        consumption must not depend on which connection first swept it.
        """
        with self._lock:
            rows = self.db.execute(
                """SELECT * FROM shared_tasks
                   WHERE status='timed_out' AND from_bot=? AND local_child_id IS NOT NULL
                   ORDER BY created_at, task_id""",
                (from_bot,),
            ).fetchall()
            return [dict(row) for row in rows]

    def get(self, task_id: str) -> dict | None:
        with self._lock:
            row = self.db.execute("SELECT * FROM shared_tasks WHERE task_id=?", (task_id,)).fetchone()
            return dict(row) if row else None

    def find_by_dispatch_message(self, message_id: str) -> dict | None:
        if not message_id:
            return None
        with self._lock:
            row = self.db.execute(
                "SELECT * FROM shared_tasks WHERE dispatch_message_id=? ORDER BY rowid DESC LIMIT 1",
                (message_id,),
            ).fetchone()
            return dict(row) if row else None

    def find_by_local_child(self, local_child_id: str, *, from_bot: str | None = None) -> dict | None:
        if not local_child_id:
            return None
        with self._lock:
            if from_bot:
                row = self.db.execute(
                    "SELECT * FROM shared_tasks WHERE local_child_id=? AND from_bot=? ORDER BY rowid DESC LIMIT 1",
                    (local_child_id, from_bot),
                ).fetchone()
            else:
                row = self.db.execute(
                    "SELECT * FROM shared_tasks WHERE local_child_id=? ORDER BY rowid DESC LIMIT 1",
                    (local_child_id,),
                ).fetchone()
            return dict(row) if row else None

    def is_cancelled_or_terminal(self, task_id: str, *, now: float | None = None) -> bool:
        """Admission must honor a reached deadline even before the next sweep."""
        ts = time.time() if now is None else float(now)
        row = self.get(task_id)
        return row is not None and (
            row["status"] in TERMINAL_STATES
            or (row["business_deadline"] is not None and row["business_deadline"] <= ts)
        )

    def _reply_reference_unlocked(self, *, chat_id, from_bot, to_agent, parent_id, text, to_bot=None):
        # Strict fail-closed correlation: reject parent-vs-tag conflicts and multi-tag ambiguity.
        parent_row = None
        if parent_id:
            parent_row = self.db.execute(
                """SELECT * FROM shared_tasks
                   WHERE chat_id=? AND from_bot=? AND to_agent=? AND dispatch_message_id=?
                   AND (? IS NULL OR to_bot=?) LIMIT 1""",
                (chat_id, from_bot, to_agent, parent_id, to_bot, to_bot),
            ).fetchone()
        tag_rows = []
        for tid in extract_short_task_ids(text):
            row = self.db.execute(
                """SELECT * FROM shared_tasks
                   WHERE task_id=? AND chat_id=? AND from_bot=? AND to_agent=?
                   AND (? IS NULL OR to_bot=?) LIMIT 1""",
                (tid, chat_id, from_bot, to_agent, to_bot, to_bot),
            ).fetchone()
            if row is not None:
                tag_rows.append(row)
        if parent_row is not None:
            if any(r["task_id"] != parent_row["task_id"] for r in tag_rows):
                return None, "conflict"
            return parent_row, "parent_id"
        if len(tag_rows) == 1:
            return tag_rows[0], "task_id"
        if len(tag_rows) > 1:
            return None, "ambiguous"
        return None, ""

    def has_matching_parent_dispatch(
        self,
        *,
        chat_id: str,
        from_bot: str,
        to_agent: str,
        parent_id: str | None,
        to_bot: str | None = None,
    ) -> bool:
        """Return True when `parent_id` directly quotes an active eligible dispatch to this peer."""
        if not parent_id:
            return False
        with self._lock:
            row = self.db.execute(
                """SELECT * FROM shared_tasks
                   WHERE chat_id=? AND from_bot=? AND to_agent=? AND dispatch_message_id=?
                   AND (? IS NULL OR to_bot=?) LIMIT 1""",
                (chat_id, from_bot, to_agent, parent_id, to_bot, to_bot),
            ).fetchone()
            return row is not None and row["status"] in ACTIVE_STATES and self._reply_eligible_unlocked(row)

    def reply_references_terminal_task(self, *, chat_id, from_bot, to_agent, parent_id, text, to_bot=None) -> bool:
        """Keep a dropped late result from falling through into new peer admission."""
        with self._lock:
            row, _ = self._reply_reference_unlocked(
                chat_id=chat_id, from_bot=from_bot, to_agent=to_agent,
                parent_id=parent_id, text=text, to_bot=to_bot,
            )
            return row is not None and (row["status"] in TERMINAL_STATES or not self._reply_eligible_unlocked(row))

    @contextmanager
    def reply_guard(self, *, chat_id, from_bot, to_agent, parent_id, text, to_bot=None, **unused):
        with self._lock:
            self.db.execute('BEGIN')
            try:
                candidate,_=self._reply_reference_unlocked(chat_id=chat_id,from_bot=from_bot,
                    to_agent=to_agent,parent_id=parent_id,text=text,to_bot=to_bot)
            finally:self.db.execute('COMMIT')
        if candidate is None:
            yield None
            return
        from .root_control import RootControlJournal
        journal=RootControlJournal.for_shared_path(self.path)
        with journal.gate(shared_root_id=candidate['root_id'],chat_id=candidate['chat_id']):
            yield candidate

    def match_reply(
        self,
        *,
        chat_id: str,
        from_bot: str,
        to_agent: str,
        parent_id: str | None,
        text: str,
        reply_message_id: str,
        sender_open_id: str = "",
        reply_kind: str = "result",
        to_bot: str | None = None,
        now: float | None = None,
    ) -> dict | None:
        params = dict(chat_id=chat_id, from_bot=from_bot, to_agent=to_agent, parent_id=parent_id,
            text=text, reply_message_id=reply_message_id, sender_open_id=sender_open_id,
            reply_kind=reply_kind, to_bot=to_bot, now=now)
        self.sweep_expired(now=now)
        with self._lock:
            self.db.execute('BEGIN')
            try:
                candidate, _ = self._reply_reference_unlocked(chat_id=chat_id, from_bot=from_bot,
                    to_agent=to_agent, parent_id=parent_id, text=text, to_bot=to_bot)
            finally:
                self.db.execute('COMMIT')
        if candidate is None:
            return self._match_reply_locked(**params)
        from .root_control import RootControlJournal
        from .task_control import TaskLink
        journal = RootControlJournal.for_shared_path(self.path)
        link = TaskLink(candidate['local_child_id'] or candidate['task_id'], candidate['from_bot'],
            candidate['chat_id'], candidate['root_id'], candidate['root_id'], candidate['task_id'],
            candidate['parent_task_id'], candidate['from_bot'], candidate['dispatch_message_id'] or 'unpublished')
        with journal.gate(shared_root_id=link.shared_root_id, chat_id=link.chat_id):
            reason = journal.check(link)
            return self._match_reply_locked(**params, control_reason=reason, expected_task=candidate['task_id'])

    def _match_reply_locked(
        self,
        *,
        chat_id: str,
        from_bot: str,
        to_agent: str,
        parent_id: str | None,
        text: str,
        reply_message_id: str,
        sender_open_id: str = "",
        reply_kind: str = "result",
        to_bot: str | None = None,
        now: float | None = None,
        control_reason=None, expected_task=None,
    ) -> dict | None:
        """Fail-closed reply attribution: parent_id -> short task_id -> unmatched (NEVER guesses!).

        Drops late replies to terminal (`done`/`failed`/`timed_out`/`cancelled`) tasks.
        """
        if reply_kind not in {"result", "failed"} or not reply_message_id:
            return None
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                matched, match_source = self._reply_reference_unlocked(
                    chat_id=chat_id, from_bot=from_bot, to_agent=to_agent,
                    parent_id=parent_id, text=text, to_bot=to_bot,
                )
                if matched is not None and expected_task is not None and matched['task_id'] != expected_task:
                    raise SharedLedgerError('reply root binding changed')
                if matched is not None and (control_reason or
                        (matched['status']=='timed_out' and self._row_deadline(matched))):
                    self.db.execute('INSERT OR IGNORE INTO shared_late_results VALUES (?,?,?,?,?,?)',
                        (matched['task_id'], reply_message_id, reply_kind, text,
                         control_reason or 'business_deadline', ts))
                    self.db.execute('COMMIT')
                    return {**dict(matched), 'audit_only':True} if matched['local_child_id'] else None
                # A host may commit a tighter deadline between the preliminary
                # sweep and this transaction. Recheck under the result write lock.
                if (matched is not None and matched["status"] in ACTIVE_STATES
                        and matched["business_deadline"] is not None and matched["business_deadline"] <= ts):
                    self._expire_task_unlocked(matched['task_id'], ts)
                    self.db.execute("COMMIT")
                    return None
                if matched is not None and matched["status"] in TERMINAL_STATES:
                    self.db.execute("COMMIT")
                    return None  # Late replies never mutate a terminal task.

                if matched is not None and not self._reply_eligible_unlocked(matched):
                    self.db.execute("INSERT INTO unmatched_replies(chat_id,message_id,sender_open_id,peer_alias,parent_id,reason,created_at) VALUES (?,?,?,?,?,?,?)",
                        (chat_id,reply_message_id,sender_open_id,to_agent,parent_id,'not_dispatched',ts))
                    self.db.execute('COMMIT')
                    return None

                # Existence of queued LIVE work requires audit, never attribution.
                if matched is None:
                    has_active = self.db.execute(
                        f"""SELECT 1 FROM shared_tasks
                           WHERE chat_id=? AND from_bot=? AND to_agent=? AND status IN {_LIVE_SQL}
                           LIMIT 1""",
                        (chat_id, from_bot, to_agent),
                    ).fetchone()
                    if has_active is not None:
                        self.db.execute(
                            """INSERT INTO unmatched_replies(chat_id, message_id, sender_open_id, peer_alias, parent_id, reason, created_at)
                               VALUES (?,?,?,?,?,?,?)""",
                            (chat_id, reply_message_id, sender_open_id, to_agent, parent_id, "unmatched", ts),
                        )
                    self.db.execute("COMMIT")
                    return None

                if self.db.execute(
                    "SELECT 1 FROM peer_progress WHERE task_id=? AND message_id=?",
                    (matched["task_id"], reply_message_id),
                ).fetchone():
                    self.db.execute("COMMIT")
                    return None  # An observed message cannot be retyped into a result.
                self.db.execute(
                    """UPDATE shared_tasks
                       SET status=?, terminal_reason=?, reply_message_id=?, match_source=?, result_body=?, updated_at=?
                       WHERE task_id=? AND status IN ('pending','acknowledged','running','waiting_user','waiting_agent','blocked')""",
                    ("done" if reply_kind == "result" else "failed", reply_kind, reply_message_id, match_source, text, ts, matched["task_id"]),
                )
                updated = dict(self.db.execute("SELECT * FROM shared_tasks WHERE task_id=?", (matched["task_id"],)).fetchone())
                self.db.execute("COMMIT")
                return updated
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def record_peer_progress(
        self, *, chat_id: str, from_bot: str, to_agent: str, parent_id: str | None,
        text: str, reply_message_id: str, kind: str | None, body: str,
        sender_open_id: str = "", to_bot: str | None = None, now: float | None = None,
    ) -> dict | None:
        """Save exact attributed evidence once; never finish or authorize a task."""
        if kind not in {None, "ack", "running", "waiting_user", "waiting_agent", "blocked"} or not reply_message_id:
            return None
        ts = time.time() if now is None else float(now)
        self.sweep_expired(now=ts)
        params=dict(chat_id=chat_id,from_bot=from_bot,to_agent=to_agent,parent_id=parent_id,
            text=text,reply_message_id=reply_message_id,kind=kind,body=body,
            sender_open_id=sender_open_id,to_bot=to_bot,now=ts)
        with self.reply_guard(**params) as candidate:
            reason=None
            if candidate is not None:
                from .root_control import RootControlJournal
                from .task_control import TaskLink
                link=TaskLink(candidate['local_child_id'] or candidate['task_id'],candidate['from_bot'],
                    candidate['chat_id'],candidate['root_id'],candidate['root_id'],candidate['task_id'],
                    candidate['parent_task_id'],candidate['from_bot'],candidate['dispatch_message_id'] or 'unpublished')
                reason=RootControlJournal.for_shared_path(self.path).check(link)
            return self._record_peer_progress_locked(**params,control_reason=reason,
                expected_task=candidate['task_id'] if candidate is not None else None)

    def _record_peer_progress_locked(
        self, *, chat_id, from_bot, to_agent, parent_id, text, reply_message_id, kind, body,
        sender_open_id, to_bot, now, control_reason=None, expected_task=None,
    ):
        ts=now
        with self._lock:
            self._begin()
            try:
                matched, _ = self._reply_reference_unlocked(
                    chat_id=chat_id, from_bot=from_bot, to_agent=to_agent,
                    parent_id=parent_id, text=text, to_bot=to_bot,
                )
                if matched is not None and expected_task is not None and matched['task_id'] != expected_task:
                    raise SharedLedgerError('progress root binding changed')
                if matched is not None and control_reason:
                    self.db.execute('INSERT OR IGNORE INTO peer_progress(task_id,message_id,kind,body,created_at) VALUES (?,?,?,?,?)',
                        (matched['task_id'],reply_message_id,kind,body,ts))
                    self.db.execute('COMMIT')
                    return None  # Real evidence cannot supersede the durable host fence.
                if matched is None:
                    if self.db.execute(
                        f"SELECT 1 FROM shared_tasks WHERE chat_id=? AND from_bot=? AND to_agent=? AND status IN {_LIVE_SQL}",
                        (chat_id, from_bot, to_agent),
                    ).fetchone():
                        self.db.execute(
                            """INSERT INTO unmatched_replies(chat_id,message_id,sender_open_id,peer_alias,parent_id,reason,created_at)
                               VALUES (?,?,?,?,?,?,?)""",
                            (chat_id, reply_message_id, sender_open_id, to_agent, parent_id, "unmatched", ts),
                        )
                    self.db.execute("COMMIT")
                    return None
                if matched["status"] not in ACTIVE_STATES or not self._reply_eligible_unlocked(matched):
                    self.db.execute("COMMIT")
                    return None
                if matched["business_deadline"] is not None and matched["business_deadline"] <= ts:
                    self._expire_task_unlocked(matched['task_id'], ts)
                    self.db.execute("COMMIT")
                    return None
                inserted = self.db.execute(
                    "INSERT OR IGNORE INTO peer_progress(task_id,message_id,kind,body,created_at) VALUES (?,?,?,?,?)",
                    (matched["task_id"], reply_message_id, kind, body, ts),
                )
                if inserted.rowcount == 1:
                    status, reason = matched["status"], matched["waiting_reason"]
                    if kind == "ack" and status == "pending":
                        status = "acknowledged"
                    elif kind in {"waiting_user", "waiting_agent", "blocked"}:
                        status, reason = kind, body
                    elif kind == "running":
                        status, reason = "running", ""
                    health = "attention" if kind in {None, "blocked"} else "healthy"
                    health_reason = "peer_message_unclassified" if kind is None else "peer_activity_observed"
                    self.db.execute(
                        """UPDATE shared_tasks SET status=?,waiting_reason=?,updated_at=?,last_activity_at=?,
                           health_state=?,health_reason=? WHERE task_id=?""",
                        (status, reason, ts, ts, health, health_reason, matched["task_id"]),
                    )
                updated = dict(self.db.execute("SELECT * FROM shared_tasks WHERE task_id=?", (matched["task_id"],)).fetchone())
                self.db.execute("COMMIT")
                return updated
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def list_unmatched(self, *, chat_id: str | None = None) -> list[dict]:
        with self._lock:
            if chat_id:
                rows = self.db.execute(
                    "SELECT * FROM unmatched_replies WHERE chat_id=? ORDER BY id DESC", (chat_id,)
                ).fetchall()
            else:
                rows = self.db.execute("SELECT * FROM unmatched_replies ORDER BY id DESC").fetchall()
            return [dict(r) for r in rows]

    # --- Cross-app safe global bot roster (app_id-keyed; NEVER stores open_id) ---

    def upsert_roster_entry(
        self,
        app_id: str,
        *,
        display_name: str,
        default_alias: str,
        chat_ids: list[str] | tuple[str, ...] = (),
        profile_json: str | None = None,
        is_local_gateway: bool | None = None,
        now: float | None = None,
    ) -> dict:
        aid = (app_id or "").strip()
        if not aid or aid.startswith("ou_"):
            raise SharedLedgerError("global app_id required for shared_bot_roster (never open_id)")
        disp = (display_name or "").strip() or (default_alias or "").strip() or aid
        alias = (default_alias or "").strip() or disp
        incoming_chats = {c.strip() for c in (chat_ids or ()) if isinstance(c, str) and c.strip()}
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                old = self.db.execute(
                    "SELECT * FROM shared_bot_roster WHERE app_id=?", (aid,)
                ).fetchone()
                merged_chats = set(incoming_chats)
                old_profile = ""
                old_local = 0
                if old:
                    old_profile = str(old["profile_json"] or "")
                    old_local = int(old["is_local_gateway"] or 0)
                    try:
                        merged_chats.update(json.loads(old["chat_ids"] or "[]"))
                    except ValueError:
                        pass
                final_profile = old_profile if profile_json is None else str(profile_json)
                final_local = old_local if is_local_gateway is None else (1 if is_local_gateway else 0)
                chats_json = json.dumps(sorted(merged_chats), ensure_ascii=False)
                self.db.execute(
                    """INSERT INTO shared_bot_roster(
                           app_id, display_name, default_alias, chat_ids, profile_json, is_local_gateway, updated_at
                       )
                       VALUES (?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT(app_id) DO UPDATE SET
                           display_name=excluded.display_name,
                           default_alias=excluded.default_alias,
                           chat_ids=excluded.chat_ids,
                           profile_json=excluded.profile_json,
                           is_local_gateway=excluded.is_local_gateway,
                           updated_at=excluded.updated_at""",
                    (aid, disp, alias, chats_json, final_profile, final_local, ts),
                )
                row = dict(self.db.execute("SELECT * FROM shared_bot_roster WHERE app_id=?", (aid,)).fetchone())
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
        row["chat_ids"] = json.loads(row["chat_ids"] or "[]")
        try:
            row["profile"] = json.loads(row.get("profile_json") or "{}") if row.get("profile_json") else {}
        except ValueError:
            row["profile"] = {}
        row["is_local_gateway"] = bool(row.get("is_local_gateway"))
        return row

    def list_roster(self, *, chat_id: str | None = None) -> list[dict]:
        with self._lock:
            rows = [
                dict(r)
                for r in self.db.execute(
                    "SELECT * FROM shared_bot_roster ORDER BY updated_at DESC, app_id ASC"
                ).fetchall()
            ]
        out: list[dict] = []
        for row in rows:
            try:
                chats = json.loads(row.get("chat_ids") or "[]")
            except ValueError:
                chats = []
            row["chat_ids"] = chats
            try:
                row["profile"] = json.loads(row.get("profile_json") or "{}") if row.get("profile_json") else {}
            except ValueError:
                row["profile"] = {}
            row["is_local_gateway"] = bool(row.get("is_local_gateway"))
            if chat_id and chat_id not in chats:
                continue
            out.append(row)
        return out

    def is_local_gateway_app(self, app_id: str | None) -> bool:
        aid = (app_id or "").strip()
        if not aid or aid.startswith("ou_"):
            return False
        with self._lock:
            row = self.db.execute(
                "SELECT is_local_gateway FROM shared_bot_roster WHERE app_id=?",
                (aid,),
            ).fetchone()
        return bool(row and row["is_local_gateway"])

    def record_trust_link(
        self,
        *,
        from_app_id: str,
        to_app_id: str,
        chat_id: str,
        now: float | None = None,
    ) -> None:
        a = (from_app_id or "").strip()
        b = (to_app_id or "").strip()
        cid = (chat_id or "").strip()
        if not a or not b or not cid or a == b or a.startswith("ou_") or b.startswith("ou_"):
            return
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                self.db.execute(
                    """INSERT INTO shared_trust_links(from_app_id, to_app_id, chat_id, updated_at)
                       VALUES (?, ?, ?, ?)
                       ON CONFLICT(from_app_id, to_app_id, chat_id) DO UPDATE SET updated_at=excluded.updated_at""",
                    (a, b, cid, ts),
                )
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def list_incoming_trust_links(self, to_app_id: str) -> list[dict]:
        aid = (to_app_id or "").strip()
        if not aid:
            return []
        with self._lock:
            rows = self.db.execute(
                """SELECT l.from_app_id, l.to_app_id, l.chat_id, l.updated_at,
                          r.display_name, r.default_alias, r.is_local_gateway
                   FROM shared_trust_links l
                   JOIN shared_bot_roster r ON r.app_id = l.from_app_id
                   WHERE l.to_app_id = ? AND r.is_local_gateway = 1
                   ORDER BY l.updated_at DESC""",
                (aid,),
            ).fetchall()
        return [dict(r) for r in rows]

    def resolve_roster_app_id(self, name_or_alias: str, *, chat_id: str | None = None) -> str | None:
        """Resolve a global app_id strictly when name/alias matches uniquely."""
        needle = (name_or_alias or "").strip().lower()
        if not needle:
            return None
        entries = self.list_roster(chat_id=chat_id)
        matches = {
            e["app_id"]
            for e in entries
            if (e.get("display_name") or "").strip().lower() == needle
            or (e.get("default_alias") or "").strip().lower() == needle
        }
        if len(matches) == 1:
            return next(iter(matches))
        if chat_id is not None and not matches:
            return self.resolve_roster_app_id(name_or_alias, chat_id=None)
        return None

    # --- Group-level black-box relay budget (anchored to last authenticated human message) ---

    def reset_group_relay_budget(
        self,
        chat_id: str,
        *,
        human_message_id: str,
        now: float | None = None,
    ) -> None:
        cid = (chat_id or "").strip()
        if not cid:
            return
        hmid = str(human_message_id or "").strip()
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                row = self.db.execute(
                    "SELECT last_human_message_id FROM group_relay_budgets WHERE chat_id=?",
                    (cid,),
                ).fetchone()
                # Idempotent across co-located gateways receiving the same human message.
                if row is not None and hmid and row["last_human_message_id"] == hmid:
                    self.db.execute("COMMIT")
                    return
                self.db.execute(
                    """INSERT INTO group_relay_budgets(
                           chat_id, last_human_message_id, last_human_at, relay_count,
                           window_started_at, updated_at, exhausted_notified
                       )
                       VALUES (?, ?, ?, 0, ?, ?, 0)
                       ON CONFLICT(chat_id) DO UPDATE SET
                           last_human_message_id=excluded.last_human_message_id,
                           last_human_at=excluded.last_human_at,
                           relay_count=0,
                           window_started_at=excluded.window_started_at,
                           updated_at=excluded.updated_at,
                           exhausted_notified=0""",
                    (cid, hmid, ts, ts, ts),
                )
                self.db.execute("DELETE FROM group_relay_events WHERE chat_id=?", (cid,))
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def peek_group_relay_budget(
        self,
        chat_id: str,
        *,
        max_relays: int = 10,
        source_message_id: str | None = None,
    ) -> tuple[bool, int]:
        """Read-only check whether `chat_id` has room for `source_message_id`."""
        cid = (chat_id or "").strip()
        if not cid or max_relays <= 0:
            return False, 0
        mid = (source_message_id or "").strip()
        with self._lock:
            row = self.db.execute(
                "SELECT relay_count FROM group_relay_budgets WHERE chat_id=?", (cid,)
            ).fetchone()
            current = int(row["relay_count"] or 0) if row else 0
            if mid and self.db.execute(
                "SELECT 1 FROM group_relay_events WHERE chat_id=? AND message_id=?", (cid, mid)
            ).fetchone():
                return True, current
            return current < max_relays, current

    def consume_group_relay_budget(
        self,
        chat_id: str,
        *,
        max_relays: int = 10,
        window_s: float = 0.0,
        source_message_id: str | None = None,
        now: float | None = None,
    ) -> tuple[bool, int]:
        """Atomically consume one human-anchored automatic bot-to-bot relay slot for `chat_id`.

        - Deduplicates by `source_message_id` so one roundtable broadcast received by N co-located
          gateways counts as 1 relay (not N), and WebSocket retries never double-charge.
        - Never auto-resets on a wall-clock timer without a new authenticated human message,
          guaranteeing termination of slow LLM ping-pong loops.
        """
        cid = (chat_id or "").strip()
        if not cid or max_relays <= 0:
            return False, 0
        mid = (source_message_id or "").strip()
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._begin()
            try:
                row = self.db.execute(
                    "SELECT * FROM group_relay_budgets WHERE chat_id=?", (cid,)
                ).fetchone()
                if row is None:
                    self.db.execute(
                        """INSERT INTO group_relay_budgets(
                               chat_id, last_human_message_id, last_human_at, relay_count,
                               window_started_at, updated_at, exhausted_notified
                           )
                           VALUES (?, '', 0.0, 1, ?, ?, 0)""",
                        (cid, ts, ts),
                    )
                    if mid:
                        self.db.execute(
                            "INSERT OR IGNORE INTO group_relay_events(chat_id, message_id) VALUES (?, ?)",
                            (cid, mid),
                        )
                    self.db.execute("COMMIT")
                    return True, 1
                current = int(row["relay_count"] or 0)
                if mid and self.db.execute(
                    "SELECT 1 FROM group_relay_events WHERE chat_id=? AND message_id=?",
                    (cid, mid),
                ).fetchone():
                    self.db.execute("COMMIT")
                    return True, current
                if current >= max_relays:
                    self.db.execute("COMMIT")
                    return False, current
                new_count = current + 1
                self.db.execute(
                    "UPDATE group_relay_budgets SET relay_count=?, updated_at=? WHERE chat_id=?",
                    (new_count, ts, cid),
                )
                if mid:
                    self.db.execute(
                        "INSERT OR IGNORE INTO group_relay_events(chat_id, message_id) VALUES (?, ?)",
                        (cid, mid),
                    )
                self.db.execute("COMMIT")
                return True, new_count
            except BaseException:
                self.db.execute("ROLLBACK")
                raise

    def claim_relay_exhausted_notice(self, chat_id: str) -> bool:
        """Atomically claim the single-shot group pause notice for this human cycle."""
        cid = (chat_id or "").strip()
        if not cid:
            return False
        with self._lock:
            self._begin()
            try:
                changed = self.db.execute(
                    """UPDATE group_relay_budgets SET exhausted_notified=1
                       WHERE chat_id=? AND exhausted_notified=0""",
                    (cid,),
                ).rowcount
                self.db.execute("COMMIT")
                return changed == 1
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
