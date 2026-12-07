"""Host-only precise task cancellation; SDK ownership is rechecked at commit."""
from contextlib import ExitStack
from dataclasses import dataclass
from hashlib import sha256
import json
import sqlite3
import time

from .ledger import LedgerError


@dataclass(frozen=True)
class TaskLink:
    local_task_id: str
    app_id: str
    chat_id: str
    local_root_id: str
    shared_root_id: str
    shared_task_id: str | None
    shared_parent_task_id: str | None
    source_app_id: str
    source_message_id: str


@dataclass(frozen=True)
class AuthenticatedCancel:
    app_id: str
    chat_id: str
    actor: str
    source_message_id: str
    event_key: str
    root_id: str
    selected_task_id: str


@dataclass(frozen=True)
class CancelOutcome:
    root_id: str
    selected_task_id: str
    cancelled_tasks: tuple[str, ...]
    stop_pending_tasks: tuple[str, ...]
    already_cancelled: bool
    control_state: str
    shared_synced: bool


@dataclass(frozen=True)
class CancelFence:
    event_key: str
    source_app_id: str
    source_local_root_id: str
    source_selected_local_task_id: str
    source_actor: str
    source_message_id: str
    authenticated_source_digest: str
    chat_id: str
    shared_root_id: str
    selected_shared_task_id: str | None
    subject_shared_task_ids: tuple[str, ...]
    source_local_subject_task_ids: tuple[str, ...]
    created_at: float
    version: int = 1


class CancelNotCommitted(RuntimeError):
    pass


class CancelCommitUnverified(RuntimeError):
    """The durable request exists; the local COMMIT result is not readable."""


class TaskControl:
    def __init__(self, runtime):
        self.runtime = runtime
        self.ledger = runtime.ledger

    def select_owned(self, *, app_id, chat_id, actor, task_ref, parent_message_id, thread_key,
                     include_terminal=False):
        if app_id != self.runtime.endpoint.app_id:
            return ()
        with self.ledger._lock:
            rows = self.ledger.db.execute("""SELECT r.*,c.source_message_id,c.thread_key,c.chat_type,j.scope,j.payload
                FROM roots r JOIN jobs j USING(task) JOIN root_channels c USING(task)
                JOIN approval_human_sources h ON h.task_id=r.task AND h.root_id=r.task
                WHERE r.requester=? AND h.user_id=? AND h.app_id=? AND h.chat_id=?
                  AND c.chat_id=? AND h.source_kind='human_root'
                ORDER BY r.rowid""", (actor, actor, app_id, chat_id, chat_id)).fetchall()
            rows = [r for r in rows if r['scope'] == self.runtime._scope_for_channel(chat_id,r['chat_type'])
                    and (r['chat_type']=='p2p' or self.runtime.is_chat_authorized(chat_id))]
            owners = {r['task']: r for r in rows}
            def resolve(ref, *, message=False):
                if message:
                    return tuple(r['task'] for r in rows if ref in (r['source_message_id'], r['message']))
                ref = ref.removeprefix('任务')
                found = self.ledger.task_link(ref)
                if not found:
                    match = self.ledger.db.execute(
                        'SELECT local_task_id FROM task_links WHERE shared_task_id=? AND app_id=? AND chat_id IN (?, ?)',
                        (ref, app_id, chat_id, self.runtime.endpoint.chat_id),
                    ).fetchall()
                    if len(match) == 1:
                        found = self.ledger.task_link(match[0]['local_task_id'])
                root = found.local_root_id if found else self.ledger.local_root_for(ref)
                return (found.local_task_id if found else ref,) if root in owners else ()
            by_ref = resolve(parent_message_id, message=True) if parent_message_id else None
            by_id = resolve(task_ref.strip()) if task_ref and task_ref.strip() else None
            if by_ref is not None and by_id is not None:
                if len(by_ref) != 1 or len(by_id) != 1 or by_ref[0] != by_id[0]:
                    return ()
                return by_ref
            if by_ref is not None or by_id is not None:
                return by_ref if by_ref is not None else by_id
            return tuple(r['task'] for r in rows if (not thread_key or r['thread_key'] == thread_key)
                         and (include_terminal or self.ledger.task_cancellable(r['task'])))

    def cancel(self, source, *, now):
        if not isinstance(source, AuthenticatedCancel) or source.app_id != self.runtime.endpoint.app_id:
            raise LedgerError('authenticated source application required')
        link = self.runtime.execution_gate.link_for(source.selected_task_id)
        with self.runtime.execution_gate.root_guard(link), ExitStack() as locks:
            with self.ledger.transaction():
                self.ledger.validate_cancel_source(source)
                subjects = self.ledger.validated_subtree(source)
            for task in sorted(subjects):
                locks.enter_context(self.runtime.approval_recovery.store._task_gate(task))
            shared = self.runtime.shared_ledger
            shared_scope = source.selected_task_id == source.root_id or link.shared_task_id is not None
            shared_ids = shared.control_subtree(root_id=link.shared_root_id, chat_id=link.chat_id,
                selected_task_id=link.shared_task_id if source.selected_task_id != source.root_id else None) if shared and shared_scope else ()
            journal = self.runtime.root_control
            fence = journal.prepare_fence(source, link, tuple(shared_ids), subjects, now=now)
            existed = self.ledger.task_stop(source.selected_task_id) is not None
            try:
                with self.ledger.prepared_cancel(fence):
                    cancelled = self.ledger.cancel_subtree(source, now=now)
            except (LedgerError, sqlite3.Error, OSError):
                # A successful prepare survives rollback or an ambiguous COMMIT.
                # Only a durable cancellation row can establish local commit.
                try:
                    committed = self.ledger.db.execute('SELECT 1 FROM human_task_cancellations WHERE event_key=?',
                                                       (source.event_key,)).fetchone()
                    cancelled = tuple(t for t in subjects if self.ledger.task_stop(t)) if committed else ()
                except sqlite3.Error as exc:
                    raise CancelCommitUnverified('cancellation commit result requires verification') from exc
                if not committed:
                    return CancelOutcome(source.root_id,source.selected_task_id,(),(),existed,'request_recorded',False)
            state, synced = 'local_committed', False
            try:
                journal.note_local_commit(fence, cancellation_digest=self.ledger.cancellation_digest(source.event_key))
                if shared is not None and shared_scope:
                    root_ch = self.ledger.root_channel(source.root_id)
                    if source.selected_task_id == source.root_id and root_ch and root_ch.get('chat_type') == 'p2p':
                        for child_tid in cancelled:
                            child_link = self.ledger.task_link(child_tid)
                            if child_link and child_link.shared_task_id:
                                shared.cancel(child_link.shared_task_id, now=now)
                    else:
                        shared.cancel_tree(root_id=link.shared_root_id, chat_id=link.chat_id,
                            selected_task_id=fence.selected_shared_task_id, source_app_id=source.app_id,
                            event_key=source.event_key, reason='cancelled_by_owner', now=now, fence=fence)
                journal.note_shared_mirror(fence)
                state, synced = 'shared_mirrored', True
            except (OSError, RuntimeError, sqlite3.Error):
                pass
        pending = tuple(t for t in cancelled if self.ledger.task_stop(t)['stop_state'] == 'stop_pending')
        self._request_local_stops(pending)
        return CancelOutcome(source.root_id, source.selected_task_id, cancelled, pending, existed, state, synced)

    def _request_local_stops(self, tasks):
        for task in tasks:
            if self.ledger.db.execute('SELECT 1 FROM jobs WHERE task=?', (task,)).fetchone() and hasattr(self.runtime.engine, 'cancel_task'):
                try:
                    with self.runtime.approval_recovery.store._task_gate(task):
                        self.runtime.engine.cancel_task(task)
                except (LedgerError, RuntimeError):
                    pass  # Committed business cancellation does not prove native stop.
        self.runtime.tools.wait_changed.set()

    def apply_shared_stops(self):
        shared = self.runtime.shared_ledger
        if shared is None:
            return ()
        affected = []
        for request in shared.stop_requests(target_app_id=self.runtime.endpoint.app_id):
            with self.ledger._lock:
                rows = self.ledger.db.execute('SELECT local_task_id FROM task_links WHERE shared_task_id=?', (request['task_id'],)).fetchall()
            for row in rows:
                task = row['local_task_id']
                link = self.ledger.task_link(task)
                with self.runtime.execution_gate.root_guard(link), ExitStack() as locks:
                    shared_row = shared.get(request['task_id'])
                    deadline = (shared_row and shared_row['status']=='timed_out'
                                and shared_row['terminal_reason']=='business_deadline'
                                and shared._row_deadline(shared_row) is not None
                                and shared_row['business_deadline'] <= time.time()
                                and request['event_key']=='deadline:'+request['task_id'])
                    if not deadline and self.runtime.root_control.check(link) != 'control_pending':
                        continue
                    with self.ledger._lock:
                        subjects = self.ledger.local_subtree(task,root_id=link.local_root_id,scope=self.ledger.job(task)['scope'])
                    for child in sorted(subjects):
                        locks.enter_context(self.runtime.approval_recovery.store._task_gate(child))
                    with self.ledger.transaction():
                        for child in subjects:
                            if self.ledger.task_cancellable(child) or self.ledger.task_stop(child):
                                self.ledger.mirror_task_stop(child,event_key=request['event_key'],
                                    reason='business_deadline' if deadline else 'cancelled_by_owner',
                                    kind='timed_out' if deadline else 'cancelled')
                                affected.append(child)
        self._request_local_stops(affected)
        return tuple(affected)

    def apply_local_deadlines(self):
        store = self.runtime.approval_recovery.store
        with self.ledger._lock:
            guards = self.ledger.db.execute('SELECT * FROM approval_task_guards WHERE business_deadline <= ?',
                                           (time.time(),)).fetchall()
        affected=[]
        for guard in guards:
            task=guard['task_id']
            link=self.runtime.execution_gate.link_for(task)
            with self.runtime.execution_gate.root_guard(link), ExitStack() as locks:
                if store._deadline_source(dict(guard)) is None or self.ledger.task_stop(task):
                    continue
                with self.ledger._lock:
                    subjects=self.ledger.local_subtree(task,root_id=link.local_root_id,scope=self.ledger.job(task)['scope'])
                for subject in sorted(subjects): locks.enter_context(store._task_gate(subject))
                with self.ledger.transaction():
                    for subject in subjects:
                        if self.ledger.task_cancellable(subject):
                            self.ledger.mirror_task_stop(subject,event_key='deadline:'+task,
                                reason='business_deadline',kind='timed_out')
                            affected.append(subject)
        self._request_local_stops(affected)
        return tuple(affected)

    def reconcile_source_fences(self):
        reconciled = []
        # Only this application's authenticated persisted roots are source journals.
        with self.ledger._lock:
            roots = self.ledger.db.execute("SELECT task FROM roots WHERE requester IS NOT NULL").fetchall()
        for row in roots:
            try:
                link = self.runtime.execution_gate.link_for(row['task'])
                with self.runtime.execution_gate.root_guard(link):
                    fences = self.runtime.root_control.read_fences(shared_root_id=link.shared_root_id, chat_id=link.chat_id)
            except (OSError, RuntimeError, ValueError):
                continue
            for fence in fences:
                if fence.source_app_id != self.runtime.endpoint.app_id:
                    continue
                source = AuthenticatedCancel(fence.source_app_id, fence.chat_id, fence.source_actor,
                    fence.source_message_id, fence.event_key, fence.source_local_root_id, fence.source_selected_local_task_id)
                try:
                    if self.ledger.authenticated_source_digest(source) != fence.authenticated_source_digest:
                        continue
                    self.cancel(source, now=fence.created_at)
                    reconciled.append(fence.event_key)
                except (OSError, RuntimeError, LedgerError, sqlite3.Error):
                    continue
        return tuple(reconciled)

    def recover_stop_deliveries(self):
        """Only this leased source owner reconciles its interrupted notices."""
        shared = self.runtime.shared_ledger
        if shared is None:
            return ()
        with shared._lock:
            rows = shared.db.execute("""SELECT t.*, d.event_key FROM shared_stop_deliveries d
                JOIN shared_tasks t USING(task_id) WHERE t.from_bot=? AND d.state='sending'""",
                (self.runtime.endpoint.app_id,)).fetchall()
        recovered = []
        for row in rows:
            try:
                deadline = (row['status']=='timed_out' and row['terminal_reason']=='business_deadline'
                            and row['event_key']=='deadline:'+row['task_id']
                            and shared._row_deadline(row) is not None and row['business_deadline'] <= time.time())
                if deadline:
                    link=self.ledger.task_link(row['local_child_id'])
                    if (not link or (link.app_id,link.shared_root_id,link.chat_id,link.shared_task_id) !=
                            (self.runtime.endpoint.app_id,row['root_id'],row['chat_id'],row['task_id'])):
                        continue
                    with self.runtime.execution_gate.root_guard(link):
                        if shared.finish_stop_delivery(row['task_id'],event_key=row['event_key'],message_id=None):
                            recovered.append(row['task_id'])
                    continue
                with self.ledger._lock:
                    source = self.ledger.db.execute('SELECT * FROM human_task_cancellations WHERE event_key=? AND app_id=?',
                        (row['event_key'], self.runtime.endpoint.app_id)).fetchone()
                if not source:
                    continue
                link = self.runtime.execution_gate.link_for(source['root_id'])
                if (link.shared_root_id, link.chat_id) != (row['root_id'], row['chat_id']):
                    continue
                with self.runtime.execution_gate.root_guard(link):
                    fences = self.runtime.root_control.read_fences(shared_root_id=link.shared_root_id, chat_id=link.chat_id)
                    if not any(f.event_key == row['event_key'] and row['task_id'] in f.subject_shared_task_ids for f in fences):
                        continue
                    if shared.finish_stop_delivery(row['task_id'], event_key=row['event_key'], message_id=None):
                        recovered.append(row['task_id'])
            except (OSError, ValueError, TypeError, RuntimeError, sqlite3.Error):
                continue  # A corrupt root stays fenced; other roots can recover.
        return tuple(recovered)

    def note_local_stop(self, task_id, *, attempt, generation, evidence_code):
        if evidence_code not in {'runner_cancelled', 'runner_finished_after_stop', 'not_started'}:
            return False
        provider=getattr(self.runtime.engine,'stop_evidence',None)
        if provider is not None and provider(task_id,attempt=attempt,generation=generation) is None:
            return False
        link = self.runtime.execution_gate.link_for(task_id)
        with self.runtime.execution_gate.root_guard(link), self.runtime.approval_recovery.store._task_gate(task_id):
            with self.ledger.transaction():
                stop = self.ledger.task_stop(task_id)
                execution = self.ledger.db.execute('SELECT attempt FROM executions WHERE task=?', (task_id,)).fetchone()
                if not stop or not execution or execution['attempt'] != attempt or stop['owner_attempt'] != attempt:
                    return False
                if generation != (stop['owner_generation'] or 0):
                    return False
                self.ledger.db.execute("UPDATE local_task_stops SET stop_state='stopped',evidence_code=? WHERE task_id=?", (evidence_code, task_id))
                self.ledger.db.execute("UPDATE jobs SET state=? WHERE task=? AND state NOT IN ('operator_aborted')", (stop['terminal_kind'],task_id))
                self.ledger.db.execute("UPDATE executions SET state=? WHERE task=? AND state!='completed'", (stop['terminal_kind'],task_id))
            if link.shared_task_id and self.runtime.shared_ledger:
                self.runtime.shared_ledger.confirm_stop(link.shared_task_id, target_app_id=link.app_id,
                    event_key=stop['event_key'], evidence_message_id=None, evidence_code=evidence_code)
            return True

    def poll_local_stops(self):
        provider=getattr(self.runtime.engine,'stop_evidence',None)
        if provider is None: return ()
        with self.ledger._lock:
            rows=self.ledger.db.execute("SELECT * FROM local_task_stops WHERE stop_state='stop_pending' AND owner_attempt IS NOT NULL").fetchall()
        stopped=[]
        for row in rows:
            code=provider(row['task_id'],attempt=row['owner_attempt'],generation=row['owner_generation'] or 0)
            if code and self.note_local_stop(row['task_id'],attempt=row['owner_attempt'],generation=row['owner_generation'] or 0,evidence_code=code):
                stopped.append(row['task_id'])
        return tuple(stopped)
