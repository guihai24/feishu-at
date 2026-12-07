"""One root flock outside task locks, database reads, and actual effect writes."""
from contextlib import contextmanager
import json
import time

from .ledger import LedgerError
from .task_control import TaskLink


class TaskNotExecutable(RuntimeError):
    pass


class ExecutionGate:
    def __init__(self, runtime):
        self.runtime = runtime
        self.ledger = runtime.ledger

    def link_for(self, task_id):
        link = self.ledger.task_link(task_id)
        if link:
            return link
        root = self.ledger.local_root_for(task_id)
        with self.ledger._lock:
            job = self.ledger.db.execute('SELECT scope FROM jobs WHERE task=?', (task_id,)).fetchone()
            if not job:
                job = self.ledger.db.execute('SELECT b.scope FROM children c JOIN batches b USING(parent,generation) WHERE c.child=?', (task_id,)).fetchone()
            if not job or not root:
                raise TaskNotExecutable('task_link_unproven')
            app, chat = job['scope'].split(':', 1)
            channel = self.ledger.root_channel(root)
            peer = self.ledger.peer_link(root)
            if peer and peer['shared_task_id']:
                # Old persisted peer facts are not a verified TaskLink producer.
                raise TaskNotExecutable('task_link_unproven')
            return TaskLink(task_id, app, chat, root, root, None, None, app,
                            (channel or {}).get('source_message_id') or 'local:' + root)

    @contextmanager
    def root_guard(self, link):
        journal = self.runtime.root_control
        if not journal.held(shared_root_id=link.shared_root_id, chat_id=link.chat_id):
            with self.ledger._lock:
                if self.ledger.db.in_transaction:
                    raise LedgerError('root gate must precede database transaction')
            shared = self.runtime.shared_ledger
            if shared is not None:
                with shared._lock:
                    if shared.db.in_transaction:
                        raise LedgerError('root gate must precede shared transaction')
        with journal.gate(shared_root_id=link.shared_root_id, chat_id=link.chat_id):
            yield

    def _check(self, link, attempt, generation):
        if link.app_id != self.runtime.endpoint.app_id or self.ledger.local_root_for(link.local_task_id) != link.local_root_id:
            raise TaskNotExecutable('task_link_unproven')
        # File intent is the first authority; active shared state cannot override it.
        reason = self.runtime.root_control.check(link)
        if reason:
            raise TaskNotExecutable(reason)
        shared = self.runtime.shared_ledger
        if shared is not None and link.shared_task_id:
            with shared._lock:
                shared.db.execute('BEGIN')
                try:
                    row = shared.get(link.shared_task_id)
                    if (not row or row['root_id'] != link.shared_root_id or row['chat_id'] != link.chat_id
                            or link.app_id not in (row['from_bot'], row['to_bot'])
                            or row['parent_task_id'] != link.shared_parent_task_id
                            or row['from_bot'] != link.source_app_id):
                        raise TaskNotExecutable('task_link_unproven')
                    if row['from_bot'] == link.app_id and row['local_child_id'] != link.local_task_id:
                        raise TaskNotExecutable('task_link_unproven')
                    if row['status'] in {'cancelled', 'timed_out', 'done', 'failed'}:
                        raise TaskNotExecutable(row['status'])
                    if row['business_deadline'] is not None and row['business_deadline'] <= time.time():
                        if shared._row_deadline(row):
                            raise TaskNotExecutable('business_deadline')
                finally:
                    shared.db.execute('COMMIT')
        with self.ledger._lock:
            if self.ledger.is_task_stopped(link.local_task_id):
                raise TaskNotExecutable('cancelled')
            job = self.ledger.db.execute('SELECT * FROM jobs WHERE task=?', (link.local_task_id,)).fetchone()
            if job and job['state'] in {'cancelled', 'operator_aborted', 'unknown', 'blocked'}:
                raise TaskNotExecutable(job['state'])
            execution = self.ledger.db.execute('SELECT * FROM executions WHERE task=?', (link.local_task_id,)).fetchone()
            if attempt is not None and (not execution or execution['attempt'] != attempt):
                raise TaskNotExecutable('attempt_mismatch')
            if generation is not None and execution:
                permit = self.runtime._permits.get(link.local_task_id)
                waits = self.ledger.db.execute('SELECT max(generation) FROM peer_waits WHERE task=?', (link.local_task_id,)).fetchone()[0]
                current = permit.generation if permit else (waits or 0)
                if generation != current:
                    raise TaskNotExecutable('generation_mismatch')
            guard = self.runtime.approval_recovery.store._guard(link.local_task_id)
            if guard and guard['business_deadline'] is not None and guard['business_deadline'] <= time.time():
                if self.runtime.approval_recovery.store._deadline_source(guard):
                    raise TaskNotExecutable('business_deadline')

    @contextmanager
    def write_guard(self, task_id, *, attempt, generation, purpose):
        if purpose not in {'model_start','approval_delivery','dispatch_send','result_send'}:
            raise ValueError('host effect purpose required')
        link = self.link_for(task_id)
        with self.root_guard(link), self.runtime.approval_recovery.store._task_gate(task_id):
            self._check(link, attempt, generation)
            yield

    def still_allowed(self, task_id, *, attempt, generation):
        try:
            with self.write_guard(task_id, attempt=attempt, generation=generation, purpose='model_start'):
                return True
        except (TaskNotExecutable, OSError, ValueError):
            return False
