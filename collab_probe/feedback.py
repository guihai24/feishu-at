"""Identity-only cumulative feedback outbox; network work is never transactional."""
from threading import Condition, Event, Lock, Thread
from uuid import NAMESPACE_URL, uuid5

from .ledger import LedgerError
from .feedback_transport import FeedbackRejected

STAGE_EMOJI = {'received': 'OK', 'accepted': 'Typing', 'waiting': 'OneSecond',
               'blocked': 'Alarm', 'delivered': 'DONE', 'failed_delivered': 'CrossMark'}
CATEGORIES = {'execution_unknown', 'delivery_unknown', 'lease_expired'}


class FeedbackStore:
    def __init__(self, ledger, endpoint):
        self.ledger, self.endpoint = ledger, endpoint
        with ledger.transaction():
            ledger.db.execute('CREATE TABLE IF NOT EXISTS feedback_scope (scope TEXT PRIMARY KEY)')
            rows = ledger.db.execute('SELECT scope FROM feedback_scope UNION SELECT scope FROM runtime_identity').fetchall()
            if rows and any(r[0] != endpoint.scope for r in rows):
                raise LedgerError('feedback scope mismatch')
            ledger.db.execute('INSERT OR IGNORE INTO feedback_scope VALUES (?)', (endpoint.scope,))
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS feedback_receipts (
                message TEXT PRIMARY KEY, event TEXT UNIQUE, task TEXT, parent TEXT, root TEXT,
                source TEXT, agent TEXT, target TEXT)''')
            ledger.db.execute('CREATE TABLE IF NOT EXISTS feedback_events (event TEXT PRIMARY KEY, task TEXT, stage TEXT, category TEXT)')
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS feedback_items (
                key TEXT PRIMARY KEY, kind TEXT, message_id TEXT, emoji TEXT, notice_uuid TEXT,
                target TEXT, task TEXT, root TEXT, category TEXT, stage TEXT, event TEXT,
                state TEXT, receipt TEXT, code INTEGER, source_agent TEXT, UNIQUE(message_id,emoji))''')
        ledger.feedback = self

    def _insert(self, receipt, stage, event, category=None, target=None, state='pending'):
        kind = 'notice' if category else 'reaction'
        ident = f'{self.endpoint.scope}/{receipt["message"]}/{kind}/{event if category else stage}'
        key = str(uuid5(NAMESPACE_URL, ident))
        self.ledger.db.execute('''INSERT OR IGNORE INTO feedback_items
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,?)''',
            (key, kind, receipt['message'], None if category else STAGE_EMOJI[stage],
             key if category else None, target, receipt['task'], receipt['root'], category,
             stage, event, state, receipt['agent']))

    def register_receipt(self, message_id, envelope):
        if message_id.startswith('local:'):
            return
        envelope.validate()
        if envelope.to_agent != self.endpoint.agent:
            raise LedgerError('feedback receiver mismatch')
        self._register(message_id, envelope.event_id, envelope.task_id, envelope.parent_task_id,
                       envelope.root_task_id, envelope.kind, envelope.from_agent)

    def _register(self, message, event, task, parent, root, source, agent, target=None):
        if not isinstance(message, str) or not message:
            raise LedgerError('missing feedback message')
        values = (message, event, task, parent, root, source, agent)
        with self.ledger.transaction():
            if self.ledger.db.execute('SELECT 1 FROM feedback_events WHERE event=?', (event,)).fetchone():
                raise LedgerError('feedback event already bound to stage')
            old = self.ledger.db.execute('SELECT * FROM feedback_receipts WHERE message=? OR event=?',
                                         (message, event)).fetchone()
            if old:
                if tuple(old)[:7] != values:
                    raise LedgerError('feedback receipt conflict')
                if target is not None and old['target'] != target:
                    raise LedgerError('feedback target conflict')
                return
            self.ledger.db.execute('INSERT INTO feedback_receipts VALUES (?,?,?,?,?,?,?,?)', values+(target,))
            row = self.ledger.db.execute('SELECT * FROM feedback_receipts WHERE message=?', (message,)).fetchone()
            self._insert(row, 'received', event)

    @staticmethod
    def _target(requester):
        if not isinstance(requester, str) or not requester.startswith('ou_') or requester == 'all':
            raise LedgerError('concrete human target required')

    def register_human(self, message_id, requester):
        self._target(requester)
        with self.ledger.transaction():
            row = self.ledger.db.execute('SELECT * FROM feedback_receipts WHERE message=?', (message_id,)).fetchone()
            if row is None or row['target'] not in (None, requester):
                raise LedgerError('feedback target conflict')
            self.ledger.db.execute('UPDATE feedback_receipts SET target=? WHERE message=?', (requester, message_id))

    def register_ordinary(self, message_id, requester):
        if message_id.startswith('local:'):
            return
        self._target(requester)
        self._register(message_id, 'ordinary:'+message_id, None, None, None, 'ordinary',
                       self.endpoint.agent, requester)

    def register_ordinary_peer(self, message_id, agent):
        if agent not in self.endpoint.bindings or agent == self.endpoint.agent:
            raise LedgerError('registered external peer required')
        if message_id.startswith('local:'):
            return
        self._register(message_id, 'ordinary:'+message_id, None, None, None,
                       'ordinary_peer', agent)

    def _event(self, event, task, stage, category=None):
        if self.ledger.db.execute('SELECT 1 FROM feedback_receipts WHERE event=?', (event,)).fetchone():
            raise LedgerError('feedback event already bound to receipt')
        old = self.ledger.db.execute('SELECT task,stage,category FROM feedback_events WHERE event=?', (event,)).fetchone()
        if old and tuple(old) != (task, stage, category):
            raise LedgerError('feedback event conflict')
        self.ledger.db.execute('INSERT OR IGNORE INTO feedback_events VALUES (?,?,?,?)', (event, task, stage, category))

    def stage_task(self, task_id, stage, event_id):
        if stage not in STAGE_EMOJI or not event_id:
            raise LedgerError('invalid feedback stage')
        with self.ledger.transaction():
            if stage in {'delivered','failed_delivered'} and self._stopped(task_id):
                return
            self._event(event_id, task_id, stage)
            if self.ledger.db.execute("SELECT 1 FROM feedback_items WHERE kind='reaction' AND event=? AND (task!=? OR stage!=?)", (event_id, task_id, stage)).fetchone():
                raise LedgerError('feedback stage event conflict')
            for row in self.ledger.db.execute("SELECT * FROM feedback_receipts WHERE task=? AND source='dispatch'", (task_id,)).fetchall():
                self._insert(row, stage, event_id)
            if stage in {'delivered', 'failed_delivered'}:
                self.ledger.db.execute("UPDATE feedback_items SET state='obsolete' WHERE task=? AND kind='notice' AND state IN ('pending','target_unavailable')", (task_id,))

    def _terminal(self, task, root, category):
        db = self.ledger.db
        aborted = db.execute(
            'SELECT 1 FROM root_aborts WHERE scope=? AND root=?',
            (self.endpoint.scope, root)).fetchone()
        delivered = db.execute(
            "SELECT 1 FROM feedback_items WHERE task=? AND stage IN ('delivered','failed_delivered')",
            (task,)).fetchone()
        root_delivered = db.execute(
            "SELECT 1 FROM roots WHERE task=? AND state IN ('sent','delivered','aborted')",
            (root,)).fetchone()
        job = db.execute('SELECT state FROM jobs WHERE task=?', (task,)).fetchone()
        terminal_states = {'delivered', 'aborted'}
        if category != 'delivery_unknown':
            terminal_states.add('completed')
        return bool(self._stopped(task) or self._stopped(root) or aborted or delivered or root_delivered
                    or (job and job['state'] in terminal_states))

    def _stopped(self, task):
        if not task:
            return False
        db = self.ledger.db
        if self.ledger.is_task_stopped(task):
            return True
        row = db.execute('SELECT state FROM jobs WHERE task=?',(task,)).fetchone()
        if row and row['state']=='cancelled':
            return True
        # A health observation or legacy expires_at never supplies this fact.
        guard = db.execute("SELECT 1 FROM approval_task_guards WHERE task_id=? AND terminal_reason='business_deadline' AND business_deadline IS NOT NULL",(task,)).fetchone() if db.execute("SELECT 1 FROM sqlite_master WHERE name='approval_task_guards'").fetchone() else None
        return bool(row and row['state']=='timed_out' and guard)

    def block_task(self, task_id, event_id, category):
        if category not in CATEGORIES or not event_id:
            raise LedgerError('invalid feedback category')
        with self.ledger.transaction():
            self._event(event_id, task_id, 'blocked', category)
            if self.ledger.db.execute('SELECT 1 FROM feedback_items WHERE kind=\'notice\' AND event=? AND (task!=? OR category!=?)', (event_id, task_id, category)).fetchone():
                raise LedgerError('feedback event conflict')
            rows = self.ledger.db.execute("SELECT * FROM feedback_receipts WHERE task=? AND source='dispatch'", (task_id,)).fetchall()
            for row in rows:
                terminal = self._terminal(task_id, row['root'], category)
                if not terminal:
                    self._insert(row, 'blocked', event_id)
                targets = self.ledger.db.execute('SELECT DISTINCT target FROM feedback_receipts WHERE task=? AND target IS NOT NULL', (row['root'],)).fetchall()
                target = targets[0][0] if len(targets)==1 else None
                self._insert(row, 'blocked', event_id, category, target,
                             'obsolete' if terminal else 'pending' if target else 'target_unavailable')

    def claim_one(self):
        with self.ledger.transaction():
            rows = self.ledger.db.execute("SELECT * FROM feedback_items WHERE state='pending' ORDER BY rowid").fetchall()
            for row in rows:
                if row['kind']=='reaction' and row['stage'] in {'delivered','failed_delivered','blocked'} and (
                        self._stopped(row['task']) or self._stopped(row['root'])):
                    self.ledger.db.execute("UPDATE feedback_items SET state='obsolete' WHERE key=?", (row['key'],))
                    continue
                if row['kind']=='notice' and self._terminal(row['task'], row['root'], row['category']):
                    self.ledger.db.execute("UPDATE feedback_items SET state='obsolete' WHERE key=?", (row['key'],))
                    continue
                self.ledger.db.execute("UPDATE feedback_items SET state='attempting' WHERE key=?", (row['key'],))
                item = dict(row) | {'state':'attempting'}
                if row['kind'] == 'notice':
                    human_root = self.ledger.db.execute(
                        'SELECT 1 FROM feedback_receipts WHERE message=? AND task=? '
                        'AND parent IS NULL AND target=?',
                        (row['message_id'], row['root'], row['target'])).fetchone()
                    item['requester'] = '原始人类请求者' if human_root else row['source_agent']
                return item
        return None

    def _finish(self, key, state, receipt=None, code=None):
        with self.ledger.transaction():
            self.ledger.db.execute("UPDATE feedback_items SET state=?,receipt=?,code=? WHERE key=? AND state IN ('attempting','unknown')", (state, receipt, code, key))

    def finish(self, key, receipt):
        if not isinstance(receipt,str) or not receipt:
            raise LedgerError('missing feedback receipt')
        self._finish(key, 'sent', receipt)

    def unknown(self, key, code=None):
        self._finish(key, 'unknown', code=code)

    def reject(self, key, code):
        self._finish(key, 'rejected', code=code)

    def items(self):
        with self.ledger._lock:
            return [dict(r) for r in self.ledger.db.execute('SELECT * FROM feedback_items ORDER BY rowid')]

    def recover(self):
        with self.ledger.transaction():
            self.ledger.db.execute("UPDATE feedback_items SET state='unknown' WHERE state='attempting'")


class FeedbackPump:
    def __init__(self, store, transport):
        self.store, self.transport = store, transport
        self._wake, self._stop, self._network = Event(), Event(), Lock()
        self._lifecycle = Condition()
        self._reconciling = 0
        self._thread = Thread(target=self._run, name='feedback', daemon=True)
        self._thread.start()

    def kick(self):
        if not self._stop.is_set():
            self._wake.set()

    def _run(self):
        while True:
            self._wake.wait()
            self._wake.clear()
            if self._stop.is_set():
                return
            while not self._stop.is_set():
                # Reconciliation may block here; claim only after it releases
                # serialization, so terminal notices remain unattempted.
                with self._network:
                    if self._stop.is_set():
                        return
                    item = self.store.claim_one()
                    if item is None:
                        break
                    try:
                        receipt = self.transport.send(item)
                        self.store.finish(item['key'], receipt)
                    except FeedbackRejected as exc:
                        self.store.reject(item['key'], exc.code)
                    except Exception as exc:
                        self.store.unknown(item['key'], getattr(exc, 'code', None))

    def reconcile(self, key):
        with self._lifecycle:
            if self._stop.is_set():
                raise RuntimeError('feedback pump is closed')
            self._reconciling += 1
        try:
            item = next((i for i in self.store.items() if i['key'] == key), None)
            if item is None or item['state'] != 'unknown' or item['kind'] != 'reaction':
                return
            try:
                with self._network:
                    receipt = self.transport.find_reaction(item)
                if receipt:
                    self.store.finish(key, receipt)
            except Exception:
                pass
        finally:
            with self._lifecycle:
                self._reconciling -= 1
                self._lifecycle.notify_all()

    def close(self):
        with self._lifecycle:
            self._stop.set()
        self._wake.set()
        self._thread.join()
        with self._lifecycle:
            self._lifecycle.wait_for(lambda: self._reconciling == 0)
