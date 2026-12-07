"""Scoped durable notification intents; no business execution or recovery."""
from contextlib import closing
from pathlib import Path
import sqlite3
import time
from uuid import NAMESPACE_URL, uuid5

from .ledger import LedgerError

OP_FIELDS = ('message', 'version', 'source', 'requester', 'target', 'task', 'parent',
             'root', 'reply_parent', 'reply_root')
DISCLOSURE_FIELDS = ('category', 'required_action', 'purpose', 'impact', 'reason', 'risk', 'risk_basis')
PUBLIC_SELECT = '''SELECT n.key,n.state,n.category,n.required_action,n.purpose,n.impact,
    n.reason,n.risk,n.risk_basis,n.created_at,n.attempted_at,n.receipt,
    o.message,o.source,o.requester,o.target,o.task,o.parent,o.root
    FROM notification_intents n JOIN notification_operations o ON o.message=n.message'''


def suppress_decided_pending(db):
    """Apply recorded user choices only to unattempted notification intents."""
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='confirmation_decisions'").fetchone():
        db.execute("""UPDATE notification_intents SET state='obsolete' WHERE state='pending'
            AND EXISTS (SELECT 1 FROM confirmation_decisions c JOIN notification_operations o
                ON o.message=c.message AND o.version=c.version
                WHERE c.message=notification_intents.message AND (c.decision='declined'
                  OR (notification_intents.category='confirmation_required'
                      AND notification_intents.required_action='confirm_current')))""")


class NotificationStore:
    def __init__(self, ledger, endpoint, *, suppress_decisions=False):
        self.ledger, self.endpoint = ledger, endpoint
        self.suppress_decisions = suppress_decisions
        with ledger.transaction():
            identity = ledger.db.execute('SELECT scope FROM runtime_identity').fetchall()
            if len(identity) != 1 or identity[0]['scope'] != endpoint.scope:
                raise LedgerError('notification runtime mismatch')
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS notification_operations (
                message TEXT PRIMARY KEY, version TEXT NOT NULL, source TEXT NOT NULL,
                requester TEXT NOT NULL, target TEXT NOT NULL, task TEXT, parent TEXT,
                root TEXT, reply_parent TEXT, reply_root TEXT)''')
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS notification_intents (
                key TEXT PRIMARY KEY, message TEXT NOT NULL REFERENCES notification_operations(message),
                category TEXT NOT NULL, required_action TEXT NOT NULL, purpose TEXT NOT NULL,
                impact TEXT NOT NULL, reason TEXT NOT NULL, risk TEXT NOT NULL, risk_basis TEXT NOT NULL,
                state TEXT NOT NULL, created_at REAL NOT NULL, attempted_at REAL,
                receipt TEXT, error_type TEXT, content TEXT,
                UNIQUE(message,category,required_action))''')

    def register(self, operation, disclosure):
        values = tuple(operation[k] for k in OP_FIELDS)
        with self.ledger.transaction():
            channel_table = self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='decision_channel_operations'").fetchone()
            if channel_table and self.ledger.db.execute('SELECT 1 FROM decision_channel_operations WHERE message=?',
                                                       (operation['message'],)).fetchone():
                raise LedgerError('channel notification owns original request')
            old = self.ledger.db.execute('SELECT * FROM notification_operations WHERE message=?',
                                         (operation['message'],)).fetchone()
            if old and tuple(old[k] for k in OP_FIELDS) != values:
                raise LedgerError('immutable notification operation conflict')
            if not old:
                self.ledger.db.execute('INSERT INTO notification_operations VALUES (?,?,?,?,?,?,?,?,?,?)', values)
            identity = '/'.join((self.endpoint.scope, operation['message'], operation['version'],
                                 disclosure['category'], disclosure['required_action']))
            key = str(uuid5(NAMESPACE_URL, 'fac-notice/1/'+identity))
            self.ledger.db.execute('''INSERT OR IGNORE INTO notification_intents
                (key,message,category,required_action,purpose,impact,reason,risk,risk_basis,state,created_at)
                VALUES (?,?,?,?,?,?,?,?,?,'pending',?)''',
                (key, operation['message']) + tuple(disclosure[k] for k in DISCLOSURE_FIELDS) + (time.time(),))
            if self.suppress_decisions:
                suppress_decided_pending(self.ledger.db)
            return dict(self.ledger.db.execute(PUBLIC_SELECT+' WHERE n.key=?', (key,)).fetchone())

    def items(self):
        with self.ledger._lock:
            return [dict(r) for r in self.ledger.db.execute(PUBLIC_SELECT+' ORDER BY n.rowid')]

    def get(self, key):
        with self.ledger._lock:
            row = self.ledger.db.execute(
                PUBLIC_SELECT.replace('SELECT n.key,', 'SELECT n.content,n.key,')+' WHERE n.key=?', (key,)).fetchone()
            if row is None:
                raise LedgerError('unknown notification key')
            return dict(row)

    def claim_one(self, terminal, render):
        """Only called while the shared cross-process send lock is held."""
        with self.ledger.transaction():
            self.ledger.db.execute("UPDATE notification_intents SET state='unknown',error_type='Interrupted' WHERE state='attempting'")
            if self.suppress_decisions:
                suppress_decided_pending(self.ledger.db)
            rows = self.ledger.db.execute(PUBLIC_SELECT+" WHERE n.state='pending' ORDER BY n.rowid").fetchall()
            for row in rows:
                item = dict(row)
                if terminal(item):
                    self.ledger.db.execute("UPDATE notification_intents SET state='obsolete' WHERE key=?", (item['key'],))
                    continue
                item.update(state='attempting', attempted_at=time.time(), content=render(item))
                self.ledger.db.execute("UPDATE notification_intents SET state='attempting',attempted_at=?,content=? WHERE key=?",
                                       (item['attempted_at'], item['content'], item['key']))
                return item
        return None

    def finish(self, key, state, *, receipt=None, error_type=None):
        if state not in {'sent', 'unknown', 'rejected'} or (state == 'sent' and
                (not isinstance(receipt, str) or not receipt.startswith('om_'))):
            raise LedgerError('invalid notification outcome')
        with self.ledger.transaction():
            self.ledger.db.execute('''UPDATE notification_intents SET state=?,receipt=?,error_type=?
                WHERE key=? AND state IN ('attempting','unknown')''', (state, receipt, error_type, key))


def read_notification_status(endpoint, state_file):
    """Read-only queries never create, expire, recover, or consume anything."""
    path = Path(state_file)
    if path.is_symlink():
        raise LedgerError('regular notification state required')
    if not path.exists():
        return {'scope': endpoint.scope, 'items': []}
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        identities = db.execute('SELECT scope FROM runtime_identity').fetchall()
        if len(identities) != 1 or identities[0]['scope'] != endpoint.scope:
            raise LedgerError('notification status scope mismatch')
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='notification_intents'").fetchone()
        return {'scope': endpoint.scope, 'items': [dict(r) for r in db.execute(
            PUBLIC_SELECT+' ORDER BY n.rowid')] if exists else []}
