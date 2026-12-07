"""Operation-specific human intent evidence, independent of platform approval."""
from contextlib import closing
from pathlib import Path
import sqlite3

from .ledger import LedgerError
from .notification_store import suppress_decided_pending

FIELDS = ('key','message','version','disclosure_message','user','decision',
          'confirmation_message','confirmed_at_ms','confirmation_digest','disclosure_at_ms','reply_root')
PUBLIC_FIELDS = ('key','message','disclosure_message','user','decision','confirmation_message','confirmed_at_ms')


class ConfirmationStore:
    def __init__(self, notification_service):
        self.service = notification_service
        self.service.store.suppress_decisions = True
        self.ledger = notification_service.ledger
        with self.ledger.transaction():
            self.ledger.db.execute('''CREATE TABLE IF NOT EXISTS confirmation_decisions (
                key TEXT PRIMARY KEY REFERENCES notification_intents(key), message TEXT NOT NULL,
                version TEXT NOT NULL, disclosure_message TEXT NOT NULL, user TEXT NOT NULL,
                decision TEXT NOT NULL CHECK(decision IN ('confirmed','declined')),
                confirmation_message TEXT NOT NULL UNIQUE, confirmed_at_ms INTEGER NOT NULL,
                confirmation_digest TEXT NOT NULL, disclosure_at_ms INTEGER NOT NULL, reply_root TEXT NOT NULL)''')

    def get(self, key):
        with self.ledger._lock:
            row = self.ledger.db.execute('SELECT * FROM confirmation_decisions WHERE key=?',(key,)).fetchone()
            return dict(row) if row else None

    @staticmethod
    def public(record):
        return {k:record[k] for k in PUBLIC_FIELDS}

    def record(self, evidence, operation, item):
        from .notification_store import OP_FIELDS
        with self.ledger.transaction():
            current = self.ledger.db.execute('SELECT * FROM notification_operations WHERE message=?',
                                             (operation['message'],)).fetchone()
            if current is None or any(current[k] != operation[k] for k in OP_FIELDS):
                raise LedgerError('confirmation operation conflict')
            if self.service.store.get(item['key']) != item:
                raise LedgerError('confirmation notification changed')
            old = self.get(evidence['key'])
            if old:
                if old != evidence:
                    raise LedgerError('confirmation evidence conflict')
            else:
                channel_table = self.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='decision_channel_decisions'").fetchone()
                if channel_table and self.ledger.db.execute('SELECT 1 FROM decision_channel_decisions WHERE key=?',
                                                           (evidence['key'],)).fetchone():
                    raise LedgerError('channel decision already recorded')
                # The primary key and unique confirmation ID serialize separate processes.
                self.ledger.db.execute('INSERT INTO confirmation_decisions VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                                       tuple(evidence[k] for k in FIELDS))
            suppress_decided_pending(self.ledger.db)
            return self.public(old or evidence)


def read_confirmation_status(endpoint, state_file):
    path = Path(state_file)
    if path.is_symlink():
        raise LedgerError('regular confirmation state required')
    if not path.exists():
        return {'scope':endpoint.scope,'items':[]}
    with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.row_factory = sqlite3.Row
        identities = db.execute('SELECT scope FROM runtime_identity').fetchall()
        if len(identities) != 1 or identities[0]['scope'] != endpoint.scope:
            raise LedgerError('confirmation status scope mismatch')
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='confirmation_decisions'").fetchone()
        items = [dict(row) for row in db.execute('SELECT '+','.join(PUBLIC_FIELDS)+' FROM confirmation_decisions ORDER BY rowid')] if exists else []
        return {'scope':endpoint.scope,'items':items}
