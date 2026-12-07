"""Durable independent decision deliveries; no network or business execution."""
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import time
from uuid import NAMESPACE_URL, uuid5

from .ledger import LedgerError
from .confirmation_store import FIELDS, PUBLIC_FIELDS
from .notification_store import OP_FIELDS, DISCLOSURE_FIELDS, PUBLIC_SELECT


class LegacyChannelOperation(LedgerError):
    """The original request remains owned by the existing notification pipeline."""


class LegacyChannelDecision(LedgerError):
    """The existing confirmation pipeline already recorded this operation's choice."""


def _exists(db, name):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _key(scope, snapshot):
    identity = '/'.join((scope, snapshot['message'], snapshot['version'], 'confirmation_required', 'confirm_current'))
    return str(uuid5(NAMESPACE_URL, 'fac-notice/1/' + identity))


def _official_id(value, prefix):
    if not isinstance(value, str) or not re.fullmatch(prefix + r'[A-Za-z0-9_]{1,157}', value):
        raise LedgerError('official channel receipt required')


def _public(evidence):
    return {k: evidence[k] for k in PUBLIC_FIELDS + ('channel',)} | {'host_acceptance': 'unsupported'}


class DecisionChannelStore:
    def __init__(self, ledger, endpoint):
        self.ledger, self.endpoint = ledger, endpoint
        with ledger.transaction():
            self._scope()
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS decision_channel_operations (
                key TEXT PRIMARY KEY, message TEXT NOT NULL UNIQUE, version TEXT NOT NULL,
                snapshot TEXT NOT NULL, disclosure TEXT NOT NULL, created_at REAL NOT NULL)''')
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS decision_channel_deliveries (
                key TEXT NOT NULL REFERENCES decision_channel_operations(key),
                channel TEXT NOT NULL CHECK(channel IN ('dm','group')), uuid TEXT NOT NULL UNIQUE,
                state TEXT NOT NULL CHECK(state IN ('pending','attempting','sent','rejected','unknown','obsolete')),
                content TEXT, created_at REAL NOT NULL, attempted_at REAL, receipt TEXT, chat_id TEXT,
                error_type TEXT, PRIMARY KEY(key,channel))''')
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS decision_channel_decisions (
                key TEXT PRIMARY KEY REFERENCES decision_channel_operations(key), message TEXT NOT NULL,
                version TEXT NOT NULL, disclosure_message TEXT NOT NULL, user TEXT NOT NULL,
                decision TEXT NOT NULL CHECK(decision IN ('confirmed','declined')),
                confirmation_message TEXT NOT NULL UNIQUE, confirmed_at_ms INTEGER NOT NULL,
                confirmation_digest TEXT NOT NULL, disclosure_at_ms INTEGER NOT NULL, reply_root TEXT NOT NULL,
                channel TEXT NOT NULL CHECK(channel IN ('dm','group')))''')

    def _scope(self):
        identity = self.ledger.db.execute('SELECT scope FROM runtime_identity').fetchall()
        if len(identity) != 1 or identity[0]['scope'] != self.endpoint.scope:
            raise LedgerError('decision channel runtime mismatch')

    def register(self, snapshot, disclosure):
        snapshot = {k: snapshot[k] for k in OP_FIELDS}
        disclosure = {k: disclosure[k] for k in DISCLOSURE_FIELDS}
        if (disclosure['category'], disclosure['required_action']) != ('confirmation_required', 'confirm_current'):
            raise LedgerError('current-operation channel disclosure required')
        key = _key(self.endpoint.scope, snapshot)
        with self.ledger.transaction():
            self._scope()
            db = self.ledger.db
            if _exists(db, 'notification_operations'):
                old = db.execute('SELECT * FROM notification_operations WHERE message=?', (snapshot['message'],)).fetchone()
                if old:
                    if any(old[k] != snapshot[k] for k in OP_FIELDS):
                        raise LedgerError('immutable channel operation conflict')
                    intent = self.legacy(key)
                    if intent and any(intent[k] != disclosure[k] for k in DISCLOSURE_FIELDS):
                        raise LedgerError('immutable channel disclosure conflict')
                    raise LegacyChannelOperation('legacy notification owns original request')
            old = db.execute('SELECT * FROM decision_channel_operations WHERE message=?', (snapshot['message'],)).fetchone()
            if old:
                if (old['key'], old['version'], old['snapshot'], old['disclosure']) != (
                        key, snapshot['version'], _json(snapshot), _json(disclosure)):
                    raise LedgerError('immutable channel registration conflict')
                return self.get(key)
            now = time.time()
            db.execute('INSERT INTO decision_channel_operations VALUES (?,?,?,?,?,?)',
                       (key, snapshot['message'], snapshot['version'], _json(snapshot), _json(disclosure), now))
            for channel in ('dm', 'group'):
                uuid = str(uuid5(NAMESPACE_URL, 'fac-channel/1/' + self.endpoint.scope + '/' + key + '/' + channel))
                db.execute('''INSERT INTO decision_channel_deliveries
                    (key,channel,uuid,state,created_at) VALUES (?,?,?,'pending',?)''',
                    (key, channel, uuid, now))
            return self.get(key)

    def get(self, key):
        with self.ledger._lock:
            row = self.ledger.db.execute('SELECT * FROM decision_channel_operations WHERE key=?', (key,)).fetchone()
            if row is None:
                raise LedgerError('unknown decision channel key')
            return dict(key=row['key'], snapshot=json.loads(row['snapshot']),
                        disclosure=json.loads(row['disclosure']), created_at=row['created_at'])

    def delivery(self, key, channel):
        with self.ledger._lock:
            row = self.ledger.db.execute('SELECT * FROM decision_channel_deliveries WHERE key=? AND channel=?',
                                         (key, channel)).fetchone()
            if row is None:
                raise LedgerError('unknown decision channel delivery')
            return dict(row)

    def legacy(self, key):
        """Internal legacy intent only; callers must reauthenticate before acting."""
        with self.ledger._lock:
            if not _exists(self.ledger.db, 'notification_intents'):
                return None
            row = self.ledger.db.execute(PUBLIC_SELECT.replace('SELECT n.key,', 'SELECT n.content,n.key,') +
                                         ' WHERE n.key=?', (key,)).fetchone()
            return dict(row) if row else None

    def claim(self, key, channel, content):
        """Caller holds the existing cross-process notification network lock."""
        with self.ledger.transaction():
            self.delivery(key, channel)  # Invalid identities never recover unrelated attempts.
            self.ledger.db.execute("""UPDATE decision_channel_deliveries
                SET state='unknown',error_type='Interrupted' WHERE state='attempting'""")
            current = self.delivery(key, channel)
            if current['state'] != 'pending':
                return None
            if self.decision(key) is not None:
                self.ledger.db.execute("UPDATE decision_channel_deliveries SET state='obsolete' WHERE key=? AND state='pending'", (key,))
                return None
            self.ledger.db.execute("""UPDATE decision_channel_deliveries
                SET state='attempting',attempted_at=?,content=? WHERE key=? AND channel=?""",
                (time.time(), content, key, channel))
            return self.delivery(key, channel)

    def note_receipt(self, key, channel, uuid, receipt, chat_id):
        """Persist possible official create receipt before remote GET verification."""
        _official_id(receipt, 'om_')
        _official_id(chat_id, 'oc_')
        with self.ledger.transaction():
            current = self.delivery(key, channel)
            if current['uuid'] != uuid or current['state'] != 'attempting':
                raise LedgerError('channel receipt conflict')
            if (current['receipt'] is not None or current['chat_id'] is not None) and (
                    current['receipt'], current['chat_id']) != (receipt, chat_id):
                raise LedgerError('immutable channel receipt conflict')
            self.ledger.db.execute('UPDATE decision_channel_deliveries SET receipt=?,chat_id=? WHERE key=? AND channel=?',
                                   (receipt, chat_id, key, channel))

    def finish(self, key, channel, uuid, state, *, error_type=None):
        if state not in {'sent', 'rejected', 'unknown'}:
            raise LedgerError('invalid channel outcome')
        if error_type is not None and (not isinstance(error_type, str) or
                not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]{0,63}', error_type)):
            raise LedgerError('channel error type identifier required')
        with self.ledger.transaction():
            current = self.delivery(key, channel)
            if current['uuid'] != uuid or current['state'] not in {'attempting', 'unknown'}:
                raise LedgerError('channel outcome conflict')
            if state == 'sent' and (not current['receipt'] or not current['chat_id']):
                raise LedgerError('official channel receipt required')
            self.ledger.db.execute('UPDATE decision_channel_deliveries SET state=?,error_type=? WHERE key=? AND channel=?',
                                   (state, error_type, key, channel))
            return self.delivery(key, channel)

    def decision(self, key):
        with self.ledger._lock:
            row = self.ledger.db.execute('SELECT * FROM decision_channel_decisions WHERE key=?', (key,)).fetchone()
            return dict(row) if row else None

    def record(self, evidence):
        if set(evidence) != set(FIELDS + ('channel',)):
            raise LedgerError('complete channel evidence required')
        for field in ('message', 'disclosure_message', 'confirmation_message', 'reply_root'):
            _official_id(evidence[field], 'om_')
        if (evidence['decision'] not in {'confirmed', 'declined'} or
                not isinstance(evidence['confirmation_digest'], str) or
                not re.fullmatch(r'[0-9a-f]{64}', evidence['confirmation_digest']) or
                any(type(evidence[field]) is not int or not 0 < evidence[field] < 10 ** 16
                    for field in ('confirmed_at_ms', 'disclosure_at_ms')) or
                evidence['disclosure_at_ms'] > evidence['confirmed_at_ms']):
            raise LedgerError('valid channel decision evidence required')
        with self.ledger.transaction():
            db = self.ledger.db
            key = evidence['key']
            operation = self.get(key)
            snapshot = operation['snapshot']
            if (snapshot['message'], snapshot['version'], snapshot['requester'], snapshot['target']) != (
                    evidence['message'], evidence['version'], evidence['user'], evidence['user']):
                raise LedgerError('channel decision operation conflict')
            delivery = self.delivery(key, evidence['channel'])
            if delivery['state'] != 'sent' or delivery['receipt'] != evidence['disclosure_message']:
                raise LedgerError('sent channel disclosure required')
            if _exists(db, 'confirmation_decisions') and db.execute(
                    'SELECT 1 FROM confirmation_decisions WHERE key=?', (key,)).fetchone():
                raise LegacyChannelDecision('legacy confirmation decision already recorded')
            old = self.decision(key)
            if old:
                if old != evidence:
                    raise LedgerError('channel decision evidence conflict')
            else:
                try:
                    db.execute('INSERT INTO decision_channel_decisions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
                               tuple(evidence[k] for k in FIELDS + ('channel',)))
                except sqlite3.IntegrityError as exc:
                    raise LedgerError('channel decision evidence conflict') from exc
            db.execute("UPDATE decision_channel_deliveries SET state='obsolete' WHERE key=? AND state='pending'", (key,))
            return _public(old or evidence)


def read_channel_status(endpoint, state_file):
    """Public read-only status never creates schema or recovers attempts."""
    path = Path(state_file)
    if path.is_symlink():
        raise LedgerError('regular decision channel state required')
    empty = {'scope': endpoint.scope, 'items': []}
    if not path.exists():
        return empty
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        if not _exists(db, 'runtime_identity'):
            return empty
        identity = db.execute('SELECT scope FROM runtime_identity').fetchall()
        if len(identity) != 1 or identity[0]['scope'] != endpoint.scope:
            raise LedgerError('decision channel status scope mismatch')
        if not all(_exists(db, name) for name in ('decision_channel_operations', 'decision_channel_deliveries', 'decision_channel_decisions')):
            return empty
        items = []
        for row in db.execute('SELECT key,message,created_at FROM decision_channel_operations ORDER BY rowid'):
            item = dict(row)
            item['deliveries'] = [{k: delivery[k] for k in delivery.keys() if k != 'content'}
                                  for delivery in db.execute('SELECT * FROM decision_channel_deliveries WHERE key=? ORDER BY rowid', (row['key'],))]
            evidence = db.execute('SELECT * FROM decision_channel_decisions WHERE key=?', (row['key'],)).fetchone()
            if evidence:
                item.update(_public(evidence))
            items.append(item)
        return {'scope': endpoint.scope, 'items': items}
