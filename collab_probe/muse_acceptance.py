"""Unactivated one-time credentials; no model or network operations here."""
from hashlib import sha256
import json
import math
import re
import secrets

from .ledger import LedgerError
from .protocol import Envelope

PREPARATION_SECONDS = 150


def initialize(adapter, enabled):
    db = adapter.ledger.db
    exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='muse_preparations'").fetchone()
    if exists and not enabled:
        raise LedgerError('acceptance state cannot fall back to legacy mode')
    if enabled and not exists:
        if db.execute("SELECT 1 FROM muse_tasks WHERE state IN ('pending','active','unknown')").fetchone():
            raise LedgerError('stop and reconcile unresolved tasks before changing acceptance mode')
        db.execute('''CREATE TABLE muse_preparations (
            task TEXT PRIMARY KEY REFERENCES muse_tasks(task), digest TEXT UNIQUE NOT NULL,
            deadline REAL NOT NULL, body_sha TEXT NOT NULL, state TEXT NOT NULL,
            message TEXT NOT NULL)''')


def require_enabled(adapter):
    if not adapter.acceptance_enabled:
        raise LedgerError('two-phase acceptance is not enabled')


def assignment(adapter, message_id, body_sha):
    if not isinstance(body_sha, str) or not re.fullmatch('[0-9a-f]{64}', body_sha):
        raise LedgerError('valid immutable body digest required')
    control = adapter.receipt_metadata(message_id)
    if control['kind'] != 'dispatch':
        raise LedgerError('an authenticated dispatch receipt is required')
    row = adapter.ledger.db.execute('SELECT * FROM muse_tasks WHERE task=?', (control['task_id'],)).fetchone()
    envelope = Envelope(**json.loads(row['payload']))
    if sha256(envelope.body.encode()).hexdigest() != body_sha:
        raise LedgerError('assignment body does not match the reviewed description')
    return row, envelope


def prepare(adapter, message_id, body_sha256):
    require_enabled(adapter)
    adapter._expire()
    with adapter.ledger.transaction():
        row, envelope = assignment(adapter, message_id, body_sha256)
        adapter.ledger.ensure_root_open(adapter.endpoint.scope, envelope.root_task_id)
        if row['state'] != 'pending':
            return None
        if (row['claim_digest'] is not None or row['expires'] is not None or row['report'] is not None):
            raise LedgerError('pending assignment has an incompatible claim')
        if adapter.ledger.db.execute('SELECT 1 FROM muse_preparations WHERE task=?', (row['task'],)).fetchone():
            return None
        token = secrets.token_urlsafe(32)
        deadline = adapter.clock() + PREPARATION_SECONDS
        adapter.ledger.db.execute('INSERT INTO muse_preparations VALUES (?,?,?,?,?,?)',
            (row['task'], sha256(token.encode()).hexdigest(), deadline, body_sha256, 'prepared', message_id))
        return {'state': 'prepared', 'token': token, 'expires_at': deadline,
                'task_id': envelope.task_id, 'parent_task_id': envelope.parent_task_id,
                'root_task_id': envelope.root_task_id, 'body_sha256': body_sha256}


def proof(adapter, token, message_id, body_sha256):
    if not isinstance(token, str) or not re.fullmatch('[A-Za-z0-9_-]{43}', token):
        raise LedgerError('valid prepared credential required')
    row, envelope = assignment(adapter, message_id, body_sha256)
    prepared = adapter.ledger.db.execute('SELECT * FROM muse_preparations WHERE task=? AND digest=?',
        (row['task'], sha256(token.encode()).hexdigest())).fetchone()
    if prepared is None or prepared['body_sha'] != body_sha256 or prepared['message'] != message_id:
        raise LedgerError('prepared credential does not match the assignment')
    adapter.ledger.ensure_root_open(adapter.endpoint.scope, envelope.root_task_id)
    return row, envelope, prepared


def activate(adapter, token, message_id, body_sha256):
    require_enabled(adapter)
    adapter._expire()
    with adapter.ledger.transaction():
        row, envelope, prepared = proof(adapter, token, message_id, body_sha256)
        if row['state'] == 'active' and prepared['state'] == 'activated':
            if not isinstance(row['expires'], (int, float)) or not math.isfinite(row['expires']):
                raise LedgerError('active lease is invalid')
            adapter._bound(token)  # Verify the actual active digest and lease.
            expires = row['expires']
        elif (row['state'] == 'pending' and prepared['state'] == 'prepared'
              and isinstance(prepared['deadline'], (int, float))
              and math.isfinite(prepared['deadline']) and prepared['deadline'] > adapter.clock()
              and row['claim_digest'] is None and row['expires'] is None and row['report'] is None):
            expires = adapter.clock() + adapter.lease_seconds
            adapter.ledger.db.execute("UPDATE muse_tasks SET state='active',claim_digest=?,expires=? WHERE task=?",
                (prepared['digest'], expires, row['task']))
            adapter.ledger.db.execute("UPDATE muse_preparations SET state='activated' WHERE task=?", (row['task'],))
            adapter.ledger._feedback_stage(envelope.task_id, 'accepted', 'activation')
        else:
            raise LedgerError('preparation expired, aborted or no longer activatable')
        return {'state': 'active', 'task_id': envelope.task_id,
                'parent_task_id': envelope.parent_task_id, 'root_task_id': envelope.root_task_id,
                'expires_at': expires, 'body_sha256': body_sha256}


def sweep(adapter):
    require_enabled(adapter)
    count = 0
    with adapter.ledger.transaction():
        db = adapter.ledger.db
        rows = db.execute("SELECT * FROM muse_preparations WHERE state='prepared' AND deadline<=?",
                          (adapter.clock(),)).fetchall()
        for prepared in rows:
            row, assigned = assignment(adapter, prepared['message'], prepared['body_sha'])
            if (row['task'] != prepared['task'] or row['state'] != 'pending' or row['claim_digest'] is not None
                    or row['expires'] is not None or row['report'] is not None
                    or sha256(assigned.body.encode()).hexdigest() != prepared['body_sha']
                    or db.execute('SELECT 1 FROM muse_children WHERE parent=?', (row['task'],)).fetchone()
                    or db.execute("SELECT 1 FROM sends WHERE json_extract(envelope,'$.task_id')=? OR json_extract(envelope,'$.parent_task_id')=?",
                                  (row['task'], row['task'])).fetchone()):
                raise LedgerError('expired preparation has incompatible execution evidence')
            adapter.ledger.ensure_root_open(adapter.endpoint.scope, assigned.root_task_id)
            adapter._store_report(assigned, 'not_accepted: preparation expired before activation', 'failed')
            db.execute("UPDATE muse_preparations SET state='expired' WHERE task=?", (row['task'],))
            count += 1
    return {'expired_count': count}
