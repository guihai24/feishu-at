"""Pure receipt projection and read-only task acceptance queries."""
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import sqlite3
import time

from .journal import encode
from .ledger import LedgerError
from .protocol import Envelope


def project_receipt(db, endpoint, peer_apps, clock, message_id):
    try:
        if not isinstance(message_id, str) or not message_id.strip() or len(message_id) > 16384:
            raise ValueError('invalid message identity')
        scope = endpoint.scope

        def envelope(payload):
            item = Envelope(**json.loads(payload))
            item.validate()
            if encode(item) != payload:
                raise ValueError("noncanonical envelope")
            if (not isinstance(item.parent_task_id, str) or not item.parent_task_id.strip()
                    or any(agent not in peer_apps for agent in
                           (item.from_agent, item.to_agent, item.reply_to_agent))):
                raise ValueError("unbound relationship")
            return item

        def accepted(event, payload):
            rows = db.execute("""SELECT event,payload FROM receipts WHERE scope=? AND event=?
                UNION ALL SELECT event,payload FROM message_aliases WHERE scope=? AND event=?""",
                              (scope, event, scope, event)).fetchall()
            # An alias must still refer to the original accepted receipt.
            original = db.execute("SELECT payload FROM receipts WHERE scope=? AND event=?",
                                  (scope, event)).fetchone()
            if original is None or not rows or any(r['payload'] != payload for r in rows):
                raise ValueError("receipt conflict")

        def incoming_assignment(item):
            if (item.kind != 'dispatch' or item.to_agent != endpoint.agent
                    or item.from_agent == endpoint.agent or item.reply_to_agent != item.from_agent):
                raise ValueError("assignment route conflict")

        rows = db.execute("""SELECT event,payload FROM receipts WHERE scope=? AND message=?
            UNION ALL SELECT event,payload FROM message_aliases WHERE scope=? AND message=?""",
                          (scope, message_id, scope, message_id)).fetchall()
        if not rows:
            raise ValueError("missing receipt")
        received = envelope(rows[0]['payload'])
        if any(r['event'] != received.event_id or r['payload'] != rows[0]['payload'] for r in rows):
            raise ValueError("message conflict")
        accepted(received.event_id, rows[0]['payload'])
        if received.kind == 'dispatch':
            incoming_assignment(received)
            task = db.execute('SELECT * FROM muse_tasks WHERE task=?', (received.task_id,)).fetchone()
            if task is None or task['payload'] != rows[0]['payload']:
                raise ValueError("assignment conflict")
            assigned = received
        elif received.kind in {'result', 'failed'}:
            child = db.execute('SELECT * FROM muse_children WHERE task=?', (received.task_id,)).fetchone()
            if child is None or child['terminal'] != rows[0]['payload']:
                raise ValueError("terminal conflict")
            outbound = envelope(child['assignment'])
            task = db.execute('SELECT * FROM muse_tasks WHERE task=?', (child['parent'],)).fetchone()
            if task is None:
                raise ValueError("missing parent")
            assigned = envelope(task['payload'])
            incoming_assignment(assigned)
            accepted(assigned.event_id, task['payload'])
            if (assigned.task_id != task['task'] or child['parent'] != assigned.task_id
                    or outbound.kind != 'dispatch' or outbound.task_id != received.task_id
                    or outbound.parent_task_id != assigned.task_id
                    or outbound.root_task_id != assigned.root_task_id
                    or outbound.from_agent != endpoint.agent
                    or outbound.to_agent == endpoint.agent
                    or outbound.reply_to_agent != endpoint.agent
                    or (received.parent_task_id, received.root_task_id, received.from_agent,
                        received.to_agent, received.reply_to_agent) !=
                       (assigned.task_id, assigned.root_task_id, outbound.to_agent,
                        endpoint.agent, endpoint.agent)):
                raise ValueError("child relationship conflict")
            send = db.execute('SELECT envelope FROM sends WHERE event=?', (outbound.event_id,)).fetchone()
            if send is None or send['envelope'] != child['assignment']:
                raise ValueError("outbound assignment conflict")
        else:
            raise ValueError("unsupported receipt")

        action = 'operator_review'
        if db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?',
                      (scope, received.root_task_id)).fetchone():
            action = 'none'
        elif task['state'] == 'report_queued':
            report = envelope(task['report'])
            if (report.kind not in {'result', 'failed'} or
                    (report.task_id, report.parent_task_id, report.root_task_id,
                     report.from_agent, report.to_agent, report.reply_to_agent) !=
                    (assigned.task_id, assigned.parent_task_id, assigned.root_task_id,
                     endpoint.agent, assigned.from_agent, assigned.from_agent)):
                raise ValueError("report relationship conflict")
            send = db.execute('SELECT envelope,state FROM sends WHERE event=?', (report.event_id,)).fetchone()
            if send is None or send['envelope'] != task['report']:
                raise ValueError("report conflict")
            if send['state'] in {'pending', 'sent'}:
                action = 'none'
        elif task['state'] == 'active':
            if (isinstance(task['expires'], (int, float)) and math.isfinite(task['expires'])
                    and task['expires'] > clock()
                    and isinstance(task['claim_digest'], str) and len(task['claim_digest']) == 64
                    and all(c in '0123456789abcdef' for c in task['claim_digest'])
                    and task['report'] is None):
                action = 'none' if received.kind == 'dispatch' else 'notify_result'
        elif (task['state'] == 'pending' and received.kind == 'dispatch'
              and task['claim_digest'] is None and task['expires'] is None and task['report'] is None):
            action = 'claim'
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='muse_preparations'").fetchone():
                prepared = db.execute('SELECT * FROM muse_preparations WHERE task=?', (task['task'],)).fetchone()
                if prepared is not None:
                    action = 'operator_review'
                    if (prepared['state'] == 'prepared'
                            and isinstance(prepared['deadline'], (int, float))
                            and math.isfinite(prepared['deadline']) and prepared['deadline'] > clock()
                            and prepared['body_sha'] == sha256(assigned.body.encode()).hexdigest()
                            and isinstance(prepared['digest'], str) and len(prepared['digest']) == 64
                            and all(c in '0123456789abcdef' for c in prepared['digest'])):
                        action = 'none'
        return {'version': 1, 'message_id': message_id, 'kind': received.kind,
                'task_id': received.task_id, 'parent_task_id': received.parent_task_id,
                'root_task_id': received.root_task_id, 'action': action}
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError) as exc:
        raise LedgerError('receipt metadata unavailable') from exc


@contextmanager
def readonly_state(endpoint, peers, state):
    """Open an installed identity in one read transaction, without Ledger init."""
    state = Path(state)
    if (not state.is_file() or state.is_symlink() or state.parent.stat().st_mode & 0o077):
        raise LedgerError('installed private state required')
    with closing(sqlite3.connect(state.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        identities = db.execute('SELECT scope FROM runtime_identity').fetchall()
        bindings = db.execute('SELECT binding FROM muse_identity').fetchall()
        expected = json.dumps({'agent': endpoint.agent, 'scope': endpoint.scope,
                               'bindings': dict(endpoint.bindings), 'apps': dict(peers)}, sort_keys=True)
        if (len(identities) != 1 or identities[0]['scope'] != endpoint.scope
                or len(bindings) != 1 or bindings[0]['binding'] != expected):
            raise LedgerError('installed roster or scope mismatch')
        yield db


def described_assignment(db, endpoint, peers, clock, message_id):
    control = project_receipt(db, endpoint, peers, clock, message_id)
    if control['kind'] != 'dispatch':
        raise LedgerError('an authenticated dispatch receipt is required')
    row = db.execute('SELECT * FROM muse_tasks WHERE task=?', (control['task_id'],)).fetchone()
    item = Envelope(**json.loads(row['payload']))
    return control, row, item


def read_description(endpoint, peers, state, message_id, *, clock=time.time):
    with readonly_state(endpoint, peers, state) as db:
        control, row, item = described_assignment(db, endpoint, peers, clock, message_id)
        return {'control': control, 'state': row['state'], 'requester': item.from_agent,
                'body': item.body, 'body_sha256': sha256(item.body.encode()).hexdigest()}


def read_activation_status(endpoint, peers, state, token, message_id, body_sha256, *, clock=time.time):
    if (not isinstance(token, str) or not re.fullmatch('[A-Za-z0-9_-]{43}', token)
            or not isinstance(body_sha256, str) or not re.fullmatch('[0-9a-f]{64}', body_sha256)):
        raise LedgerError('valid acceptance proof required')
    with readonly_state(endpoint, peers, state) as db:
        control, row, item = described_assignment(db, endpoint, peers, clock, message_id)
        if sha256(item.body.encode()).hexdigest() != body_sha256:
            raise LedgerError('assignment body mismatch')
        prepared = db.execute('SELECT * FROM muse_preparations WHERE task=? AND digest=?',
                              (row['task'], sha256(token.encode()).hexdigest())).fetchone()
        if prepared is None or prepared['body_sha'] != body_sha256 or prepared['message'] != message_id:
            raise LedgerError('acceptance credential mismatch')
        outcome, expires = 'operator_review', None
        if db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?',
                      (endpoint.scope, item.root_task_id)).fetchone():
            outcome = 'operator_aborted'
        elif (row['state'] == 'pending' and prepared['state'] == 'prepared'
              and row['claim_digest'] is None and row['expires'] is None and row['report'] is None
              and isinstance(prepared['deadline'], (int, float)) and math.isfinite(prepared['deadline'])):
            expires = prepared['deadline']
            outcome = 'prepared' if expires > clock() else 'expired'
        elif (row['state'] == 'active' and prepared['state'] == 'activated'
              and row['claim_digest'] == prepared['digest'] and row['report'] is None
              and isinstance(row['expires'], (int, float)) and math.isfinite(row['expires'])
              and row['expires'] > clock()):
            outcome, expires = 'active', row['expires']
        elif row['state'] == 'report_queued' and control['action'] == 'none':
            if prepared['state'] == 'activated':
                outcome = 'reported'
            elif prepared['state'] == 'expired':
                outcome = 'expired'
        return {'state': outcome, 'task_id': item.task_id, 'parent_task_id': item.parent_task_id,
                'root_task_id': item.root_task_id, 'body_sha256': body_sha256, 'expires_at': expires}
