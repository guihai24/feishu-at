"""Explicit operator decisions, distinct from authenticated agent results.

The caller must stop the receiver/hook and all commands, hold any runtime
ownership lock, and save a consistent database backup before calling.
This operation never calls a model or sends a network message.
"""
from datetime import datetime, timezone
import json

from .ledger import LedgerError


def abort_root(ledger, scope, root, reason, *, owner_stopped=False):
    if owner_stopped is not True:
        raise LedgerError('stop the owner before operator reconciliation')
    if not all(type(v) is str and v for v in (scope, root, reason)) or len(root) > 128 or len(reason) > 500:
        raise LedgerError('explicit scope, root and bounded reason required')
    with ledger.transaction():
        identity = ledger.db.execute('SELECT scope FROM runtime_identity').fetchone()
        if identity is None or identity['scope'] != scope:
            raise LedgerError('operator scope does not match this installed state')
        old = ledger.db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?', (scope, root)).fetchone()
        if old:
            return {'root_task_id': root, 'state': 'operator_aborted', 'already_aborted': True}
        tables = {r[0] for r in ledger.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        jobs = [dict(r) for r in ledger.db.execute('SELECT task,state,scope FROM jobs WHERE json_extract(payload,\'$.root_task_id\')=?', (root,))]
        muse = [dict(r) for r in ledger.db.execute('SELECT task,state FROM muse_tasks WHERE json_extract(payload,\'$.root_task_id\')=?', (root,))] if 'muse_tasks' in tables else []
        if not jobs and not muse:
            raise LedgerError('root has no assignments in this installed state')
        if any(r['scope'] != scope or r['state'] in {'starting', 'bound'} for r in jobs):
            raise LedgerError('root has another scope or running execution')
        executions = [dict(r) for r in ledger.db.execute("SELECT task,state FROM executions WHERE task IN (SELECT task FROM jobs WHERE json_extract(payload,'$.root_task_id')=?)", (root,))]
        batches = [dict(r) for r in ledger.db.execute('SELECT parent,generation,state,scope FROM batches WHERE root=?', (root,))]
        sends = [dict(r) for r in ledger.db.execute("SELECT event,state,json_extract(request,'$.app_id') || ':' || json_extract(request,'$.chat_id') AS scope FROM sends WHERE json_extract(envelope,'$.root_task_id')=?", (root,))]
        roots = [dict(r) for r in ledger.db.execute("SELECT task,state FROM roots WHERE task IN (SELECT task FROM jobs WHERE json_extract(payload,'$.root_task_id')=?)", (root,))]
        wakes = [dict(r) for r in ledger.db.execute('SELECT parent,generation,state FROM wakes WHERE parent IN (SELECT parent FROM batches WHERE root=?)', (root,))]
        if any(r['scope'] != scope for r in batches + sends):
            raise LedgerError('root contains records from another application scope')
        if (any(r['state'] in {'starting', 'bound'} for r in executions)
                or any(r['state'] in {'starting', 'inflight'} for r in batches)
                or any(r['state'] in {'sending', 'unknown'} for r in sends + roots)
                or any(r['state'] == 'starting' for r in wakes)):
            raise LedgerError('in-flight or uncertain delivery needs reconciliation first')
        prior = {'jobs': jobs, 'executions': executions, 'muse_tasks': muse,
                 'batches': batches, 'sends': sends, 'roots': roots, 'wakes': wakes}
        ledger.db.execute('INSERT INTO root_aborts VALUES (?,?,?,?,?)',
                          (scope, root, datetime.now(timezone.utc).isoformat(), reason, json.dumps(prior, sort_keys=True)))
        ledger.db.execute("UPDATE jobs SET state='operator_aborted' WHERE json_extract(payload,'$.root_task_id')=? AND state IN ('pending','waiting','unknown')", (root,))
        ledger.db.execute("UPDATE executions SET state='operator_aborted' WHERE task IN (SELECT task FROM jobs WHERE json_extract(payload,'$.root_task_id')=?) AND state IN ('waiting','unknown')", (root,))
        ledger.db.execute("UPDATE batches SET state='operator_aborted' WHERE root=? AND state NOT IN ('delivered')", (root,))
        ledger.db.execute("UPDATE sends SET state='operator_aborted' WHERE json_extract(envelope,'$.root_task_id')=? AND state='pending'", (root,))
        ledger.db.execute("UPDATE roots SET state='operator_aborted' WHERE task IN (SELECT task FROM jobs WHERE json_extract(payload,'$.root_task_id')=?) AND state='pending'", (root,))
        if muse:
            ledger.db.execute("UPDATE muse_tasks SET state='operator_aborted',claim_digest=NULL WHERE json_extract(payload,'$.root_task_id')=? AND state IN ('pending','active','unknown')", (root,))
            if 'muse_preparations' in tables:
                ledger.db.execute("UPDATE muse_preparations SET state='operator_aborted' WHERE state='prepared' AND task IN (SELECT task FROM muse_tasks WHERE json_extract(payload,'$.root_task_id')=?)", (root,))
        return {'root_task_id': root, 'state': 'operator_aborted', 'already_aborted': False,
                'assignment_count': len(jobs) + len(muse), 'pending_send_count': sum(r['state'] == 'pending' for r in sends)}
