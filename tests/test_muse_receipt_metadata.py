"""Read-only projections over authenticated receipts and actual SQLite state."""
import json

import pytest

from collab_probe.ledger import LedgerError
from collab_probe.operator_abort import abort_root
from test_muse_adapter import adapter, intake


def snapshot(a):
    return list(a.ledger.db.iterdump())


def metadata(a, message, action, kind='dispatch', task='assignment', parent='parent'):
    before = snapshot(a)
    control = a.receipt_metadata(message)
    assert control == dict(version=1, message_id=message, kind=kind, task_id=task,
                           parent_task_id=parent, root_task_id='root', action=action)
    assert snapshot(a) == before
    return control


def terminal(a, kind='result'):
    intake(a, body='PRIVATE_BODY_SECRET')
    claim = a.claim()
    child = a.dispatch(claim['token'], 'hermes', 'PRIVATE_CHILD_SECRET')
    assert intake(a, message='om_terminal', event='terminal_event', task=child['task_id'],
                  parent='assignment', kind=kind, sender='hermes', body='PRIVATE_RESULT_SECRET') == 'consumed'
    return claim, child


def test_dispatch_alias_and_active_are_readonly(tmp_path):
    with adapter(tmp_path / 'db') as a:
        assert intake(a, body='PRIVATE_BODY_SECRET') == 'consumed'
        assert intake(a, message='om_alias', body='PRIVATE_BODY_SECRET') == 'consumed'
        for message in ['om_assignment', 'om_alias']:
            metadata(a, message, 'claim')
        claim = a.claim()
        control = metadata(a, 'om_assignment', 'none')
        assert claim['token'] not in json.dumps(control)
        assert 'PRIVATE' not in json.dumps(control)


@pytest.mark.parametrize('kind', ['result', 'failed'])
def test_terminal_reads_never_mark_or_send(tmp_path, kind):
    with adapter(tmp_path / 'db') as a:
        claim, child = terminal(a, kind)
        metadata(a, 'om_terminal', 'notify_result', kind, child['task_id'], 'assignment')
        a.results(claim['token'])
        a.report(claim['token'], 'final')
        metadata(a, 'om_terminal', 'none', kind, child['task_id'], 'assignment')
        metadata(a, 'om_assignment', 'none')


@pytest.mark.parametrize('state', ['unknown', 'pending', 'unexpected', 'operator_aborted'])
def test_unsafe_terminal_context_needs_review(tmp_path, state):
    with adapter(tmp_path / 'db') as a:
        _, child = terminal(a)
        a.ledger.db.execute('UPDATE muse_tasks SET state=?', (state,))
        metadata(a, 'om_terminal', 'operator_review', 'result', child['task_id'], 'assignment')


def test_expired_lease_does_not_expire_or_clear_digest(tmp_path):
    now = [1000]
    with adapter(tmp_path / 'db', clock=lambda: now[0], lease_seconds=10) as a:
        _, child = terminal(a)
        now[0] = 1010
        metadata(a, 'om_assignment', 'operator_review')
        metadata(a, 'om_terminal', 'operator_review', 'result', child['task_id'], 'assignment')


def test_busy_and_aborted_actions(tmp_path):
    with adapter(tmp_path / 'db') as a:
        intake(a)
        intake(a, task='busy', event='busy_event', message='om_busy')
        metadata(a, 'om_busy', 'none', task='busy')
        abort_root(a.ledger, a.endpoint.scope, 'root', 'test', owner_stopped=True)
        metadata(a, 'om_assignment', 'none')
        metadata(a, 'om_busy', 'none', task='busy')


@pytest.mark.parametrize('fault', ['missing', 'scope', 'receipt_event', 'alias', 'payload'])
def test_invalid_receipts_fail_without_changes(tmp_path, fault):
    with adapter(tmp_path / 'db') as a:
        intake(a)
        db = a.ledger.db
        if fault == 'missing':
            message = 'missing'
        else:
            message = 'om_assignment'
        if fault == 'scope':
            db.execute("UPDATE receipts SET scope='wrong'")
        elif fault == 'receipt_event':
            db.execute("UPDATE receipts SET event='wrong'")
        elif fault == 'alias':
            db.execute("INSERT INTO message_aliases SELECT scope,message,event,'{}' FROM receipts")
        elif fault == 'payload':
            db.execute("UPDATE muse_tasks SET payload='{}'")
        before = snapshot(a)
        with pytest.raises(LedgerError, match='receipt metadata unavailable'):
            a.receipt_metadata(message)
        assert snapshot(a) == before


@pytest.mark.parametrize('location,field,value', [
    ('child', 'parent', 'wrong'), ('assignment', 'task_id', 'wrong'),
    ('assignment', 'parent_task_id', 'wrong'), ('assignment', 'root_task_id', 'wrong'),
    ('assignment', 'from_agent', 'codex'), ('assignment', 'to_agent', 'codex'),
    ('assignment', 'reply_to_agent', 'codex'), ('parent', 'task_id', 'wrong'),
    ('parent', 'root_task_id', 'wrong'), ('parent', 'to_agent', 'hermes'),
    ('parent', 'from_agent', 'muse'), ('terminal', 'body', 'conflict'),
])
def test_conflicting_relationships_are_bounded_errors(tmp_path, location, field, value):
    with adapter(tmp_path / 'db') as a:
        terminal(a)
        db = a.ledger.db
        if location == 'child':
            db.execute("INSERT INTO muse_tasks(task,payload,state) SELECT 'wrong',payload,'rejected' FROM muse_tasks")
            db.execute('UPDATE muse_children SET parent=?', (value,))
        else:
            table, column = ('muse_tasks', 'payload') if location == 'parent' else ('muse_children', location)
            payload = json.loads(db.execute(f'SELECT {column} FROM {table}').fetchone()[0])
            payload[field] = value
            db.execute(f'UPDATE {table} SET {column}=?', (json.dumps(payload, ensure_ascii=False, sort_keys=True),))
        before = snapshot(a)
        with pytest.raises(LedgerError, match='receipt metadata unavailable'):
            a.receipt_metadata('om_terminal')
        assert snapshot(a) == before


@pytest.mark.parametrize('state', ['unknown', 'sending', 'operator_aborted'])
def test_uncertain_report_delivery_needs_review(tmp_path, state):
    with adapter(tmp_path / 'db') as a:
        intake(a)
        a.report(a.claim()['token'], 'done')
        a.ledger.db.execute('UPDATE sends SET state=?', (state,))
        metadata(a, 'om_assignment', 'operator_review')


@pytest.mark.parametrize('field,value', [('claim_digest', None), ('expires', None), ('report', '{}')])
def test_incomplete_active_context_needs_review(tmp_path, field, value):
    with adapter(tmp_path / 'db') as a:
        intake(a)
        a.claim()
        a.ledger.db.execute(f'UPDATE muse_tasks SET {field}=?', (value,))
        metadata(a, 'om_assignment', 'operator_review')


def test_terminal_abort_overrides_lease(tmp_path):
    with adapter(tmp_path / 'db') as a:
        _, child = terminal(a)
        abort_root(a.ledger, a.endpoint.scope, 'root', 'test', owner_stopped=True)
        metadata(a, 'om_terminal', 'none', 'result', child['task_id'], 'assignment')


@pytest.mark.parametrize('field,value', [('claim_digest', 'z' * 64), ('expires', float('inf'))])
def test_corrupt_lease_needs_operator_review(tmp_path, field, value):
    with adapter(tmp_path / 'db') as a:
        intake(a)
        a.claim()
        a.ledger.db.execute(f'UPDATE muse_tasks SET {field}=?', (value,))
        metadata(a, 'om_assignment', 'operator_review')
