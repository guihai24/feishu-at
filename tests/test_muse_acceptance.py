from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json

import pytest

from collab_probe.ledger import LedgerError
from collab_probe.operator_abort import abort_root
from test_muse_adapter import adapter, intake

BODY = '只返回 ACCEPT_OK'
BODY_SHA = sha256(BODY.encode()).hexdigest()


def prepared(a):
    assert intake(a, body=BODY) == 'consumed'
    return a.prepare_acceptance('om_assignment', BODY_SHA)


def dump(a):
    return list(a.ledger.db.iterdump())


def test_prepare_returns_once_without_execution_or_accepted_feedback(tmp_path):
    with adapter(tmp_path / 'db', acceptance_enabled=True, feedback_enabled=True) as a:
        p = prepared(a)
        assert p['state'] == 'prepared' and p['task_id'] == 'assignment'
        assert p['body_sha256'] == BODY_SHA
        assert a.status()['tasks'][0]['state'] == 'pending'
        assert [r['stage'] for r in a.ledger.feedback.items()] == ['received']
        assert p['token'] not in '\n'.join(dump(a))
        for call in [lambda: a.dispatch(p['token'], 'hermes', 'work'),
                     lambda: a.results(p['token']), lambda: a.report(p['token'], 'premature')]:
            with pytest.raises(LedgerError):
                call()
        assert a.prepare_acceptance('om_assignment', BODY_SHA) is None
        with pytest.raises(LedgerError):
            a.claim()
        assert a.ledger.outgoing() == []


def test_activation_proves_possession_and_duplicate_never_renews(tmp_path):
    now = [1000.0]
    with adapter(tmp_path / 'db', acceptance_enabled=True, feedback_enabled=True,
                 clock=lambda: now[0]) as a:
        p = prepared(a)
        now[0] = 1100.0
        activated = a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)
        assert activated['state'] == 'active' and activated['expires_at'] == 2000.0
        assert 'token' not in activated
        now[0] = 1120.0
        assert a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA) == activated
        assert [i['stage'] for i in a.ledger.feedback.items()].count('accepted') == 1
        child = a.dispatch(p['token'], 'hermes', '只回 OK')
        with pytest.raises(LedgerError):
            a.report(p['token'], 'unread')
        intake(a, message='om_result', event='e_result', task=child['task_id'],
               parent='assignment', sender='hermes', kind='result', body='OK')
        assert a.results(p['token'])['results'][0]['body'] == 'OK'
        assert a.report(p['token'], 'OK')['to_agent'] == 'codex'
        with pytest.raises(LedgerError):
            a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)


def test_lost_prepare_return_expires_to_explicit_admission_failure(tmp_path):
    now = [1000.0]
    path = tmp_path / 'db'
    with adapter(path, acceptance_enabled=True, clock=lambda: now[0]) as a:
        prepared(a)  # The caller does not retain the return value.
    with adapter(path, acceptance_enabled=True, clock=lambda: now[0]) as a:
        assert a.prepare_acceptance('om_assignment', BODY_SHA) is None
        assert a.status()['tasks'][0]['state'] == 'pending'
        now[0] = 1150.0
        result = a.sweep_acceptances()
        assert result['expired_count'] == 1
        assert a.status()['tasks'][0]['state'] == 'report_queued'
        outgoing = a.ledger.outgoing()
        assert len(outgoing) == 1 and outgoing[0]['envelope'].kind == 'failed'
        assert outgoing[0]['envelope'].to_agent == 'codex'
        assert outgoing[0]['envelope'].body.startswith('not_accepted:')
        assert 'ACCEPT_OK' not in outgoing[0]['envelope'].body
        assert a.sweep_acceptances()['expired_count'] == 0
        assert a.prepare_acceptance('om_assignment', BODY_SHA) is None


@pytest.mark.parametrize('message,digest', [('missing', BODY_SHA),
    ('om_assignment', '0' * 64), ('om_assignment', ''), ('om_assignment', None)])
def test_prepare_rejects_wrong_receipt_or_body_without_changes(tmp_path, message, digest):
    with adapter(tmp_path / 'db', acceptance_enabled=True) as a:
        intake(a, body=BODY)
        before = dump(a)
        with pytest.raises(LedgerError):
            a.prepare_acceptance(message, digest)
        assert dump(a) == before


@pytest.mark.parametrize('fault', ['token', 'message', 'body', 'receipt'])
def test_activate_cannot_use_another_task_or_forged_proof(tmp_path, fault):
    with adapter(tmp_path / 'db', acceptance_enabled=True) as a:
        p = prepared(a)
        if fault == 'receipt':
            a.ledger.db.execute("UPDATE receipts SET payload='{}'")
        before = dump(a)
        with pytest.raises(LedgerError):
            a.activate_acceptance('wrong' if fault == 'token' else p['token'],
                'missing' if fault == 'message' else 'om_assignment',
                '0' * 64 if fault == 'body' else BODY_SHA)
        assert dump(a) == before


def test_two_process_connections_issue_only_one_preparation(tmp_path):
    with adapter(tmp_path / 'db', acceptance_enabled=True) as a, \
            adapter(tmp_path / 'db', acceptance_enabled=True) as b:
        intake(a, body=BODY)
        with ThreadPoolExecutor(max_workers=2) as pool:
            values = list(pool.map(lambda x: x.prepare_acceptance('om_assignment', BODY_SHA), [a, b]))
        assert sum(v is not None for v in values) == 1


def test_active_expiry_is_unknown_and_never_reprepared(tmp_path):
    now = [1000.0]
    with adapter(tmp_path / 'db', acceptance_enabled=True, clock=lambda: now[0]) as a:
        p = prepared(a)
        a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)
        now[0] = 1900.0
        with pytest.raises(LedgerError):
            a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)
        assert a.status()['tasks'][0]['state'] == 'unknown'
        assert a.prepare_acceptance('om_assignment', BODY_SHA) is None
        assert a.sweep_acceptances()['expired_count'] == 0
        assert a.ledger.outgoing() == []


def test_operator_abort_revokes_preparation_without_timeout_report(tmp_path):
    now = [1000.0]
    with adapter(tmp_path / 'db', acceptance_enabled=True, clock=lambda: now[0]) as a:
        p = prepared(a)
        abort_root(a.ledger, a.endpoint.scope, 'root', 'fixture', owner_stopped=True)
        assert a.ledger.db.execute('SELECT state FROM muse_preparations').fetchone()[0] == 'operator_aborted'
        now[0] = 1200.0
        assert a.sweep_acceptances()['expired_count'] == 0
        with pytest.raises(LedgerError):
            a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)
        assert a.ledger.outgoing() == []


def test_enabled_state_cannot_fall_back_to_legacy_mode(tmp_path):
    path = tmp_path / 'db'
    with adapter(path, acceptance_enabled=True) as a:
        prepared(a)
    with pytest.raises(LedgerError):
        adapter(path)


def test_mode_change_rejects_existing_unresolved_legacy_task(tmp_path):
    path = tmp_path / 'db'
    with adapter(path) as a:
        intake(a)
        before = dump(a)
    with pytest.raises(LedgerError):
        adapter(path, acceptance_enabled=True)
    with adapter(path) as a:
        assert dump(a) == before


def test_legacy_mode_does_not_create_preparation_schema_or_enable_prepare(tmp_path):
    with adapter(tmp_path / 'db') as a:
        intake(a, body=BODY)
        assert a.ledger.db.execute("SELECT 1 FROM sqlite_master WHERE name='muse_preparations'").fetchone() is None
        with pytest.raises(LedgerError):
            a.prepare_acceptance('om_assignment', BODY_SHA)
        assert a.claim()['task_id'] == 'assignment'


def test_sweep_rejects_corrupted_receipt_instead_of_reporting_another_root(tmp_path):
    now = [1000.0]
    with adapter(tmp_path / 'db', acceptance_enabled=True, clock=lambda: now[0]) as a:
        prepared(a)
        payload = json.loads(a.ledger.db.execute('SELECT payload FROM muse_tasks').fetchone()[0])
        payload['root_task_id'] = 'another_root'
        a.ledger.db.execute('UPDATE muse_tasks SET payload=?', (json.dumps(payload, ensure_ascii=False, sort_keys=True),))
        now[0] = 1150.0
        before = dump(a)
        with pytest.raises(LedgerError):
            a.sweep_acceptances()
        assert dump(a) == before


def test_prepared_metadata_has_no_claim_or_expiry_side_effect(tmp_path):
    now = [1000.0]
    with adapter(tmp_path / 'db', acceptance_enabled=True, clock=lambda: now[0]) as a:
        prepared(a)
        before = dump(a)
        assert a.receipt_metadata('om_assignment')['action'] == 'none'
        assert dump(a) == before
        now[0] = 1150.0
        assert a.receipt_metadata('om_assignment')['action'] == 'operator_review'
        assert dump(a) == before


def test_concurrent_activation_is_one_state_change_and_one_receipt(tmp_path):
    with adapter(tmp_path / 'db', acceptance_enabled=True, feedback_enabled=True, clock=lambda:1000.0) as a, \
            adapter(tmp_path / 'db', acceptance_enabled=True, feedback_enabled=True, clock=lambda:1000.0) as b:
        p = prepared(a)
        with ThreadPoolExecutor(max_workers=2) as pool:
            values = list(pool.map(lambda x:x.activate_acceptance(p['token'],'om_assignment',BODY_SHA), [a,b]))
        assert values[0] == values[1]
        assert [i['stage'] for i in a.ledger.feedback.items()].count('accepted') == 1


def test_activation_is_bound_to_the_exact_prepared_receipt(tmp_path):
    with adapter(tmp_path / 'db', acceptance_enabled=True) as a:
        p = prepared(a)
        intake(a, message='om_alias', body=BODY)
        before = dump(a)
        with pytest.raises(LedgerError):
            a.activate_acceptance(p['token'], 'om_alias', BODY_SHA)
        assert dump(a) == before
        assert a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)['state'] == 'active'


def test_duplicate_activation_cannot_accept_a_nonfinite_corrupt_lease(tmp_path):
    with adapter(tmp_path / 'db', acceptance_enabled=True) as a:
        p = prepared(a)
        a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)
        a.ledger.db.execute('UPDATE muse_tasks SET expires=?', (float('inf'),))
        before = dump(a)
        with pytest.raises(LedgerError):
            a.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)
        assert dump(a) == before


def test_legacy_connection_cannot_claim_after_persistent_mode_is_enabled(tmp_path):
    with adapter(tmp_path / 'db', feedback_enabled=True) as legacy, \
            adapter(tmp_path / 'db', acceptance_enabled=True, feedback_enabled=True) as modern:
        p = prepared(modern)
        before = dump(modern)
        with pytest.raises(LedgerError):
            legacy.claim()
        assert dump(modern) == before
        assert [i['stage'] for i in modern.ledger.feedback.items()] == ['received']
        assert modern.activate_acceptance(p['token'], 'om_assignment', BODY_SHA)['state'] == 'active'
