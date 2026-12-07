"""Operator termination records decisions, never fabricated agent outcomes."""
from dataclasses import replace
import json

import pytest

from collab_probe.coordinator import Coordinator
from collab_probe.ledger import Ledger, LedgerError
from collab_probe.protocol import Envelope
from collab_probe.task_tools import TaskTools
from collab_probe.transport import prepare
from test_coordinator import C, H, raw
from test_task_tools import context
from test_muse_adapter import adapter, intake, QueryAPI
from test_muse_api import response_for
from test_muse_cli import cli, config_in


def terminate(db, scope, root, *, stopped=True):
    from collab_probe.operator_abort import abort_root
    return abort_root(db, scope, root, 'failed-test-observation', owner_stopped=stopped)


def waiting(db):
    db.bind_runtime(C.scope)
    ctx = context(db)
    tools = TaskTools(Coordinator(C, db))
    tools.call('collab_dispatch', {'tasks': [
        {'agent': 'hermes', 'body': 'first'}, {'agent': 'hermes', 'body': 'second'},
    ]}, ctx)
    outgoing = db.outgoing()
    sent = db.claim_outgoing()
    db.finish_send(sent['event_id'], 'om_real_dispatch')
    reply = replace(outgoing[0]['envelope'], event_id='real-result', kind='result',
                    from_agent='hermes', to_agent='codex', reply_to_agent='codex', body='REAL_RESULT')
    db.accept(C.scope, 'om_real_result', reply)
    db.save_job_output('p', 'a1', 'pending', [], 'waiting')
    return outgoing, reply


def test_abort_preserves_real_results_sent_records_and_other_root(tmp_path):
    with Ledger(tmp_path / 'db') as db:
        outgoing, reply = waiting(db)
        other = Envelope('other-event', 'other', None, 'other', 'dispatch', 'codex', 'codex', 'codex', 'other')
        db.intake_dispatch(C.scope, 'local:other', other)
        db.claim_job('other', 'old-attempt')
        db.unknown_job('other')
        before_receipts = [dict(r) for r in db.db.execute('SELECT * FROM receipts')]
        result = terminate(db, C.scope, 'p')
        assert result['state'] == 'operator_aborted'
        assert db.job('p')['state'] == db.execution('p')['state'] == 'operator_aborted'
        assert db.execution('p')['final_response'] == 'pending'
        assert db.job('other')['state'] == 'unknown'
        after = db.outgoing()
        assert [(s['state'], s['message_id']) for s in after] == [('sent', 'om_real_dispatch'), ('operator_aborted', None)]
        assert [s['envelope'] for s in after] == [s['envelope'] for s in outgoing]
        terminals = [r[0] for r in db.db.execute('SELECT terminal FROM children ORDER BY rowid')]
        assert json.loads(terminals[0])['body'] == 'REAL_RESULT' and terminals[1] is None
        assert [dict(r) for r in db.db.execute('SELECT * FROM receipts')] == before_receipts
        assert db.claim_outgoing() is None
        assert terminate(db, C.scope, 'p')['already_aborted'] is True
        assert db.db.execute('SELECT count(*) FROM root_aborts').fetchone()[0] == 1


def test_late_dispatch_and_result_cannot_reopen_aborted_root(tmp_path):
    path = tmp_path / 'db'
    with Ledger(path) as db:
        outgoing, _ = waiting(db)
        terminate(db, C.scope, 'p')
    with Ledger(path) as db:
        coordinator = Coordinator(C, db)
        late = replace(outgoing[1]['envelope'], event_id='late-result', kind='result', from_agent='hermes',
                       to_agent='codex', reply_to_agent='codex', body='LATE_REAL_RESULT')
        assert coordinator.ingest(raw(C, late)) == 'quarantined'
        dispatched = Envelope('late-dispatch', 'new-old-child', 'some-parent', 'p', 'dispatch',
                              'hermes', 'codex', 'hermes', 'old work')
        assert coordinator.ingest(raw(C, dispatched)) == 'quarantined'
        assert len(db.jobs()) == 1 and db.job('p')['state'] == 'operator_aborted'
        fresh = replace(dispatched, event_id='fresh-event', task_id='fresh-child', root_task_id='fresh-root')
        assert coordinator.ingest(raw(C, fresh)) == 'consumed'
        assert db.job('fresh-child')['state'] == 'pending'


def test_aborted_root_cannot_queue_new_outgoing_message(tmp_path):
    with Ledger(tmp_path / 'db') as db:
        outgoing, _ = waiting(db)
        terminate(db, C.scope, 'p')
        later = replace(outgoing[0]['envelope'], event_id='later-outgoing', task_id='later-child')
        with pytest.raises(LedgerError):
            db._queue(later, prepare(C, later))
        assert len(db.outgoing()) == 2


@pytest.mark.parametrize('blocked', ['owner_running', 'execution_bound', 'sending', 'unknown_send', 'unknown_root'])
def test_abort_preflight_rejects_unsafe_or_unknown_target_without_partial_changes(tmp_path, blocked):
    with Ledger(tmp_path / 'db') as db:
        if blocked == 'execution_bound':
            db.bind_runtime(C.scope)
            context(db)
        else:
            waiting(db)
        if blocked in {'sending', 'unknown_send'}:
            send = db.claim_outgoing()
            if blocked == 'unknown_send':
                db.unknown_send(send['event_id'])
        before = [(r['task'], r['state']) for r in db.jobs()]
        with pytest.raises(LedgerError):
            terminate(db, C.scope, 'missing' if blocked == 'unknown_root' else 'p', stopped=blocked != 'owner_running')
        assert [(r['task'], r['state']) for r in db.jobs()] == before
        assert db.db.execute('SELECT count(*) FROM root_aborts').fetchone()[0] == 0


def test_abort_requires_matching_installed_application_scope(tmp_path):
    with Ledger(tmp_path / 'db') as db:
        waiting(db)
        with pytest.raises(LedgerError):
            terminate(db, 'cli_other:oc_other', 'p')
        assert db.job('p')['state'] == 'waiting'


@pytest.mark.parametrize('foreign', ['batch_and_send', 'send_only'])
def test_abort_refuses_mixed_scope_root_before_changing_any_rows(tmp_path, foreign):
    with Ledger(tmp_path / 'db') as db:
        waiting(db)
        if foreign == 'batch_and_send':
            coordinator = Coordinator(H, db)
            generation = coordinator.begin('foreign-parent', 'foreign-session', 'p')
            coordinator.dispatch('foreign-parent', generation, 'codex', 'foreign work')
            coordinator.seal('foreign-parent', generation)
        else:
            env = Envelope('foreign-send', 'foreign-child', 'foreign-parent', 'p', 'dispatch',
                           'hermes', 'codex', 'hermes', 'foreign work')
            with db.transaction():
                db._queue(env, prepare(H, env))
        before = list(db.db.iterdump())
        with pytest.raises(LedgerError):
            terminate(db, C.scope, 'p')
        assert list(db.db.iterdump()) == before


def test_muse_abort_revokes_old_claim_frees_slot_and_preserves_terminal_data(tmp_path):
    with adapter(tmp_path / 'state/db') as a:
        intake(a)
        claim = a.claim()
        child = a.dispatch(claim['token'], 'hermes', 'work')
        sent = a.ledger.claim_outgoing()
        a.ledger.finish_send(sent['event_id'], 'om_real_dispatch')
        intake(a, message='om_result', event='real-result', task=child['task_id'], parent='assignment',
               kind='result', sender='hermes', body='REAL_RESULT')
        intake(a, message='om_busy', event='busy-event', task='busy-other', root='another-root', sender='hermes')
        old_report = a.ledger.outgoing()[1]['envelope']
        result = terminate(a.ledger, a.endpoint.scope, 'root')
        assert result['state'] == 'operator_aborted'
        with pytest.raises(LedgerError):
            a.results(claim['token'])
        row = a.ledger.db.execute('SELECT state,claim_digest FROM muse_tasks WHERE task=?', ('assignment',)).fetchone()
        assert tuple(row) == ('operator_aborted', None)
        terminal = a.ledger.db.execute('SELECT terminal FROM muse_children').fetchone()[0]
        assert json.loads(terminal)['body'] == 'REAL_RESULT'
        assert a.ledger.outgoing()[1]['envelope'] == old_report
        assert a.ledger.outgoing()[1]['state'] == 'pending'
        assert intake(a, message='om_late', event='late-event', task='old-more') == 'quarantined'
        assert intake(a, message='om_fresh', event='fresh-event', task='fresh', root='fresh-root') == 'consumed'
        assert a.claim()['task_id'] == 'fresh'


def test_muse_cli_abort_is_operator_only_and_needs_no_credentials(tmp_path):
    config = config_in(tmp_path)
    with adapter(tmp_path / 'state/muse.db') as a:
        intake(a)
    missing_flag = cli(config, ['abort-root', '--root', 'root', '--reason', 'failed-test'])
    assert missing_flag.returncode != 0
    run = cli(config, ['abort-root', '--root', 'root', '--reason', 'failed-test', '--hook-stopped'])
    assert run.returncode == 0, run.stderr
    assert json.loads(run.stdout)['state'] == 'operator_aborted'
    assert json.loads(cli(config, ['claim']).stdout) is None
