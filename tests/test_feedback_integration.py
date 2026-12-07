import json
from threading import Event

import pytest

from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime, EngineOutput
from test_coordinator import C, H, raw
from test_runtime import Engine, Sender
from test_root_ingress import human
from test_muse_adapter import adapter, intake, QueryAPI
from test_muse_api import response_for
from collab_probe.protocol import Envelope


class FeedbackTransport:
    def __init__(self):
        self.received = Event()
        self.sent = []

    def send(self, item):
        self.sent.append(item)
        if item['stage'] == 'received':
            self.received.set()
        return 'receipt'

    def find_reaction(self, item):
        return None


def stages(ledger, task=None):
    return {i['stage'] for i in ledger.feedback.items()
            if i['kind'] == 'reaction' and (task is None or i['task'] == task)}


def test_feedback_arrives_while_model_waits(tmp_path):
    entered, release = Event(), Event()
    fake = FeedbackTransport()
    def work(*args):
        entered.set()
        release.wait(3)
        return EngineOutput('ok', [])
    with Runtime(C, tmp_path, Engine(work), Sender(), feedback_transport=fake) as runtime:
        try:
            RootIngress(runtime, ['ou_user']).ingest(human())
            runtime.tick()
            assert entered.wait(1)
            assert fake.received.wait(1)
            task = runtime.ledger.jobs()[0]['task']
            assert runtime.ledger.execution(task)['state'] == 'bound'
            assert stages(runtime.ledger) == {'received', 'accepted'}
        finally:
            release.set()


@pytest.mark.parametrize('mutation', ['app', 'user', 'multiple'])
def test_rejected_roots_have_no_feedback(tmp_path, mutation):
    event = human()
    if mutation == 'app': event['header']['app_id'] = 'cli_foreign'
    if mutation == 'user': event['event']['sender']['sender_id']['open_id'] = 'ou_foreign'
    if mutation == 'multiple': event['event']['message']['mentions'] *= 2
    with Runtime(C, tmp_path, Engine(), Sender(), feedback_transport=FeedbackTransport()) as r:
        assert RootIngress(r, ['ou_user']).ingest(event) == 'ignored'
        assert r.ledger.feedback.items() == []


def test_report_queued_and_dispatch_sent_are_not_completion(tmp_path):
    env = Envelope('dispatch', 'child', 'parent', 'root', 'dispatch', 'codex', 'hermes', 'codex', 'work')
    with Runtime(H, tmp_path, Engine(), Sender(), feedback_transport=FeedbackTransport()) as r:
        r.ingest(raw(H, env))
        r.tick()
        r._futures['child'].result(timeout=2)
        assert r.ledger.job('child')['state'] == 'report_queued'
        assert 'delivered' not in stages(r.ledger)
        r.tick()
        assert 'delivered' in stages(r.ledger)


def ordinary():
    response = response_for()
    item = response['data']['items'][0]
    item['sender'] = {'id': 'ou_user', 'id_type': 'open_id', 'sender_type': 'user'}
    item['msg_type'] = 'text'
    item['body']['content'] = json.dumps({'text': '@_user_1 hello'})
    return response


@pytest.mark.parametrize('valid', [True, False])
def test_muse_ordinary_requires_own_verified_user(tmp_path, valid):
    response = ordinary()
    if not valid: response['data']['items'][0]['sender']['id'] = 'ou_other_app'
    with adapter(tmp_path / 'db', feedback_enabled=True, allowed_users=['ou_user']) as a:
        assert a.ingest('om_assignment', QueryAPI(response)) == 'ordinary'
        assert len(a.ledger.feedback.items()) == int(valid)
        assert a.ledger.db.execute('SELECT count(*) FROM muse_tasks').fetchone()[0] == 0


def test_muse_lifecycle_lease_and_delivery(tmp_path):
    now = [0]
    with adapter(tmp_path / 'db', feedback_enabled=True, clock=lambda: now[0]) as a:
        intake(a)
        c = a.claim()
        assert stages(a.ledger) == {'received', 'accepted'}
        child = a.dispatch(c['token'], 'hermes', 'work')
        assert 'waiting' in stages(a.ledger)
        assert a.results(c['token'])['state'] == 'pending'
        a.flush_one(Sender())
        assert 'delivered' not in stages(a.ledger)
        now[0] = 901
        assert a.claim() is None
        assert 'blocked' in stages(a.ledger)
        assert {i['category'] for i in a.ledger.feedback.items() if i['kind'] == 'notice'} == {'lease_expired'}


def test_muse_failed_report_delivery_only_after_receipt(tmp_path):
    with adapter(tmp_path / 'db', feedback_enabled=True) as a:
        intake(a)
        c = a.claim()
        a.report(c['token'], 'failed', kind='failed')
        assert 'failed_delivered' not in stages(a.ledger)
        a.flush_one(Sender())
        assert 'failed_delivered' in stages(a.ledger)


def test_feedback_hook_failure_cannot_rollback_business(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender(), feedback_transport=FeedbackTransport()) as r:
        def fail(*args):
            raise RuntimeError('feedback only')
        r.ledger.feedback.register_receipt = fail
        assert RootIngress(r, ['ou_user']).ingest(human()) == 'root'
        assert len(r.ledger.jobs()) == 1


def test_enabling_feedback_does_not_backfill_old_roots(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender()) as r:
        r.run_local('old')
    with Runtime(C, tmp_path, Engine(), Sender(), feedback_transport=FeedbackTransport()) as r:
        r.tick()
        assert r.ledger.feedback.items() == []


def test_root_delivery_unknown_is_alarm_until_actual_delivery(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender(), feedback_transport=FeedbackTransport()) as r:
        RootIngress(r, ['ou_user']).ingest(human())
        task = r.ledger.jobs()[0]['task']
        r.tick()
        r._futures[task].result(timeout=2)
        assert 'delivered' not in stages(r.ledger)
        item = r.ledger.claim_root_send()
        r.ledger.unknown_root_send(task)
        assert stages(r.ledger) == {'received', 'accepted', 'blocked'}
        notices = [i for i in r.ledger.feedback.items() if i['kind'] == 'notice']
        assert len(notices) == 1
        assert notices[0]['category'] == 'delivery_unknown'
        assert notices[0]['target'] == 'ou_user'
        assert notices[0]['state'] == 'pending'
        # Trusted operator reconciliation supplies the real delivery receipt.
        with r.ledger.transaction():
            r.ledger.db.execute("UPDATE roots SET state='sending' WHERE task=?", (task,))
        r.ledger.finish_root_send(task, 'om_actual')
        assert 'delivered' in stages(r.ledger)
        assert [i['state'] for i in r.ledger.feedback.items() if i['kind'] == 'notice'] == ['obsolete']


def test_result_receipt_does_not_complete_waiting_parent(tmp_path):
    def work(tools, context, prompt):
        tools.call('collab_dispatch', {'tasks': [{'agent': 'hermes', 'body': 'work'}]}, context)
        return EngineOutput('waiting', [])
    with Runtime(C, tmp_path, Engine(work), Sender(), feedback_transport=FeedbackTransport()) as r:
        RootIngress(r, ['ou_user']).ingest(human())
        task = r.ledger.jobs()[0]['task']
        r.tick()
        r._futures[task].result(timeout=2)
        child = r.ledger.outgoing()[0]['envelope']
        result = Envelope('result-event', child.task_id, task, task, 'result', 'hermes', 'codex', 'codex', 'done')
        assert r.ingest(raw(C, result)) == 'consumed'
        assert stages(r.ledger, child.task_id) == {'received'}
        assert stages(r.ledger, task) == {'received', 'accepted', 'waiting'}
        assert r.ledger.execution(task)['state'] == 'waiting'


def test_muse_concurrent_constructor_does_not_recover_live_attempt(tmp_path):
    path = tmp_path / 'db'
    with adapter(path, feedback_enabled=True) as a:
        intake(a)
        intent = a.ledger.feedback.claim_one()
        assert intent['state'] == 'attempting'
        with adapter(path, feedback_enabled=True) as b:
            assert b.ledger.feedback.items()[0]['state'] == 'attempting'
            assert b.ledger.feedback.claim_one() is None
        a.ledger.feedback.finish(intent['key'], 'real_receipt')
        assert a.ledger.feedback.items()[0]['state'] == 'sent'


def test_muse_one_intent_flush_and_operator_recovery(tmp_path):
    with adapter(tmp_path / 'db', feedback_enabled=True) as a:
        intake(a)
        a.claim()
        fake = FeedbackTransport()
        a.feedback_flush_one(fake)
        assert len(fake.sent) == 1
        assert [i['state'] for i in a.ledger.feedback.items()] == ['sent', 'pending']
        attempted = a.ledger.feedback.claim_one()
        a.recover()
        assert a.ledger.feedback.items()[1]['state'] == 'unknown'
        assert a.claim() is None
        assert a.ledger.feedback.claim_one() is None


def test_report_feedback_lookup_failure_does_not_undo_send(tmp_path):
    with adapter(tmp_path / 'db', feedback_enabled=True) as a:
        intake(a)
        c = a.claim()
        a.report(c['token'], 'result')
        def fail(*args):
            raise RuntimeError('feedback association failed')
        a.ledger._feedback_report = fail
        assert a.flush_one(Sender()) == 'om_1'
        assert a.ledger.outgoing()[0]['state'] == 'sent'


def test_abort_suppresses_muse_pending_lease_notice(tmp_path):
    from collab_probe.operator_abort import abort_root
    now = [0]
    with adapter(tmp_path / 'db', feedback_enabled=True, clock=lambda: now[0]) as a:
        intake(a)
        a.claim()
        now[0] = 901
        a.claim()
        abort_root(a.ledger, a.endpoint.scope, 'root', 'stopped', owner_stopped=True)
        while a.ledger.feedback.claim_one():
            pass
        notices = [i for i in a.ledger.feedback.items() if i['kind'] == 'notice']
        # target unavailable notices are already unsendable; no new late intent.
        assert all(i['state'] in {'target_unavailable', 'obsolete'} for i in notices)
        before = len(a.ledger.feedback.items())
        a._expire()
        assert len(a.ledger.feedback.items()) == before


@pytest.mark.parametrize('state', ['pending', 'unknown', 'aborted'])
def test_legacy_root_duplicate_never_backfills_or_changes_terminal_state(tmp_path, state):
    from collab_probe.operator_abort import abort_root
    with Runtime(C, tmp_path, Engine(), Sender()) as r:
        RootIngress(r, ['ou_user']).ingest(human())
        task = r.ledger.jobs()[0]['task']
        if state == 'unknown':
            r.ledger.claim_job(task, 'old-attempt')
            r.ledger.unknown_job(task)
        elif state == 'aborted':
            abort_root(r.ledger, C.scope, task, 'stopped', owner_stopped=True)
        before = r.ledger.job(task)
    with Runtime(C, tmp_path, Engine(), Sender(), feedback_transport=FeedbackTransport()) as r:
        RootIngress(r, ['ou_user']).ingest(human())
        assert r.ledger.job(task) == before
        assert r.ledger.feedback.items() == []


def test_muse_expiry_uses_one_snapshot_for_transition_and_feedback(tmp_path):
    with adapter(tmp_path / 'db', feedback_enabled=True, clock=lambda: 0) as a:
        intake(a)
        a.claim()
        times = iter([899, 901, 901])
        a.clock = lambda: next(times)
        a._expire()
        # First snapshot is before deadline: neither business nor feedback expires.
        row = a.ledger.db.execute("SELECT state,claim_digest FROM muse_tasks WHERE task='assignment'").fetchone()
        assert row['state'] == 'active'
        assert row['claim_digest'] is not None
        assert 'blocked' not in stages(a.ledger)
        a._expire()
        row = a.ledger.db.execute("SELECT state,claim_digest FROM muse_tasks WHERE task='assignment'").fetchone()
        assert row['state'] == 'unknown'
        assert row['claim_digest'] is None
        assert 'blocked' in stages(a.ledger)
        notices = [i for i in a.ledger.feedback.items() if i['kind'] == 'notice']
        assert len(notices) == 1
        assert notices[0]['category'] == 'lease_expired'
