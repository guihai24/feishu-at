from copy import deepcopy
import json
import lark_oapi as lark
from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
import pytest

from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime
from test_coordinator import C
from test_root_ingress import human
from test_runtime import Engine, Sender


def human_command(mid, text, *, actor="ou_user", parent_id=None):
    raw = deepcopy(human())
    raw["header"]["event_id"] = "ev_" + mid
    raw["event"]["sender"]["sender_id"]["open_id"] = actor
    msg = raw["event"]["message"]
    msg["message_id"] = mid
    msg["content"] = json.dumps({"text": "@_user_1 " + text})
    if parent_id is not None:
        msg["parent_id"] = parent_id
    return json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(raw), P2ImMessageReceiveV1)))


def test_exact_ref_cancels_persisted_pending_root_only(tmp_path):
    sender = Sender()
    with Runtime(C, tmp_path, Engine(), sender) as rt:
        ingress = RootIngress(rt, {"ou_user", "ou_other"})
        ingress.ingest(human_command("om_owner_first", "第一项工作"))
        first = rt.ledger.jobs()[0]["task"]
        ingress.ingest(human_command("om_owner_second", "第二项工作"))
        second = rt.ledger.jobs()[1]["task"]
        assert rt.approval_recovery.store._guard(first)['expected_user'] == 'ou_user'
        assert rt.ledger.db.execute("SELECT event_key FROM approval_human_sources WHERE task_id=?", (first,)).fetchone()[0] == 'ev_om_owner_first'
        ingress.ingest(human_command("om_stop", "/stop", parent_id="om_owner_first"))
        assert rt.ledger.job(first)["state"] == "cancelled"
        assert rt.ledger.job(second)["state"] == "pending"
        assert rt.ledger.db.execute("SELECT count(*) FROM human_task_cancellations").fetchone()[0] == 1
        audit = dict(rt.ledger.db.execute('SELECT * FROM human_task_cancellations').fetchone())
        assert (audit['event_key'], audit['app_id'], audit['chat_id'], audit['actor'], audit['root_id']) == (
            'ev_om_stop', 'cli_c', 'oc_test', 'ou_user', first)
        assert rt.ledger.db.execute("SELECT count(*) FROM root_aborts").fetchone()[0] == 0


@pytest.mark.parametrize("mutation", ["app", "chat", "bot", "mention", "owner", "foreign_ref", "foreign_id"])
def test_stop_rejects_wrong_authority_or_explicit_unknown_target(tmp_path, mutation):
    with Runtime(C, tmp_path, Engine(), Sender()) as rt:
        ingress = RootIngress(rt, {"ou_user", "ou_other"})
        ingress.ingest(human_command("om_work", "工作"))
        task = rt.ledger.jobs()[0]["task"]
        event = human_command("om_stop", "/stop", parent_id="om_work")
        if mutation == "app": event["header"]["app_id"] = "cli_foreign"
        if mutation == "chat": event["event"]["message"]["chat_id"] = "oc_foreign"
        if mutation == "bot": event["event"]["sender"]["sender_type"] = "bot"
        if mutation == "mention": event["event"]["message"]["mentions"][0]["id"]["open_id"] = "ou_foreign"
        if mutation == "owner": event["event"]["sender"]["sender_id"]["open_id"] = "ou_other"
        if mutation == "foreign_ref": event["event"]["message"]["parent_id"] = "om_foreign"
        if mutation == "foreign_id": event["event"]["message"]["content"] = json.dumps({"text": "@_user_1 /stop unknown"})
        ingress.ingest(event)
        assert rt.ledger.job(task)["state"] == "pending"
        assert rt.ledger.db.execute("SELECT count(*) FROM human_task_cancellations").fetchone()[0] == 0


def test_ambiguous_stop_lists_owned_roots_without_cancelling(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender()) as rt:
        ingress = RootIngress(rt, {"ou_user"})
        ingress.ingest(human_command("om_first", "第一项"))
        ingress.ingest(human_command("om_second", "第二项"))
        tasks = [j["task"] for j in rt.ledger.jobs()]
        ingress.ingest(human_command("om_stop", "/stop"))
        assert [rt.ledger.job(t)["state"] for t in tasks] == ["pending", "pending"]
        response = rt.ledger.execution(rt.ledger.jobs()[-1]["task"])["final_response"]
        assert all(t in response for t in tasks)
        assert rt.ledger.db.execute("SELECT count(*) FROM human_task_cancellations").fetchone()[0] == 0


def test_branch_control_preserves_real_result_and_receipts(tmp_path):
    from dataclasses import replace
    from collab_probe.task_tools import TaskContext
    with Runtime(C, tmp_path, Engine(), Sender()) as rt:
        ingress = RootIngress(rt, {"ou_user"})
        ingress.ingest(human_command("om_work", "协作"))
        root = rt.ledger.jobs()[0]["task"]
        rt.ledger.claim_job(root, "a1")
        rt.ledger.record_job_started(root, "a1", "session1")
        ctx = TaskContext(root, "session1", C.agent, root)
        dispatched = rt.tools.call("collab_dispatch", {"tasks": [
            {"agent": "hermes", "body": "完成项"}, {"agent": "hermes", "body": "等待项"}]}, ctx)
        first, second = [i["envelope"] for i in rt.ledger.outgoing()]
        rt.ledger.accept(C.scope, "om_result", replace(first, kind="result", event_id="r1", from_agent="hermes", to_agent="codex", body="真实结果"))
        receipts = [dict(r) for r in rt.ledger.db.execute("SELECT * FROM receipts")]
        terminal = rt.ledger.db.execute("SELECT terminal FROM children WHERE child=?", (first.task_id,)).fetchone()[0]
        ingress.ingest(human_command("om_branch_stop", "/stop " + second.task_id))
        assert rt.ledger.db.execute("SELECT terminal FROM children WHERE child=?", (first.task_id,)).fetchone()[0] == terminal
        assert [dict(r) for r in rt.ledger.db.execute("SELECT * FROM receipts WHERE message!='om_branch_stop'")] == receipts
        result = rt.tools.call("collab_results", {"generation": dispatched["generation"]}, ctx)
        assert {"task_id": second.task_id, "parent_task_id": root, "root_task_id": root,
                "kind": "cancelled", "source": "host_lifecycle", "reason": "cancelled_by_owner"} in result["results"]
        assert rt.ledger.outgoing()[1]["state"] == "cancelled"
        assert rt.ledger.db.execute("SELECT terminal FROM children WHERE child=?", (second.task_id,)).fetchone()[0] is None


def test_cancellation_requires_prepared_fence_and_rechecks_owner(tmp_path):
    from collab_probe.task_control import AuthenticatedCancel
    from collab_probe.ledger import LedgerError
    with Runtime(C, tmp_path, Engine(), Sender()) as rt:
        ingress = RootIngress(rt, {"ou_user"})
        ingress.ingest(human_command("om_work", "工作"))
        root = rt.ledger.jobs()[0]['task']
        source = AuthenticatedCancel(C.app_id, C.chat_id, 'ou_user', 'om_stop', 'ev_stop', root, root)
        with pytest.raises(LedgerError, match='prepared'):
            rt.ledger.cancel_subtree(source, now=1000)
        from dataclasses import replace
        with pytest.raises(LedgerError):
            rt.task_control.cancel(replace(source, actor='ou_other'), now=1000)
        assert rt.ledger.job(root)['state'] == 'pending'


def test_real_result_after_control_is_audit_only(tmp_path):
    from dataclasses import replace
    from collab_probe.task_tools import TaskContext
    with Runtime(C, tmp_path, Engine(), Sender()) as rt:
        ingress = RootIngress(rt, {'ou_user'})
        ingress.ingest(human_command('om_work', '协作'))
        root = rt.ledger.jobs()[0]['task']
        rt.ledger.claim_job(root, 'a1'); rt.ledger.record_job_started(root, 'a1', 'session')
        ctx = TaskContext(root, 'session', C.agent, root)
        rt.tools.call('collab_dispatch', {'tasks': [{'agent':'hermes', 'body':'等待项'}]}, ctx)
        child = rt.ledger.outgoing()[0]['envelope']
        ingress.ingest(human_command('om_stop', '/stop ' + child.task_id))
        reply = replace(child, kind='result', event_id='late', from_agent='hermes', to_agent='codex', body='迟到的真实结果')
        assert not rt.ledger.accept(C.scope, 'om_late', reply)
        result = rt.tools.call('collab_results', {'generation':1}, ctx)
        assert result['results'] == [{'task_id':child.task_id, 'parent_task_id':root, 'root_task_id':root,
                'kind':'cancelled', 'source':'host_lifecycle', 'reason':'cancelled_by_owner'}]
        assert rt.ledger.db.execute("SELECT count(*) FROM receipts WHERE message='om_late'").fetchone()[0] == 1
        assert rt.ledger.db.execute("SELECT count(*) FROM root_aborts").fetchone()[0] == 0
        ingress.ingest(human_command("om_stop", "/stop", parent_id="om_owner_first"))
        assert rt.ledger.db.execute("SELECT count(*) FROM human_task_cancellations").fetchone()[0] == 1


def test_cancelled_unknown_target_stays_isolated_until_exact_stop_proof(tmp_path):
    from root_control_fixtures import make_two_owner_control_case, fixture_dispatch
    from collab_probe.shared_ledger import SingleFlightBusyError
    from collab_probe.task_tools import TaskContext
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        rt=case.source_runtime
        rt.task_control.cancel(case.source,now=1000)
        ingress=RootIngress(rt,{'ou_user'})
        ingress.ingest(human_command('om_new_work','另一个独立任务'))
        task=rt.ledger.jobs()[-1]['task']
        rt.ledger.claim_job(task,'a2'); rt.ledger.record_job_started(task,'a2','session2')
        ctx=TaskContext(task,'session2',rt.endpoint.agent,task)
        def dispatch(): return fixture_dispatch(rt,ctx,[{'agent':'hermes','body':'第二个任务'}],producer='strict')
        with pytest.raises(SingleFlightBusyError): dispatch()
        assert not rt.shared_ledger.confirm_stop(case.selected_shared_task_id,target_app_id='cli_other',event_key=case.source.event_key,
            evidence_message_id='om_stop_reply',evidence_code='verified_stop_reply')
        assert not rt.shared_ledger.confirm_stop(case.selected_shared_task_id,target_app_id='cli_h',event_key='wrong_event',
            evidence_message_id='om_stop_reply',evidence_code='verified_stop_reply')
        assert not rt.shared_ledger.confirm_stop(case.selected_shared_task_id,target_app_id='cli_h',event_key=case.source.event_key,
            evidence_message_id='om_ok',evidence_code='ordinary_ok')
        with pytest.raises(SingleFlightBusyError): dispatch()
        assert rt.shared_ledger.confirm_stop(case.selected_shared_task_id,target_app_id='cli_h',event_key=case.source.event_key,
            evidence_message_id='om_stop_reply',evidence_code='verified_stop_reply')
        assert dispatch()['state']=='waiting'
    finally: case.close()


@pytest.mark.parametrize('unknown',[False,True])
def test_stop_notification_uses_exact_target_reference_once(tmp_path, unknown):
    from root_control_fixtures import make_two_owner_control_case
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        rt=case.source_runtime
        rt.task_control.cancel(case.source,now=1000)
        requests=[]
        original=rt.sender.send
        def send(request,*,write_guard=None):
            with write_guard():
                requests.append(request)
                if unknown: raise TimeoutError('fixture uncertain delivery')
                return original(request)
        rt.sender.send=send
        rt._flush_stop_request()
        rt._flush_stop_request()
        assert len(requests)==1
        request=requests[0]
        assert request.app_id=='cli_c' and request.chat_id=='oc_test'
        assert request.mention_id=='ou_h_c' and request.reply_to_message_id=='om_1'
        assert '任务'+case.selected_shared_task_id in request.content
        row=rt.shared_ledger.db.execute('SELECT state FROM shared_stop_deliveries WHERE task_id=?',(case.selected_shared_task_id,)).fetchone()
        assert row['state']==('unknown' if unknown else 'sent')
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')[0]['state']=='stop_pending'
    finally: case.close()


def test_public_prepared_context_cannot_authorize_a_fabricated_intent(tmp_path):
    from collab_probe.task_control import AuthenticatedCancel, CancelFence
    from collab_probe.ledger import LedgerError
    with Runtime(C,tmp_path,Engine(),Sender()) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_work','工作'))
        root=rt.ledger.jobs()[0]['task']
        source=AuthenticatedCancel(C.app_id,C.chat_id,'ou_user','om_stop','ev_stop',root,root)
        link=rt.execution_gate.link_for(root)
        fence=CancelFence('ev_stop',C.app_id,root,root,'ou_user','om_stop',
            rt.ledger.authenticated_source_digest(source),C.chat_id,root,None,(),(root,),1000)
        with rt.execution_gate.root_guard(link), rt.approval_recovery.store._task_gate(root):
            with pytest.raises(LedgerError):
                with rt.ledger.prepared_cancel(fence): rt.ledger.cancel_subtree(source,now=1000)
        assert rt.ledger.job(root)['state']=='pending'
        assert rt.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0


def test_cancelled_branch_cannot_open_new_batch_under_live_root(tmp_path):
    from collab_probe.task_tools import TaskContext
    from collab_probe.ledger import LedgerError
    with Runtime(C,tmp_path,Engine(),Sender()) as rt:
        ingress=RootIngress(rt,{'ou_user'})
        ingress.ingest(human_command('om_work','协作'))
        root=rt.ledger.jobs()[0]['task']
        rt.ledger.claim_job(root,'a1'); rt.ledger.record_job_started(root,'a1','session')
        rt.tools.call('collab_dispatch',{'tasks':[{'agent':'hermes','body':'分支'}]},TaskContext(root,'session',C.agent,root))
        child=rt.ledger.outgoing()[0]['envelope'].task_id
        ingress.ingest(human_command('om_stop','/stop '+child))
        with pytest.raises(LedgerError): rt.ledger.begin(child,'child-session',root,C.agent,C.scope)
        assert rt.ledger.db.execute('SELECT count(*) FROM batches WHERE parent=?',(child,)).fetchone()[0]==0
        assert rt.ledger.task_stop(root) is None


def test_new_authenticated_stop_event_reports_already_cancelled_object(tmp_path):
    from collab_probe.task_control import AuthenticatedCancel
    with Runtime(C,tmp_path,Engine(),Sender()) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_work','工作'))
        root=rt.ledger.jobs()[0]['task']
        first=AuthenticatedCancel(C.app_id,C.chat_id,'ou_user','om_stop1','ev_stop1',root,root)
        second=AuthenticatedCancel(C.app_id,C.chat_id,'ou_user','om_stop2','ev_stop2',root,root)
        assert not rt.task_control.cancel(first,now=1000).already_cancelled
        assert rt.task_control.cancel(second,now=1001).already_cancelled


def test_authenticated_deadline_preserves_dispatched_target_quarantine(tmp_path, monkeypatch):
    from root_control_fixtures import make_two_owner_control_case, A
    from collab_probe.task_lifecycle import BusinessDeadline
    from collab_probe.shared_ledger import SingleFlightBusyError
    import collab_probe.shared_ledger as shared_module
    clock=[1000.0];monkeypatch.setattr(shared_module.time,'time',lambda:clock[0])
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        rt=case.source_runtime; root=case.source.root_id
        deadline=BusinessDeadline(1001,A.app_id,'ou_user','om_root')
        assert rt.record_human_deadline(root,deadline)
        assert rt.shared_ledger.set_business_deadline(case.selected_shared_task_id,deadline)
        clock[0]=1002
        rt._sweep_shared_timeouts()
        assert rt.shared_ledger.get(case.selected_shared_task_id)['status']=='timed_out'
        requests=rt.shared_ledger.stop_requests(target_app_id='cli_h')
        assert len(requests)==1 and requests[0]['state']=='stop_pending'
        assert rt.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0
        control=rt.ledger.db.execute('SELECT kind,reason FROM local_child_outcomes WHERE child=?',
            (case.source_selected_local_task_id,)).fetchone()
        assert tuple(control)==('timed_out','business_deadline')
        with pytest.raises(SingleFlightBusyError):
            rt.shared_ledger.create_dispatch(root_id='other-root',parent_task_id=None,chat_id=A.chat_id,
                from_bot=A.app_id,to_bot='cli_h',from_agent=A.agent,to_agent='hermes')
        request=requests[0]
        assert not rt.shared_ledger.confirm_stop(request['task_id'],target_app_id='wrong-app',
            event_key=request['event_key'],evidence_message_id='om_wrong',evidence_code='verified_stop_reply')
        assert not rt.shared_ledger.confirm_stop(request['task_id'],target_app_id='cli_h',
            event_key='wrong-event',evidence_message_id='om_wrong',evidence_code='verified_stop_reply')
        assert not rt.shared_ledger.confirm_stop(request['task_id'],target_app_id='cli_h',
            event_key=request['event_key'],evidence_message_id='om_ok',evidence_code='ordinary_ok')
        assert rt.shared_ledger.confirm_stop(request['task_id'],target_app_id='cli_h',
            event_key=request['event_key'],evidence_message_id='om_exact',evidence_code='verified_stop_reply')
        assert rt.shared_ledger.create_dispatch(root_id='other-root',parent_task_id=None,chat_id=A.chat_id,
            from_bot=A.app_id,to_bot='cli_h',from_agent=A.agent,to_agent='hermes')['status']=='pending'
    finally:case.close()


def test_authenticated_deadline_retains_unknown_original_dispatch_stop_pending(tmp_path,monkeypatch):
    from root_control_fixtures import A, fixture_dispatch
    from collab_probe.shared_ledger import SharedTaskLedger,SingleFlightBusyError
    from collab_probe.task_tools import TaskContext
    from collab_probe.task_lifecycle import BusinessDeadline
    import collab_probe.shared_ledger as shared_module
    clock=[1000.0];monkeypatch.setattr(shared_module.time,'time',lambda:clock[0])
    class UnknownSender(Sender):
        def send(self,request,*,write_guard=None):
            with write_guard():raise TimeoutError('fixture request sent with no receipt')
    with SharedTaskLedger(tmp_path/'shared.sqlite3') as shared, Runtime(A,tmp_path/'source',Engine(),UnknownSender(),natural_collab=True,shared_ledger=shared) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_root','协作'))
        root=rt.ledger.jobs()[0]['task']
        rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        deadline=BusinessDeadline(1001,A.app_id,'ou_user','om_root')
        assert rt.record_human_deadline(root,deadline)
        child=fixture_dispatch(rt,TaskContext(root,'session',A.agent,root),[{'agent':'hermes','body':'工作'}],producer='strict')['children'][0]
        with pytest.raises(TimeoutError):rt.coordinator.flush_one(rt.sender)
        assert rt.ledger.db.execute('SELECT state FROM sends').fetchone()[0]=='unknown'
        assert shared.set_business_deadline(child['short_task_id'],deadline)
        clock[0]=1002;rt._sweep_shared_timeouts()
        stop=shared.stop_requests(target_app_id='cli_h')
        assert len(stop)==1 and stop[0]['state']=='stop_pending'
        assert rt.ledger.task_stop(child['task_id'])['stop_state']=='stop_pending'
        assert shared.get(child['short_task_id'])['dispatch_message_id'] is None
        assert rt._flush_stop_request() is None, 'unknown original ref must never be guessed or replayed'
        with pytest.raises(SingleFlightBusyError):
            shared.create_dispatch(root_id='next-root',parent_task_id=None,chat_id=A.chat_id,
                from_bot=A.app_id,to_bot='cli_h',from_agent=A.agent,to_agent='hermes')
        assert rt.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0


@pytest.mark.parametrize('first',['cancelled','timed_out'])
def test_cancel_and_deadline_keep_first_committed_shared_child_stop(tmp_path,monkeypatch,first):
    from root_control_fixtures import make_two_owner_control_case,A
    from collab_probe.task_lifecycle import BusinessDeadline
    import collab_probe.shared_ledger as shared_module
    clock=[1000.0];monkeypatch.setattr(shared_module.time,'time',lambda:clock[0])
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        rt=case.source_runtime
        deadline=BusinessDeadline(1001,A.app_id,'ou_user','om_root')
        assert rt.record_human_deadline(case.source.root_id,deadline)
        assert rt.shared_ledger.set_business_deadline(case.selected_shared_task_id,deadline)
        if first=='cancelled':rt.task_control.cancel(case.source,now=1000)
        else:clock[0]=1002;rt._sweep_shared_timeouts()
        stop=rt.ledger.task_stop(case.source_selected_local_task_id)
        request=rt.shared_ledger.stop_requests(target_app_id='cli_h')[0]
        outcome=tuple(rt.ledger.db.execute('SELECT kind,reason FROM local_child_outcomes WHERE child=?',
            (case.source_selected_local_task_id,)).fetchone())
        if first=='cancelled':clock[0]=1002;rt._sweep_shared_timeouts();rt.task_control.apply_local_deadlines()
        else:rt.task_control.cancel(case.source,now=1002)
        assert rt.ledger.task_stop(case.source_selected_local_task_id)==stop
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')==[request]
        assert rt.shared_ledger.get(case.selected_shared_task_id)['status']==first
        assert tuple(rt.ledger.db.execute('SELECT kind,reason FROM local_child_outcomes WHERE child=?',
            (case.source_selected_local_task_id,)).fetchone())==outcome
    finally:case.close()


@pytest.mark.parametrize('send_state',['unknown','not_started','historic_unverified'])
def test_foreign_deadline_sweep_preserves_original_dispatch_evidence_before_source_tick(tmp_path,monkeypatch,send_state):
    from root_control_fixtures import A, fixture_dispatch
    from collab_probe.shared_ledger import SharedTaskLedger,SingleFlightBusyError
    from collab_probe.task_tools import TaskContext
    from collab_probe.task_lifecycle import BusinessDeadline
    import time
    clock=[1000.0];monkeypatch.setattr(time,'time',lambda:clock[0])
    class UnknownSender(Sender):
        def send(self,request,*,write_guard=None):
            with write_guard():
                self.sent.append(request)
                raise TimeoutError('fixture possible dispatch start without receipt')
    with SharedTaskLedger(tmp_path/'shared.sqlite3') as shared, Runtime(A,tmp_path/'source',Engine(),UnknownSender(),natural_collab=True,shared_ledger=shared) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_root','协作'))
        root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        deadline=BusinessDeadline(1001,A.app_id,'ou_user','om_root')
        assert rt.record_human_deadline(root,deadline)
        child=fixture_dispatch(rt,TaskContext(root,'session',A.agent,root),[{'agent':'hermes','body':'原任务'}],producer='strict')['children'][0]
        if send_state=='unknown':
            with pytest.raises(TimeoutError):rt.coordinator.flush_one(rt.sender)
        elif send_state=='historic_unverified':
            shared.db.execute("UPDATE shared_tasks SET dispatch_event_id=NULL,dispatch_write_state='unknown' WHERE task_id=?",
                              (child['short_task_id'],))
        assert rt.ledger.db.execute('SELECT state FROM sends').fetchone()[0]==('unknown' if send_state=='unknown' else 'pending')
        assert shared.set_business_deadline(child['short_task_id'],deadline)
        clock[0]=1002
        with SharedTaskLedger(shared.path) as foreign:
            before=foreign.db.execute('SELECT count(*) FROM shared_tasks').fetchone()[0]
            def reuse():return foreign.create_dispatch(root_id='foreign-root',parent_task_id=None,chat_id=A.chat_id,
                from_bot='cli_foreign',to_bot='cli_h',from_agent='foreign',to_agent='hermes')
            if send_state!='not_started':
                with pytest.raises(SingleFlightBusyError):reuse()
                assert foreign.db.execute('SELECT count(*) FROM shared_tasks').fetchone()[0]==before
                stop=foreign.stop_requests(target_app_id='cli_h')[0]
                assert stop['state']=='stop_pending'
                assert not foreign.confirm_stop(child['short_task_id'],target_app_id='wrong',event_key=stop['event_key'],
                    evidence_message_id='om_wrong',evidence_code='verified_stop_reply')
                assert not foreign.confirm_stop(child['short_task_id'],target_app_id='cli_h',event_key=stop['event_key'],
                    evidence_message_id='om_ok',evidence_code='ordinary_ok')
                with pytest.raises(SingleFlightBusyError):reuse()
                assert foreign.confirm_stop(child['short_task_id'],target_app_id='cli_h',event_key=stop['event_key'],
                    evidence_message_id='om_exact',evidence_code='verified_stop_reply')
            assert reuse()['status']=='pending'
            assert foreign.get(child['short_task_id'])['status']=='timed_out'
        assert shared.get(child['short_task_id'])['dispatch_message_id'] is None
        assert rt.ledger.task_stop(child['task_id']) is None, 'foreign isolation must precede any source reconciliation'
        assert len(rt.sender.sent)==(1 if send_state=='unknown' else 0)
        assert rt.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0


def test_cancel_unknown_original_dispatch_preserves_foreign_target_quarantine(tmp_path):
    from root_control_fixtures import A, fixture_dispatch
    from collab_probe.shared_ledger import SharedTaskLedger,SingleFlightBusyError
    from collab_probe.task_tools import TaskContext
    class UnknownSender(Sender):
        def send(self,request,*,write_guard=None):
            with write_guard():
                self.sent.append(request)
                raise TimeoutError('fixture dispatch possible start without receipt')
    with SharedTaskLedger(tmp_path/'shared.sqlite3') as shared, Runtime(A,tmp_path/'source',Engine(),UnknownSender(),natural_collab=True,shared_ledger=shared) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_root','协作'))
        root=rt.ledger.jobs()[0]['task'];rt.ledger.claim_job(root,'a1');rt.ledger.record_job_started(root,'a1','session')
        child=fixture_dispatch(rt,TaskContext(root,'session',A.agent,root),[{'agent':'hermes','body':'原任务'}],producer='strict')['children'][0]
        with pytest.raises(TimeoutError):rt.coordinator.flush_one(rt.sender)
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_stop','/stop 任务'+child['short_task_id']))
        with SharedTaskLedger(shared.path) as foreign:
            with pytest.raises(SingleFlightBusyError):
                foreign.create_dispatch(root_id='foreign-root',parent_task_id=None,chat_id=A.chat_id,
                    from_bot='cli_foreign',to_bot='cli_h',from_agent='foreign',to_agent='hermes')
            assert foreign.stop_requests(target_app_id='cli_h')[0]['state']=='stop_pending'
        assert len(rt.sender.sent)==1
