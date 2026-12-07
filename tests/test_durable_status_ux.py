"""Authenticated status routes over real intake, queue, approval and stop producers."""
from dataclasses import replace
import json
import time

import pytest

from collab_probe.root_ingress import RootIngress
from collab_probe.roster import Endpoint
from collab_probe.runtime import Runtime
from collab_probe.task_tools import TaskContext
from collab_probe.task_lifecycle import BusinessDeadline
from root_control_fixtures import fixture_queue_permit, fixture_queue_wait
from test_runtime import Engine, Sender, settle
from test_task_cancellation import human_command
from approval_resident_fixtures import bound_resident
from approval_recovery_fixtures import human_event
from test_approval_card import make_trigger
from collab_probe.feedback import FeedbackStore


EP = Endpoint('codex', 'cli_c', 'oc_test', {'codex':'ou_c_c', 'muse':'ou_muse_c'},
              app_bindings={'codex':'cli_c', 'muse':'cli_muse'})


def queued_root(rt, ingress, mid='om_work'):
    assert ingress.ingest(human_command(mid, '请协作')) == 'root'
    root = rt.ledger.jobs()[-1]['task']
    assert rt.ledger.claim_job(root, 'attempt_'+mid)
    rt.ledger.record_job_started(root, 'attempt_'+mid, 'session_'+mid)
    context = TaskContext(root, 'session_'+mid, EP.agent, root)
    permit = fixture_queue_permit(rt, context)
    data = rt.tools.call('collab_dispatch', {'tasks':[{'agent':'muse','body':'实际原派单'}]}, context)
    fixture_queue_wait(rt, context, data['generation'], permit)
    return root, data['children'][0]


def status_body(rt, ingress, *, args='', parent='om_work', actor='ou_user', mid='om_status', command='/status'):
    assert ingress.ingest(human_command(mid, command+(' '+args if args else ''),
                                       actor=actor, parent_id=parent)) == 'root'
    return rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']


@pytest.fixture
def real_waiting_runtime(tmp_path):
    with Runtime(EP, tmp_path, Engine(), Sender(), natural_collab=True) as rt:
        ingress = RootIngress(rt, {'ou_user','ou_other'})
        root, child = queued_root(rt, ingress)
        assert rt.target_queue.dispatch_one() == 'om_1'
        yield rt, ingress, rt.sender, root, child


def test_unreported_peer_status_uses_confirmed_facts(real_waiting_runtime):
    rt, ingress, sender, root, child = real_waiting_runtime
    status_body(rt, ingress)
    settle(rt, lambda: any('当前状态' in req.content for req in sender.sent))
    body = sender.sent[-1].content
    assert '等待Muse，当前阶段未报告' in body
    assert '正在审批' not in body and '已离线' not in body
    assert root in body and child['short_task_id'] in body
    assert '运行状态：空闲' in body
    assert '最后确认事件：未报告' in body


def test_queued_no_lease_status_reports_actual_target_predecessor(tmp_path):
    with Runtime(EP, tmp_path, Engine(), Sender(), natural_collab=True) as rt:
        ingress = RootIngress(rt, {'ou_user'})
        _, first = queued_root(rt, ingress, 'om_first')
        root, child = queued_root(rt, ingress)
        before = rt.shared_ledger.get(child['short_task_id'])
        body = status_body(rt, ingress)
        assert '已保存，等待目标执行资格' in body
        assert '同目标前方：1' in body and child['short_task_id'] in body and root in body
        assert rt.shared_ledger.get(child['short_task_id']) == before
        assert rt.shared_ledger.lease(child['short_task_id']) is None and rt.sender.sent == []
        assert first['task_id'] not in body


def test_status_owner_and_exact_reference_never_fallback(real_waiting_runtime):
    rt, ingress, _, root, _ = real_waiting_runtime
    for mid, options in [('om_foreign', {'actor':'ou_other'}),
                         ('om_wrong', {'parent':'om_unknown'}),
                         ('om_conflict', {'args':'unknown'})]:
        body = status_body(rt, ingress, mid=mid, **options)
        assert root not in body and '未找到本人可查看的任务' in body
    assert rt.ledger.job(root)['state'] == 'waiting'


def test_no_reference_lists_all_owned_roots_and_recent_real_terminal(tmp_path):
    with Runtime(EP, tmp_path, Engine(), Sender(), natural_collab=True) as rt:
        ingress = RootIngress(rt, {'ou_user','ou_other'})
        ingress.ingest(human_command('om_final', '独立任务'))
        done = rt.ledger.jobs()[0]['task']
        settle(rt, lambda: rt.ledger.root(done)['state'] == 'sent')
        waiting, _ = queued_root(rt, ingress)
        ingress.ingest(human_command('om_other_work', '他人任务', actor='ou_other'))
        foreign = rt.ledger.jobs()[-1]['task']
        body = status_body(rt, ingress, parent=None)
        assert done in body and waiting in body and foreign not in body
        assert '最终结果已交付' in body
        candidates = rt.task_control.select_owned(app_id=EP.app_id,chat_id=EP.chat_id,
            actor='ou_user',task_ref=None,parent_message_id=None,thread_key=None)
        assert done not in candidates and waiting in candidates


def test_cancelled_child_reports_external_stop_pending(real_waiting_runtime):
    rt, ingress, _, root, child = real_waiting_runtime
    ingress.ingest(human_command('om_stop', '/stop '+child['short_task_id']))
    assert rt.ledger.task_stop(child['task_id'])['stop_state'] == 'stop_pending'
    body = status_body(rt, ingress, args=child['short_task_id'], parent=None)
    assert '已取消后续协作；外部执行停止待确认' in body
    assert '已杀掉' not in body and '任务失败' not in body
    assert rt.ledger.job(root)['state'] == 'waiting'


def test_explicit_business_deadline_and_no_default_timeout(tmp_path, monkeypatch):
    clock = [1795968000.0]
    monkeypatch.setattr(time, 'time', lambda: clock[0])
    with Runtime(EP, tmp_path, Engine(), Sender(), natural_collab=True) as rt:
        ingress = RootIngress(rt, {'ou_user'})
        root, child = queued_root(rt, ingress)
        clock[0] += 86400
        assert '已到截止时间' not in status_body(rt, ingress)
        assert rt.ledger.job(root)['state'] == 'waiting'
        deadline = clock[0]+60
        assert rt.record_human_deadline(root, BusinessDeadline(deadline,EP.app_id,'ou_user','om_work'))
        clock[0] = deadline+1
        rt.task_control.apply_local_deadlines()
        body = status_body(rt, ingress, mid='om_deadline_status')
        assert '已到截止时间' in body and '2026-12-01 00:01:00 CST' in body
        assert rt.ledger.task_stop(root)['reason'] == 'business_deadline'


def test_health_no_ack_is_separate_from_business_wait(real_waiting_runtime):
    rt, ingress, _, root, child = real_waiting_runtime
    row = rt.shared_ledger.get(child['short_task_id'])
    rt.shared_ledger.observe_health(now=row['ack_deadline']+1)
    body = status_body(rt, ingress)
    assert '接单尚未确认' in body and '等待Muse，当前阶段未报告' in body
    assert '离线' not in body and '拒绝' not in body
    assert rt.ledger.job(root)['state'] == 'waiting'


@pytest.mark.parametrize('decision', [None,'confirmed','declined'])
def test_original_approval_wait_and_recorded_not_delivered_status(tmp_path, decision):
    with bound_resident(tmp_path, decision=None) as case:
        rt, intent, handler = case['runtime'], case['intent'], case['handler']
        # This retained-protocol fixture does not report a complete idle native
        # turn. Release only the test-owned token to model waiting qualification;
        # no native response or business operation is performed.
        with rt._permit_lock:
            permit = rt._permits.pop(intent.binding.task_id)
            assert rt.run_permits.release(permit)
        if decision:
            handler.handle_trigger(make_trigger(action='approve' if decision=='confirmed' else 'reject'))
        assert rt.run_permits.snapshot()['active'] == 0
        event = human_event(body='/status', message_id='om_status', event_id='evt_status')
        event['event']['message']['parent_id'] = 'om_root_1'
        assert RootIngress(rt, {'ou_owner_1'}).ingest(event) == 'root'
        body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
        assert intent.operation_key in body and 'om_card_1' in body
        if decision:
            assert ('已记录同意' if decision=='confirmed' else '已记录不同意') in body
            assert '等待执行资格' in body and '待审批卡片：0 张' in body
            assert '等待本人处理审批' not in body
        else:
            assert '等待本人处理审批' in body and '待审批卡片：1 张' in body
        assert case['store'].delivery(intent.operation_key)['state'] == 'not_sent'
        assert not case['proof'].exists() and case['writer'].frames == []
        if decision:
            event = human_event(body='/approvals',message_id='om_approvals',event_id='evt_approvals')
            event['event']['message']['parent_id'] = 'om_root_1'
            RootIngress(rt, {'ou_owner_1'}).ingest(event)
            body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
            assert '已记录决定' in body and '等待执行资格' in body
            assert '待处理审批卡片（共 1 张）' not in body


def test_blocked_recovery_reports_stored_reason_without_resume(real_waiting_runtime):
    rt, ingress, _, root, _ = real_waiting_runtime
    assert rt.ledger.block_execution(root, rt.ledger.execution(root)['attempt'], 'native_writer_unverified')
    before = rt.ledger.execution(root)
    body = status_body(rt, ingress)
    assert '恢复待核对' in body and 'native_writer_unverified' in body
    assert rt.ledger.execution(root) == before


@pytest.mark.parametrize('terminal', ['cancelled','timed_out'])
def test_stop_suppresses_late_done_and_health_but_keeps_cumulative_history(tmp_path, terminal):
    with Runtime(EP, tmp_path, Engine(), Sender(), natural_collab=True) as rt:
        store = FeedbackStore(rt.ledger, EP)
        ingress = RootIngress(rt, {'ou_user'})
        root, _ = queued_root(rt, ingress)
        while item := store.claim_one():
            store.finish(item['key'], 'actual_reaction_receipt')
        before = {(i['message_id'],i['emoji']) for i in store.items() if i['kind']=='reaction'}
        assert {i['emoji'] for i in store.items()} == {'OK','Typing','OneSecond'}
        store.block_task(root, 'old_health', 'execution_unknown')
        if terminal == 'cancelled':
            ingress.ingest(human_command('om_stop', '/stop', parent_id='om_work'))
        else:
            assert rt.record_human_deadline(root,BusinessDeadline(time.time()-1,EP.app_id,'ou_user','om_work'))
            rt.task_control.apply_local_deadlines()
        store.stage_task(root, 'delivered', 'late_model_done')
        store.stage_task(root, 'failed_delivered', 'late_model_failed')
        store.block_task(root, 'late_health', 'execution_unknown')
        claimed = []
        while item := store.claim_one():
            claimed.append(item)
            store.finish(item['key'], 'actual_reaction_receipt')
        after = {(i['message_id'],i['emoji']) for i in store.items() if i['kind']=='reaction'}
        assert before <= after
        assert not any(i['stage'] in {'delivered','failed_delivered'} for i in store.items() if i['task']==root)
        assert not any(i['kind']=='notice' and i['task']==root for i in claimed)


def test_status_reads_never_add_original_feedback(real_waiting_runtime):
    rt, ingress, _, root, _ = real_waiting_runtime
    store = FeedbackStore(rt.ledger, EP)
    before = [i for i in store.items() if i['task']==root]
    status_body(rt, ingress)
    status_body(rt, ingress, mid='om_status_again')
    assert [i for i in store.items() if i['task']==root] == before


@pytest.mark.parametrize('kind', ['running','waiting_user','blocked'])
def test_foreign_progress_reports_stage_without_copying_private_reason(real_waiting_runtime,kind):
    rt, ingress, _, _, child = real_waiting_runtime
    assert rt.shared_ledger.record_peer_progress(chat_id=EP.chat_id,from_bot=EP.app_id,
        to_agent='muse',parent_id='om_1',text='进展',reply_message_id='om_progress',kind=kind,
        body='ou_foreign_private_owner token-secret approval params private',to_bot='cli_muse')
    body = status_body(rt,ingress)
    assert '当前阶段未报告' not in body.split('（`'+child['short_task_id']+'`）',1)[-1]
    assert 'token-secret' not in body and 'ou_foreign_private_owner' not in body and 'params private' not in body
    if kind=='waiting_user':
        assert '等待目标本人处理，详情未共享' in body
    if kind=='blocked':
        assert '恢复待核对' in body
    if kind=='running':
        assert '目标已报告执行中' in body
    assert '已确认阶段：'+kind in body


def test_approval_count_and_contents_do_not_leak_other_owner(tmp_path):
    with bound_resident(tmp_path,decision=None) as case:
        rt = case['runtime']
        raw = human_event(body='/status',message_id='om_foreign_status',event_id='ev_foreign_status')
        raw['event']['sender']['sender_id']['open_id'] = 'ou_other'
        assert RootIngress(rt,{'ou_other'}).ingest(raw)=='root'
        body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
        assert '待审批卡片：0 张' in body and case['intent'].operation_key not in body
        raw = human_event(body='/approvals',message_id='om_foreign_approvals',event_id='ev_foreign_approvals')
        raw['event']['sender']['sender_id']['open_id'] = 'ou_other'
        assert RootIngress(rt,{'ou_other'}).ingest(raw)=='root'
        body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
        assert case['intent'].operation_key not in body and 'echo ok' not in body


def test_unsent_done_is_suppressed_at_claim_and_unknown_receipt_retained(tmp_path):
    with Runtime(EP,tmp_path,Engine(),Sender(),natural_collab=True) as rt:
        store = FeedbackStore(rt.ledger,EP)
        ingress = RootIngress(rt,{'ou_user'})
        root,_ = queued_root(rt,ingress)
        while item := store.claim_one():
            store.finish(item['key'],'receipt')
        store.block_task(root,'health','execution_unknown')
        blocked = store.claim_one()
        assert blocked['stage']=='blocked'
        store.stage_task(root,'delivered','stale_before_cancel')
        ingress.ingest(human_command('om_stop','/stop',parent_id='om_work'))
        store.unknown(blocked['key'])
        while item := store.claim_one():
            assert item['message_id']=='om_stop'
            store.finish(item['key'],'stop_command_receipt')
        assert next(i for i in store.items() if i['key']==blocked['key'])['state']=='unknown'
        assert all(i['state']=='obsolete' for i in store.items() if i['stage']=='delivered')


def test_formatter_missing_timestamps_and_legacy_timeout_do_not_invent_deadline():
    from collab_probe.task_status import TaskStatus,format_task_status
    row = TaskStatus('root',None,'timed_out',(),None,None,(),None,None,None,None,'unknown','unreported')
    body = format_task_status((row,))
    assert '历史任务已超时' in body and '已到截止时间' not in body and '截止时间：' not in body
    assert '刚刚' not in body and '最后确认事件：未报告' in body


@pytest.mark.parametrize('mismatch', [None,'actor','chat','ref','app','decided'])
def test_authenticated_legacy_pending_preview_keeps_exact_card_scope(tmp_path,mismatch):
    from collab_probe.approval_card import ApprovalCardHandler
    from test_ux_polish import dm_event
    with Runtime(EP,tmp_path,Engine(),Sender()) as rt:
        handler = ApprovalCardHandler(rt.ledger,EP.app_id)
        handler.register_card('legacy-op',chat_id='oc_dm_1',message_id='om_legacy_card',
            expected_user='ou_user',title='旧待处理卡',disclosure={'purpose':'旧卡目的','impact':'旧影响','risk':'medium'})
        raw = dm_event('om_legacy_approvals','/approvals'+(' wrong' if mismatch=='ref' else ''))
        if mismatch=='actor':
            raw['event']['sender']['sender_id']['open_id']='ou_other'
        if mismatch=='chat':
            raw['event']['message']['chat_id']='oc_dm_other'
        if mismatch=='app':
            raw['header']['app_id']='cli_other'
        if mismatch=='decided':
            # Authenticated original card text decision producer.
            assert handler.handle_text_reply(chat_id='oc_dm_1',
                parent_id='om_legacy_card',sender_open_id='ou_user',text='同意')
        ingress = RootIngress(rt,{'ou_user','ou_other'},allow_dm=True,card_handler=handler)
        outcome = ingress.ingest(raw)
        if mismatch=='app':
            assert outcome=='ignored'
            return
        body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
        if mismatch is None:
            assert 'legacy-op' in body and '旧卡目的' in body
        else:
            assert 'legacy-op' not in body and '旧卡目的' not in body
        assert '已记录决定' not in body
        assert handler.get('legacy-op')['state']==('confirmed' if mismatch=='decided' else 'pending')


def test_unknown_dispatch_receipt_reports_saved_obstacle_not_new_qualification(tmp_path):
    class UnknownSender(Sender):
        def send(self,request,*,write_guard=None):
            with write_guard():
                self.sent.append(request)
            raise OSError('test network receipt unknown')
    with Runtime(EP,tmp_path,Engine(),UnknownSender(),natural_collab=True) as rt:
        ingress = RootIngress(rt,{'ou_user'})
        _,child = queued_root(rt,ingress)
        with pytest.raises(OSError,match='test network receipt unknown'):
            rt.target_queue.dispatch_one()
        assert rt.shared_ledger.lease(child['short_task_id'])['state']=='unknown'
        before = rt.shared_ledger.lease(child['short_task_id'])
        body = status_body(rt,ingress)
        assert '恢复待核对' in body and 'network_unknown' in body
        assert rt.shared_ledger.lease(child['short_task_id'])==before and len(rt.sender.sent)==1


def test_proven_foreign_descendant_stage_is_sanitized_and_bad_edge_not_visible(real_waiting_runtime):
    rt,ingress,_,root,child = real_waiting_runtime
    shared = rt.shared_ledger
    descendant = shared.create_dispatch(root_id=root,parent_task_id=child['short_task_id'],chat_id=EP.chat_id,
        from_bot='cli_muse',to_bot='cli_worker',from_agent='muse',to_agent='worker',local_child_id='foreign-local',dispatch_event_id='foreign-event')
    assert shared.bind_dispatch_message(task_id=descendant['task_id'],message_id='om_foreign_dispatch')
    assert shared.record_peer_progress(chat_id=EP.chat_id,from_bot='cli_muse',to_agent='worker',
        parent_id='om_foreign_dispatch',text='进展',reply_message_id='om_foreign_progress',kind='waiting_user',
        body='ou_foreign_private_owner secret-card-params',to_bot='cli_worker')
    body = status_body(rt,ingress)
    assert descendant['task_id'] in body and '等待目标本人处理，详情未共享' in body
    assert 'ou_foreign_private_owner' not in body and 'secret-card-params' not in body
    # Corruption is a negative fixture only; it cannot manufacture positive scope.
    shared.db.execute('UPDATE shared_tasks SET from_bot=? WHERE task_id=?',('cli_unrelated',descendant['task_id']))
    body = status_body(rt,ingress,mid='om_bad_edge_status')
    assert descendant['task_id'] not in body


def test_stopped_external_target_never_claims_local_process_stop():
    from collab_probe.task_status import TaskStatus,format_task_status
    row = TaskStatus('child','ABCD','cancelled',('Muse',),None,None,(),None,None,'stopped',None,'unknown','unreported')
    assert '本机执行已停止' not in format_task_status((row,))


def test_cancelled_unknown_target_still_counts_ahead_without_owner_details(real_waiting_runtime):
    rt,ingress,_,root,old = real_waiting_runtime
    ingress.ingest(human_command('om_stop','/stop',parent_id='om_work'))
    assert rt.ledger.task_stop(old['task_id'])['stop_state']=='stop_pending'
    _,child = queued_root(rt,ingress,'om_new_root')
    body = status_body(rt,ingress,parent='om_new_root')
    assert '已保存，等待目标执行资格' in body and '同目标前方：1' in body
    assert root not in body and old['short_task_id'] not in body
    assert rt.shared_ledger.lease(child['short_task_id']) is None
    assert rt.target_queue.dispatch_one() is None


def test_confirmed_decision_blocked_not_sent_keeps_saved_reason_and_no_execution(tmp_path):
    with bound_resident(tmp_path,decision='confirmed') as case:
        rt,intent = case['runtime'],case['intent']
        assert rt.ledger.block_execution(intent.binding.task_id,intent.binding.attempt,'blocked_unverifiable_operation')
        raw = human_event(body='/status',message_id='om_blocked_status',event_id='ev_blocked_status')
        raw['event']['message']['parent_id']='om_root_1'
        assert RootIngress(rt,{'ou_owner_1'}).ingest(raw)=='root'
        body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
        assert '已记录同意' in body and 'blocked_unverifiable_operation' in body and '恢复待核对' in body
        assert '等待本人处理审批' not in body
        assert case['store'].delivery(intent.operation_key)['state']=='not_sent'
        assert not case['proof'].exists() and case['writer'].frames==[]


def test_actual_old_engine_result_after_authenticated_stop_never_delivers_done(tmp_path):
    from threading import Event
    from collab_probe.runtime import EngineOutput
    entered,release = Event(),Event()
    def work(*args):
        entered.set()
        assert release.wait(2)
        return EngineOutput('旧模型最终结果',[])
    with Runtime(EP,tmp_path,Engine(work),Sender()) as rt:
        store = FeedbackStore(rt.ledger,EP)
        ingress = RootIngress(rt,{'ou_user'})
        try:
            assert ingress.ingest(human_command('om_work','本机任务'))=='root'
            root = rt.ledger.jobs()[0]['task']
            rt.tick()
            assert entered.wait(1)
            before = [i for i in store.items() if i['task']==root]
            assert {i['emoji'] for i in before}=={'OK','Typing'}
            assert ingress.ingest(human_command('om_stop','/stop',parent_id='om_work'))=='root'
            release.set()
            rt._futures[root].result(timeout=2)
            rt.tick()
            assert not any('旧模型最终结果' in req.content for req in rt.sender.sent)
            assert not any(i['stage'] in {'delivered','failed_delivered'} for i in store.items() if i['task']==root)
            assert all(i in store.items() for i in before)
        finally:
            release.set()


@pytest.mark.parametrize('reference', [None,'card','source','task','both','confirmed','wrong','conflict','actor','chat','app','card_app','binding','send_chat','source_auth'])
def test_host_dm_card_preview_revalidates_original_source_owner_and_exact_refs(tmp_path,reference):
    with bound_resident(tmp_path,decision=None) as case:
        rt,intent = case['runtime'],case['intent']
        args = intent.binding.task_id if reference in {'task','both','conflict'} else 'unknown' if reference=='wrong' else ''
        raw = human_event(body='/approvals'+(' '+args if args else ''),message_id='om_dm_approvals',event_id='ev_dm_approvals')
        msg = raw['event']['message']
        msg['chat_id'],msg['chat_type'] = 'oc_dm_1','p2p'
        msg['mentions'] = []
        msg['content'] = json.dumps({'text':'/approvals'+(' '+args if args else '')})
        if reference in {'card','both'}:
            msg['parent_id']='om_card_1'
        elif reference=='source':
            msg['parent_id']='om_root_1'
        elif reference=='conflict':
            msg['parent_id']='om_nonexistent_card'
        if reference=='actor':
            raw['event']['sender']['sender_id']['open_id']='ou_other'
        if reference=='chat':
            msg['chat_id']='oc_dm_other'
        if reference=='app':
            raw['header']['app_id']='cli_foreign'
        if reference=='card_app':
            rt.ledger.db.execute('UPDATE approval_cards SET app_id=? WHERE operation_key=?',('cli_foreign',intent.operation_key))
        if reference=='binding':
            # Corrupt source proof for a negative test; never create positive facts.
            rt.ledger.db.execute('UPDATE approval_card_sends SET message_id=? WHERE operation_key=?',('om_different_card',intent.operation_key))
        if reference=='send_chat':
            rt.ledger.db.execute('UPDATE approval_card_sends SET card_chat_id=? WHERE operation_key=?',('oc_different_card_chat',intent.operation_key))
        if reference=='confirmed':
            case['handler'].handle_trigger(make_trigger(action='approve'))
        if reference=='source_auth':
            # This test host changes primary chat, then uses the real revoke
            # producer on the retained operation's now-secondary source group.
            rt.endpoint = replace(rt.endpoint,chat_id='oc_new_primary')
            assert rt.disable_chat('oc_team_1')
            assert not rt.is_chat_authorized('oc_team_1')
        outcome = RootIngress(rt,{'ou_owner_1','ou_other'},allow_dm=True).ingest(raw)
        if reference=='app':
            assert outcome=='ignored'
            return
        assert outcome=='root'
        body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
        if reference in {None,'card','source','task','both','confirmed'}:
            assert intent.operation_key in body
            if reference=='confirmed':
                assert '已记录决定' in body and '已记录同意' in body
                assert '待处理审批卡片（共 1 张）' not in body
        else:
            assert intent.operation_key not in body
        assert case['store'].delivery(intent.operation_key)['state']=='not_sent'
        assert case['writer'].frames==[] and not case['proof'].exists()
        # A card DM never becomes ownership for the source task's /status.
        raw = human_event(body='/status',message_id='om_dm_status',event_id='ev_dm_status')
        raw['event']['message'].update(chat_id='oc_dm_1',chat_type='p2p',mentions=[])
        raw['event']['message']['content'] = json.dumps({'text':'/status'})
        RootIngress(rt,{'ou_owner_1'},allow_dm=True).ingest(raw)
        body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
        assert intent.binding.task_id not in body


@pytest.mark.parametrize('ack_mode', ['progress_ack', 'reaction_ack'])
def test_unclassified_peer_message_never_fabricates_newer_ack_timestamp(real_waiting_runtime, ack_mode):
    from collab_probe.task_status import deadline_label
    rt, ingress, _, _, child = real_waiting_runtime
    created_at = rt.shared_ledger.get(child['short_task_id'])['created_at']
    t0 = float(int(created_at) + 5)
    t1 = t0 + 120.0
    if ack_mode == 'progress_ack':
        assert rt.shared_ledger.record_peer_progress(
            chat_id=EP.chat_id, from_bot=EP.app_id, to_agent='muse', parent_id='om_1',
            text='收到', reply_message_id='om_ack_t0', kind='ack',
            body='ack-private-body-t0', to_bot='cli_muse', now=t0,
        )
    else:
        assert rt.shared_ledger.acknowledge_reaction(
            message_id='om_1', from_bot=EP.app_id, to_bot='cli_muse', action_time=t0, now=t0,
        )
    assert rt.shared_ledger.record_peer_progress(
        chat_id=EP.chat_id, from_bot=EP.app_id, to_agent='muse', parent_id='om_1',
        text='普通补充消息', reply_message_id='om_unclassified_t1', kind=None,
        body='unclassified-private-secret-body', to_bot='cli_muse', now=t1,
    )
    row = rt.shared_ledger.get(child['short_task_id'])
    assert row['status'] == 'acknowledged'
    assert row['updated_at'] == t1

    body = status_body(rt, ingress, mid='om_status_i1')
    assert deadline_label(t1) not in body
    assert 'unclassified-private-secret-body' not in body
    assert 'ack-private-body-t0' not in body
    if ack_mode == 'progress_ack':
        assert f'接单已确认 · {deadline_label(t0)}' in body
    else:
        assert '最后确认事件：未报告' in body


@pytest.mark.parametrize('decision', ['pending', 'confirmed', 'declined'])
@pytest.mark.parametrize('terminal', ['cancelled', 'timed_out'])
def test_terminal_task_retains_card_history_without_actionable_prompt(tmp_path, monkeypatch, decision, terminal):
    from approval_recovery_fixtures import make_deadline_host, send_host_card
    if terminal == 'cancelled':
        with bound_resident(tmp_path, decision=None) as case:
            rt, intent, handler = case['runtime'], case['intent'], case['handler']
            task_id = intent.binding.task_id
            with rt._permit_lock:
                permit = rt._permits.pop(task_id)
                assert rt.run_permits.release(permit)
            if decision in {'confirmed', 'declined'}:
                handler.handle_trigger(make_trigger(action='approve' if decision == 'confirmed' else 'reject'))
            ingress = RootIngress(rt, {'ou_owner_1'}, allow_dm=True)
            stop_ev = human_event(body='/stop', message_id='om_stop_card', event_id='ev_stop_card')
            stop_ev['event']['message']['parent_id'] = 'om_root_1'
            assert ingress.ingest(stop_ev) == 'root'
            assert rt.ledger.task_stop(task_id)['stop_state'] == 'stop_pending'
            _assert_terminal_card_views(rt, ingress, handler, case['store'], intent, decision, 'cancelled',
                                        expect_stop_pending=True, proof=case['proof'], writer_frames=case['writer'].frames)
    else:
        clock = [1795968000.0]
        monkeypatch.setattr(time, 'time', lambda: clock[0])
        rt, handler, store, intent, source = make_deadline_host(tmp_path)
        with rt:
            task_id = intent.binding.task_id
            deadline = BusinessDeadline(clock[0] + 60.0, source.app_id, source.user_id, source.message_id)
            assert rt.record_human_deadline(task_id, deadline)
            send_host_card(handler, intent)
            if decision in {'confirmed', 'declined'}:
                handler.handle_trigger(make_trigger(action='approve' if decision == 'confirmed' else 'reject'))
            clock[0] = deadline.at + 1.0
            rt.task_control.apply_local_deadlines()
            assert rt.ledger.task_stop(task_id)['stop_state'] == 'not_started'
            ingress = RootIngress(rt, {'ou_owner_1'}, allow_dm=True)
            _assert_terminal_card_views(rt, ingress, handler, store, intent, decision, 'timed_out',
                                        expect_stop_pending=False)


def _assert_terminal_card_views(rt, ingress, handler, store, intent, decision, terminal,
                                *, expect_stop_pending=False, proof=None, writer_frames=None):
    expected_term_label = '已取消' if terminal == 'cancelled' else '已到截止时间'

    # 1) Authenticated /status in source group
    st_ev = human_event(body='/status', message_id='om_status_term', event_id='ev_status_term')
    st_ev['event']['message']['parent_id'] = 'om_root_1'
    assert ingress.ingest(st_ev) == 'root'
    st_body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']
    assert '待审批卡片：0 张' in st_body
    assert intent.operation_key in st_body and 'om_card_1' in st_body
    assert expected_term_label in st_body and '禁止后续执行' in st_body
    assert '等待本人处理审批' not in st_body
    assert '等待执行资格' not in st_body
    assert '恢复待核对' not in st_body
    assert '执行中' not in st_body
    if expect_stop_pending:
        assert '外部执行停止待确认' in st_body
    if decision == 'confirmed':
        assert '已记录同意' in st_body
    elif decision == 'declined':
        assert '已记录不同意' in st_body

    # 2) Authenticated /approvals in source group AND original card DM with card ref
    ap_ev = human_event(body='/approvals', message_id='om_approvals_term', event_id='ev_approvals_term')
    ap_ev['event']['message']['parent_id'] = 'om_root_1'
    assert ingress.ingest(ap_ev) == 'root'
    ap_group_body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']

    dm_ev = human_event(body='/approvals', message_id='om_dm_approvals_term', event_id='ev_dm_approvals_term')
    dm_msg = dm_ev['event']['message']
    dm_msg.update(chat_id='oc_dm_1', chat_type='p2p', mentions=[], parent_id='om_card_1')
    dm_msg['content'] = json.dumps({'text': '/approvals'})
    assert ingress.ingest(dm_ev) == 'root'
    ap_dm_body = rt.ledger.execution(rt.ledger.jobs()[-1]['task'])['final_response']

    for body in (ap_group_body, ap_dm_body):
        assert '当前没有待处理的审批卡片' in body
        assert '待处理审批卡片（共 1 张）' not in body
        assert '交付待确认' not in body
        assert '等待本人处理审批' not in body
        assert '等待执行资格' not in body
        assert '恢复待核对' not in body
        assert intent.operation_key in body and 'om_card_1' in body
        assert expected_term_label in body and '禁止后续执行' in body
        if expect_stop_pending:
            assert '外部执行停止待确认' in body
        if decision == 'confirmed':
            assert '已记录同意' in body
        elif decision == 'declined':
            assert '已记录不同意' in body

    # Underlying card/decision/delivery facts preserved; zero side effects.
    assert handler.get(intent.operation_key)['state'] == decision
    assert store.delivery(intent.operation_key)['state'] == 'not_sent'
    if proof is not None:
        assert not proof.exists()
    if writer_frames is not None:
        assert writer_frames == []
    assert rt.ledger.db.execute('SELECT count(*) FROM approval_cards').fetchone()[0] == 1


def test_guard_terminal_without_local_task_stop_keeps_main_and_card_consistent(tmp_path):
    from approval_recovery_fixtures import make_deadline_host, send_host_card
    rt, handler, store, intent, source = make_deadline_host(tmp_path)
    with rt:
        task_id = intent.binding.task_id
        deadline = BusinessDeadline(1795968060.0, source.app_id, source.user_id, source.message_id)
        assert rt.record_human_deadline(task_id, deadline)
        send_host_card(handler, intent)
        # Real producer: guard becomes terminal via approval_state.stop_task without local_task_stops.
        assert store.stop_task(task_id, reason='business_deadline')
        assert rt.ledger.task_stop(task_id) is None
        ingress = RootIngress(rt, {'ou_owner_1'}, allow_dm=True)
        _assert_terminal_card_views(rt, ingress, handler, store, intent, 'pending', 'timed_out',
                                    expect_stop_pending=False)

