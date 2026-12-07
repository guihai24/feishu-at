import json
import os
import sqlite3
import pytest

from collab_probe.runtime import Runtime
from collab_probe.root_ingress import RootIngress
from test_coordinator import C
from test_runtime import Engine, Sender
from test_task_cancellation import human_command


def test_real_bot_owner_cannot_inherit_source_human_native_approval(tmp_path):
    from root_control_fixtures import A, B, make_two_owner_control_case

    case = make_two_owner_control_case(tmp_path, purpose='approval_owner')
    try:
        source = case.source_runtime
        with source.ledger.transaction():
            human = dict(source.ledger.db.execute(
                "SELECT * FROM approval_human_sources WHERE task_id=? AND source_kind='human_root'",
                (case.source.root_id,),
            ).fetchone())
        assert (human['app_id'], human['chat_id'], human['user_id'], human['message_id']) == (
            A.app_id, A.chat_id, 'ou_user', 'om_root')
        dispatch = source.shared_ledger.get(case.selected_shared_task_id)
        assert (dispatch['from_bot'], dispatch['to_bot'], dispatch['root_id'],
                dispatch['local_child_id']) == (
            A.app_id, B.app_id, human['root_id'], case.source_selected_local_task_id)
        assert dispatch['dispatch_message_id'] == source.ledger.outgoing()[0]['message_id']

        probe = case.command({'command': 'approval_owner'})
        assert probe['owner_pid'] == case.process.pid != os.getpid()
        assert probe['ingress'] == {
            'verdict': 'peer_natural', 'app_id': B.app_id, 'chat_id': B.chat_id,
            'sender_type': 'bot', 'sender_open_id': B.bindings['codex'],
            'source_message_id': dispatch['dispatch_message_id'],
            'allowed_users': sorted({'ou_b_user', human['user_id'], B.bindings['codex']}),
        }
        assert B.bindings['codex'] != A.bindings['codex']
        link = probe['task_link']
        assert (link['app_id'], link['chat_id'], link['local_task_id'], link['local_root_id'],
                link['shared_root_id'], link['shared_task_id'], link['source_app_id'],
                link['source_message_id']) == (
            B.app_id, B.chat_id, case.owner_b_local_task_id, case.owner_b_local_task_id,
            human['root_id'], case.selected_shared_task_id, A.app_id,
            dispatch['dispatch_message_id'])
        process, native = probe['process'], probe['native']
        assert (process['task'], process['attempt'], process['engine_kind'],
                process['engine_session'], process['process_key'], process['generation']) == (
            case.owner_b_local_task_id, probe['attempt'], 'codex',
            native['request']['params']['threadId'], 'pid:' + str(native['child_pid']), 0)
        assert probe['binding_scope'] == {
            'task': process['task'], 'attempt': process['attempt'],
            'engine_kind': process['engine_kind'], 'engine_session': process['engine_session'],
            'process_key': process['process_key'], 'generation': process['generation'],
            'cwd': process['cwd'],
        }
        assert (probe['session']['task'], probe['session']['attempt'],
                probe['session']['native_session'], probe['session']['native_turn']) == (
            process['task'], process['attempt'], process['engine_session'], 'turn_1')
        assert native['request']['method'] == 'item/commandExecution/requestApproval'
        assert native['request']['id'] == 7
        assert native['request']['params']['turnId'] == 'turn_1'
        assert native['registered_request'] == native['request']
        assert native['pending_request_ids'] == [['int', 7]]
        assert native['child_alive'] and native['protocol_alive'] and native['resident_alive']
        assert native['registered_child_is_original'] and native['registered_protocol_is_original']
        assert native['response_state'] == 'pending' and native['response_written'] is False
        assert probe['binding_error'] == 'ApprovalOwnerUnresolved'
        assert probe['verdict'] == 'human_approval_owner_unverified'
        assert probe['task_state'] == 'blocked' and probe['root_state'] == 'pending'
        assert probe['root_requester'] == B.bindings['codex']
        assert len(probe['obstacles']) == 1
        obstacle = probe['obstacles'][0]
        assert (obstacle['task_id'], obstacle['attempt'], obstacle['process_key'],
                obstacle['engine_session'], obstacle['reason']) == (
            case.owner_b_local_task_id, process['attempt'], process['process_key'],
            process['engine_session'], 'human_approval_owner_unverified')
        assert json.loads(obstacle['request_id_json']) == {'type': 'int', 'value': 7}
        assert probe['approval_counts'] == {
            'approval_human_sources': 0, 'approval_intents': 0, 'approval_cards': 0,
            'approval_card_sends': 0, 'approval_grants': 0, 'approval_deliveries': 0,
            'human_task_cancellations': 0, 'local_task_stops': 0,
        }
        assert probe['card_sends'] == 0 and probe['native_bytes_after_registration'] == 0
        assert probe['counters'] == {
            'model_starts': 0, 'approval_response_bytes': 0, 'dispatch_sends': 0,
            'result_sends': 0,
        }
        assert probe['permit_active'] == 0 and probe['permit_release'] is True
        assert probe['final_response'] is None
        assert case.command({'command': 'approval_owner'}) == probe
        closed = case.command({'command': 'close'})
        assert closed['closed'] is True and closed['native_child_exit'] in {0, -15}
        assert closed['resident_joined'] and closed['protocol_joined']
        assert closed['permit_active'] == 0
    finally:
        case.close()


@pytest.mark.parametrize("boundary", ["fsync", "replace"])
def test_fence_durability_failure_never_commits_local_cancel(tmp_path, monkeypatch, boundary):
    from collab_probe.task_control import AuthenticatedCancel, CancelNotCommitted
    with Runtime(C, tmp_path, Engine(), Sender()) as rt:
        ingress = RootIngress(rt, {"ou_user"})
        ingress.ingest(human_command("om_work", "工作"))
        root = rt.ledger.jobs()[0]["task"]
        source = AuthenticatedCancel(C.app_id, C.chat_id, "ou_user", "om_stop", "ev_om_stop", root, root)
        original = getattr(os, boundary)
        def fail(*args, **kwargs):
            raise OSError("test file failure")
        monkeypatch.setattr(os, boundary, fail)
        with pytest.raises(CancelNotCommitted):
            rt.task_control.cancel(source, now=1000)
        monkeypatch.setattr(os, boundary, original)
        assert rt.ledger.job(root)["state"] == "pending"
        assert rt.ledger.db.execute("SELECT count(*) FROM human_task_cancellations").fetchone()[0] == 0


@pytest.mark.parametrize('purpose', ['model_start', 'dispatch_send', 'result_send'])
@pytest.mark.parametrize('producer',['strict','queue'])
def test_local_cancel_shared_busy_blocks_other_owner_actual_entry(tmp_path, purpose, producer):
    from root_control_fixtures import make_two_owner_control_case
    case = make_two_owner_control_case(tmp_path, purpose=purpose,producer=producer)
    blocker = sqlite3.connect(case.shared_path, isolation_level=None)
    try:
        blocker.execute('BEGIN IMMEDIATE')
        case.source_runtime.shared_ledger.db.execute('PRAGMA busy_timeout=0')
        result = case.source_runtime.task_control.cancel(case.source, now=1000)
        assert result.control_state == 'local_committed'
        assert result.shared_synced is False
        assert case.source_runtime.ledger.db.execute('SELECT count(*) FROM human_task_cancellations WHERE event_key=?', (case.source.event_key,)).fetchone()[0] == 1
        observer = sqlite3.connect(case.shared_path)
        try:
            assert observer.execute('SELECT status FROM shared_tasks WHERE task_id=?', (case.selected_shared_task_id,)).fetchone()[0] not in {'cancelled','timed_out'}
        finally:
            observer.close()
        probe = case.probe_owner_b(purpose)
        assert probe['verdict'] in {'control_pending','cancelled'}
        assert probe['counters'] == {'model_starts':0, 'approval_response_bytes':0, 'dispatch_sends':0, 'result_sends':0}
        assert probe['task_state'] != 'done'
        assert case.source_runtime.shared_ledger.get(case.sibling_shared_task_id)['status'] not in {'cancelled','timed_out'}
        blocker.execute('ROLLBACK')
        case.source_runtime.task_control.reconcile_source_fences()
        assert case.source_runtime.shared_ledger.get(case.selected_shared_task_id)['status'] == 'cancelled'
        assert case.run_sibling_entry() == {'verdict':'allowed','actual_start_count':1}
        assert case.probe_owner_b(purpose)['counters'] == probe['counters']
        case.restart_owner_b()
        assert case.probe_owner_b(purpose)['counters'] == probe['counters']
    finally:
        if blocker.in_transaction: blocker.execute('ROLLBACK')
        blocker.close()
        case.close()


@pytest.mark.parametrize('failure', ['local_completion','shared_update','shared_completion'])
def test_completion_or_shared_write_failure_keeps_precise_intent(tmp_path, monkeypatch, failure):
    from root_control_fixtures import make_two_owner_control_case
    case=make_two_owner_control_case(tmp_path,purpose='result_send')
    try:
        runtime=case.source_runtime
        if failure=='local_completion':
            method=runtime.root_control.note_local_commit
            def fail(*a,**k): raise OSError('fixture completion write')
            monkeypatch.setattr(runtime.root_control,'note_local_commit',fail)
        elif failure=='shared_completion':
            method=runtime.root_control.note_shared_mirror
            def fail(*a,**k): raise OSError('fixture completion fsync')
            monkeypatch.setattr(runtime.root_control,'note_shared_mirror',fail)
        else:
            runtime.shared_ledger.db.execute("CREATE TRIGGER fault_cancel BEFORE UPDATE OF status ON shared_tasks WHEN NEW.status='cancelled' BEGIN SELECT RAISE(ABORT,'fixture disk failure'); END")
        result=runtime.task_control.cancel(case.source,now=1000)
        assert result.control_state=='local_committed'
        assert runtime.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==1
        assert case.probe_owner_b('result_send')['counters']=={'model_starts':0,'approval_response_bytes':0,'dispatch_sends':0,'result_sends':0}
        assert runtime.shared_ledger.get(case.sibling_shared_task_id)['status']=='pending'
        if failure=='shared_update': runtime.shared_ledger.db.execute('DROP TRIGGER fault_cancel')
        else: monkeypatch.setattr(runtime.root_control,'note_local_commit' if failure=='local_completion' else 'note_shared_mirror',method)
        runtime.task_control.reconcile_source_fences()
        runtime.task_control.reconcile_source_fences()
        assert runtime.shared_ledger.get(case.selected_shared_task_id)['status']=='cancelled'
        assert runtime.shared_ledger.db.execute('SELECT count(*) FROM shared_cancel_events').fetchone()[0]==1
        assert case.run_sibling_entry()=={'verdict':'allowed','actual_start_count':1}
    finally: case.close()


def test_directory_fsync_failure_leaves_visible_scope_without_local_commit(tmp_path, monkeypatch):
    import stat
    from collab_probe.task_control import CancelNotCommitted
    from root_control_fixtures import make_two_owner_control_case
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    original=os.fsync
    try:
        def fail_directory(fd):
            controls = list(case.source_runtime.root_control.directory.glob('*.controls'))
            if stat.S_ISDIR(os.fstat(fd).st_mode) and any(p.stat().st_ino == os.fstat(fd).st_ino for p in controls):
                raise OSError('fixture intent directory fsync')
            return original(fd)
        monkeypatch.setattr(os,'fsync',fail_directory)
        with pytest.raises(CancelNotCommitted): case.source_runtime.task_control.cancel(case.source,now=1000)
        assert case.source_runtime.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0
        monkeypatch.setattr(os,'fsync',original)
        assert case.probe_owner_b('model_start')['counters']['model_starts']==0
        assert case.source_runtime.shared_ledger.get(case.sibling_shared_task_id)['status']=='pending'
        case.source_runtime.task_control.reconcile_source_fences()
        assert case.source_runtime.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==1
    finally: case.close()


@pytest.mark.parametrize('corruption',['version','symlink','json'])
def test_unverified_fence_blocks_only_its_root_without_sibling_terminal(tmp_path, corruption):
    from root_control_fixtures import make_two_owner_control_case
    import json
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        case.source_runtime.task_control.cancel(case.source,now=1000)
        path=next(case.source_runtime.root_control.directory.glob('*.controls/*.intent.json'))
        if corruption=='version':
            value=json.loads(path.read_text()); value['version']=999
            path.write_text(json.dumps(value))
        elif corruption=='json': path.write_text('{broken')
        else:
            target=path.with_suffix('.saved'); path.rename(target); path.symlink_to(target)
        probe=case.probe_owner_b('model_start')
        assert probe['verdict']=='control_fence_unverified'
        assert probe['counters']['model_starts']==0
        assert case.source_runtime.shared_ledger.get(case.sibling_shared_task_id)['status']=='pending'
        rt=case.source_runtime
        starts=[]
        original=rt.engine.prepare
        def prepare(task,attempt): starts.append(task); return original(task,attempt)
        rt.engine.prepare=prepare
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_other_root','独立任务'))
        other=rt.ledger.jobs()[-1]['task']
        rt.tick(); rt._futures[other].result(timeout=2)
        assert starts==[other]
    finally: case.close()


def test_new_control_directory_is_durable_before_local_commit(tmp_path, monkeypatch):
    import stat
    from collab_probe.task_control import AuthenticatedCancel
    calls=[]
    original=os.fsync
    def observe(fd):
        info=os.fstat(fd)
        if stat.S_ISDIR(info.st_mode): calls.append(info.st_ino)
        return original(fd)
    monkeypatch.setattr(os,'fsync',observe)
    with Runtime(C,tmp_path/'host',Engine(),Sender()) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_work','工作'))
        root=rt.ledger.jobs()[0]['task']
        source=AuthenticatedCancel(C.app_id,C.chat_id,'ou_user','om_stop','ev_stop',root,root)
        rt.task_control.cancel(source,now=1000)
        assert rt.state.stat().st_ino in calls, 'root_gates directory entry must be fsynced'
        assert rt.root_control.directory.stat().st_ino in calls, 'controls directory entry must be fsynced'


def test_fabricated_fence_cannot_mirror_shared_cancellation(tmp_path):
    from collab_probe.task_control import CancelFence
    from collab_probe.shared_ledger import SharedLedgerError
    from root_control_fixtures import make_two_owner_control_case
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        source=case.source
        link=case.source_runtime.execution_gate.link_for(source.selected_task_id)
        fence=CancelFence(source.event_key,source.app_id,source.root_id,source.selected_task_id,
            source.actor,source.source_message_id,case.source_runtime.ledger.authenticated_source_digest(source),
            source.chat_id,link.shared_root_id,link.shared_task_id,(link.shared_task_id,),
            (source.selected_task_id,),1000)
        shared=case.source_runtime.shared_ledger
        with pytest.raises(SharedLedgerError):
            shared.cancel_tree(root_id=link.shared_root_id,chat_id=link.chat_id,selected_task_id=link.shared_task_id,
                source_app_id=source.app_id,event_key=source.event_key,reason='cancelled_by_owner',now=1000,fence=fence)
        with case.source_runtime.execution_gate.root_guard(link):
            with pytest.raises(SharedLedgerError):
                shared.cancel_tree(root_id=link.shared_root_id,chat_id=link.chat_id,selected_task_id=link.shared_task_id,
                    source_app_id=source.app_id,event_key=source.event_key,reason='cancelled_by_owner',now=1000,fence=fence)
        assert shared.get(link.shared_task_id)['status']=='running'
        assert case.source_runtime.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0
    finally: case.close()


def test_source_startup_reconciles_durable_prepared_cancel_before_any_tick(tmp_path):
    from collab_probe.task_control import AuthenticatedCancel
    state=tmp_path/'source'
    with Runtime(C,state,Engine(),Sender()) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_work','工作'))
        root=rt.ledger.jobs()[0]['task']
        source=AuthenticatedCancel(C.app_id,C.chat_id,'ou_user','om_stop','ev_stop',root,root)
        link=rt.execution_gate.link_for(root)
        with rt.execution_gate.root_guard(link):
            rt.root_control.prepare_fence(source,link,(),(root,),now=1000)
        assert rt.ledger.task_stop(root) is None
    with Runtime(C,state,Engine(),Sender()) as recovered:
        assert recovered.ledger.task_stop(root) is not None
        assert recovered.ledger.job(root)['state']=='cancelled'
        assert recovered.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==1


@pytest.mark.parametrize('corrupted', [False, True])
def test_source_startup_marks_claimed_stop_notice_unknown_without_replay(tmp_path, corrupted):
    from root_control_fixtures import make_two_owner_control_case
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    recovered=None
    try:
        rt=case.source_runtime
        rt.task_control.cancel(case.source,now=1000)
        claimed=rt.shared_ledger.claim_stop_delivery(source_app_id=rt.endpoint.app_id)
        assert claimed['task_id']==case.selected_shared_task_id
        if corrupted:
            intent=next(rt.root_control.directory.glob('*.controls/*.intent.json'))
            intent.write_text('{')
        rt.close()
        recovered=Runtime(rt.endpoint,rt.state,Engine(),Sender(),natural_collab=True,shared_ledger=rt.shared_ledger)
        delivery=rt.shared_ledger.db.execute('SELECT state FROM shared_stop_deliveries WHERE task_id=?',(claimed['task_id'],)).fetchone()
        assert delivery['state']==('sending' if corrupted else 'unknown')
        assert recovered._flush_stop_request() is None
        assert recovered.sender.sent==[]
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')[0]['state']=='stop_pending'
    finally:
        if recovered is not None: recovered.close()
        case.close()


@pytest.mark.parametrize('reply_kind',['result','failed'])
def test_real_peer_reply_after_local_cancel_shared_busy_is_audit_only(tmp_path, reply_kind):
    import json
    import lark_oapi as lark
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
    from root_control_fixtures import make_two_owner_control_case, A
    from collab_probe.shared_ledger import SingleFlightBusyError
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    blocker=sqlite3.connect(case.shared_path,isolation_level=None)
    try:
        rt=case.source_runtime
        blocker.execute('BEGIN IMMEDIATE'); rt.shared_ledger.db.execute('PRAGMA busy_timeout=0')
        assert rt.task_control.cancel(case.source,now=1000).control_state=='local_committed'
        blocker.execute('ROLLBACK')
        raw={'header':{'app_id':A.app_id,'event_id':'ev_late','event_type':'im.message.receive_v1'},
             'event':{'sender':{'sender_type':'bot','sender_id':{'open_id':A.bindings['hermes']}},
                'message':{'chat_id':A.chat_id,'chat_type':'group','message_id':'om_late','parent_id':'om_1',
                    'message_type':'text','content':json.dumps({'text':'@_user_1 '+('失败：真实失败原因' if reply_kind=='failed' else '结果：真实迟到结果')}),
                    'mentions':[{'key':'@_user_1','id':{'open_id':A.bindings[A.agent]}}]}}}
        event=json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(raw),P2ImMessageReceiveV1)))
        assert RootIngress(rt,{'ou_user'}).ingest(event)=='consumed'
        assert rt.shared_ledger.get(case.selected_shared_task_id)['status'] not in {'done','failed'}
        receipt=rt.ledger.db.execute('SELECT payload FROM receipts WHERE message=?',('om_late',)).fetchone()
        assert receipt is not None and '真实' in receipt['payload']
        assert rt.ledger.db.execute('SELECT terminal FROM children WHERE child=?',(case.source_selected_local_task_id,)).fetchone()[0] is None
        rt.task_control.reconcile_source_fences()
        assert rt.shared_ledger.get(case.selected_shared_task_id)['status']=='cancelled'
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')[0]['state']=='stop_pending'
        with pytest.raises(SingleFlightBusyError):
            rt.shared_ledger.create_dispatch(root_id='independent',parent_task_id=None,chat_id=A.chat_id,
                from_bot=A.app_id,to_bot='cli_h',from_agent=A.agent,to_agent='hermes')
        assert case.run_sibling_entry()['actual_start_count']==1
    finally:
        if blocker.in_transaction:blocker.rollback()
        blocker.close();case.close()


def test_durable_prepare_local_rollback_reports_request_recorded_to_router(tmp_path):
    from root_control_fixtures import make_two_owner_control_case
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        rt=case.source_runtime
        rt.ledger.db.execute("CREATE TRIGGER fail_local_cancel BEFORE INSERT ON local_task_stops BEGIN SELECT RAISE(FAIL,'fixture local rollback'); END")
        outcome=rt.task_control.cancel(case.source,now=1000)
        assert outcome.control_state=='request_recorded' and outcome.cancelled_tasks==() and not outcome.shared_synced
        assert rt.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0
        assert case.probe_owner_b('model_start')['counters']['model_starts']==0
        assert case.run_sibling_entry()['actual_start_count']==1
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_request_recorded','/stop 任务'+case.selected_shared_task_id))
        reply=next(j for j in rt.ledger.jobs() if rt.ledger.root_channel(j['task'])['source_message_id']=='om_request_recorded')
        body=rt.ledger.execution(reply['task'])['final_response']
        assert '请求已持久记录' in body and '提交待核对' in body
        assert '已取消任务' not in body
    finally:case.close()


def test_commit_response_error_is_reconciled_as_committed_cancel(tmp_path):
    from collab_probe.task_control import AuthenticatedCancel
    with Runtime(C,tmp_path,Engine(),Sender()) as rt:
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_work','工作'))
        root=rt.ledger.jobs()[0]['task']
        actual=rt.ledger.db
        class CommitFault:
            armed=True
            def __getattr__(self,name):return getattr(actual,name)
            def execute(self,sql,*args):
                result=actual.execute(sql,*args)
                if sql=='COMMIT' and self.armed and actual.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]:
                    self.armed=False
                    raise sqlite3.OperationalError('fixture lost COMMIT response')
                return result
        rt.ledger.db=CommitFault()
        source=AuthenticatedCancel(C.app_id,C.chat_id,'ou_user','om_stop','ev_stop',root,root)
        outcome=rt.task_control.cancel(source,now=1000)
        assert outcome.control_state in {'local_committed','shared_mirrored'}
        assert outcome.cancelled_tasks==(root,)
        assert actual.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==1


@pytest.mark.parametrize('purpose',['model_start','dispatch_send','result_send'])
@pytest.mark.parametrize('producer',['strict','queue'])
def test_prepared_source_hard_exit_preserves_live_other_owner_fence(tmp_path,purpose,producer):
    import subprocess,sys
    from pathlib import Path
    from root_control_fixtures import bounded_reply,send_fixture_command,close_fixture_process,spawn_owner_fixture,wait_owner_fixture_ready,spawn_source_fixture,wait_source_fixture_ready
    shared_path=tmp_path/'private'/'shared.sqlite3';shared_path.parent.mkdir(mode=0o700)
    repo=Path(__file__).resolve().parents[1]
    def source():return spawn_source_fixture(repo,tmp_path/'source',shared_path)
    first=source();other=recovered=None
    try:
        wait_source_fixture_ready(first)
        ready=bounded_reply(first,{'command':'setup','producer':producer})
        other=spawn_owner_fixture(repo,tmp_path/'other',shared_path)
        wait_owner_fixture_ready(other)
        bounded_reply(other,{'command':'setup','purpose':purpose,'event':ready['event'],'producer':producer})
        assert bounded_reply(first,{'command':'prepare'})=={'prepared':True,'local_cancels':0}
        send_fixture_command(first,{'command':'hard_exit'});assert first.wait(timeout=3)==17
        with sqlite3.connect(shared_path) as observer:
            assert observer.execute('SELECT status FROM shared_tasks WHERE task_id=?',(ready['selected']['short_task_id'],)).fetchone()[0] not in {'cancelled','timed_out'}
        probe=bounded_reply(other,{'command':'probe','purpose':purpose})
        assert probe['counters']=={'model_starts':0,'approval_response_bytes':0,'dispatch_sends':0,'result_sends':0}
        assert probe['verdict']=='control_pending'
        recovered=source()
        wait_source_fixture_ready(recovered)
        restoration=bounded_reply(recovered,{'command':'recover','producer':producer,'selected':ready['selected']['short_task_id']})
        assert restoration=={'local_cancels':1,'selected_status':'cancelled','event_key':ready['event_key']}
        assert bounded_reply(recovered,{'command':'sibling','task_id':ready['sibling']['short_task_id']})=={'actual_sends':1,'receipt':'om_recovered_1'}
        assert bounded_reply(other,{'command':'probe','purpose':purpose})['counters']==probe['counters']
    finally:
        for process in (first,other,recovered):
            if process is not None:close_fixture_process(process)


@pytest.mark.parametrize('role',['owner','source'])
def test_fixture_bootstrap_waits_before_setup_and_keeps_command_budgets(tmp_path,monkeypatch,role):
    import subprocess,sys,os,queue
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from root_control_fixtures import wait_owner_fixture_ready,wait_source_fixture_ready,bounded_reply,close_fixture_process
    token='original-bootstrap-token';marker=tmp_path/'startup-observation'
    gate_read,gate_write=os.pipe()
    script="""import json,os,sys,select
from pathlib import Path
os.read(int(sys.argv[1]),1)
Path(sys.argv[2]).write_text('early_setup' if select.select([sys.stdin],[],[],0)[0] else 'no_setup')
print(json.dumps({'fixture':'root_control_'+sys.argv[4],'phase':'bootstrap_ready','pid':os.getpid(),'token':sys.argv[3]}),flush=True)
for line in sys.stdin:
    command=json.loads(line)['command']
    print(json.dumps({'command':command}),flush=True)
    if command=='close':break
"""
    process=subprocess.Popen([sys.executable,'-u','-c',script,str(gate_read),str(marker),token,role],
        pass_fds=(gate_read,),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    process._fixture_bootstrap_token=token
    process._fixture_bootstrap_role=role
    wait_ready=wait_owner_fixture_ready if role=='owner' else wait_source_fixture_ready
    timeouts=[];actual_queue=queue.Queue
    class ObservedQueue(actual_queue):
        def get(self,block=True,timeout=None):
            timeouts.append(timeout)
            return super().get(block,timeout)
    monkeypatch.setattr(queue,'Queue',ObservedQueue)
    entered=Event()
    def await_ready():
        entered.set();return wait_ready(process)
    try:
        with pytest.raises(AssertionError,match='bootstrap must be validated'):
            bounded_reply(process,{'command':'setup'})
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(await_ready)
            assert entered.wait(1) and not future.done()
            os.write(gate_write,b'1')
            frame=future.result(timeout=3)
        assert marker.read_text()=='no_setup'
        assert frame=={'fixture':'root_control_'+role,'phase':'bootstrap_ready','pid':process.pid,'token':token}
        reader=process._fixture_reader
        with pytest.raises(AssertionError,match='already consumed'):wait_ready(process)
        assert bounded_reply(process,{'command':'setup'})=={'command':'setup'}
        assert process._fixture_reader is reader
        close_fixture_process(process)
        assert timeouts==[30,5,2]
        assert process.poll() is not None and not reader.is_alive()
    finally:
        os.close(gate_read);os.close(gate_write)
        if process.poll() is None:close_fixture_process(process)


@pytest.mark.parametrize('failure',['silent','malformed','eof','foreign_pid','foreign_token','task_frame'])
def test_owner_fixture_bootstrap_rejects_unproven_ready_and_joins_process(tmp_path,failure):
    import subprocess,sys
    from root_control_fixtures import wait_owner_fixture_ready,close_fixture_process
    script="""import json,os,sys
kind=sys.argv[1]
frame={'fixture':'root_control_owner','phase':'bootstrap_ready','pid':os.getpid(),'token':'expected'}
if kind=='eof':sys.exit(0)
if kind=='foreign_pid':frame['pid']+=1
if kind=='foreign_token':frame['token']='foreign'
if kind=='task_frame':frame={'task':'unproved','ack':True}
if kind!='silent':print('{' if kind=='malformed' else json.dumps(frame),flush=True)
list(sys.stdin)
"""
    process=subprocess.Popen([sys.executable,'-u','-c',script,failure],
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    process._fixture_bootstrap_token='expected'
    process._fixture_bootstrap_role='owner'
    try:
        message={'silent':'bootstrap timed out','malformed':'bootstrap malformed','eof':'bootstrap EOF'}.get(failure,'bootstrap identity/frame mismatch')
        with pytest.raises(AssertionError,match=message):
            wait_owner_fixture_ready(process,timeout=.2 if failure=='silent' else 3)
        assert process.poll() is not None
        assert not process._fixture_reader.is_alive()
        assert all(stream.closed for stream in (process.stdin,process.stdout,process.stderr))
    finally:
        if process.poll() is None:close_fixture_process(process)


def test_owner_fixture_duplicate_bootstrap_cannot_be_a_setup_reply(tmp_path):
    import subprocess,sys
    from root_control_fixtures import wait_owner_fixture_ready,bounded_reply,close_fixture_process
    script="""import json,os,sys
frame={'fixture':'root_control_owner','phase':'bootstrap_ready','pid':os.getpid(),'token':'expected'}
print(json.dumps(frame),flush=True);print(json.dumps(frame),flush=True)
for line in sys.stdin:print(json.dumps({'command':json.loads(line)['command']}),flush=True)
"""
    process=subprocess.Popen([sys.executable,'-u','-c',script],
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    process._fixture_bootstrap_token='expected'
    process._fixture_bootstrap_role='owner'
    try:
        wait_owner_fixture_ready(process)
        with pytest.raises(AssertionError,match='bootstrap'):
            bounded_reply(process,{'command':'setup'})
        assert process.poll() is not None and not process._fixture_reader.is_alive()
    finally:
        if process.poll() is None:close_fixture_process(process)


@pytest.mark.parametrize('role',['owner','source'])
def test_fixture_bootstrap_cross_role_frame_cannot_authorize_setup(tmp_path,role):
    import subprocess,sys
    from root_control_fixtures import wait_owner_fixture_ready,wait_source_fixture_ready,close_fixture_process
    script="""import json,os,sys
print(json.dumps({'fixture':'root_control_'+sys.argv[1],'phase':'bootstrap_ready','pid':os.getpid(),'token':'expected'}),flush=True)
list(sys.stdin)
"""
    foreign='source' if role=='owner' else 'owner'
    process=subprocess.Popen([sys.executable,'-u','-c',script,foreign],
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    process._fixture_bootstrap_token='expected'
    process._fixture_bootstrap_role=role
    try:
        wait=wait_owner_fixture_ready if role=='owner' else wait_source_fixture_ready
        with pytest.raises(AssertionError,match='bootstrap identity/frame mismatch'):
            wait(process,timeout=3)
        assert process.poll() is not None and not process._fixture_reader.is_alive()
    finally:
        if process.poll() is None:close_fixture_process(process)


def test_silent_fixture_barrier_times_out_and_joins_owned_process(tmp_path):
    import subprocess,sys
    from root_control_fixtures import bounded_reply,close_fixture_process
    process=subprocess.Popen([sys.executable,'-u','-c','import sys; list(sys.stdin)'],
        stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        with pytest.raises(AssertionError,match='barrier timed out'):
            bounded_reply(process,{'command':'unanswered'},timeout=.2)
        assert process.poll() is not None
    finally:close_fixture_process(process)


def test_real_ingress_keeps_root_gate_through_local_result_commit(tmp_path):
    import json
    from root_control_fixtures import make_two_owner_control_case,A
    from test_task_cancellation import human_command
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        rt=case.source_runtime;held=[];actual=rt.ledger.accept
        link=rt.execution_gate.link_for(case.source_selected_local_task_id)
        def accept(*args,**kwargs):
            held.append(rt.root_control.held(shared_root_id=link.shared_root_id,chat_id=link.chat_id))
            return actual(*args,**kwargs)
        rt.ledger.accept=accept
        event=human_command('om_first_result','结果：真实先完成结果')
        event['event']['sender']={'sender_type':'bot','sender_id':{'open_id':A.bindings['hermes']}}
        event['event']['message']['parent_id']='om_1'
        assert RootIngress(rt,{'ou_user'}).ingest(event)=='consumed'
        assert held==[True]
        terminal=rt.ledger.db.execute('SELECT terminal FROM children WHERE child=?',(case.source_selected_local_task_id,)).fetchone()[0]
        RootIngress(rt,{'ou_user'}).ingest(human_command('om_cancel_root','/stop',parent_id='om_root'))
        assert rt.ledger.db.execute('SELECT terminal FROM children WHERE child=?',(case.source_selected_local_task_id,)).fetchone()[0]==terminal
        assert rt.ledger.task_stop(case.source_selected_local_task_id) is None
    finally:case.close()


def test_deadline_control_notice_recovers_unknown_without_cancellation_auth(tmp_path,monkeypatch):
    from root_control_fixtures import make_two_owner_control_case,A
    from collab_probe.task_lifecycle import BusinessDeadline
    import collab_probe.shared_ledger as shared_module
    clock=[1000.0];monkeypatch.setattr(shared_module.time,'time',lambda:clock[0])
    case=make_two_owner_control_case(tmp_path,purpose='model_start');recovered=None
    try:
        rt=case.source_runtime;deadline=BusinessDeadline(1001,A.app_id,'ou_user','om_root')
        assert rt.record_human_deadline(case.source.root_id,deadline)
        assert rt.shared_ledger.set_business_deadline(case.selected_shared_task_id,deadline)
        clock[0]=1002;rt._sweep_shared_timeouts()
        claimed=rt.shared_ledger.claim_stop_delivery(source_app_id=A.app_id)
        assert claimed['task_id']==case.selected_shared_task_id
        rt.close()
        recovered=Runtime(A,rt.state,Engine(),Sender(),natural_collab=True,shared_ledger=rt.shared_ledger)
        assert rt.shared_ledger.db.execute('SELECT state FROM shared_stop_deliveries WHERE task_id=?',
            (case.selected_shared_task_id,)).fetchone()[0]=='unknown'
        assert recovered._flush_stop_request() is None and recovered.sender.sent==[]
        assert recovered.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')[0]['state']=='stop_pending'
    finally:
        if recovered:recovered.close()
        case.close()


@pytest.mark.parametrize('entrance',['ingress','shared_writer'])
def test_cancel_fence_precedes_late_progress_deadline_write(tmp_path,monkeypatch,entrance):
    import json
    import lark_oapi as lark
    from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
    from root_control_fixtures import make_two_owner_control_case,A
    from collab_probe.task_lifecycle import BusinessDeadline
    import collab_probe.shared_ledger as shared_module
    clock=[1000.0];monkeypatch.setattr(shared_module.time,'time',lambda:clock[0])
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    blocker=sqlite3.connect(case.shared_path,isolation_level=None)
    try:
        rt=case.source_runtime
        assert rt.record_human_deadline(case.source.root_id,BusinessDeadline(1001,A.app_id,'ou_user','om_root'))
        assert rt.shared_ledger.set_business_deadline(case.selected_shared_task_id,
            BusinessDeadline(1001,A.app_id,'ou_user','om_root'))
        blocker.execute('BEGIN IMMEDIATE');rt.shared_ledger.db.execute('PRAGMA busy_timeout=0')
        assert rt.task_control.cancel(case.source,now=1000).control_state=='local_committed'
        blocker.execute('ROLLBACK');clock[0]=1002
        before=rt.shared_ledger.get(case.selected_shared_task_id)
        text='真实迟到进展（任务'+case.selected_shared_task_id+' · 状态：处理中）'
        if entrance=='ingress':
            raw={'header':{'app_id':A.app_id,'event_id':'ev_progress_late','event_type':'im.message.receive_v1'},
                'event':{'sender':{'sender_type':'bot','sender_id':{'open_id':A.bindings['hermes']}},
                    'message':{'chat_id':A.chat_id,'chat_type':'group','message_id':'om_progress_late','parent_id':'om_1',
                        'message_type':'text','content':json.dumps({'text':'@_user_1 '+text}),
                        'mentions':[{'key':'@_user_1','id':{'open_id':A.bindings[A.agent]}}]}}}
            event=json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(raw),P2ImMessageReceiveV1)))
            RootIngress(rt,{'ou_user'}).ingest(event)
        else:
            rt.shared_ledger.record_peer_progress(chat_id=A.chat_id,from_bot=A.app_id,to_agent='hermes',
                to_bot='cli_h',parent_id='om_1',text=text,reply_message_id='om_progress_late',kind='running',body=text)
        assert rt.shared_ledger.get(case.selected_shared_task_id)==before
        evidence=rt.shared_ledger.db.execute('SELECT kind,body FROM peer_progress WHERE task_id=? AND message_id=?',
            (case.selected_shared_task_id,'om_progress_late')).fetchone()
        assert tuple(evidence)==('running',text)
        rt.task_control.reconcile_source_fences()
        assert rt.shared_ledger.get(case.selected_shared_task_id)['status']=='cancelled'
        request=rt.shared_ledger.stop_requests(target_app_id='cli_h')[0]
        assert request['event_key']==case.source.event_key and request['state']=='stop_pending'
        assert case.run_sibling_entry()['actual_start_count']==1
    finally:
        if blocker.in_transaction:blocker.rollback()
        blocker.close();case.close()


@pytest.mark.parametrize('receipt',['sent','unknown'])
def test_deadline_notice_actual_write_is_exact_and_never_replayed(tmp_path,monkeypatch,receipt):
    from root_control_fixtures import make_two_owner_control_case,A
    from collab_probe.task_lifecycle import BusinessDeadline
    import collab_probe.shared_ledger as shared_module
    clock=[1000.0];monkeypatch.setattr(shared_module.time,'time',lambda:clock[0])
    case=make_two_owner_control_case(tmp_path,purpose='model_start');recovered=None
    class NoticeSender(Sender):
        def send(self,request,*,write_guard=None):
            with write_guard():
                self.sent.append(request)
                if receipt=='unknown':raise TimeoutError('fixture notice written with no receipt')
                return 'om_deadline_notice'
    try:
        rt=case.source_runtime
        deadline=BusinessDeadline(1001,A.app_id,'ou_user','om_root')
        assert rt.record_human_deadline(case.source.root_id,deadline)
        assert rt.shared_ledger.set_business_deadline(case.selected_shared_task_id,deadline)
        clock[0]=1002;rt._sweep_shared_timeouts();sender=NoticeSender();rt.sender=sender
        assert rt._flush_stop_request()==('om_deadline_notice' if receipt=='sent' else None)
        assert len(sender.sent)==1
        request=sender.sent[0]
        assert request.app_id==A.app_id and request.chat_id==A.chat_id and request.mention_id==A.bindings['hermes']
        assert request.reply_to_message_id=='om_1'
        assert '已到业务截止时间' in request.content and case.selected_shared_task_id in request.content
        delivery=rt.shared_ledger.db.execute('SELECT state,message_id FROM shared_stop_deliveries WHERE task_id=?',
            (case.selected_shared_task_id,)).fetchone()
        assert tuple(delivery)==(receipt,'om_deadline_notice' if receipt=='sent' else None)
        assert rt._flush_stop_request() is None and len(sender.sent)==1
        rt.close();recovered=Runtime(A,rt.state,Engine(),Sender(),natural_collab=True,shared_ledger=rt.shared_ledger)
        assert recovered._flush_stop_request() is None and recovered.sender.sent==[]
        assert recovered.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==0
        assert rt.shared_ledger.stop_requests(target_app_id='cli_h')[0]['state']=='stop_pending'
    finally:
        if recovered:recovered.close()
        case.close()


@pytest.mark.parametrize('purpose',['reply','progress','dispatch'])
def test_parallel_owner_roots_never_sweep_other_root_under_original_gate(tmp_path,purpose):
    import subprocess,sys
    from pathlib import Path
    from root_control_fixtures import bounded_reply,send_fixture_command,close_fixture_process,spawn_source_fixture,wait_source_fixture_ready
    repo=Path(__file__).resolve().parents[1];shared=tmp_path/'private'/'shared.sqlite3';shared.parent.mkdir(mode=0o700)
    processes=[]
    try:
        for index,target in enumerate(['hermes','aux']):
            process=spawn_source_fixture(repo,tmp_path/str(index),shared)
            processes.append(process)
            wait_source_fixture_ready(process)
            bounded_reply(process,{'command':'parallel_setup','message':'om_parallel_'+str(index),'target':target})
        for process in processes:assert bounded_reply(process,{'command':'parallel_enter'})=={'root_held':True}
        for process in processes:send_fixture_command(process,{'command':'parallel_run','purpose':purpose})
        # Both roots are already owned; the fixture safely fails before an old
        # cross-root flock wait, instead of leaving two deadlocked processes.
        from queue import Empty
        for process in processes:
            try:line=process._fixture_replies.get(timeout=5)
            except Empty:raise AssertionError('parallel fixture barrier timed out') from None
            import json
            reply=json.loads(line)
            assert 'error' not in reply,reply
            assert reply==({'completed':True,'new_children':0} if purpose=='dispatch' else {'completed':True})
    finally:
        for process in processes:close_fixture_process(process)


@pytest.mark.parametrize('entrance',['control','router'])
def test_successful_commit_with_unreadable_verification_is_technical_unknown(tmp_path,entrance):
    from root_control_fixtures import make_two_owner_control_case
    case=make_two_owner_control_case(tmp_path,purpose='model_start')
    try:
        rt=case.source_runtime;actual=rt.ledger.db
        class UnreadableCommit:
            armed=True;verification_unreadable=False
            def __getattr__(self,name):return getattr(actual,name)
            def execute(self,sql,*args):
                if self.verification_unreadable and sql.startswith('SELECT 1 FROM human_task_cancellations WHERE event_key='):
                    self.verification_unreadable=False
                    raise sqlite3.OperationalError('fixture cancellation verification unavailable')
                result=actual.execute(sql,*args)
                if sql=='COMMIT' and self.armed and actual.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]:
                    self.armed=False;self.verification_unreadable=True
                    raise sqlite3.OperationalError('fixture successful commit response lost')
                return result
        rt.ledger.db=UnreadableCommit()
        if entrance=='control':
            caught=None
            try:outcome=rt.task_control.cancel(case.source,now=1000)
            except RuntimeError as exc:caught=exc
            assert caught is not None, 'unreadable COMMIT must not return a false local-uncommitted CancelOutcome'
            assert type(caught).__name__=='CancelCommitUnverified'
        else:
            assert RootIngress(rt,{'ou_user'}).ingest(human_command('om_unreadable_stop','/stop 任务'+case.selected_shared_task_id))=='root'
            reply=next(j for j in rt.ledger.jobs() if rt.ledger.root_channel(j['task'])['source_message_id']=='om_unreadable_stop')
            body=rt.ledger.execution(reply['task'])['final_response']
            assert '取消提交结果待核对' in body
            assert '尚未提交' not in body and '本机取消已提交' not in body
        assert actual.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]==1
        assert rt.ledger.task_stop(case.source_selected_local_task_id)['terminal_kind']=='cancelled'
        assert case.probe_owner_b('model_start')['counters']['model_starts']==0
        assert case.run_sibling_entry()['actual_start_count']==1
    finally:case.close()
