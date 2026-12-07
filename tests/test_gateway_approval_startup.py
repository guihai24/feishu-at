"""Gateway assembly and native admission through real host producers."""
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pytest

from collab_probe.approval_card import FeishuApprovalCardSender
from collab_probe.approval_state import ApprovalInterrupted, ApprovalStore
from collab_probe.codex_engine import CodexEngine
from collab_probe.agy_engine import AgyEngine
from collab_probe.ledger import Ledger
from collab_probe.root_ingress import RootIngress
from collab_probe.roster import Endpoint
from collab_probe.runtime import Runtime
from approval_recovery_fixtures import human_event, make_intent, seed_intent, make_deadline_host
from approval_resident_fixtures import codex_native, wait_until, cleanup_children
from test_approval_card import make_trigger
from test_runtime import Sender


@pytest.fixture
def ipc_tmp_path():
    # Darwin Unix socket paths are limited; pytest's descriptive path is longer.
    with TemporaryDirectory(prefix='fac-t7-', dir='/private/tmp' if Path('/private/tmp').is_dir() else '/tmp') as directory:
        yield Path(directory)


def config_for(tmp_path,engine='codex'):
    home=tmp_path/'original';home.mkdir(exist_ok=True)
    (home/'config.toml').write_text('model="fixture"\n')
    (home/'auth.json').write_text('{}')
    return SimpleNamespace(endpoint=Endpoint(engine,'cli_test_app','oc_team_1',{engine:'ou_bot_1'}),
        state=tmp_path/'host',codex_home=home,workspace=tmp_path/'work',engine=engine,
        allowed_users={'ou_owner_1'},strict_workspace_fence=True,display_name='Fixture',
        mode='gateway',collab_style='protocol',feedback_enabled=False,binding_names={},
        interactive_approvals=True,dm_enabled=False)


def sender_factory(calls):
    def factory(handler):
        def create(request):
            content=json.loads(request.request_body.content)
            key=content['elements'][2]['actions'][0]['value']['operation_key']
            calls.append(key)
            return SimpleNamespace(success=lambda:True,code=0,msg='ok',
                data=SimpleNamespace(message_id='om_card_1',chat_id='oc_dm_1'))
        client=SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create))))
        return FeishuApprovalCardSender('cli_test_app',client,handler)
    return factory


def configure(runtime,config,engine,calls):
    from collab_probe.__main__ import configure_approval_recovery
    return configure_approval_recovery(runtime,config,engine,sender_factory(calls))


def test_configure_does_not_send_patch_expire_or_accept_unproven_requester(tmp_path):
    config=config_for(tmp_path);config.workspace.mkdir()
    engine=CodexEngine(config.state,config.codex_home,workspace=config.workspace)
    with Runtime(config.endpoint,config.state,engine,Sender()) as runtime:
        seed_intent(ApprovalStore(runtime.ledger),make_intent(tmp_path))
        calls=[]
        handler=configure(runtime,config,engine,calls)
        assert calls==[]
        assert handler.get('op-key-1')['state']=='pending'
        assert engine.approval_bridge.approval_recovery is runtime.approval_recovery
        assert engine.deferred_native_session and engine.supports_native_continuation
        # Prefix and a singleton allow-list are insufficient without SDK source facts.
        task=runtime.run_local('unverified',requester='ou_owner_1',message_id='om_unverified',chat_id='oc_team_1')
        assert engine.approval_bridge.approver_resolver(task) is None
        assert engine.approval_bridge.approver_resolver('missing') is None
        handler.handle_trigger(make_trigger())
        assert handler.get('op-key-1')['state']=='confirmed'
        assert runtime.approval_recovery.status('op-key-1')['recovery_state']=='blocked'
        assert calls==[]


def test_configure_real_codex_runtime_and_runner_wait_on_actual_native_session(ipc_tmp_path,monkeypatch):
    tmp_path=ipc_tmp_path
    config=config_for(tmp_path);config.workspace.mkdir()
    engine=CodexEngine(config.state,config.codex_home,workspace=config.workspace,timeout=10)
    children=[];calls=[]
    from collab_probe.codex_card_runner import InteractiveCodexRunner
    def launch(self,cwd,env):
        assert Path(env['CODEX_HOME']).is_relative_to(config.state)
        child=subprocess.Popen([sys.executable,'-u','-c',codex_native(config.workspace)],cwd=cwd,
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,bufsize=0)
        children.append(child);return child
    monkeypatch.setattr(InteractiveCodexRunner,'_launch_child',launch)
    runtime=Runtime(config.endpoint,config.state,engine,Sender())
    handler=None
    try:
        handler=configure(runtime,config,engine,calls)
        assert RootIngress(runtime,config.allowed_users).ingest(human_event())=='root'
        task=runtime.ledger.jobs()[0]['task']
        assert engine.approval_bridge.approver_resolver(task)=='ou_owner_1'
        runtime.start_rpc();runtime.tick()
        wait_until(lambda:bool(calls) and runtime.ledger.execution(task)['state']=='waiting')
        native=runtime.ledger.execution_session(task)
        assert native['native_session']=='thr-native-1'
        assert native['native_turn']=='turn-native-1'
        assert not native['native_session'].startswith('interactive-')
        assert type(engine._runners[task]) is InteractiveCodexRunner
        assert runtime.approval_recovery.status(calls[0])['recovery_state']=='resident'
        assert len(calls)==1
        assert not (config.workspace/'proof-thr-native-1.txt').exists()
        handler.handle_trigger(make_trigger(operation_key=calls[0]))
        wait_until(lambda:(config.workspace/'proof-thr-native-1.txt').exists())
        (config.workspace/'finish-thr-native-1').touch()
        wait_until(lambda:runtime.ledger.execution(task)['state']=='completed')
        assert runtime.ledger.execution(task)['final_response']=='REAL_CODEX_RESULT'
    finally:
        if handler: handler.close()
        cleanup_children(children)
        for runner in engine._runners.values():
            resident=getattr(runner,'_resident',None)
            if resident: resident[1].close();resident[2].join(2)
        for thread in list(runtime._residents.values()):
            thread.join(2)
            assert not thread.is_alive()
        runtime.close()


@pytest.mark.parametrize('kind',['codex','agy'])
@pytest.mark.parametrize('entry',['prepare','run','resume'])
def test_cold_approval_cannot_enter_builtin_native_prompt_or_resume(tmp_path,kind,entry,monkeypatch):
    runtime,handler,store,intent,_=make_deadline_host(tmp_path)
    with runtime:
        if kind=='codex':
            engine=CodexEngine(tmp_path/'engine',tmp_path/'empty')
            monkeypatch.setattr(engine,'_run_interactive',lambda *a,**k:pytest.fail('new Codex prompt'))
            engine.approval_bridge=SimpleNamespace()
        else:
            engine=AgyEngine(tmp_path/'engine')
            monkeypatch.setattr(engine,'_ensure_acp',lambda *a:pytest.fail('new ACP process'))
        engine.approval_recovery=runtime.approval_recovery
        engine._pending_sessions[intent.binding.task_id]='original-native-session'
        context=SimpleNamespace(task=intent.binding.task_id,session='original-native-session')
        with pytest.raises(ApprovalInterrupted,match='original_approval_process_lost'):
            if entry=='prepare': engine.prepare(context.task,intent.binding.attempt)
            elif entry=='run': engine.run(context,'original prompt must not replay')
            else: engine.resume(context,[],{'generation':1})
        assert engine.verified_approval_cold_resume is False
        assert store.delivery(intent.operation_key)['state']=='not_sent'


def test_agy_catalog_does_not_launch_process_session_or_cli_for_unresolved_approval(tmp_path,monkeypatch):
    runtime,_,_,_,_=make_deadline_host(tmp_path)
    with runtime:
        engine=AgyEngine(tmp_path/'engine');engine.approval_recovery=runtime.approval_recovery
        monkeypatch.setattr(engine,'_ensure_acp',lambda *a:pytest.fail('catalog native process'))
        monkeypatch.setattr('collab_probe.agy_engine.fetch_agy_models_via_cli',
            lambda *a:pytest.fail('catalog CLI fallback'))
        assert engine.fetch_models()==[]
        engine._cached_models=[{'id':'cached','display_name':'Cached'}]
        assert engine.fetch_models()==[{'id':'cached','display_name':'Cached'}]


@pytest.mark.parametrize('cards_enabled',[True,False])
@pytest.mark.parametrize('legacy',[False,True])
def test_main_configures_original_cards_before_model_warmup_and_receiver(ipc_tmp_path,monkeypatch,cards_enabled,legacy):
    tmp_path=ipc_tmp_path
    from collab_probe import __main__ as gateway
    config=config_for(tmp_path,'agy');config.workspace.mkdir();config.state.mkdir()
    config.interactive_approvals=cards_enabled
    with Ledger(config.state/'ledger.sqlite3') as ledger:
        if legacy:
            from collab_probe.approval_card import ApprovalCardHandler
            ApprovalCardHandler(ledger,'cli_test_app').register_card('op-key-1',chat_id='oc_dm_1',
                message_id='om_card_1',expected_user='ou_owner_1',
                disclosure={'purpose':'original','impact':'unknown','risk':'medium'})
            assert ApprovalStore(ledger).intent('op-key-1') is None
        else:
            seed_intent(ApprovalStore(ledger),make_intent(tmp_path))
    observed=[];host=[]
    class StartupObserved(Exception): pass
    def no_io(*args,**kwargs): pytest.fail('external startup I/O')
    client=SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=no_io,patch=no_io))))
    config.client=lambda **kwargs:client
    config.credentials=lambda:('cli_test_app','fixture-unused-secret')
    monkeypatch.setattr(gateway,'load_config',lambda *a:config)
    class ObservedRuntime(Runtime):
        def __init__(self,*a,**k): super().__init__(*a,**k);host.append(self)
    monkeypatch.setattr('collab_probe.runtime.Runtime',ObservedRuntime)
    class Catalog:
        def __init__(self,*a,fetcher=None,**k): self.fetcher=fetcher
        def warm_async(self):
            runtime=host[0]
            if cards_enabled:
                assert runtime.engine.approval_bridge is not None
                assert runtime.engine.approval_bridge.card_handler.get('op-key-1')['state']=='pending'
            else:
                assert runtime.engine.approval_bridge is None
            assert runtime.approval_recovery.status('op-key-1')['decision']=='pending'
            assert self.fetcher()==[]
            observed.append('warm')
    monkeypatch.setattr('collab_probe.model_catalog.ModelCatalog',Catalog)
    class Receiver:
        def __init__(self,*a,**k):
            assert callable(k['on_card_action']);assert observed==['warm']
            k['on_card_action'](make_trigger())
            assert host[0].approval_recovery.status('op-key-1')['decision']=='confirmed'
        def __enter__(self): observed.append('receiver');raise StartupObserved()
        def __exit__(self,*a): pass
    monkeypatch.setattr('collab_probe.receiver.FeishuReceiver',Receiver)
    monkeypatch.setattr('collab_probe.agy_engine.fetch_agy_models_via_cli',no_io)
    monkeypatch.setattr(AgyEngine,'_ensure_acp',no_io)
    monkeypatch.setattr(sys,'argv',['collab_probe','serve','--config','fixture','--agent','agy','--receiver-owner'])
    with pytest.raises(StartupObserved):gateway.main()
    assert observed==['warm','receiver']
