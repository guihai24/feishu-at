"""Fixture-owned source A; hard exit only after a durable original prepare."""
import argparse
import json
import os
from pathlib import Path
import sys
repo=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(repo),str(repo/'tests')]
import lark_oapi as lark
from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
from root_control_fixtures import A,B,fixture_dispatch,fixture_flush,fixture_queue_permit,fixture_queue_wait
from test_task_cancellation import human_command
from test_runtime import Engine,Sender
from collab_probe.runtime import Runtime
from collab_probe.shared_ledger import SharedTaskLedger
from collab_probe.root_ingress import RootIngress
from collab_probe.task_tools import TaskContext
from collab_probe.task_control import CancelNotCommitted

class RecoveredSender(Sender):
    def send(self,request,*,write_guard=None):
        super().send(request,write_guard=write_guard)
        return 'om_recovered_'+str(len(self.sent))

def main():
    parser=argparse.ArgumentParser();parser.add_argument('--state',type=Path,required=True);parser.add_argument('--shared',type=Path,required=True)
    parser.add_argument('--bootstrap-token',required=True)
    options=parser.parse_args()
    print(json.dumps({'fixture':'root_control_source','phase':'bootstrap_ready',
        'pid':os.getpid(),'token':options.bootstrap_token}),flush=True)
    runtime=shared=source=None
    for line in sys.stdin:
        try:
            command=json.loads(line)
            if command['command']=='parallel_setup':
                from collab_probe.task_lifecycle import BusinessDeadline
                shared=SharedTaskLedger(options.shared);sender=Sender()
                runtime=Runtime(A,options.state,Engine(),sender,natural_collab=True,shared_ledger=shared)
                ingress=RootIngress(runtime,{'ou_user'});message=command['message']
                assert ingress.ingest(human_command(message,'协作'))=='root'
                root=runtime.ledger.jobs()[0]['task'];runtime.ledger.claim_job(root,'a1');runtime.ledger.record_job_started(root,'a1','session')
                assert runtime.record_human_deadline(root,BusinessDeadline(10000000000,A.app_id,'ou_user',message))
                context=TaskContext(root,'session',A.agent,root);target=command['target'];producer=command.get('producer','strict')
                permit=fixture_queue_permit(runtime,context) if producer=='queue' else None
                data=fixture_dispatch(runtime,context,[{'agent':target,'body':'原并发子任务'}],producer=producer);child=data['children'][0]
                fixture_flush(runtime,sender,producer=producer)
                if permit:fixture_queue_wait(runtime,context,data["generation"],permit)
                result={'root':root,'child':child}
            elif command['command']=='parallel_enter':
                from contextlib import contextmanager
                from collab_probe.root_control import RootControlJournal
                from collab_probe.shared_ledger import SingleFlightBusyError
                from collab_probe.task_lifecycle import BusinessDeadline
                assert shared.set_business_deadline(child['short_task_id'],BusinessDeadline(1,A.app_id,'ou_user',message))
                link=runtime.execution_gate.link_for(root);actual_gate=RootControlJournal.gate
                @contextmanager
                def observed_gate(journal,*,shared_root_id,chat_id):
                    if (journal.held(shared_root_id=link.shared_root_id,chat_id=link.chat_id)
                            and (shared_root_id,chat_id)!=(link.shared_root_id,link.chat_id)):
                        raise AssertionError('fixture detected cross-root acquisition while owning original root')
                    with actual_gate(journal,shared_root_id=shared_root_id,chat_id=chat_id):yield
                RootControlJournal.gate=observed_gate
                try:
                    with runtime.execution_gate.root_guard(link):
                        print(json.dumps({'root_held':True}),flush=True)
                        next_command=json.loads(sys.stdin.readline());assert next_command['command']=='parallel_run'
                        if next_command['purpose']=='dispatch':
                            try:fixture_dispatch(runtime,context,[{'agent':target,'body':'不得复用未知目标'}],producer=producer)
                            except SingleFlightBusyError:pass
                            result={'completed':True,'new_children':runtime.ledger.db.execute('SELECT count(*) FROM children').fetchone()[0]-1}
                        else:
                            progress=next_command['purpose']=='progress'
                            text=('真实并发进度（任务'+child['short_task_id']+' · 状态：处理中）' if progress else '结果：真实并发回执')
                            raw=human_command('om_parallel_result',text)
                            raw['event']['sender']={'sender_type':'bot','sender_id':{'open_id':A.bindings[target]}}
                            raw['event']['message']['parent_id']='om_1'
                            event=json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(raw),P2ImMessageReceiveV1)))
                            result={'completed':ingress.ingest(event)==('ignored' if progress else 'consumed')}
                finally:RootControlJournal.gate=actual_gate
            elif command['command'] in {'setup','recover'}:
                producer=command.get('producer','strict')
                shared=SharedTaskLedger(options.shared);sender=Sender() if command['command']=='setup' else RecoveredSender()
                runtime=Runtime(A,options.state,Engine(),sender,natural_collab=True,shared_ledger=shared)
                ingress=RootIngress(runtime,{'ou_user'})
                if command['command']=='setup':
                    assert ingress.ingest(human_command('om_root','协作'))=='root'
                    root=runtime.ledger.jobs()[0]['task']
                    assert runtime.ledger.claim_job(root,'a1');runtime.ledger.record_job_started(root,'a1','session_a')
                    context=TaskContext(root,'session_a',A.agent,root)
                    permit=fixture_queue_permit(runtime,context) if producer=='queue' else None
                    data=fixture_dispatch(runtime,context,[{'agent':'hermes','body':'选中分支'},{'agent':'aux','body':'兄弟'}],producer=producer)
                    selected,sibling=data['children'];fixture_flush(runtime,sender,producer=producer)
                    if permit:fixture_queue_wait(runtime,context,data['generation'],permit)
                    captured=[];actual=runtime.task_control.cancel
                    def capture(original,*,now):captured.append(original);raise CancelNotCommitted('fixture selection capture')
                    runtime.task_control.cancel=capture
                    try:ingress.ingest(human_command('om_stop','/stop 任务'+selected['short_task_id']))
                    finally:runtime.task_control.cancel=actual
                    assert len(captured)==1;source=captured[0]
                    raw={'header':{'app_id':B.app_id,'event_id':'ev_dispatch','event_type':'im.message.receive_v1'},
                        'event':{'sender':{'sender_type':'bot','sender_id':{'open_id':B.bindings['codex']}},
                        'message':{'chat_id':B.chat_id,'chat_type':'group','message_id':'om_1','message_type':'text',
                            'content':json.dumps({'text':'@_user_1 完成分支 任务'+selected['short_task_id']}),
                            'mentions':[{'key':'@_user_1','id':{'open_id':B.bindings[B.agent]},'mentioned_type':'bot'}]}}}
                    event=json.loads(lark.JSON.marshal(lark.JSON.unmarshal(json.dumps(raw),P2ImMessageReceiveV1)))
                    result={'root':root,'selected':selected,'sibling':sibling,'event':event,'event_key':source.event_key}
                else:
                    result={'local_cancels':runtime.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0],
                        'selected_status':shared.get(command['selected'])['status'],
                        'event_key':runtime.ledger.db.execute('SELECT event_key FROM human_task_cancellations').fetchone()[0]}
            elif command['command']=='prepare':
                link=runtime.execution_gate.link_for(source.selected_task_id)
                with runtime.execution_gate.root_guard(link):
                    with runtime.ledger.transaction():subjects=runtime.ledger.validated_subtree(source)
                    shared_ids=shared.control_subtree(root_id=link.shared_root_id,chat_id=link.chat_id,selected_task_id=link.shared_task_id)
                    runtime.root_control.prepare_fence(source,link,shared_ids,subjects,now=1000)
                    print(json.dumps({'prepared':True,'local_cancels':runtime.ledger.db.execute('SELECT count(*) FROM human_task_cancellations').fetchone()[0]}),flush=True)
                    next_command=json.loads(sys.stdin.readline());assert next_command['command']=='hard_exit'
                    os._exit(17)
            elif command['command']=='sibling':
                before=len(sender.sent);fixture_flush(runtime,sender,producer=producer)
                result={'actual_sends':len(sender.sent)-before,'receipt':shared.get(command['task_id'])['dispatch_message_id']}
            elif command['command']=='close':
                runtime.close();shared.close();print(json.dumps({'closed':True}),flush=True);return
            else:raise AssertionError('unknown source command')
            print(json.dumps(result),flush=True)
        except BaseException as exc:
            print(json.dumps({'error':type(exc).__name__+': '+str(exc)}),flush=True)
if __name__=='__main__':main()
