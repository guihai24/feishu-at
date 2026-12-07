"""A single live test owner; all state, events and stdio are fixture-owned."""
import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import sys
from threading import Event
from types import SimpleNamespace

repo = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(repo),str(repo/'tests')]

from collab_probe.runtime import Runtime, EngineOutput
from collab_probe.root_ingress import RootIngress
from collab_probe.shared_ledger import SharedTaskLedger
from root_control_fixtures import B, fixture_dispatch
from approval_wait_fixtures import FourResidentApprovalEngine
from test_runtime import Engine, Sender


class ProbeEngine(Engine):
    def __init__(self, counters, purpose, producer="strict"):
        super().__init__()
        self.producer=producer
        self.counters,self.purpose = counters,purpose

    def prepare(self, task, attempt):
        self.counters['model_starts'] += 1
        return super().prepare(task,attempt)

    def run(self, context, prompt):
        if self.purpose == 'dispatch_send':
            fixture_dispatch(self.tools.coordinator.execution_gate.runtime,context,[{'agent':'worker','body':'真实待发派单'}],producer=self.producer)
        return EngineOutput('真实结果',[])


class ProbeSender(Sender):
    def __init__(self, counters, purpose):
        super().__init__()
        self.counters,self.purpose = counters,purpose

    def send(self, request, *, write_guard=None):
        from contextlib import nullcontext
        with write_guard() if write_guard else nullcontext():
            if '取消任务' not in request.content:
                self.counters['dispatch_sends' if self.purpose=='dispatch_send' else 'result_sends'] += 1
            return super().send(request)


class ApprovalOwnerProbeEngine(FourResidentApprovalEngine):
    """Observe the original native fixture without supplying human authority."""

    def __init__(self, work, counters):
        super().__init__(work)
        self.counters = counters
        self.obstacle_ready = Event()
        self.native_bytes = bytearray()
        self.native_fds = set()
        self.card_sends = 0
        self.binding_scope = None
        self.binding_error = None
        self.permit_release = None

    def prepare(self, task, attempt):
        self.counters['model_starts'] += 1
        return super().prepare(task, attempt)

    def configure(self, runtime, untrusted_owner_hint):
        from collab_probe.approval_card import ApprovalCardHandler, FeishuApprovalCardSender
        from collab_probe.codex_card_runner import CardApprovalBridge

        self.runtime = runtime
        self.handler = ApprovalCardHandler(runtime.ledger, B.app_id)
        def create(request):
            self.card_sends += 1
            return SimpleNamespace(success=lambda: True, code=0, msg='ok',
                data=SimpleNamespace(message_id='om_b_probe_card', chat_id='oc_b_probe_dm'))
        client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(
            message=SimpleNamespace(create=create))))
        self.approval_bridge = CardApprovalBridge(
            FeishuApprovalCardSender(B.app_id, client, self.handler), self.handler,
            lambda task: untrusted_owner_hint, allowed_roots=(self.work,),
            strict_workspace_fence=True)
        recovery = runtime.approval_recovery
        self.approval_bridge.approval_recovery = recovery
        original_register = recovery.register_process
        def register(*args, **kwargs):
            result = original_register(*args, **kwargs)
            self.native_fds.add(kwargs['protocol'].writer.fileno())
            return result
        recovery.register_process = register
        original_binding = recovery.binding_for
        def binding(*args, **kwargs):
            self.binding_scope = {'task': args[0],
                                  'attempt': runtime.ledger.execution(args[0])['attempt'], **kwargs}
            try: return original_binding(*args, **kwargs)
            except Exception as exc:
                self.binding_error = type(exc).__name__
                raise
        recovery.binding_for = binding
        original_release = runtime.release_for_owner_obstacle
        def release(*args, **kwargs):
            self.permit_release = original_release(*args, **kwargs)
            self.obstacle_ready.set()
            return self.permit_release
        runtime.release_for_owner_obstacle = release
        # Only this fixture-owned B process changes its OS-write observer. The
        # original protocol still writes its original binary descriptor, and
        # every call delegates first and records the actual returned byte count.
        self.original_os_write = os.write
        def write(fd, data):
            written = self.original_os_write(fd, data)
            if fd in self.native_fds:
                self.native_bytes.extend(memoryview(data)[:written])
            return written
        os.write = write

    def owner_evidence(self, task, ingress, baseline):
        from collab_probe.codex_approval_protocol import typed_id

        runtime = self.runtime
        row = self.rows[task]
        frame = row['request']
        with runtime.ledger.transaction():
            execution = runtime.ledger.execution(task)
            session = runtime.ledger.execution_session(task)
            process = dict(runtime.ledger.db.execute(
                'SELECT * FROM approval_processes WHERE task=?', (task,)).fetchone())
            root = runtime.ledger.root(task)
            counts = {table: runtime.ledger.db.execute('SELECT count(*) FROM ' + table).fetchone()[0]
                      for table in ('approval_human_sources', 'approval_intents', 'approval_cards',
                                    'approval_card_sends', 'approval_grants', 'approval_deliveries',
                                    'human_task_cancellations', 'local_task_stops')}
            obstacles = runtime.ledger.owner_obstacles(task)
        key = task, execution['attempt'], process['process_key'], process['generation']
        with runtime.approval_recovery._lock:
            live = runtime.approval_recovery._processes[key]
            registered_request = json.loads(live['requests'][typed_id(frame['id'])]['snapshot'])
        protocol = row['protocol']
        with protocol._state_lock:
            incoming = protocol._incoming[typed_id(frame['id'])]
            response_state, response_written = incoming.state, incoming.response_written
        self.counters['approval_response_bytes'] = len(self.native_bytes)
        return {
            'owner_pid': os.getpid(), 'ingress': ingress,
            'task_link': asdict(runtime.execution_gate.link_for(task)),
            'attempt': execution['attempt'], 'process': process, 'session': session,
            'native': {
                'request': frame, 'registered_request': registered_request,
                'child_pid': row['child'].pid, 'child_alive': row['child'].poll() is None,
                'protocol_alive': self.original_protocol_alive(task),
                'resident_alive': runtime._residents[task].is_alive(),
                'registered_child_is_original': live['child'] is row['child'],
                'registered_protocol_is_original': live['protocol'] is protocol,
                'pending_request_ids': sorted(protocol.native_pending_request_ids(
                    engine_kind='codex', engine_session=process['engine_session'],
                    turn_id=frame['params']['turnId'])),
                'response_state': response_state, 'response_written': response_written,
            },
            'binding_scope': self.binding_scope,
            'binding_error': self.binding_error, 'verdict': obstacles[0]['reason'],
            'task_state': runtime.ledger.job(task)['state'], 'root_state': root['state'],
            'root_requester': root['requester'], 'obstacles': obstacles,
            'approval_counts': counts, 'card_sends': self.card_sends,
            'native_bytes_after_registration': len(self.native_bytes),
            'counters': {key: value - baseline[key] for key, value in self.counters.items()},
            'permit_active': runtime.run_permits.snapshot()['active'],
            'permit_release': self.permit_release, 'final_response': execution['final_response'],
        }

    def close(self):
        try: super().close()
        finally:
            if hasattr(self, 'original_os_write'): os.write = self.original_os_write


def main():
    args = argparse.ArgumentParser()
    args.add_argument('--state',type=Path,required=True)
    args.add_argument('--shared',type=Path,required=True)
    args.add_argument('--bootstrap-token',required=True)
    options=args.parse_args()
    print(json.dumps({'fixture':'root_control_owner','phase':'bootstrap_ready',
        'pid':os.getpid(),'token':options.bootstrap_token}),flush=True)
    runtime=shared=None
    task=None
    counters={'model_starts':0,'approval_response_bytes':0,'dispatch_sends':0,'result_sends':0}
    baseline=dict(counters)
    for line in sys.stdin:
        try:
            command=json.loads(line)
            if command['command']=='setup':
                purpose=command['purpose'];producer=command.get('producer','strict')
                shared=SharedTaskLedger(options.shared)
                shared.db.execute('PRAGMA busy_timeout=0')
                if purpose == 'approval_owner': options.state.mkdir(mode=0o700, parents=True, exist_ok=True)
                engine = (ApprovalOwnerProbeEngine(options.state/'native_work', counters)
                          if purpose == 'approval_owner' else ProbeEngine(counters,purpose,producer))
                runtime=Runtime(B,options.state,engine,ProbeSender(counters,purpose),natural_collab=True,shared_ledger=shared)
                allowed_users = {'ou_b_user'}
                if purpose == 'approval_owner':
                    engine.configure(runtime, command['untrusted_owner_hint'])
                    allowed_users.update({command['untrusted_owner_hint'], B.bindings['codex']})
                admitted = RootIngress(runtime, allowed_users).ingest(command['event'])
                assert admitted=='peer_natural'
                event = command['event']
                ingress = {'verdict': admitted, 'app_id': event['header']['app_id'],
                           'chat_id': event['event']['message']['chat_id'],
                           'sender_type': event['event']['sender']['sender_type'],
                           'sender_open_id': event['event']['sender']['sender_id']['open_id'],
                           'source_message_id': event['event']['message']['message_id'],
                           'allowed_users': sorted(allowed_users)}
                task=runtime.ledger.jobs()[0]['task']
                if purpose in {'dispatch_send','result_send'}:
                    runtime.tick(); runtime._futures[task].result(timeout=3)
                elif purpose == 'approval_owner':
                    runtime.tick()
                    assert engine.obstacle_ready.wait(3), 'original owner-obstacle boundary did not return'
                baseline=dict(counters)
                response={'task':task,'counters':baseline}
            elif command['command']=='approval_owner':
                response = engine.owner_evidence(task, ingress, baseline)
            elif command['command']=='probe':
                runtime.tick()
                future=runtime._futures.get(task)
                if future is not None: future.result(timeout=3)
                link=runtime.execution_gate.link_for(task)
                response={'verdict':runtime.root_control.check(link) or 'allowed',
                    'task_state':runtime.ledger.job(task)['state'],
                    'counters':{k:counters[k]-baseline[k] for k in counters},
                    'shared_status':shared.get(link.shared_task_id)['status'],'sibling_status':'unmodified'}
            elif command['command']=='close':
                runtime.close(); shared.close()
                response = {'closed':True}
                if purpose == 'approval_owner':
                    row = engine.rows[task]
                    row['child'].wait(timeout=1)
                    for thread in row['protocol']._threads: thread.join(timeout=.25)
                    response.update(native_child_exit=row['child'].returncode,
                        resident_joined=not runtime._residents[task].is_alive() and runtime._futures[task].done(),
                        protocol_joined=not any(thread.is_alive() for thread in row['protocol']._threads),
                        permit_active=runtime.run_permits.snapshot()['active'])
                print(json.dumps(response),flush=True)
                return
            elif command['command']=='restart':
                runtime.close()
                runtime=Runtime(B,options.state,ProbeEngine(counters,purpose,producer),ProbeSender(counters,purpose),natural_collab=True,shared_ledger=shared)
                response={'restarted':True}
            else: raise ValueError('unknown fixture command')
        except BaseException as exc:
            response={'error':type(exc).__name__+': '+str(exc)}
        print(json.dumps(response),flush=True)


if __name__=='__main__': main()
