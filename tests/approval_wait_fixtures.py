"""Native-shaped binary stdio and authenticated SDK producers; tmp_path only."""
import json
from pathlib import Path
import subprocess
import sys
from threading import Event, Lock, Thread
import time
from types import SimpleNamespace

from collab_probe.approval_card import ApprovalCardHandler, FeishuApprovalCardSender
from collab_probe.codex_approval_protocol import ApprovalProtocol, typed_id
from collab_probe.codex_card_runner import CardApprovalBridge
from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime, EngineOutput
from collab_probe.roster import Endpoint
from approval_recovery_fixtures import human_event
from test_runtime import Sender

NATIVE = r'''
import sys, json
mode, cwd, session = sys.argv[1:]
def out(method, params):
    print(json.dumps({'method': method, 'params': params}), flush=True)
def start_turn(turn_id):
    frame = json.loads(sys.stdin.readline())
    if frame.get('method') == 'test/cancel': sys.exit(0)
    assert frame['method'] == 'turn/start' and frame['params']['threadId'] == session
    print(json.dumps({'id': frame['id'], 'result': {'turn': {'id': turn_id, 'status': 'inProgress'}}}), flush=True)
def started(request_id, command, turn_id='turn_1'):
    out('item/started', {'threadId': session, 'turnId': turn_id, 'item': {
        'id': 'item_'+str(request_id), 'type': 'commandExecution', 'command': command,
        'cwd': cwd, 'commandActions': [], 'status': 'inProgress'}})
def completed(request_id, turn_id='turn_1'):
    out('item/completed', {'threadId': session, 'turnId': turn_id, 'item': {
        'id': 'item_'+str(request_id), 'type': 'commandExecution', 'status': 'completed'}})
turn_id = 'turn_1'
start_turn(turn_id)
if mode == 'simultaneous':
    for request_id in [7,8]:
        started(request_id, 'echo request'+str(request_id)+' > proof'+str(request_id)+'.txt')
        print(json.dumps({'id': request_id, 'method': 'item/commandExecution/requestApproval', 'params': {
            'command': 'echo request'+str(request_id)+' > proof'+str(request_id)+'.txt', 'cwd': cwd,
            'kind': 'command', 'commandActions': [], 'threadId': session, 'turnId': 'turn_1', 'itemId': 'item_'+str(request_id)}}), flush=True)
        out('test/paused', {'requestId': request_id})
    seen=[]
    for _ in [7,8]:
        frame=json.loads(sys.stdin.readline())
        if frame.get('method') == 'test/cancel': sys.exit(0)
        if frame.get('result') != {'decision':'accept'}: sys.exit(5)
        seen.append(frame['id'])
        completed(frame['id'])
    if sorted(seen)!=[7,8]:sys.exit(6)
    out('turn/completed', {'threadId':session,'turn':{'id':turn_id,'status':'completed'},'result':'MULTI_REAL_RESULT'})
elif mode in {'approval', 'approval2', 'laterturn', 'readonly', 'redline'}:
    command = 'cat README.md' if mode == 'readonly' else ('rm -rf /' if mode == 'redline' else 'echo approved > proof.txt')
    started(7, command)
    print(json.dumps({'id': 7, 'method': 'item/commandExecution/requestApproval', 'params': {
        'command': 'cat README.md' if mode == 'readonly' else ('rm -rf /' if mode == 'redline' else 'echo approved > proof.txt'), 'cwd': cwd, 'kind': 'command', 'commandActions': [],
        'threadId': session, 'turnId': 'turn_1', 'itemId': 'item_7'}}), flush=True)
    out('test/paused', {'requestId': 7})
    line = sys.stdin.readline()
    frame = json.loads(line) if line else {}
    if frame.get('method') == 'test/cancel': sys.exit(0)
    if frame.get('id') != 7 or frame.get('result') != {'decision': 'decline' if mode == 'redline' else 'accept'}: sys.exit(3)
    completed(7)
    out('test/response_seen', {'requestId': 7})
    if mode in {'approval2','laterturn'}:
        if mode == 'laterturn':
            turn_id = 'turn_2'
            out('test/turn_started', {'turnId':turn_id})
            start_turn(turn_id)
        started(8, 'echo second > second.txt', turn_id)
        print(json.dumps({'id': 8, 'method': 'item/commandExecution/requestApproval', 'params': {
            'command': 'echo second > second.txt', 'cwd': cwd, 'kind': 'command', 'commandActions': [],
            'threadId': session, 'turnId': 'turn_2' if mode == 'laterturn' else 'turn_1', 'itemId': 'item_8'}}), flush=True)
        out('test/paused', {'requestId': 8})
        frame = json.loads(sys.stdin.readline())
        if frame.get('method') == 'test/cancel': sys.exit(0)
        if frame.get('id') != 8 or frame.get('result') != {'decision': 'accept'}: sys.exit(4)
        completed(8, turn_id)
        out('test/response_seen', {'requestId': 8})
    out('turn/completed', {'threadId':session,'turn':{'id':turn_id,'status':'completed'},'result':'APPROVED_REAL_RESULT'})
else:
    out('test/started', {})
    if mode == 'hold':
        frame = json.loads(sys.stdin.readline())
        if frame.get('method') == 'test/cancel': sys.exit(0)
    out('turn/completed', {'threadId':session,'turn':{'id':turn_id,'status':'completed'},'result':'FIFTH_REAL_RESULT'})
'''


class CapacityRuntime(Runtime):
    def _run_authenticated_human(self, prompt, *, source_app, source_event, **kwargs):
        # Change only conversation grouping after the real SDK router checks.
        kwargs['thread_key'] += ':' + kwargs['message_id']
        return super()._run_authenticated_human(prompt, source_app=source_app, source_event=source_event, **kwargs)


class FourResidentApprovalEngine:
    deferred_native_session = True
    def __init__(self, work):
        self.work = Path(work)
        self.work.mkdir()
        self.rows = {}
        self.lock = Lock()
        self.active_observations = []
        self.errors = {}

    def prepare(self, task, attempt):
        self.observe(task)
        return 'host_' + task

    def observe(self, task):
        broker = getattr(self.runtime, 'run_permits', None)
        self.active_observations.append((task, broker.snapshot()['active'] if broker else 4))

    def run(self, context, prompt):
        task = context.task
        self.observe(task)
        mode = 'laterturn' if 'later turn' in prompt else ('simultaneous' if 'simultaneous' in prompt else ('readonly' if 'policy readonly' in prompt else ('redline' if 'policy redline' in prompt else ('approval2' if 'two approvals' in prompt else ('approval' if 'approval' in prompt else ('hold' if 'hold' in prompt else 'fifth'))))))
        native_session = 'native_' + task
        row = {'paused': Event(), 'started': Event(), 'done': Event(), 'cancel': Event(),
               'gate': Event(), 'response': Event(), 'returned_retained': Event(), 'result': None, 'request': None, 'resolutions': [], 'paused_ids': set(), 'wire_requests': {}, 'handlers': [], 'native_ready': Event(), 'delivered_sends': set()}
        child = subprocess.Popen([sys.executable, '-u', '-c', NATIVE, mode, str(self.work), native_session],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        row['child'] = child
        self.rows[task] = row
        self.session_started(task, native_session, 'turn_1')
        def notification(frame):
            method = frame['method']
            if method == 'test/paused':
                row['paused_ids'].add(frame['params']['requestId'])
                row['paused'].set()
                self.observe(task)
            if method == 'test/started': row['started'].set()
            if method == 'test/turn_started':
                result = row['protocol'].request('turn/start',
                    {'threadId':native_session,'input':[{'type':'text','text':'original continuation'}]},timeout=2)
                assert result['turn'] == {'id':frame['params']['turnId'],'status':'inProgress'}
                self.session_started(task,native_session,result['turn']['id'])
            if method == 'test/response_seen': row['response'].set()
            if method == 'turn/completed':
                row['result'] = frame['params']['result']
                self.observe(task)
                row['done'].set()
        def request(frame):
            row['request'] = frame
            row['wire_requests'][frame['id']] = json.loads(json.dumps(frame))
            end = time.monotonic() + 1
            while frame['id'] not in row['paused_ids'] and time.monotonic() < end:
                row['paused'].wait(.01)
            try:
                assert row['native_ready'].wait(2), 'original turn/start write and ACK did not complete'
                if hasattr(self, 'registration_gate'):
                    self.registration_gate.wait(2)
                if frame['id'] == 8 and hasattr(self, 'second_request_gate'):
                    self.second_request_gate.wait(2)
                recovery = self.runtime.approval_recovery
                recovery.register_process(task, engine_kind='codex', engine_session=native_session,
                    process_key='pid:' + str(child.pid), generation=0, cwd=str(self.work),
                    boundary_json=json.dumps({'workspace': str(getattr(self,'boundary_workspace',self.work)), 'strict_workspace_fence': True,
                        'execution_identity': {'engine': 'codex', 'user': 'fixture', 'sandbox': 'workspace-write'}}),
                    child=child, protocol=row['protocol'],
                    pause_probe=lambda f=frame: self._original_pause(row, f),
                    cancel_event=row['cancel'])
                if mode in {'readonly','redline'}:
                    policy = recovery.resolve_policy(task,frame,bridge=self.approval_bridge)
                    row['resolutions'].append(policy)
                    if hasattr(self,'delivery_gate'): self.delivery_gate.wait(2)
                    if not recovery.validate_policy_resolution(policy,bridge=self.approval_bridge,cancel_event=row['cancel']):
                        raise RuntimeError('policy result rejected')
                    row['protocol'].respond(frame['id'],json.loads(policy.wire_result_json),
                        write_guard=lambda:recovery.policy_write_guard(policy,bridge=self.approval_bridge,cancel_event=row['cancel']))
                    return
                binding = recovery.binding_for(task, engine_kind='codex', engine_session=native_session,
                    process_key='pid:' + str(child.pid), generation=0, cwd=str(self.work))
                row['binding'] = binding
                resolution = self.approval_bridge.resolve_codex(task, frame, binding=binding, cancel_event=row['cancel'])
                row['resolutions'].append(resolution)
                if hasattr(self, 'delivery_gate'):
                    self.delivery_gate.wait(2)
                self.observe(task)
                recovery.deliver_resident(resolution, binding=binding, owner_claim='fixture:' + task,
                    write_response=lambda result: row['protocol'].respond(frame['id'], result,
                        write_guard=lambda:recovery.delivery_write_guard(resolution.operation_key,binding,'fixture:' + task)))
            except Exception as exc:
                self.errors[task] = exc
                # Owner obstacle is a durable host fact, never a fabricated reject.
                if type(exc).__name__ == 'ApprovalOwnerUnresolved':
                    recovery.record_owner_obstacle(task, attempt=self.runtime.ledger.execution(task)['attempt'],
                        engine_kind='codex', engine_session=native_session, process_key='pid:' + str(child.pid),
                        request_id_json=json.dumps({'type': 'int', 'value': 7}), operation_digest=None)
                    self.runtime.release_for_owner_obstacle(task, attempt=self.runtime.ledger.execution(task)['attempt'],
                        session=native_session, process_key='pid:' + str(child.pid), generation=0)
        def dispatch(frame):
            if mode != 'simultaneous':
                return request(frame)
            worker=Thread(target=request,args=(frame,),daemon=True)
            row['handlers'].append(worker);worker.start()
        row['protocol'] = ApprovalProtocol(child.stdout, child.stdin, dispatch, notification)
        row['protocol'].start()
        row['started'].set()
        try:
            result = row['protocol'].request('turn/start',
                {'threadId':native_session,'input':[{'type':'text','text':prompt}]},timeout=2)
            assert result['turn'] == {'id':'turn_1','status':'inProgress'}
            row['native_ready'].set()
            while not row['done'].wait(.01):
                if getattr(self, 'propagate_retained_interruption', False) and task in self.errors:
                    row['returned_retained'].set()
                    raise self.errors[task]
                if row['cancel'].is_set():
                    from collab_probe.approval_state import ApprovalInterrupted
                    raise ApprovalInterrupted('fixture cancelled')
                if mode == 'hold' and row['gate'].is_set():
                    row['gate'].clear()
                    row['protocol'].notify('test/finish', {}, timeout=.2)
            child.wait(timeout=1)
            row['protocol'].drain_notifications(timeout=1)
            return EngineOutput(row['result'], [])
        finally:
            if row['done'].is_set() or row['cancel'].is_set():
                row['protocol'].close()
                for worker in row['handlers']:worker.join(1)
                if child.poll() is None:
                    child.terminate()
                child.wait(timeout=1)
                child.stdin.close(); child.stdout.close(); child.stderr.close()

    def cancel_task(self, task):
        row = self.rows.get(task)
        if row:
            row['cancel'].set()
            self.handler.wake_waiters()
            try: row['protocol'].notify('test/cancel', {}, timeout=.2)
            except Exception: pass

    def close(self):
        for task in list(self.rows): self.cancel_task(task)

    def _original_pause(self, row, frame):
        # test/paused is scheduling only; authority is the original reader's
        # actual turn/start ACK, item lifecycle and exact pending request.
        if getattr(self, 'unverified_pause', False):
            return None
        params = frame['params']
        protocol = row['protocol']
        if not protocol.native_scope_is_paused(engine_kind='codex',
                engine_session=params['threadId'],turn_id=params['turnId']):
            return None
        with protocol._state_lock:
            original = protocol._incoming.get(typed_id(frame['id']))
            if not original or original.state != 'pending' or json.loads(original.frame_json) != frame:
                return None
        return frame

    def pause_confirmed(self, task):
        if task not in self.rows or not self.rows[task]['paused'].is_set():
            return False
        row = self.rows[task]
        frame = row['request']
        if frame is None or self._original_pause(row, frame) is None:
            return False
        # Callers observe completed SDK/card binding before testing capacity.
        # This never creates a card, changes state, or substitutes pause proof.
        params = frame['params']
        pending = row['protocol'].native_pending_request_ids(engine_kind='codex',
            engine_session=params['threadId'],turn_id=params['turnId'])
        if not pending:
            return False
        gate = getattr(self, 'registration_gate', None)
        if gate is not None and not gate.is_set():
            # Tests arrange close/deadline before registration. This stage
            # observes only actual reader pause; no card/release is claimed.
            return True
        with self.runtime.ledger.transaction():
            intents = self.runtime.ledger.db.execute(
                'SELECT operation_key,request_id_json FROM approval_intents WHERE task_id=?',(task,)).fetchall()
            if not intents:
                return bool(self.runtime.ledger.owner_obstacles(task))
            expected = {(identity['type'],identity['value']) for intent in intents
                        for identity in [json.loads(intent['request_id_json'])]}
            with self.lock:
                observed = set(row['delivered_sends'])
            return expected == pending and all(
                intent['operation_key'] in observed
                and (sent := self.handler.store.card_send(intent['operation_key']))
                and sent['state'] == 'delivered' for intent in intents)

    def original_protocol_alive(self, task):
        row = self.rows[task]
        return row['child'].poll() is None and not row['protocol']._stopped.is_set()

    def cancel_test_residents(self, tasks):
        for task in tasks:
            self.handler.store.stop_task(task, reason='user_cancelled')
            self.cancel_task(task)
            row = self.rows.get(task)
            if row and row['returned_retained'].is_set():
                if row['protocol']._stopped.is_set() and row['child'].poll() is None:
                    row['child'].terminate()  # Only this tmp_path test owns cleanup.
                row['child'].wait(timeout=1)
                row['protocol'].close()
                row['child'].stdin.close(); row['child'].stdout.close(); row['child'].stderr.close()


def make_capacity_runtime(tmp_path, *, approval_tasks=4):
    engine = FourResidentApprovalEngine(tmp_path / 'work')
    runtime = CapacityRuntime(Endpoint('codex', 'cli_test_app', 'oc_team_1',
        {'codex': 'ou_bot_1', 'agy': 'ou_peer_1'}), tmp_path / 'host', engine, Sender())
    engine.runtime = runtime
    handler = ApprovalCardHandler(runtime.ledger, 'cli_test_app')
    engine.handler = handler
    calls, sdk_calls = [], {}
    sdk_lock = Lock()
    def create(req):
        content = json.loads(req.request_body.content)
        key = content['elements'][2]['actions'][0]['value']['operation_key']
        with sdk_lock:
            sdk_calls[key] = req
            n = len(sdk_calls)
        return SimpleNamespace(success=lambda: True, code=0, msg='ok',
            data=SimpleNamespace(message_id=f'om_card_{n}', chat_id='oc_dm_1'))
    client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=SimpleNamespace(create=create))))
    class ObservedCardSender(FeishuApprovalCardSender):
        def send_dm(self, operation_key, **kwargs):
            row = super().send_dm(operation_key, **kwargs)
            # Observe actual delivered binding, then use the production idle
            # predicate. Counts exposed to tests denote completed original sends.
            recovery = runtime.approval_recovery
            intent = handler.store.intent(operation_key)
            key = intent['task_id'],intent['attempt'],intent['process_key'],intent['generation']
            with recovery._lock:
                live = recovery._processes.get(key)
            if live:
                recovery._release_idle_approval_permit(intent['task_id'],attempt=intent['attempt'],
                    process_key=intent['process_key'],generation=intent['generation'],
                    engine_session=intent['engine_session'],protocol=live['protocol'])
            with sdk_lock:
                calls.append(sdk_calls[operation_key])
            with engine.lock:
                engine.rows[intent['task_id']]['delivered_sends'].add(operation_key)
            return row
    engine.approval_bridge = CardApprovalBridge(ObservedCardSender('cli_test_app', client, handler),
        handler, lambda task: 'ou_owner_1', allowed_roots=(engine.work,), strict_workspace_fence=True)
    engine.approval_bridge.approval_recovery = getattr(runtime, 'approval_recovery', None)
    handler.fixture_calls = calls
    return runtime, engine, handler, getattr(runtime, 'run_permits', None)


def admit(runtime, body='needs approval', key='1'):
    message = human_event(body=body, message_id='om_root_' + key, event_id='evt_root_' + key)
    assert RootIngress(runtime, {'ou_owner_1'}).ingest(message) == 'root'
    return next(job['task'] for job in runtime.ledger.jobs()
                if runtime.ledger.root_channel(job['task'])['source_message_id'] == 'om_root_' + key)


def decide(handler, task, *, grant=False):
    # begin_wait can publish waiting before SDK create/register completes.
    # A human click belongs to the real original card, not merely its intent.
    end = time.monotonic() + 3
    ready = False
    while time.monotonic() < end:
        with handler.ledger.transaction():
            intent = handler.ledger.db.execute(
                'SELECT operation_key FROM approval_intents WHERE task_id=?', (task,)).fetchone()
            card = handler.get(intent['operation_key']) if intent else None
            sent = handler.store.card_send(intent['operation_key']) if intent else None
            ready = bool(card and sent and sent['state'] == 'delivered'
                         and (card['message_id'], card['chat_id']) == (sent['message_id'], sent['card_chat_id']))
        if ready:
            break
        time.sleep(.01)
    assert ready, 'fixture original card must be registered and its send delivered before deciding'
    row = handler.store.record_decision(intent['operation_key'], decision='confirmed', actor='ou_owner_1',
        event_key='event:' + task, selected_task_grant=grant)
    handler.wake_waiters()
    return intent['operation_key'], row
