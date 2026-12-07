"""Host-owned warm request residency; cold_start observes and never replays."""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
import json
from pathlib import Path
from threading import Event, RLock
import time
from uuid import uuid4

from .approval_state import (ApprovalBinding, ApprovalIntent, ApprovalInterrupted,
                             ApprovalResolution, ApprovalStore, ApprovalWait, canonical_operation, _boundary, _resolved_cwd)
from .codex_approval_protocol import typed_id
from .ledger import LedgerError


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _request_id(frame):
    kind, value = typed_id(frame.get('id'))
    return _json({'type': kind, 'value': value})


@dataclass(frozen=True)
class PolicyResolution:
    task_id: str
    attempt: str
    engine_kind: str
    engine_session: str
    process_key: str
    generation: int
    cwd: str
    boundary_json: str
    app_id: str
    root_id: str
    origin_chat_id: str
    canonical_json: str
    operation_digest: str
    request_id_json: str
    position_json: str
    wire_result_json: str
    authority: str = 'host_policy'


class ApprovalOwnerUnresolved(LedgerError):
    reason = 'human_approval_owner_unverified'


def host_intent_from_request(binding, request, *, item_context=None, bridge=None):
    """Risk classification precedes canonicalization; all input is host-bound."""
    if bridge is None:
        from .codex_card_runner import CardApprovalBridge
        boundary = json.loads(binding.boundary_json)
        bridge = CardApprovalBridge(None, None, None, allowed_roots=(Path(boundary['workspace']),),
                                    strict_workspace_fence=boundary['strict_workspace_fence'])
    if binding.engine_kind == 'codex':
        category, disclosure, title, grant = bridge._classify_codex(binding.task_id, request, item_context=item_context)
    else:
        category, disclosure, title, grant = bridge._classify_acp(binding.task_id, request, cwd=binding.cwd)
    if category != 'confirmation':
        raise ApprovalInterrupted(category)
    canonical, digest = canonical_operation(request['method'], request['params'], cwd=binding.cwd,
        boundary_json=binding.boundary_json, item_context=item_context)
    operation_type = json.loads(canonical)['operation_type']
    return ApprovalIntent(bridge._op_prefix+'-'+uuid4().hex, binding, operation_type, canonical, digest, _request_id(request),
        _json({'method': request['method'], 'params': request['params']}), _json(disclosure), title, grant)


class ApprovalRecovery:
    def __init__(self, runtime):
        self.runtime = runtime
        self.ledger = runtime.ledger
        self.store = ApprovalStore(self.ledger)
        self._lock = RLock()
        self._processes = {}
        self._policy_ready = {}
        self._handlers = set()
        self._closed = Event()
        bridge = getattr(runtime.engine,'approval_bridge',None)
        if bridge is not None:
            bridge.approval_recovery = self

    def register_process(self, task_id, *, engine_kind, engine_session, process_key, generation,
                         cwd, boundary_json, child, protocol, pause_probe, cancel_event, request_probe=None):
        """Adapter-only original request and full pause probes remain separate.

        Native presence and the protocol's exact pending incoming request are
        separately checked; a model-supplied boolean is never an input.
        """
        request_probe = pause_probe if request_probe is None else request_probe
        execution, job = self.ledger.execution(task_id), self.ledger.job(task_id)
        native = self.ledger.execution_session(task_id)
        if (execution['state'] not in {'bound', 'waiting'} or not native
                or native['native_session'] != engine_session or child.poll() is not None
                or not callable(pause_probe) or not callable(request_probe)
                or type(generation) is not int or generation < 0):
            raise ApprovalInterrupted('blocked_unverified_native_registration')
        cwd = _resolved_cwd(cwd)
        boundary = _boundary(boundary_json)
        boundary['workspace'] = _resolved_cwd(boundary['workspace'])
        boundary_json = _json(boundary)
        key = task_id, execution['attempt'], process_key, generation
        values = (*key[:2], engine_kind, engine_session, process_key, generation, cwd, boundary_json)
        with self.ledger.transaction():
            prior = self.ledger.db.execute('SELECT * FROM approval_processes WHERE task=? AND attempt=? AND process_key=? AND generation=?', key).fetchone()
            if prior and tuple(prior) != values:
                raise ApprovalInterrupted('blocked_native_registration_changed')
            self.ledger.db.execute('INSERT OR IGNORE INTO approval_processes VALUES (?,?,?,?,?,?,?,?)', values)
        frame = request_probe()
        snapshot = _json(frame) if isinstance(frame,dict) else None
        request_key = typed_id(frame.get('id')) if snapshot else None
        with self._lock:
            existing = self._processes.get(key)
            if existing and (existing['child'] is not child or existing['protocol'] is not protocol
                             or existing['cancel'] is not cancel_event):
                raise ApprovalInterrupted('blocked_native_registration_changed')
            if not existing:
                existing = {'child':child,'protocol':protocol,'cancel':cancel_event,
                            'session':engine_session,'requests':{},'native_turn':None}
                self._processes[key] = existing
            if request_key is not None:
                prior_request = existing['requests'].get(request_key)
                if prior_request and prior_request['snapshot'] != snapshot:
                    raise ApprovalInterrupted('blocked_original_request_changed_or_consumed')
                existing['requests'][request_key] = {'snapshot':snapshot,'probe':pause_probe,'request_probe':request_probe}

    def begin_native_turn(self, task_id, *, attempt, process_key, generation, protocol,
                          prompt_params, active_probe):
        """Host adapter registers the original prompt before protocol allocation.

        The protocol observation binds its typed outgoing ID under the same
        reader/writer lock used for allocation. Model text cannot supply it.
        """
        key = task_id,attempt,process_key,generation
        with self.store._task_gate(task_id):
            with self._lock:
                live = self._processes.get(key)
            with self.ledger.transaction():
                execution,job = self.ledger.execution(task_id),self.ledger.job(task_id)
                native = self.ledger.execution_session(task_id)
                process = self.ledger.db.execute('SELECT * FROM approval_processes WHERE task=? AND attempt=? AND process_key=? AND generation=?',key).fetchone()
                if (not live or not process or process['engine_kind'] != 'acp' or live['protocol'] is not protocol
                        or live['child'].poll() is not None or live['cancel'].is_set()
                        or execution['attempt'] != attempt or execution['state'] != 'bound' or job['state'] != 'bound'
                        or not native or (native['attempt'],native['host_session'],native['native_session']) !=
                            (attempt,job['session'],process['engine_session'])
                        or not isinstance(prompt_params,dict) or prompt_params.get('sessionId') != process['engine_session']
                        or not callable(active_probe)):
                    raise ApprovalInterrupted('blocked_native_turn_registration')
                host_session = job['session']
            with self.runtime._permit_lock:
                permit = self.runtime._permits.get(task_id)
                if permit is None or (permit.attempt,permit.generation) != (attempt,generation):
                    raise ApprovalInterrupted('blocked_missing_current_permit')
            with self._lock:
                if live['native_turn'] is not None:
                    raise ApprovalInterrupted('blocked_native_turn_registration')
                observation = protocol.observe_next_request('session/prompt',prompt_params)
                live['native_turn'] = {'observation':observation,'params_json':_json(prompt_params),
                    'active_probe':active_probe,'host_session':host_session,'completion':None}
            return observation

    def complete_native_turn(self, task_id, *, attempt, process_key, generation, protocol, completion):
        """Warm occupancy proof from the exact original native prompt response.

        Recognized ACP stop reasons are explicit remote terminal responses;
        missing, unknown or model-synthesized result dictionaries cannot prove
        completion. No card, task guard or execution result is changed here.
        """
        key = task_id,attempt,process_key,generation
        with self.store._task_gate(task_id):
            with self._lock:
                live = self._processes.get(key)
                turn = live.get('native_turn') if live else None
            if (not live or live['protocol'] is not protocol or not turn or turn['completion'] is not None
                    or not protocol.validate_completed_request(completion,observation=turn['observation'])):
                return False
            try:
                result = json.loads(completion.result_json)
                active = turn['active_probe']()
                reader_active = protocol.native_active_items(engine_kind='acp',engine_session=live['session'])
                if (completion.method != 'session/prompt' or completion.params_json != turn['params_json']
                        or not isinstance(result,dict) or result.get('stopReason') not in
                            {'end_turn','max_tokens','max_turn_requests','refusal','cancelled'}
                        or not isinstance(active,(set,frozenset)) or active
                        or reader_active is None or reader_active
                        or protocol.pending_request_count(session_id=live['session'])
                        or protocol.pending_write_count(session_id=live['session'])
                        or protocol.pending_notification_count(session_id=live['session'])):
                    return False
                with self.ledger.transaction():
                    execution,job = self.ledger.execution(task_id),self.ledger.job(task_id)
                    native = self.ledger.execution_session(task_id)
                    owner = self.ledger.native_session_claim(live['session'])
                    if (execution['attempt'] != attempt or job['session'] != turn['host_session']
                            or not native or (native['attempt'],native['host_session'],native['native_session']) !=
                               (attempt,turn['host_session'],live['session'])
                            or not owner or (owner['task'],owner['attempt'],owner['confirmed']) != (task_id,attempt,1)):
                        return False
            except (ValueError,TypeError,KeyError,LedgerError):
                return False
            with self._lock:
                if live['native_turn'] is not turn or turn['completion'] is not None:
                    return False
                turn['completion'] = completion
            return True

    def wait_for_retained_processes(self, task_id, attempt):
        """Only actual child exit or scoped native completion frees this turn."""
        poll_wait = Event()
        while True:
            with self._lock:
                retained = [live for key,live in self._processes.items()
                            if key[:2] == (task_id,attempt)
                            and not (live.get('native_turn') and live['native_turn']['completion'] is not None)]
            if not any(live['child'].poll() is None for live in retained):
                return
            poll_wait.wait(.05)

    def binding_for(self, task_id, *, engine_kind, engine_session, process_key, generation, cwd):
        if type(generation) is not int or generation < 0:
            raise ApprovalInterrupted('blocked_unverified_native_binding')
        attempt = self.ledger.execution(task_id)['attempt']
        with self._lock:
            live = self._processes.get((task_id,attempt,process_key,generation))
        with self.store._task_gate(task_id), self.ledger.transaction():
            execution, job = self.ledger.execution(task_id), self.ledger.job(task_id)
            root_id = json.loads(job['payload'])['root_task_id']
            root, channel = self.ledger.root(root_id), self.ledger.root_channel(root_id)
            source = self.ledger.db.execute("SELECT * FROM approval_human_sources WHERE task_id=? AND root_id=? AND app_id=? AND source_kind='human_root'", (task_id, root_id, self.runtime.endpoint.app_id)).fetchone()
            if (not source or not root or root['requester'] != source['user_id']
                    or source['user_id'] in self.runtime.endpoint.bindings.values()):
                raise ApprovalOwnerUnresolved(ApprovalOwnerUnresolved.reason)
            if not self.store._owner_is_active(self.store._guard(task_id)):
                raise ApprovalInterrupted('blocked_unverified_task_owner')
            key = task_id, execution['attempt'], process_key, generation
            process = self.ledger.db.execute('SELECT * FROM approval_processes WHERE task=? AND attempt=? AND process_key=? AND generation=?', key).fetchone()
            native = self.ledger.execution_session(task_id)
            if (not live or not process or live['child'].poll() is not None
                    or (process['engine_kind'], process['engine_session'], process['cwd']) != (engine_kind, engine_session, str(Path(cwd).resolve()))
                    or not native or (native['attempt'], native['host_session'], native['native_session']) != (execution['attempt'], job['session'], engine_session)
                    or not channel or channel['chat_id'] != source['chat_id']):
                raise ApprovalInterrupted('blocked_unverified_native_binding')
            return ApprovalBinding(source['app_id'], source['chat_id'], root_id, task_id, source['user_id'],
                execution['attempt'], engine_kind, engine_session, process_key, process['cwd'], process['boundary_json'], generation)

    def _verified_binding(self, binding):
        if not isinstance(binding, ApprovalBinding):
            raise ApprovalInterrupted('blocked_unverified_native_binding')
        current = self.binding_for(binding.task_id, engine_kind=binding.engine_kind,
            engine_session=binding.engine_session, process_key=binding.process_key,
            generation=binding.generation, cwd=binding.cwd)
        if current != binding:
            raise ApprovalInterrupted('blocked_unverified_native_binding')

    def _original_request(self, task, attempt, process_key, generation, *, request_id_json=None, require_pause=False):
        with self._lock:
            live = self._processes.get((task, attempt, process_key, generation))
            if live:
                requests = dict(live['requests'])
        if not live or live['child'].poll() is not None or live['protocol']._stopped.is_set():
            return None
        if request_id_json is not None:
            identity = json.loads(request_id_json)
            request = requests.get((identity['type'],identity['value']))
        else:
            request = next(reversed(requests.values()),None)
        if not request:
            return None
        frame = request['probe' if require_pause else 'request_probe']()
        if not isinstance(frame,dict) or _json(frame) != request['snapshot']:
            return None
        try:
            key = typed_id(frame.get('id'))
        except Exception:
            return None
        with live['protocol']._state_lock:
            incoming = live['protocol']._incoming.get(key)
            if (incoming is None or incoming.state != 'pending'
                    or incoming.frame_json != _json(frame)):
                return None
        return json.loads(request['snapshot'])

    def _paused_request(self, task, attempt, process_key, generation, *, request_id_json=None):
        return self._original_request(task,attempt,process_key,generation,
            request_id_json=request_id_json,require_pause=True)

    def wait_is_paused(self, wait):
        if not isinstance(wait, ApprovalWait):
            return False
        row = self.store.intent(wait.operation_key)
        frame = self._paused_request(wait.task, wait.attempt, wait.process_key, wait.generation, request_id_json=row['request_id_json']) if row else None
        with self.ledger.transaction():
            saved = self.ledger.db.execute('SELECT * FROM approval_waits WHERE operation_key=?',(wait.operation_key,)).fetchone()
        return bool(row and saved and frame and saved['state']=='waiting'
            and all(saved[k]==value for k,value in asdict(wait).items())
            and (row['task_id'],row['attempt'],row['process_key'],row['generation'],row['engine_session'])==
                (wait.task,wait.attempt,wait.process_key,wait.generation,wait.engine_session)
            and row['request_id_json'] == _request_id(frame)
            and json.loads(row['position_json']) == {'method': frame['method'], 'params': frame['params']})

    def _release_idle_approval_permit(self, task_id, *, attempt, process_key, generation, engine_session, protocol):
        """Release an initial or resumed token only for all original pending cards.

        Adapter/registry/reader locks are released before taking the task gate.
        Unknown occupancy and expected owner/terminal invalidation retain the
        exact token. Program errors are not converted into native completion.
        """
        key = task_id,attempt,process_key,generation
        with self._lock:
            live = self._processes.get(key)
        if not live or live['protocol'] is not protocol or live['session'] != engine_session:
            return False
        with self.store._task_gate(task_id):
            with self._lock:
                current = self._processes.get(key)
            if (current is not live or self._closed.is_set() or self.runtime._lease.closed
                    or live['cancel'].is_set() or live['child'].poll() is not None or protocol._stopped.is_set()
                    or (live['native_turn'] and live['native_turn']['completion'] is not None)):
                return False
            with self.runtime._permit_lock:
                permit = self.runtime._permits.get(task_id)
            if permit is None or (permit.attempt,permit.generation) != (attempt,generation):
                return False
            with self.ledger.transaction():
                execution = self.ledger.db.execute('SELECT * FROM executions WHERE task=?',(task_id,)).fetchone()
                job = self.ledger.db.execute('SELECT * FROM jobs WHERE task=?',(task_id,)).fetchone()
                process = self.ledger.db.execute('SELECT * FROM approval_processes WHERE task=? AND attempt=? AND process_key=? AND generation=?',key).fetchone()
                native = self.ledger.execution_session(task_id)
                owner = self.ledger.native_session_claim(engine_session)
                guard = self.store._guard(task_id)
                if (not execution or not job or not process or execution['attempt'] != attempt
                        or execution['state'] not in {'bound','waiting'} or job['state'] not in {'bound','waiting'}
                        or process['engine_session'] != engine_session or process['engine_kind'] not in {'codex','acp'}
                        or not native or (native['attempt'],native['host_session'],native['native_session']) !=
                            (attempt,job['session'],engine_session)
                        or not owner or (owner['task'],owner['attempt'],owner['confirmed']) != (task_id,attempt,1)
                        or not self.store._owner_is_active(guard)):
                    return False
                if guard['business_deadline'] is not None and (
                        not self.store._deadline_source(guard) or time.time() >= guard['business_deadline']):
                    return False
                kind, host_session, cwd = process['engine_kind'],job['session'],process['cwd']
                turn_id = native['native_turn'] if kind == 'codex' else None
            if (protocol.pending_write_count(session_id=engine_session)
                    or self._native_response_ready(task_id,attempt,process_key,generation,engine_session)):
                return False
            scope = dict(engine_kind=kind,engine_session=engine_session,turn_id=turn_id)
            pending = protocol.native_pending_request_ids(**scope)
            if not pending:
                return False
            with self.ledger.transaction():
                rows = self.ledger.db.execute(
                    "SELECT w.*,i.request_id_json FROM approval_waits w "
                    "JOIN approval_intents i ON i.operation_key=w.operation_key "
                    "JOIN approval_cards c ON c.operation_key=w.operation_key "
                    "JOIN approval_card_sends s ON s.operation_key=w.operation_key "
                    "JOIN approval_deliveries d ON d.operation_key=w.operation_key "
                    "WHERE w.task=? AND w.attempt=? AND w.process_key=? AND w.generation=? AND w.engine_session=? "
                    "AND w.session=? AND w.state='waiting' AND c.state='pending' AND d.state='not_sent' "
                    "AND i.provenance='host_v1' AND s.state='delivered' "
                    "AND (s.message_id,s.card_chat_id,c.app_id,c.expected_user)=(c.message_id,c.chat_id,i.app_id,i.expected_user)",
                    (task_id,attempt,process_key,generation,engine_session,host_session)).fetchall()
            expected = {(identity['type'],identity['value']) for row in rows
                        for identity in [json.loads(row['request_id_json'])]}
            if not rows or expected != pending:
                return False
            waits = [ApprovalWait(**{name:row[name] for name in ApprovalWait.__dataclass_fields__}) for row in rows]
            if not all(self.wait_is_paused(wait) for wait in waits):
                return False
            try:
                binding = self.binding_for(task_id,engine_kind=kind,engine_session=engine_session,
                    process_key=process_key,generation=generation,cwd=cwd)
            except ApprovalOwnerUnresolved:
                return False
            except ApprovalInterrupted as exc:
                if str(exc) not in {'blocked_unverified_task_owner','blocked_unverified_native_binding'}:
                    raise
                return False
            for wait in waits:
                intent = self.store.intent(wait.operation_key)
                if not intent or any(intent[name] != value for name,value in asdict(binding).items()):
                    return False
            # Source readiness is durable (or privately staged under this task
            # gate). The final reader snapshot cannot come from callback caches.
            if (protocol.pending_write_count(session_id=engine_session)
                    or protocol.native_pending_request_ids(**scope) != pending
                    or self._native_response_ready(task_id,attempt,process_key,generation,engine_session)):
                return False
            with self._lock:
                current = self._processes.get(key)
            if (current is not live or live['cancel'].is_set() or live['child'].poll() is not None
                    or protocol._stopped.is_set() or self._closed.is_set() or self.runtime._lease.closed):
                return False
            with self.runtime._permit_lock:
                if self.runtime._permits.get(task_id) is not permit:
                    return False
            return self.runtime.release_for_approval(waits[0])

    def _resume_stop(self, operation_key, binding, cancel_event=None, *, owner_claim=None,
                     queued_write=False, request_id_json=None):
        recovery = self
        key = binding.task_id,binding.attempt,binding.process_key,binding.generation
        intent = self.store.intent(operation_key) if operation_key is not None else None
        request_id_json = request_id_json or (intent['request_id_json'] if intent else None)
        identity = json.loads(request_id_json) if request_id_json else None
        request_key = (identity['type'],identity['value']) if identity else None
        with self._lock:
            live = self._processes.get(key)
        class ResumeStop:
            def is_set(self):
                with recovery._lock:
                    current = recovery._processes.get(key)
                if (not live or current is not live or request_key is None
                        or recovery._closed.is_set() or recovery.runtime._lease.closed or live['cancel'].is_set()
                        or (cancel_event is not None and cancel_event.is_set())
                        or live['child'].poll() is not None or live['protocol']._stopped.is_set()):
                    return True
                with live['protocol']._state_lock:
                    incoming = live['protocol']._incoming.get(request_key)
                    if incoming is None or incoming.state != 'pending':
                        return True
                    if queued_write:
                        jobs = [job for job in live['protocol']._writer_jobs if job.incoming_key == request_key]
                        if (len(jobs) != 1 or jobs[0].state != 'queued' or jobs[0].ready.is_set()
                                or (jobs[0].deadline is not None and time.monotonic() >= jobs[0].deadline)):
                            return True
                # Broker stop predicates must never acquire a task gate. These
                # are short current-state reads; no lock survives an evidence wait.
                with recovery.ledger.transaction():
                    guard = recovery.store._guard(binding.task_id)
                    execution = recovery.ledger.execution(binding.task_id)
                    native = recovery.ledger.execution_session(binding.task_id)
                    owner = recovery.ledger.native_session_claim(binding.engine_session)
                    if (execution['attempt'] != binding.attempt or not native
                            or (native['attempt'],native['native_session']) != (binding.attempt,binding.engine_session)
                            or not owner or (owner['task'],owner['attempt'],owner['confirmed']) !=
                                (binding.task_id,binding.attempt,1)
                            or (guard is not None and guard['state'] != 'active')):
                        return True
                    if isinstance(binding,ApprovalBinding) and (not recovery.store._owner_is_active(guard)
                            or (guard['app_id'],guard['root_id'],guard['expected_user']) !=
                                (binding.app_id,binding.root_id,binding.expected_user)):
                        return True
                    if owner_claim is not None:
                        delivery = recovery.store.delivery(operation_key)
                        if (not delivery or delivery['state'] != 'attempting' or delivery['owner_claim'] != owner_claim
                                or (delivery['attempt'],delivery['process_key'],delivery['generation'],delivery['request_id_json']) !=
                                   (binding.attempt,binding.process_key,binding.generation,request_id_json)):
                            return True
                    return bool(guard and guard['business_deadline'] is not None
                        and (not recovery.store._deadline_source(guard) or time.time() >= guard['business_deadline']))
        return ResumeStop()

    def _original_request_matches(self, binding, request_id_json, position_json):
        frame = self._original_request(binding.task_id,binding.attempt,binding.process_key,binding.generation,
            request_id_json=request_id_json)
        return bool(frame and request_id_json == _request_id(frame)
                    and json.loads(position_json) == {'method':frame['method'],'params':frame['params']})

    def _original_pause_matches(self, binding, request_id_json, position_json):
        frame = self._paused_request(binding.task_id,binding.attempt,binding.process_key,binding.generation,
                                     request_id_json=request_id_json)
        return bool(frame and request_id_json == _request_id(frame)
                    and json.loads(position_json) == {'method':frame['method'],'params':frame['params']})

    def _await_original_pause(self, binding, request_id_json, position_json, *, stop):
        # Dispatcher and reader callbacks may temporarily observe adjacent
        # original frames at different moments. Collect only finite technical
        # evidence outside all host/registry/SQLite locks; never cache authority.
        deadline = time.monotonic()+1.0
        while not stop.is_set():
            if self._original_pause_matches(binding,request_id_json,position_json):
                return True
            if time.monotonic() >= deadline:
                break
            Event().wait(.01)
        return False

    def _await_original_readiness(self, binding, request_id_json, position_json, *, stop):
        """Known original machine activity consumes its existing active budget.

        Only preclaim human/grant delivery uses this waiter. Unknown proof and
        the actual writer retain their existing one-second observation budget.
        No host/adapter/registry/SQLite lock survives a native-change wait.
        """
        key = binding.task_id,binding.attempt,binding.process_key,binding.generation
        with self._lock:
            live = self._processes.get(key)
        if not live:
            return False
        protocol = live['protocol']
        held = self._current_permit(binding)
        evidence_deadline = time.monotonic()+1.0
        while not stop.is_set():
            with self.ledger.transaction():
                execution = self.ledger.db.execute('SELECT * FROM executions WHERE task=?',(binding.task_id,)).fetchone()
                native = self.ledger.execution_session(binding.task_id)
                if (not execution or execution['attempt'] != binding.attempt
                        or execution['state'] not in {'bound','waiting'} or not native):
                    return False
                native_turn = native['native_turn']
            if held is not None and self._current_permit(binding) is not held:
                return False
            frame = self._original_request(*key,request_id_json=request_id_json)
            if (not frame or _request_id(frame) != request_id_json
                    or json.loads(position_json) != {'method':frame['method'],'params':frame['params']}):
                return False
            turn_id = frame['params'].get('turnId') if binding.engine_kind == 'codex' else None
            if binding.engine_kind == 'codex' and native_turn != turn_id:
                return False
            if self._original_pause_matches(binding,request_id_json,position_json):
                return self._await_original_pause(binding,request_id_json,position_json,stop=stop)
            state,version = protocol.native_pause_state(engine_kind=binding.engine_kind,
                engine_session=binding.engine_session,turn_id=turn_id)
            if state == 'known_busy':
                if held is None or self._current_permit(binding) is not held:
                    return False
                wait_budget = .05
            else:
                wait_budget = min(.05,evidence_deadline-time.monotonic())
                if wait_budget <= 0:
                    return False
            protocol.wait_native_change(version,timeout=wait_budget)
        return False

    def _mark_wait_resuming(self, wait):
        with self.store._task_gate(wait.task), self.ledger.transaction():
            saved = self.ledger.db.execute('SELECT * FROM approval_waits WHERE operation_key=?',(wait.operation_key,)).fetchone()
            if not saved or saved['state'] != 'waiting' or any(saved[k] != v for k,v in asdict(wait).items()):
                return False
            self.ledger.db.execute("UPDATE approval_waits SET reason='decision_recorded_waiting_execution' WHERE operation_key=?",(wait.operation_key,))
            return True

    def begin_wait(self, intent):
        self._verified_binding(intent.binding)
        binding = intent.binding
        with self.store._task_gate(binding.task_id):
            self.store.put_intent(intent)
        stop = self._resume_stop(intent.operation_key,binding)
        evidence_deadline = time.monotonic()+1.0
        while not stop.is_set():
            with self.store._task_gate(binding.task_id):
                if self._original_request_matches(binding,intent.request_id_json,intent.position_json):
                    wait = ApprovalWait(task=binding.task_id,attempt=binding.attempt,
                        session=self.ledger.job(binding.task_id)['session'],engine_session=binding.engine_session,
                        process_key=binding.process_key,generation=binding.generation,operation_key=intent.operation_key)
                    if not self.ledger.record_approval_wait(wait):
                        raise ApprovalInterrupted('blocked_approval_wait_binding')
                    # Persist before the single send. Initial and resumed
                    # tokens share the complete original-card/response/drain
                    # predicate; a paused request alone cannot release either.
                    with self._lock:
                        live = self._processes.get((wait.task,wait.attempt,wait.process_key,wait.generation))
                    if live:
                        self._release_idle_approval_permit(wait.task,attempt=wait.attempt,
                            process_key=wait.process_key,generation=wait.generation,
                            engine_session=wait.engine_session,protocol=live['protocol'])
                    return wait
            if time.monotonic() >= evidence_deadline:
                break
            Event().wait(.01)
        with self.store._task_gate(binding.task_id):
            self.ledger.block_execution(binding.task_id,binding.attempt,'approval_pause_unverified')
        raise ApprovalInterrupted('approval_pause_unverified')

    def _intent_for_request(self, bridge, binding, request, item_context):
        candidate = host_intent_from_request(binding, request, item_context=item_context, bridge=bridge)
        with self.store._task_gate(binding.task_id), self.ledger.transaction():
            rows = self.ledger.db.execute('SELECT * FROM approval_intents WHERE app_id=? AND task_id=? AND attempt=? AND process_key=? AND generation=? AND request_id_json=?',
                (binding.app_id, binding.task_id, binding.attempt, binding.process_key, binding.generation, candidate.request_id_json)).fetchall()
            if rows:
                row = dict(rows[0])
                if (len(rows) != 1 or any(row[k] != v for k,v in asdict(binding).items())
                        or any(row[k] != getattr(candidate, k) for k in ('canonical_json','operation_digest','position_json'))
                        or self.store.delivery(row['operation_key'])['state'] != 'not_sent'):
                    raise ApprovalInterrupted('blocked_original_request_changed_or_consumed')
                return ApprovalIntent(row['operation_key'], binding, row['operation_type'], row['canonical_json'],
                    row['operation_digest'], row['request_id_json'], row['position_json'], row['disclosure'], row['title'], bool(row['task_grant_allowed']))
            self.store.put_intent(candidate)
            return candidate

    def _native_response_ready(self, task_id, attempt, process_key, generation, engine_session):
        with self.store._task_gate(task_id):
            with self._lock:
                if any(key[:5] == (task_id,attempt,process_key,generation,engine_session) for key in self._policy_ready):
                    return True
            with self.ledger.transaction():
                row = self.ledger.db.execute(
                    "SELECT 1 FROM approval_intents i JOIN approval_deliveries d ON d.operation_key=i.operation_key "
                    "LEFT JOIN approval_waits w ON w.operation_key=i.operation_key "
                    "LEFT JOIN approval_cards c ON c.operation_key=i.operation_key "
                    "LEFT JOIN approval_grant_uses u ON u.operation_key=i.operation_key "
                    "WHERE i.task_id=? AND i.attempt=? AND i.process_key=? AND i.generation=? AND i.engine_session=? "
                    "AND d.state!='delivered' AND ((w.state='waiting' AND w.reason='decision_recorded_waiting_execution') "
                    "OR c.state IN ('confirmed','declined') OR u.operation_key IS NOT NULL) LIMIT 1",
                    (task_id,attempt,process_key,generation,engine_session)).fetchone()
            return row is not None

    @staticmethod
    def _policy_ready_key(resolution):
        return (resolution.task_id,resolution.attempt,resolution.process_key,resolution.generation,
                resolution.engine_session,resolution.request_id_json)

    def resolve_policy(self, task_id, request, *, bridge, item_context=None):
        # The original adapter stages readiness before returning to its resident.
        # Writer validation uses the read-only projection below and cannot create
        # or replace a reservation from a copied/model-supplied resolution.
        with self.store._task_gate(task_id):
            resolution = self._project_policy(task_id,request,bridge=bridge,item_context=item_context)
            if resolution is not None:
                key = self._policy_ready_key(resolution)
                with self._lock:
                    prior = self._policy_ready.get(key)
                    if prior is not None:
                        if prior != resolution:
                            raise ApprovalInterrupted('blocked_original_policy_changed')
                        return prior
                    self._policy_ready[key] = resolution
            return resolution

    def _project_policy(self, task_id, request, *, bridge, item_context=None):
        """Internal policy projection, separate from human cards and grants.

        This does not claim a durable human delivery. Task6's native writer
        must keep its task stop gate through validation and the actual write.
        """
        execution, job = self.ledger.execution(task_id), self.ledger.job(task_id)
        native = self.ledger.execution_session(task_id)
        with self.runtime._permit_lock:
            permit = self.runtime._permits.get(task_id)
        with self._lock:
            keys = [key for key in self._processes if key[:2] == (task_id,execution['attempt'])
                    and permit is not None and key[3] == permit.generation]
        if len(keys) != 1:
            raise ApprovalInterrupted('blocked_unverified_native_binding')
        key = keys[0]
        frame = self._paused_request(*key,request_id_json=_request_id(request))
        if (not frame or _request_id(frame) != _request_id(request)
                or (frame['method'],frame['params']) != (request.get('method'),request.get('params'))):
            raise ApprovalInterrupted('blocked_original_request_changed_or_consumed')
        with self.ledger.transaction():
            process = self.ledger.db.execute('SELECT * FROM approval_processes WHERE task=? AND attempt=? AND process_key=? AND generation=?', key).fetchone()
            root_id = json.loads(job['payload'])['root_task_id']
            root, channel = self.ledger.root(root_id), self.ledger.root_channel(root_id)
            owner = self.ledger.native_session_claim(process['engine_session']) if process else None
            guard = self.store._guard(task_id)
            if (not process or execution['state'] not in {'bound','waiting'} or job['state'] not in {'bound','waiting'}
                    or not native or native['native_session'] != process['engine_session']
                    or not owner or (owner['task'],owner['attempt'],owner['confirmed']) != (task_id,execution['attempt'],1)
                    or not root or root['state'] != 'pending' or not channel
                    or (guard and guard['state'] != 'active')
                    or self.ledger.db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?', (job['scope'],root_id)).fetchone()):
                raise ApprovalInterrupted('blocked_policy_task_state')
            if guard and guard['business_deadline'] is not None:
                if not self.store._owner_is_active(guard) or not self.store._deadline_source(guard):
                    raise ApprovalInterrupted('blocked_unverified_deadline_source')
                if time.time() >= guard['business_deadline']:
                    raise ApprovalInterrupted('business_deadline')
        with self.runtime._permit_lock:
            permit = self.runtime._permits.get(task_id)
            if permit is None or (permit.attempt,permit.generation) != (execution['attempt'],process['generation']):
                raise ApprovalInterrupted('blocked_missing_current_permit')
        live = self._processes[key]
        if self._closed.is_set() or live['cancel'].is_set():
            raise ApprovalInterrupted('blocked_policy_cancelled')
        params = frame['params']
        if process['engine_kind'] == 'codex':
            if (params.get('threadId'),params.get('turnId')) != (native['native_session'],native['native_turn']) or not params.get('itemId'):
                raise ApprovalInterrupted('blocked_request_session_position')
            category, _, _, _ = bridge._classify_codex(task_id,frame,item_context=item_context)
            result = {'decision':'accept' if category == 'policy_accept' else 'decline'}
        else:
            if params.get('sessionId') != native['native_session']:
                raise ApprovalInterrupted('blocked_request_session_position')
            category, _, _, _ = bridge._classify_acp(task_id,frame,cwd=process['cwd'])
            from .agy_engine import AgyEngine
            if category == 'confirmation' and AgyEngine._is_collab_mcp_tool(params.get('toolCall') or {}):
                category = 'policy_accept'
            kind = 'allow_once' if category == 'policy_accept' else 'reject_once'
            ids = [option.get('optionId') for option in params.get('options',[]) if isinstance(option,dict) and option.get('kind') == kind]
            if len(ids) != 1 or not isinstance(ids[0],str) or not ids[0]:
                raise ApprovalInterrupted('blocked_unverified_protocol_result')
            result = {'outcome':{'outcome':'selected','optionId':ids[0]}}
        if category == 'confirmation':
            return None
        canonical,digest = canonical_operation(frame['method'],params,cwd=process['cwd'],
            boundary_json=process['boundary_json'],item_context=item_context)
        return PolicyResolution(task_id,execution['attempt'],process['engine_kind'],process['engine_session'],
            process['process_key'],process['generation'],process['cwd'],process['boundary_json'],
            self.runtime.endpoint.app_id,root_id,channel['chat_id'],canonical,digest,_request_id(frame),
            _json({'method':frame['method'],'params':params}),_json(result))

    def validate_policy_resolution(self, resolution, *, bridge, cancel_event):
        if not isinstance(resolution,PolicyResolution) or cancel_event.is_set():
            return False
        try:
            position=json.loads(resolution.position_json)
            request={'id':json.loads(resolution.request_id_json)['value'],**position}
            canonical=json.loads(resolution.canonical_json)
            expected=self._project_policy(resolution.task_id,request,bridge=bridge,item_context=canonical['item_context'])
            return expected == resolution
        except (ApprovalInterrupted,LedgerError,ValueError,TypeError,KeyError):
            return False

    @contextmanager
    def policy_write_guard(self, resolution, *, bridge, cancel_event):
        """Owner-free policy has its own original writer gate, never a card."""
        if not isinstance(resolution,PolicyResolution):
            raise ApprovalInterrupted('blocked_unverified_policy_result')
        stop = self._resume_stop(None,resolution,cancel_event,queued_write=True,
                                 request_id_json=resolution.request_id_json)
        if not self._await_original_pause(resolution,resolution.request_id_json,resolution.position_json,stop=stop):
            raise ApprovalInterrupted('blocked_policy_write')
        with self.runtime.execution_gate.write_guard(resolution.task_id,attempt=resolution.attempt,
                generation=resolution.generation,purpose='approval_delivery'), self.store._task_gate(resolution.task_id):
            key = self._policy_ready_key(resolution)
            with self._lock:
                original = self._policy_ready.get(key)
            if (stop.is_set() or original is not resolution
                    or not self.validate_policy_resolution(resolution,bridge=bridge,cancel_event=cancel_event)):
                raise ApprovalInterrupted('blocked_policy_write')
            try:
                yield resolution
            except BaseException as exc:
                reason = 'policy_delivery_not_sent' if getattr(exc,'response_write_state',None) == 'not_sent' else 'policy_delivery_unknown'
                self.ledger.block_execution(resolution.task_id,resolution.attempt,reason)
                raise
            with self._lock:
                if self._policy_ready.get(key) is resolution:
                    self._policy_ready.pop(key)

    def resolve_request(self, bridge, request, *, binding, item_context=None, cancel_event=None):
        self._verified_binding(binding)
        bridge.approval_recovery = self
        self._handlers.add(bridge.card_handler)
        cancel_event = cancel_event or self._closed
        intent = self._intent_for_request(bridge, binding, request, item_context)
        source = self.store.register_grant_use(intent.operation_key, binding=binding)
        if source is not None:
            with self.runtime._permit_lock:
                held = self.runtime._permits.get(binding.task_id)
                if held is None or (held.attempt, held.generation) != (binding.attempt,binding.generation):
                    raise ApprovalInterrupted('blocked_missing_current_permit')
            wait = ApprovalWait(binding.task_id,binding.attempt,self.ledger.job(binding.task_id)['session'],
                binding.engine_session,binding.process_key,binding.generation,intent.operation_key)
            if not self.ledger.record_approval_wait(wait):
                raise ApprovalInterrupted('blocked_approval_wait_binding')
            if not self._mark_wait_resuming(wait):
                raise ApprovalInterrupted('blocked_approval_wait_binding')
            result = self.store._original_delivery_result(self.store.intent(intent.operation_key),'confirmed')
            return ApprovalResolution(intent.operation_key,'granted',result,intent.operation_digest,
                intent.position_json,intent.request_id_json,'task_grant',source)
        if intent.task_grant_allowed and self.store.has_task_grant(binding):
            self.ledger.block_execution(binding.task_id,binding.attempt,'blocked_unverified_grant_source')
            raise ApprovalInterrupted('blocked_unverified_grant_source')
        wait = self.begin_wait(intent)
        row = bridge._send_card_once(intent.operation_key, binding.task_id, request, cwd=binding.cwd,
            item_context=item_context, approver=binding.expected_user, disclosure=json.loads(intent.disclosure_json),
            title=intent.title, allow_task_grant=intent.task_grant_allowed)
        # The original durable binding may now complete the idle predicate.
        # Later true native drainage/lifecycle observations use the same helper.
        with self._lock:
            live = self._processes.get((wait.task,wait.attempt,wait.process_key,wait.generation))
        if live:
            self._release_idle_approval_permit(wait.task,attempt=wait.attempt,
                process_key=wait.process_key,generation=wait.generation,
                engine_session=wait.engine_session,protocol=live['protocol'])
        state = bridge.card_handler.wait_decision(intent.operation_key, timeout=None, cancel_event=cancel_event)
        if state not in {'confirmed','declined'}:
            self.ledger.block_execution(binding.task_id,binding.attempt,'approval_wait_interrupted')
            raise ApprovalInterrupted('approval_wait_interrupted')
        if not self._mark_wait_resuming(wait):
            raise ApprovalInterrupted('blocked_approval_wait_binding')
        stop = self._resume_stop(intent.operation_key,binding,cancel_event)
        if not self._await_original_readiness(binding,intent.request_id_json,intent.position_json,stop=stop):
            raise ApprovalInterrupted('approval_resume_interrupted')
        permit = self.runtime.reacquire_for_approval(wait, cancel_event=stop)
        if permit is None or stop.is_set():
            raise ApprovalInterrupted('approval_resume_interrupted')
        result = self.store._original_delivery_result(self.store.intent(intent.operation_key), state)
        return self.decide_resident(intent, wire_result=result)

    def decide_resident(self, intent, *, wire_result):
        with self.store._operation_gate(intent.operation_key), self.ledger.transaction():
            card = self.ledger.db.execute('SELECT state FROM approval_cards WHERE operation_key=?', (intent.operation_key,)).fetchone()
            if not card or card['state'] not in {'confirmed','declined'}:
                raise ApprovalInterrupted('blocked_missing_human_decision')
            expected = self.store._original_delivery_result(self.store.intent(intent.operation_key), card['state'])
            if expected is None or wire_result != expected:
                raise ApprovalInterrupted('blocked_unverified_protocol_result')
            return ApprovalResolution(intent.operation_key, card['state'], expected, intent.operation_digest,
                                      intent.position_json, intent.request_id_json)

    def _resolution_wait(self, operation_key, binding):
        return ApprovalWait(task=binding.task_id, attempt=binding.attempt,
            session=self.ledger.job(binding.task_id)['session'], engine_session=binding.engine_session,
            process_key=binding.process_key, generation=binding.generation, operation_key=operation_key)

    def _current_permit(self, binding):
        with self.runtime._permit_lock:
            permit = self.runtime._permits.get(binding.task_id)
            return permit if permit is not None and (permit.attempt,permit.generation) == (binding.attempt,binding.generation) else None

    def delivery_still_allowed(self, operation_key: str, binding: ApprovalBinding, owner_claim: str) -> bool:
        """Read under the host task gate; a returned bool is never write authority."""
        if not isinstance(binding,ApprovalBinding) or self._closed.is_set():
            return False
        with self.store._operation_gate(operation_key):
            try:
                self._verified_binding(binding)
                with self._lock:
                    live = self._processes.get((binding.task_id,binding.attempt,binding.process_key,binding.generation))
                delivery, intent = self.store.delivery(operation_key), self.store.intent(operation_key)
                if (not live or live['cancel'].is_set() or not delivery or not intent
                        or delivery['state'] != 'attempting' or delivery['owner_claim'] != owner_claim
                        or delivery['evidence_code'] not in {'delivery_claimed','grant_delivery_claimed'}
                        or any(delivery[k] != getattr(binding,k) for k in ('process_key','attempt','generation'))
                        or delivery['request_id_json'] != intent['request_id_json'] or self._current_permit(binding) is None):
                    return False
                wait = self._resolution_wait(operation_key,binding)
                if not self.wait_is_paused(wait):
                    return False
                frame = self._paused_request(binding.task_id,binding.attempt,binding.process_key,binding.generation,
                                            request_id_json=intent['request_id_json'])
                if (not frame or intent['request_id_json'] != _request_id(frame)
                        or intent['position_json'] != _json({'method':frame['method'],'params':frame['params']})):
                    return False
                block = self.store._grant_delivery_block_reason(operation_key) if delivery['evidence_code'] == 'grant_delivery_claimed' else self.store._delivery_block_reason(operation_key)
                return block is None
            except (ApprovalInterrupted,LedgerError,KeyError,TypeError,ValueError):
                return False

    def _delivery_not_sent(self, operation_key, binding, owner_claim):
        """A proven zero-byte failure is terminal for this execution and claim."""
        with self.store._operation_gate(operation_key), self.ledger.transaction():
            changed = self.ledger.db.execute("""UPDATE approval_deliveries SET state='not_sent',evidence_code='writer_not_sent'
                WHERE operation_key=? AND state='attempting' AND owner_claim=?""",(operation_key,owner_claim)).rowcount
            if changed:
                self.store._audit(operation_key,'not-sent:'+owner_claim,'cancelled','host','writer_not_sent')
                self.ledger.block_execution(binding.task_id,binding.attempt,'approval_delivery_not_sent')
            return bool(changed)

    @contextmanager
    def delivery_write_guard(self, operation_key: str, binding: ApprovalBinding, owner_claim: str):
        """Actual writer owns the task gate until flush and both durable facts.

        The SQLite transaction finishes before yielding to protocol I/O. Native
        callbacks cannot start a new turn between delivery and wait resumption.
        """
        intent = self.store.intent(operation_key)
        if not isinstance(binding,ApprovalBinding) or not intent:
            raise ApprovalInterrupted('approval_delivery_not_sent')
        stop = self._resume_stop(operation_key,binding,owner_claim=owner_claim,queued_write=True)
        if not self._await_original_pause(binding,intent['request_id_json'],intent['position_json'],stop=stop):
            raise ApprovalInterrupted('approval_delivery_not_sent')
        with self.runtime.execution_gate.write_guard(binding.task_id,attempt=binding.attempt,
                generation=binding.generation,purpose='approval_delivery'), self.store._operation_gate(operation_key):
            if stop.is_set() or not self.delivery_still_allowed(operation_key,binding,owner_claim):
                raise ApprovalInterrupted('approval_delivery_not_sent')
            delivery = self.store.delivery(operation_key)
            gate = self.store._grant_delivery_writer_gate if delivery['evidence_code'] == 'grant_delivery_claimed' else self.store._delivery_writer_gate
            with gate(operation_key,owner_claim=owner_claim) as authorized:
                if authorized is None:
                    raise ApprovalInterrupted('approval_delivery_not_sent')
                try:
                    yield authorized
                except BaseException as exc:
                    if getattr(exc,'response_write_state',None) == 'not_sent':
                        self._delivery_not_sent(operation_key,binding,owner_claim)
                    else:
                        self.store.unknown_delivery(operation_key,owner_claim=owner_claim,evidence_code='writer_exception')
                        self.ledger.block_execution(binding.task_id,binding.attempt,'approval_delivery_unknown')
                    raise
                if not self.store.finish_delivery(operation_key,owner_claim=owner_claim):
                    raise ApprovalInterrupted('approval_delivery_finish_interrupted')
                wait = self._resolution_wait(operation_key,binding)
                with self.ledger.transaction():
                    saved = self.ledger.db.execute('SELECT * FROM approval_waits WHERE operation_key=?',(operation_key,)).fetchone()
                    if not saved or saved['state'] != 'waiting' or any(saved[k] != v for k,v in asdict(wait).items()):
                        raise ApprovalInterrupted('blocked_approval_wait_binding')
                    if not self.ledger.resume_approval_wait(wait):
                        raise ApprovalInterrupted('approval_resume_interrupted')

    def deliver_resident(self, resolution, *, binding, owner_claim, write_response):
        if not isinstance(resolution,ApprovalResolution) or not isinstance(binding,ApprovalBinding):
            return False
        delivery = self.store.delivery(resolution.operation_key)
        if not delivery or delivery['state'] != 'not_sent' or delivery['evidence_code'] == 'writer_not_sent':
            return False
        wait = self._resolution_wait(resolution.operation_key,binding)
        with self._lock:
            live = self._processes.get((binding.task_id,binding.attempt,binding.process_key,binding.generation))
        if not live or self._closed.is_set() or live['cancel'].is_set():
            return False
        stop = self._resume_stop(resolution.operation_key,binding)
        if not self._await_original_readiness(binding,resolution.request_id_json,resolution.position_json,stop=stop):
            return False
        if self._current_permit(binding) is None:
            if self.runtime.reacquire_for_approval(wait,cancel_event=stop) is None:
                return False
        with self.store._operation_gate(resolution.operation_key):
            self._verified_binding(binding)
            if (self._current_permit(binding) is None or stop.is_set() or not self.wait_is_paused(wait)):
                return False
            intent = self.store.intent(resolution.operation_key)
            if not intent:
                return False
            if resolution.authority == 'human_decision':
                expected = self.decide_resident(ApprovalIntent(resolution.operation_key,binding,intent['operation_type'],
                    intent['canonical_json'],intent['operation_digest'],intent['request_id_json'],intent['position_json'],
                    intent['disclosure'],intent['title'],bool(intent['task_grant_allowed'])),wire_result=resolution.wire_result)
                claim = self.store.claim_delivery
            elif resolution.authority == 'task_grant':
                source = self.store.register_grant_use(resolution.operation_key,binding=binding)
                expected = ApprovalResolution(resolution.operation_key,'granted',self.store._original_delivery_result(intent,'confirmed'),
                    intent['operation_digest'],intent['position_json'],intent['request_id_json'],'task_grant',source)
                if source is None:
                    return False
                claim = self.store.claim_grant_delivery
            else:
                return False
            if resolution != expected or not claim(resolution.operation_key,binding=binding,
                    operation_digest=resolution.operation_digest,position_json=resolution.position_json,
                    request_id_json=resolution.request_id_json,owner_claim=owner_claim):
                return False
        # No host lock is retained across a callback waiting for the writer.
        try:
            write_response(json.loads(_json(resolution.wire_result)))
        except BaseException as exc:
            if getattr(exc,'response_write_state',None) == 'not_sent':
                self._delivery_not_sent(resolution.operation_key,binding,owner_claim)
            else:
                self.store.unknown_delivery(resolution.operation_key,owner_claim=owner_claim,evidence_code='writer_exception')
                self.ledger.block_execution(binding.task_id,binding.attempt,'approval_delivery_unknown')
            if self.store.delivery(resolution.operation_key)['state'] != 'delivered':
                raise ApprovalInterrupted('approval_delivery_interrupted') from None
        delivery = self.store.delivery(resolution.operation_key)
        return bool(delivery and delivery['state'] == 'delivered' and delivery['owner_claim'] == owner_claim)

    def record_owner_obstacle(self, task_id, *, attempt, engine_kind, engine_session, process_key,
                              request_id_json, operation_digest=None, reason='human_approval_owner_unverified'):
        if reason != ApprovalOwnerUnresolved.reason:
            return False
        try:
            identity = json.loads(request_id_json)
            if (not isinstance(identity,dict) or set(identity) != {'type','value'}
                    or identity['type'] not in {'str','int'}
                    or _request_id({'id':identity['value']}) != _json(identity)):
                return False
            request_id_json = _json(identity)
        except (ValueError,TypeError):
            return False
        with self.ledger.transaction():
            process = self.ledger.db.execute('SELECT * FROM approval_processes WHERE task=? AND attempt=? AND process_key=?', (task_id,attempt,process_key)).fetchone()
        if (not process or process['engine_session'] != engine_session or process['engine_kind'] != engine_kind):
            return False
        frame = self._paused_request(task_id,attempt,process_key,process['generation'],request_id_json=request_id_json)
        if frame is None or _request_id(frame) != request_id_json:
            return False
        with self.ledger.transaction():
            execution,job = self.ledger.execution(task_id),self.ledger.job(task_id)
            root_id=json.loads(job['payload'])['root_task_id']
            source=self.ledger.db.execute("SELECT 1 FROM approval_human_sources WHERE task_id=? AND root_id=? AND app_id=? AND source_kind='human_root'", (task_id,root_id,self.runtime.endpoint.app_id)).fetchone()
            if execution['attempt'] != attempt or source:
                return False
            changed = self.ledger.db.execute('INSERT OR IGNORE INTO approval_owner_obstacles VALUES (?,?,?,?,?,?,?,?,?)',
                (task_id,attempt,process_key,request_id_json,engine_kind,engine_session,operation_digest,reason,time.time())).rowcount
            self.ledger.block_execution(task_id, attempt, reason)
            return bool(changed)

    def obstacle_is_paused(self, task_id, *, attempt, session, process_key, generation):
        frame = self._paused_request(task_id,attempt,process_key,generation)
        if not frame:
            return False
        return any(row['attempt'] == attempt and row['process_key'] == process_key and row['engine_session'] == session
                   and json.loads(row['request_id_json']) == json.loads(_request_id(frame)) for row in self.ledger.owner_obstacles(task_id))

    def _cold_operation_facts(self, operation_key):
        """Short Ledger snapshot of the current nonterminal original scope.

        Called under its operation gate. This does not inspect a protocol,
        invoke adapter probes or infer child/writer death.
        """
        intent = self.store.intent(operation_key)
        if (not intent or intent['app_id'] != self.runtime.endpoint.app_id
                or intent['provenance'] != 'host_v1' or not intent['task_id']
                or self.store._operation_binding_block_reason(operation_key)):
            return None
        delivery = self.store.delivery(operation_key)
        if not delivery or delivery['state'] == 'delivered':
            return None
        card = self.ledger.db.execute('SELECT * FROM approval_cards WHERE operation_key=?',
            (operation_key,)).fetchone() if self.ledger.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='approval_cards'").fetchone() else None
        if card and card['state'] == 'expired':
            return None
        execution = self.ledger.db.execute('SELECT * FROM executions WHERE task=?', (intent['task_id'],)).fetchone()
        job = self.ledger.db.execute('SELECT * FROM jobs WHERE task=?', (intent['task_id'],)).fetchone()
        guard = self.store._guard(intent['task_id'])
        if (not execution or not job or execution['attempt'] != intent['attempt']
                or execution['state'] not in {'starting', 'bound', 'waiting', 'unknown'}
                or not guard or (guard['app_id'], guard['root_id'], guard['expected_user']) !=
                    (intent['app_id'], intent['root_id'], intent['expected_user'])
                or not self.store._owner_is_active(guard)):
            return None
        process = self.ledger.db.execute('SELECT * FROM approval_processes WHERE task=? AND attempt=? AND process_key=? AND generation=?',
            (intent['task_id'], intent['attempt'], intent['process_key'], intent['generation'])).fetchone()
        native = self.ledger.execution_session(intent['task_id'])
        claim = self.ledger.native_session_claim(intent['engine_session'])
        channel = self.ledger.root_channel(intent['root_id'])
        source = self.ledger.db.execute("""SELECT * FROM approval_human_sources
            WHERE task_id=? AND root_id=? AND app_id=? AND source_kind='human_root'""",
            (intent['task_id'], intent['root_id'], intent['app_id'])).fetchone()
        registered_scope = bool(process and native and claim and channel and source
            and source['user_id'] == intent['expected_user']
            and source['user_id'] not in self.runtime.endpoint.bindings.values()
            and source['chat_id'] == channel['chat_id'] == intent['origin_chat_id']
            and (process['engine_kind'], process['engine_session'], process['cwd'], process['boundary_json']) ==
                (intent['engine_kind'], intent['engine_session'], intent['cwd'], intent['boundary_json'])
            and self.store._execution_binding_block_reason(intent) is None)
        return {'intent': intent, 'delivery': delivery, 'execution': dict(execution), 'job': dict(job),
                'guard': dict(guard), 'process': dict(process) if process else None,
                'native': native, 'claim': claim, 'channel': channel, 'source': dict(source) if source else None,
                'registered_scope': registered_scope}

    def _cold_original_request_retained(self, facts):
        """Observe the exact registered request outside every Ledger transaction.

        Actual response writers own this operation's task gate through flush
        and durable delivery completion. A cold observer waits for that gate,
        then rechecks delivered/blocked facts; it cannot see a partially written
        response and reinterpret it as a missing original request.
        """
        if not facts['registered_scope'] or self._closed.is_set():
            return False
        intent = facts['intent']
        key = intent['task_id'], intent['attempt'], intent['process_key'], intent['generation']
        with self._lock:
            live = self._processes.get(key)
            session = live['session'] if live else None
        if session != intent['engine_session']:
            return False
        frame = self._original_request(*key, request_id_json=intent['request_id_json'])
        return bool(frame is not None and _request_id(frame) == intent['request_id_json']
            and _json({'method': frame['method'], 'params': frame['params']}) == intent['position_json'])

    def status(self, operation_key):
        """Read five sanitized fields, without importing or changing execution."""
        with self.store._operation_gate(operation_key):
            with self.ledger.transaction():
                intent = self.store.intent(operation_key)
                if not intent or intent['app_id'] != self.runtime.endpoint.app_id:
                    return None
                card = self.ledger.db.execute(
                    'SELECT state FROM approval_cards WHERE operation_key=?',
                    (operation_key,)).fetchone() if self.ledger.db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='approval_cards'").fetchone() else None
                delivery = self.store.delivery(operation_key)
                send = self.store.card_send(operation_key)
                result = {'operation_key': operation_key, 'decision': card['state'] if card else None,
                          'delivery_state': delivery['state'] if delivery else None,
                          'recovery_state': 'blocked', 'reason': 'original_approval_process_lost'}
                if intent['provenance'] != 'host_v1':
                    return dict(result, reason='legacy_operation_unverified')
                if delivery and delivery['state'] == 'unknown':
                    return dict(result, reason='approval_delivery_unknown')
                if delivery and delivery['state'] == 'attempting':
                    return dict(result, reason='approval_delivery_owner_unresolved')
                if send and send['state'] == 'unknown':
                    return dict(result, reason='approval_card_send_unknown')
                if send and send['state'] == 'attempting':
                    return dict(result, reason='approval_card_send_owner_unresolved')
                if delivery and delivery['state'] == 'delivered':
                    return dict(result, recovery_state='decision_delivered', reason='decision_response_written')
                if card and card['state'] == 'expired':
                    return dict(result, reason='approval_historical_expired')
                guard = self.store._guard(intent['task_id'])
                if guard and guard['state'] == 'terminal':
                    return dict(result, reason='blocked_terminal_task')
                facts = self._cold_operation_facts(operation_key)
            if facts and self._cold_original_request_retained(facts):
                return dict(result, recovery_state='resident', reason='original_approval_request_retained')
            return result

    def _block_unrecoverable_cold_operation(self, operation_key):
        """Record lack of current execution qualification, never owner death."""
        with self.store._operation_gate(operation_key):
            with self.ledger.transaction():
                facts = self._cold_operation_facts(operation_key)
            if not facts or self._cold_original_request_retained(facts):
                return
            # Registry/protocol observations above run with no Ledger transaction
            # or held recovery lock. Recheck every current scope/claim fact before
            # the only mutation: the existing nonterminal execution obstacle.
            with self.ledger.transaction():
                current = self._cold_operation_facts(operation_key)
                if current == facts:
                    intent = current['intent']
                    self.ledger.block_execution(intent['task_id'], intent['attempt'],
                        'original_approval_process_lost')

    def _unresolved_operations(self, *, task_id=None):
        with self.ledger.transaction():
            sql = """SELECT i.operation_key FROM approval_intents i
                LEFT JOIN approval_deliveries d USING(operation_key)
                WHERE i.app_id=? AND (d.state IS NULL OR d.state!='delivered')"""
            args = [self.runtime.endpoint.app_id]
            if task_id is not None:
                sql += ' AND i.task_id=?'
                args.append(task_id)
            return [row['operation_key'] for row in self.ledger.db.execute(sql, args).fetchall()]

    def has_unresolved_approvals(self):
        """A catalog probe cannot replace an engine holding unresolved facts."""
        return bool(self._unresolved_operations())

    def guard_native_entry(self, task_id):
        """A new native turn never substitutes for an outstanding original step.

        Warm delivery continues through the original retained caller, rather
        than re-entering engine run/resume and allocating a new request.
        Completed peer checkpoints with delivered approvals keep their normal
        conversation continuation path.
        """
        for operation_key in self._unresolved_operations(task_id=task_id):
            result = self.status(operation_key)
            raise ApprovalInterrupted(result['reason'] if result else 'original_approval_process_lost')

    def cold_start(self, app_id):
        """Import, preserve facts and block unqualified current execution.

        A missing original request establishes only lack of current execution
        qualification. It never proves child/card/delivery owner death, changes
        a decision/claim or retries unknown. Attempting remains attempting until
        independent evidence reaches the existing private Store sink.
        """
        if app_id != self.runtime.endpoint.app_id:
            raise LedgerError('approval startup application must match runtime')
        self.store.import_legacy_cards(app_id)
        with self.ledger.transaction():
            keys = [row['operation_key'] for row in self.ledger.db.execute(
                'SELECT operation_key FROM approval_intents WHERE app_id=? ORDER BY operation_key',
                (app_id,)).fetchall()]
        for key in keys:
            self._block_unrecoverable_cold_operation(key)
        return [self.status(key) for key in keys]

    def close(self):
        self._closed.set()
        for handler in list(self._handlers):
            handler.close()
        for live in list(self._processes.values()):
            live['cancel'].set()
