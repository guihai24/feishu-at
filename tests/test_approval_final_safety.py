"""Real original producers: final Condition ordering and initial idle release."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Event, Thread, current_thread
import traceback

import pytest

import approval_resident_fixtures as fixtures
from collab_probe.codex_approval_protocol import typed_id


def _actual_native_runtime(tmp_path, monkeypatch, kind):
    """Replace only Codex's child launcher; keep actual engine/cancel/runner."""
    if kind == 'acp':
        return fixtures.make_native_runtime(tmp_path, kind)
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.codex_card_runner import InteractiveCodexRunner
    original = tmp_path / 'original-home'
    original.mkdir()
    (original / 'config.toml').write_text('model="fixture-model"\n')
    (original / 'auth.json').write_text('{}')
    def engine_factory(work, owned_children, timeout):
        def child_factory(cwd, env):
            number = len(owned_children) + 1
            script = fixtures.codex_native(work)
            if number > 1:
                script = script.replace('thr-native-1', 'thr-native-' + str(number))
                script = script.replace('turn-native-1', 'turn-native-' + str(number))
            child = subprocess.Popen([sys.executable, '-u', '-c', script], cwd=cwd,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, bufsize=0)
            owned_children.append(child)
            return child
        actual_init = InteractiveCodexRunner.__init__
        def init(runner, *args, **kwargs):
            kwargs['child_factory'] = child_factory
            actual_init(runner, *args, **kwargs)
        monkeypatch.setattr(InteractiveCodexRunner, '__init__', init)
        return CodexEngine(tmp_path / 'engine', original, workspace=work, timeout=timeout)
    monkeypatch.setattr(fixtures, 'ResidentCodexEngine', engine_factory)
    result = fixtures.make_native_runtime(tmp_path, kind)
    runtime, engine = result[:2]
    engine.configure_approval_bridge(engine.approval_bridge, runtime.approval_recovery)
    from collab_probe.tool_rpc import ToolRPC
    rpc_dir = Path(tempfile.mkdtemp(prefix='fac-final-rpc-', dir='/private/tmp' if Path('/private/tmp').is_dir() else '/tmp'))
    runtime.rpc = ToolRPC(rpc_dir / 'tools.sock', runtime.tools)
    engine.rpc = runtime.rpc
    return result


def _original_resident(engine, task, kind, request_id=1):
    if kind == 'codex':
        return engine._runners[task]._approval_threads[typed_id(request_id)]
    return next(row['thread'] for row in engine._permission_residents.values()
                if row['origin']['task'] == task and row['request']['id'] == request_id)


def _close_actual_native(runtime, engine, handler, children, kind):
    if kind == 'acp':
        rpc_dir = runtime.rpc.path.parent if getattr(runtime, 'rpc', None) is not None else None
        try:
            return fixtures.close_native_runtime(runtime, engine, handler, children)
        finally:
            if rpc_dir is not None:
                import shutil
                shutil.rmtree(rpc_dir, ignore_errors=True)
    # Resource release follows actual child exit and original protocol drain.
    handler.close()
    fixtures.cleanup_children(children)
    for runner in engine._runners.values():
        resident = runner._resident
        if resident is not None:
            assert resident[0].poll() is not None
            resident[3].set()
            resident[1].close()
            resident[2].join(2)
            assert not resident[2].is_alive()
            assert resident[1].wait_closed(timeout=2)
        for thread in runner._approval_threads.values():
            thread.join(2)
            assert not thread.is_alive()
        if resident is not None:
            runner._resident = None
    for thread in runtime._residents.values():
        thread.join(2)
        assert not thread.is_alive()
    rpc_dir = runtime.rpc.path.parent
    runtime.close()
    rpc_dir.rmdir()
    for child in children:
        for stream in (child.stdin, child.stdout):
            if stream is not None and not stream.closed:
                stream.close()


def _stop_probe(tmp_path, kind):
    """A RED deadlock lives only inside this finite test-owned process."""
    monkeypatch = pytest.MonkeyPatch()
    runtime = engine = handler = None
    children = []
    stop_thread = None
    errors = []
    result = {}
    exit_code = 1
    try:
        runtime, engine, handler, cards, work, children = _actual_native_runtime(tmp_path, monkeypatch, kind)
        task = fixtures.admit_native(runtime)
        fixtures.wait_until(lambda: len(cards) == 1)
        key = cards[0]
        fixtures.wait_until(lambda: handler.store.card_send(key)['state'] == 'delivered')
        resident = _original_resident(engine, task, kind)
        replacement = fixtures.admit_native(runtime, key='replacement')
        fixtures.wait_until(lambda: len(cards) == 2)
        replacement_key = next(key2 for key2 in cards if key2 != key)
        fixtures.wait_until(lambda: handler.store.card_send(replacement_key)['state'] == 'delivered')
        intent = handler.store.intent(key)
        other_intent = handler.store.intent(replacement_key)
        recovery = runtime.approval_recovery
        live = recovery._processes[(task, intent['attempt'], intent['process_key'], intent['generation'])]
        other = recovery._processes[(replacement, other_intent['attempt'], other_intent['process_key'], other_intent['generation'])]
        phase, waiter_at_gate, cancel_at_wake, returned = Event(), Event(), Event(), Event()
        actual_gate = handler.store._operation_gate
        actual_cancel, actual_wake = engine.cancel_task, handler.wake_waiters
        observed = {}
        @contextmanager
        def scheduled_gate(operation_key):
            if operation_key == key and current_thread() is resident and phase.is_set():
                observed['waiter_condition_owned'] = handler._cond._is_owned()
                waiter_at_gate.set()
            with actual_gate(operation_key):
                yield
        def scheduled_cancel(original_task):
            assert original_task == task
            assert handler.store._task_gate_owned(task)
            phase.set()
            assert waiter_at_gate.wait(2), 'original waiter never entered its task gate'
            return actual_cancel(original_task)
        def observed_wake():
            if current_thread() is stop_thread:
                assert handler.store._task_gate_owned(task)
                # Read terminal evidence before the actual wake, not afterward.
                with runtime.ledger.transaction():
                    guard = handler.store._guard(task)
                    observed['terminal_before_wake'] = (guard['state'], guard['terminal_reason'])
                cancel_at_wake.set()
            return actual_wake()
        monkeypatch.setattr(handler.store, '_operation_gate', scheduled_gate)
        monkeypatch.setattr(engine, 'cancel_task', scheduled_cancel)
        monkeypatch.setattr(handler, 'wake_waiters', observed_wake)
        def stop():
            try:
                from approval_recovery_fixtures import human_event
                from collab_probe.root_ingress import RootIngress
                import lark_oapi as lark
                from lark_oapi.api.im.v1 import P2ImMessageReceiveV1
                event=human_event(body='/stop',message_id='om_final_stop',event_id='ev_final_stop')
                event['event']['message']['parent_id']=runtime.ledger.root_channel(task)['source_message_id']
                sdk=lark.JSON.unmarshal(json.dumps(event),P2ImMessageReceiveV1)
                assert RootIngress(runtime,{'ou_owner_1'}).ingest(json.loads(lark.JSON.marshal(sdk)))=='root'
            except BaseException as exc:
                errors.append(repr(exc))
            finally:
                returned.set()
        stop_thread = Thread(target=stop, name='final-actual-runtime-stop', daemon=True)
        stop_thread.start()
        assert cancel_at_wake.wait(3), 'actual cancel never reached original wake'
        assert returned.wait(.75), 'actual Runtime /stop deadlocked with original approval Condition'
        resident.join(1)
        assert not resident.is_alive(), 'original permission waiter did not exit'
        assert not errors, errors
        assert observed['terminal_before_wake'] == ('terminal', 'cancelled_by_owner')
        assert observed['waiter_condition_owned'] is False
        assert handler.get(key)['state'] == 'pending'
        assert handler.store.delivery(key)['state'] == 'not_sent'
        assert not other['cancel'].is_set()
        assert handler.store._guard(replacement)['state'] == 'active'
        assert handler.get(replacement_key)['state'] == 'pending'
        assert handler.store.delivery(replacement_key)['state'] == 'not_sent'
        assert other['child'].poll() is None
        with live['protocol']._state_lock:
            request = live['protocol']._incoming[typed_id(1)]
            assert not request.response_written
        assert not list(work.glob('proof-*.txt'))
        result = dict(kind=kind, observed=observed, stop_returned=True,
                      waiter_exited=True, original_pending=True, replacement_untouched=True)
        exit_code = 0
    except BaseException:
        result['error'] = traceback.format_exc()
    finally:
        if stop_thread is not None and stop_thread.is_alive():
            # Never normal-close a deliberately deadlocked Condition; only the
            # probe-owned children are stopped, then this isolated process exits.
            fixtures.cleanup_children(children)
        elif runtime is not None:
            try:
                _close_actual_native(runtime, engine, handler, children, kind)
            except BaseException:
                result['cleanup_error'] = traceback.format_exc()
                exit_code = 1
        print(json.dumps(result, sort_keys=True), flush=True)
        os._exit(exit_code)


@pytest.mark.parametrize('kind', ['codex', 'acp'])
def test_actual_runtime_stop_does_not_deadlock_original_approval_condition(tmp_path, kind):
    # Holding Condition across the real task gate makes /stop hang forever.
    probe_path = Path(__file__).resolve()
    child_env = os.environ.copy()
    child_paths = [str(probe_path.parent.parent), str(probe_path.parent)]
    if child_env.get('PYTHONPATH'):
        child_paths.append(child_env['PYTHONPATH'])
    child_env['PYTHONPATH'] = os.pathsep.join(child_paths)
    result = subprocess.run([sys.executable, str(probe_path),
                             '--stop-probe', str(tmp_path), kind],
                            capture_output=True, text=True, timeout=15, env=child_env)
    assert result.returncode == 0, result.stdout + result.stderr
    evidence = json.loads(result.stdout.splitlines()[-1])
    assert evidence['stop_returned'] and evidence['waiter_exited']


def _track_initial_permits(runtime, monkeypatch):
    initial, released, reacquired = {}, [], []
    actual_begin = runtime.approval_recovery.begin_wait
    actual_release = runtime.run_permits.release
    actual_reacquire = runtime.reacquire_for_approval
    def begin(intent):
        initial.setdefault(intent.binding.task_id, runtime._permits.get(intent.binding.task_id))
        return actual_begin(intent)
    def release(permit):
        changed = actual_release(permit)
        if changed:
            released.append(permit)
        return changed
    def reacquire(wait, **kwargs):
        permit = actual_reacquire(wait, **kwargs)
        if permit is not None:
            reacquired.append(permit)
        return permit
    monkeypatch.setattr(runtime.approval_recovery, 'begin_wait', begin)
    monkeypatch.setattr(runtime.run_permits, 'release', release)
    monkeypatch.setattr(runtime, 'reacquire_for_approval', reacquire)
    return initial, released, reacquired


def _live_for(runtime, handler, key):
    intent = handler.store.intent(key)
    return intent, runtime.approval_recovery._processes[(intent['task_id'], intent['attempt'],
                   intent['process_key'], intent['generation'])]


def _strict_release(runtime, handler, key):
    intent, live = _live_for(runtime, handler, key)
    return runtime.approval_recovery._release_idle_approval_permit(intent['task_id'],
        attempt=intent['attempt'], process_key=intent['process_key'], generation=intent['generation'],
        engine_session=intent['engine_session'], protocol=live['protocol'])


@pytest.mark.parametrize('kind', ['codex', 'acp'])
@pytest.mark.parametrize('stage', ['sdk_create', 'durable_binding'])
def test_initial_token_waits_for_original_card_delivery(tmp_path, monkeypatch, kind, stage):
    # The broad begin_wait release loses the exact token before original send.
    runtime, engine, handler, cards, work, children = _actual_native_runtime(tmp_path, monkeypatch, kind)
    initial, released, reacquired = _track_initial_permits(runtime, monkeypatch)
    entered, release_send = Event(), Event()
    message = engine.approval_bridge.card_sender.client.im.v1.message
    actual_create = message.create
    def held_create(request):
        if stage == 'sdk_create':
            entered.set()
            assert release_send.wait(5)
        response = actual_create(request)
        if stage == 'durable_binding':
            # Actual SDK response exists; local delivered binding does not yet.
            entered.set()
            assert release_send.wait(5)
        return response
    monkeypatch.setattr(message, 'create', held_create)
    try:
        task = fixtures.admit_native(runtime)
        assert entered.wait(2)
        permit = initial[task]
        assert permit is not None
        assert runtime._permits.get(task) is permit, 'initial token escaped before durable original card delivery'
        assert runtime.run_permits.snapshot()['active'] == 1
        with runtime.ledger.transaction():
            key = runtime.ledger.db.execute('SELECT operation_key FROM approval_intents WHERE task_id=?', (task,)).fetchone()[0]
        assert handler.store.card_send(key)['state'] == 'attempting'
        assert handler.get(key) is None
        assert runtime.ledger.execution(task)['state'] == 'waiting'
        intent, live = _live_for(runtime, handler, key)
        assert live['protocol'].native_scope_is_paused(engine_kind=kind,
            engine_session=intent['engine_session'], **({'turn_id': 'turn-native-1'} if kind == 'codex' else {}))
        assert not list(work.glob('proof-*.txt'))
        release_send.set()
        fixtures.wait_until(lambda: handler.store.card_send(key)['state'] == 'delivered')
        fixtures.wait_until(lambda: task not in runtime._permits)
        assert released.count(permit) == 1
        assert _strict_release(runtime, handler, key) is False
        assert released.count(permit) == 1
        fixtures.decide_native(handler, key)
        fixtures.wait_until(lambda: handler.store.delivery(key)['state'] == 'delivered')
        assert len(reacquired) == 1
        resumed = reacquired[0]
        assert (resumed.task, resumed.attempt, resumed.generation) == (permit.task, permit.attempt, permit.generation)
        assert resumed.token != permit.token and runtime._permits.get(task) is resumed
        proof = work / ('proof-' + intent['engine_session'] + '.txt')
        fixtures.wait_until(proof.exists)
        assert proof.read_text() == 'executed\n'
        with live['protocol']._state_lock:
            assert live['protocol']._incoming[typed_id(1)].response_written
        assert json.loads(intent['request_id_json']) == {'type': 'int', 'value': 1}
        (work / ('finish-' + intent['engine_session'])).touch()
        fixtures.wait_until(lambda: runtime._futures[task].done())
        assert runtime.run_permits.snapshot()['active'] == 0
    finally:
        release_send.set()
        _close_actual_native(runtime, engine, handler, children, kind)


def test_initial_token_waits_for_every_original_pending_card(tmp_path, monkeypatch):
    # Card1 alone cannot release the original token while card2 is attempting.
    runtime, engine, handler, cards, work, children = _actual_native_runtime(tmp_path, monkeypatch, 'acp')
    initial, released, reacquired = _track_initial_permits(runtime, monkeypatch)
    second_create, release_second = Event(), Event()
    message = engine.approval_bridge.card_sender.client.im.v1.message
    actual_create = message.create
    def hold_second(request):
        content = json.loads(request.request_body.content)
        key = content['elements'][2]['actions'][0]['value']['operation_key']
        if json.loads(handler.store.intent(key)['request_id_json'])['value'] == 2:
            second_create.set()
            assert release_second.wait(5)
        return actual_create(request)
    monkeypatch.setattr(message, 'create', hold_second)
    try:
        task = fixtures.admit_native(runtime, 'approval simultaneous')
        assert second_create.wait(2)
        permit = initial[task]
        fixtures.wait_until(lambda: len(cards) == 1 and handler.store.card_send(cards[0])['state'] == 'delivered')
        assert runtime._permits.get(task) is permit, 'initial token escaped with the second original card undelivered'
        assert engine._proto.native_pending_request_ids(engine_kind='acp', engine_session='acp-1') == {('int', 1), ('int', 2)}
        assert engine._proto.pending_write_count(session_id='acp-1') == 0
        assert _strict_release(runtime, handler, cards[0]) is False
        release_second.set()
        fixtures.wait_until(lambda: len(cards) == 2 and all(handler.store.card_send(key)['state'] == 'delivered' for key in cards))
        fixtures.wait_until(lambda: task not in runtime._permits)
        assert released.count(permit) == 1
        by_id = {json.loads(handler.store.intent(key)['request_id_json'])['value']: key for key in cards}
        fixtures.decide_native(handler, by_id[1])
        fixtures.wait_until(lambda: handler.store.delivery(by_id[1])['state'] == 'delivered')
        fixtures.wait_until(lambda: task not in runtime._permits)
        fixtures.decide_native(handler, by_id[2])
        fixtures.wait_until(lambda: handler.store.delivery(by_id[2])['state'] == 'delivered')
        fixtures.wait_until(lambda: (work / 'proof-acp-1.txt').exists() and (work / 'proof-acp-1.txt').read_text() == 'executed\nexecuted\n')
        assert len(reacquired) == 2 and all(p.token != permit.token for p in reacquired)
        with engine._proto._state_lock:
            assert all(engine._proto._incoming[typed_id(i)].response_written for i in (1, 2))
        (work / 'finish-acp-1').touch()
        fixtures.wait_until(lambda: runtime._futures[task].done())
    finally:
        release_second.set()
        _close_actual_native(runtime, engine, handler, children, 'acp')


def test_initial_token_waits_for_actual_original_response_to_drain(tmp_path, monkeypatch):
    # The actual first policy response has flushed and its prepared state is
    # consumed, but the writer job remains in flight until its guard returns.
    runtime, engine, handler, cards, work, children = _actual_native_runtime(tmp_path, monkeypatch, 'acp')
    initial, released, _ = _track_initial_permits(runtime, monkeypatch)
    first_response, release_response = Event(), Event()
    actual_guard = runtime.approval_recovery.policy_write_guard
    @contextmanager
    def held_original_response(resolution, **kwargs):
        with actual_guard(resolution, **kwargs) as authorized:
            yield authorized
        if json.loads(resolution.request_id_json)['value'] == 1:
            first_response.set()
            assert release_response.wait(5)
    monkeypatch.setattr(runtime.approval_recovery, 'policy_write_guard', held_original_response)
    try:
        task = fixtures.admit_native(runtime, 'approval simultaneous late-second policy-first')
        assert first_response.wait(2)
        permit = runtime._permits[task]
        (work / 'second-request-ready').touch()
        fixtures.wait_until(lambda: len(cards) == 1 and handler.store.card_send(cards[0])['state'] == 'delivered')
        key = cards[0]
        intent, live = _live_for(runtime, handler, key)
        protocol = live['protocol']
        fixtures.wait_until(lambda: protocol.native_scope_is_paused(engine_kind='acp', engine_session='acp-1'))
        assert protocol.pending_write_count(session_id='acp-1') == 1
        assert not runtime.approval_recovery._native_response_ready(task, intent['attempt'], intent['process_key'], intent['generation'], 'acp-1')
        assert runtime._permits.get(task) is permit, 'initial token escaped while its original response writer had not drained'
        assert initial[task] is permit and _strict_release(runtime, handler, key) is False
        release_response.set()
        fixtures.wait_until(lambda: protocol.pending_write_count(session_id='acp-1') == 0)
        fixtures.wait_until(lambda: task not in runtime._permits)
        assert released.count(permit) == 1
        fixtures.decide_native(handler, key)
        fixtures.wait_until(lambda: handler.store.delivery(key)['state'] == 'delivered')
        assert json.loads(intent['request_id_json']) == {'type': 'int', 'value': 2}
        (work / 'finish-acp-1').touch()
        fixtures.wait_until(lambda: runtime._futures[task].done())
    finally:
        release_response.set()
        (work / 'second-request-ready').touch()
        _close_actual_native(runtime, engine, handler, children, 'acp')


@pytest.mark.parametrize('kind', ['codex', 'acp'])
def test_unknown_original_send_retains_initial_token_without_retry(tmp_path, monkeypatch, kind):
    runtime, engine, handler, cards, work, children = _actual_native_runtime(tmp_path, monkeypatch, kind)
    initial, released, _ = _track_initial_permits(runtime, monkeypatch)
    message = engine.approval_bridge.card_sender.client.im.v1.message
    actual_create = message.create
    def unknown_create(request):
        actual_create(request)
        raise OSError('controlled unknown remote create outcome')
    monkeypatch.setattr(message, 'create', unknown_create)
    try:
        task = fixtures.admit_native(runtime)
        fixtures.wait_until(lambda: len(cards) == 1 and handler.store.card_send(cards[0])['state'] == 'unknown')
        key = cards[0]
        permit = initial[task]
        assert runtime._permits.get(task) is permit, 'unknown original send released unproven initial token'
        assert permit not in released
        assert handler.get(key) is None and handler.store.delivery(key)['state'] == 'not_sent'
        assert _strict_release(runtime, handler, key) is False
        runtime.tick()
        assert cards == [key]
        assert handler.store.card_send(key)['state'] == 'unknown'
        assert children[0].poll() is None and not runtime._futures[task].done()
        assert not list(work.glob('proof-*.txt'))
    finally:
        _close_actual_native(runtime, engine, handler, children, kind)


@pytest.mark.parametrize('notification', ['decision', 'close'])
def test_notification_between_durable_read_and_wait_is_not_lost(tmp_path, monkeypatch, notification):
    from collab_probe.approval_card import ApprovalCardHandler
    from collab_probe.ledger import Ledger
    from test_approval_card import DISCLOSURE, make_trigger
    with Ledger(tmp_path / 'notification.db') as ledger:
        handler = ApprovalCardHandler(ledger, 'cli_test_app')
        handler.register_card('op-key-1', chat_id='oc_dm_1', message_id='om_card_1',
                              expected_user='ou_owner_1', disclosure=DISCLOSURE)
        actual_bound = handler.store.bound_business_deadline
        actual_wait = handler._cond.wait
        injected, waits = [], []
        def bound(operation_key):
            result = actual_bound(operation_key)
            if not injected and not ledger.db.in_transaction:
                injected.append(True)
                assert not handler._cond._is_owned()
                if notification == 'decision':
                    handler.handle_trigger(make_trigger())
                else:
                    handler.close()
            return result
        def wait(timeout=None):
            waits.append(timeout)
            return actual_wait(timeout)
        monkeypatch.setattr(handler.store, 'bound_business_deadline', bound)
        monkeypatch.setattr(handler._cond, 'wait', wait)
        assert handler.wait_decision('op-key-1', timeout=1) == ('confirmed' if notification == 'decision' else None)
        assert injected and not waits, 'an already-notified decision/close entered a stale Condition wait'
        assert handler.get('op-key-1')['state'] == ('confirmed' if notification == 'decision' else 'pending')
        handler.close()


@pytest.mark.parametrize('action', ['approve', 'approve_task'])
def test_delivered_original_cards_release_capacity_then_human_reacquires_fifo(tmp_path, monkeypatch, action):
    # All four initial original tokens remain held during SDK create. Once the
    # cards truly deliver, a fifth native task completes; later two authentic
    # decisions queue behind four actual native rounds and reacquire in FIFO.
    script = fixtures.AGY_NATIVE
    anchor = "        if 'approval' not in text and 'policy' not in text and 'collaboration' not in text:"
    held_branch = """        if 'held-independent' in text:
            def independent(sid=sid,fid=fid):
                while not (work/('release-'+sid)).exists(): time.sleep(.01)
                send({'method':'session/update','params':{'sessionId':sid,'update':{
                    'sessionUpdate':'agent_message_chunk','content':{'type':'text','text':'REAL_HELD:'+sid}}}})
                send({'id':fid,'result':{'stopReason':'end_turn'}})
            threading.Thread(target=independent,daemon=True).start()
            continue
"""
    assert script.count(anchor) == 1
    monkeypatch.setattr(fixtures, 'AGY_NATIVE', script.replace(anchor, held_branch + anchor, 1))
    runtime, engine, handler, cards, work, children = _actual_native_runtime(tmp_path, monkeypatch, 'acp')
    initial, released, reacquired = _track_initial_permits(runtime, monkeypatch)
    create_entered, release_send = [], Event()
    message = engine.approval_bridge.card_sender.client.im.v1.message
    actual_create = message.create
    def held_create(request):
        content = json.loads(request.request_body.content)
        create_entered.append(content['elements'][2]['actions'][0]['value']['operation_key'])
        assert release_send.wait(5)
        return actual_create(request)
    monkeypatch.setattr(message, 'create', held_create)
    held_tasks, original_tasks = [], []
    try:
        for i in range(4):
            original_tasks.append(fixtures.admit_native(runtime, key='original-' + str(i)))
        fixtures.wait_until(lambda: len(create_entered) == 4)
        assert runtime.run_permits.snapshot()['active'] == 4
        assert all(runtime._permits.get(task) is initial[task] for task in original_tasks)
        assert not cards and not released
        fifth = fixtures.admit_native(runtime, 'independent fifth', key='fifth')
        assert fifth not in runtime._futures
        release_send.set()
        fixtures.wait_until(lambda: len(cards) == 4 and all(handler.store.card_send(key)['state'] == 'delivered' for key in cards))
        fixtures.wait_until(lambda: runtime.run_permits.snapshot()['active'] == 0)
        assert all(released.count(initial[task]) == 1 for task in original_tasks)
        runtime.tick()
        fixtures.wait_until(lambda: runtime.ledger.execution(fifth)['state'] == 'completed')
        assert runtime.ledger.execution(fifth)['final_response'] == 'REAL_RESULT:acp-5'
        assert not list(work.glob('proof-*.txt'))
        for i in range(4):
            task = fixtures.admit_native(runtime, 'held-independent', key='held-' + str(i))
            held_tasks.append(task)
            fixtures.wait_until(lambda: runtime.ledger.execution_session(task) is not None)
        assert runtime.run_permits.snapshot()['active'] == 4
        assert all(not runtime._futures[task].done() for task in held_tasks)
        by_task = {handler.store.intent(key)['task_id']: key for key in cards}
        original_requests = {row['origin']['task']: row['request']
                             for row in engine._permission_residents.values()}
        assert {frame['id'] for frame in original_requests.values()} == {1, 2, 3, 4}
        first, second = original_tasks[:2]
        fixtures.decide_native(handler, by_task[first], action=action, token='first-fifo')
        fixtures.wait_until(lambda: runtime.run_permits.snapshot()['resume_waiters'] == 1)
        fixtures.decide_native(handler, by_task[second], action=action, token='second-fifo')
        fixtures.wait_until(lambda: runtime.run_permits.snapshot()['resume_waiters'] == 2)
        assert all(handler.store.delivery(by_task[task])['state'] == 'not_sent' for task in (first, second))
        assert not list(work.glob('proof-*.txt'))
        first_held_session = runtime.ledger.execution_session(held_tasks[0])['native_session']
        (work / ('release-' + first_held_session)).touch()
        fixtures.wait_until(lambda: handler.store.delivery(by_task[first])['state'] == 'delivered')
        assert handler.store.delivery(by_task[second])['state'] == 'not_sent'
        assert [p.task for p in reacquired] == [first]
        second_held_session = runtime.ledger.execution_session(held_tasks[1])['native_session']
        (work / ('release-' + second_held_session)).touch()
        fixtures.wait_until(lambda: handler.store.delivery(by_task[second])['state'] == 'delivered')
        assert [p.task for p in reacquired] == [first, second]
        for task in (first, second):
            resumed = next(p for p in reacquired if p.task == task)
            old = initial[task]
            assert (resumed.task, resumed.attempt, resumed.generation) == (old.task, old.attempt, old.generation)
            assert resumed.token != old.token and runtime._permits[task] is resumed
            intent, live = _live_for(runtime, handler, by_task[task])
            request = original_requests[task]
            assert json.loads(intent['request_id_json']) == {'type': 'int', 'value': request['id']}
            assert json.loads(intent['position_json']) == {'method': request['method'], 'params': request['params']}
            with live['protocol']._state_lock:
                assert live['protocol']._incoming[typed_id(request['id'])].response_written
            proof = work / ('proof-' + intent['engine_session'] + '.txt')
            fixtures.wait_until(proof.exists)
            assert proof.read_text() == 'executed\n'
            if action == 'approve_task':
                assert handler.was_task_granted(by_task[task])
        assert len(cards) == 4
    finally:
        release_send.set()
        for task in held_tasks:
            session = runtime.ledger.execution_session(task)
            if session:
                (work / ('release-' + session['native_session'])).touch()
        for sid in ('acp-1', 'acp-2'):
            (work / ('finish-' + sid)).touch()
        _close_actual_native(runtime, engine, handler, children, 'acp')


def test_initial_token_retains_genuine_prepared_and_queued_original_policy_response(tmp_path, monkeypatch):
    # Distinct from flushed-but-not-drained: request2 is truly queued behind
    # the actual first response, and its original policy reservation is ready.
    script = fixtures.AGY_NATIVE
    script = script.replace("for _ in range(2 if 'simultaneous' in text else 1):",
                            "for _ in range(3 if 'three-originals' in text else 2 if 'simultaneous' in text else 1):")
    script = script.replace("command = 'cat README.md' if pid==1 else 'echo approved > proof.txt'",
                            "command = 'cat README.md' if pid in (1,2) else 'echo approved > proof.txt'")
    anchor = "            if 'late-second' in text and pid==2:"
    script = script.replace(anchor, """            if 'three-originals' in text and pid==2:
                while not (work/'second-request-ready').exists(): time.sleep(.01)
                first = json.loads(sys.stdin.readline())
                assert first['id']==1 and first['result']=={'outcome':{'outcome':'selected','optionId':'allow_once'}}
                first_sid,first_prompt,first_tool = pending.pop(1)
                proof = work/('proof-'+first_sid+'.txt')
                proof.write_text('executed\\n')
                send({'method':'fixture/response','params':{'sessionId':first_sid,'requestId':1}})
                send({'method':'session/update','params':{'sessionId':first_sid,'update':{
                    'sessionUpdate':'tool_call_update','toolCallId':first_tool,'status':'completed'}}})
            if 'three-originals' in text and pid==3:
                while not (work/'third-request-ready').exists(): time.sleep(.01)
""" + anchor)
    monkeypatch.setattr(fixtures, 'AGY_NATIVE', script)
    runtime, engine, handler, cards, work, children = _actual_native_runtime(tmp_path, monkeypatch, 'acp')
    initial, released, _ = _track_initial_permits(runtime, monkeypatch)
    first_flushed, release_first = Event(), Event()
    actual_guard = runtime.approval_recovery.policy_write_guard
    @contextmanager
    def held_first(resolution, **kwargs):
        with actual_guard(resolution, **kwargs) as authorization:
            yield authorization
        if json.loads(resolution.request_id_json)['value'] == 1:
            first_flushed.set()
            assert release_first.wait(5)
    monkeypatch.setattr(runtime.approval_recovery, 'policy_write_guard', held_first)
    try:
        task = fixtures.admit_native(runtime, 'approval simultaneous late-second policy-first three-originals')
        assert first_flushed.wait(2)
        permit = runtime._permits[task]
        (work / 'second-request-ready').touch()
        protocol = engine._proto
        fixtures.wait_until(lambda: protocol.pending_write_count(session_id='acp-1') == 2)
        with protocol._state_lock:
            queued = [job for job in protocol._writer_jobs if job.incoming_key == typed_id(2)]
            assert len(queued) == 1 and queued[0].state == 'queued'
            assert not protocol._incoming[typed_id(2)].response_written
        (work / 'third-request-ready').touch()
        fixtures.wait_until(lambda: len(cards) == 1 and handler.store.card_send(cards[0])['state'] == 'delivered')
        key = cards[0]
        intent, live = _live_for(runtime, handler, key)
        assert json.loads(intent['request_id_json']) == {'type':'int','value':3}
        assert live['protocol'] is protocol
        assert runtime.approval_recovery._native_response_ready(task,intent['attempt'],intent['process_key'],intent['generation'],'acp-1')
        assert runtime._permits[task] is permit and initial[task] is permit
        assert _strict_release(runtime, handler, key) is False
        assert permit not in released
        release_first.set()
        fixtures.wait_until(lambda: protocol.pending_write_count(session_id='acp-1') == 0)
        fixtures.wait_until(lambda: task not in runtime._permits)
        assert released.count(permit) == 1
        with protocol._state_lock:
            assert protocol._incoming[typed_id(2)].response_written
        fixtures.decide_native(handler, key)
        fixtures.wait_until(lambda: handler.store.delivery(key)['state'] == 'delivered')
        fixtures.wait_until(lambda: (work / 'proof-acp-1.txt').read_text() == 'executed\nexecuted\nexecuted\n')
        (work / 'finish-acp-1').touch()
        fixtures.wait_until(lambda: runtime._futures[task].done())
    finally:
        release_first.set()
        (work / 'second-request-ready').touch()
        (work / 'third-request-ready').touch()
        _close_actual_native(runtime, engine, handler, children, 'acp')


if __name__ == '__main__':
    assert sys.argv[1] == '--stop-probe'
    _stop_probe(Path(sys.argv[2]), sys.argv[3])
