import pytest
from approval_wait_fixtures import make_capacity_runtime, admit, decide
from test_runtime import settle


def test_four_waiting_user_residents_do_not_block_fifth_independent_task(tmp_path):
    runtime, engine, handler, broker = make_capacity_runtime(tmp_path)
    roots = []
    try:
        roots = [admit(runtime, key=str(i)) for i in range(4)]
        settle(runtime, lambda: all(engine.pause_confirmed(t) for t in roots))
        settle(runtime, lambda: all(runtime.ledger.execution(t)['state'] == 'waiting' for t in roots))
        assert all(runtime.ledger.approval_wait(t)['kind'] == 'waiting_user' for t in roots)
        assert broker.snapshot()['active'] == 0
        assert len(runtime._futures) == 4 and all(not f.done() for f in runtime._futures.values())
        assert all(engine.original_protocol_alive(t) for t in roots)
        fifth = admit(runtime, 'independent fifth', 'fifth')
        settle(runtime, lambda: runtime.ledger.execution(fifth)['state'] == 'completed')
        assert runtime.ledger.execution(fifth)['final_response'] == 'FIFTH_REAL_RESULT'
        assert engine.rows[fifth]['done'].is_set() and engine.rows[fifth]['child'].returncode == 0
        assert all(count <= 4 for task, count in engine.active_observations)
        assert all(engine.original_protocol_alive(t) for t in roots)
    finally:
        engine.cancel_test_residents(roots)
        runtime.close()


def test_recorded_decision_has_zero_response_until_fifo_permit_reacquired(tmp_path):
    runtime, engine, handler, broker = make_capacity_runtime(tmp_path)
    tasks = []
    try:
        waiting = admit(runtime, key='waiting'); tasks.append(waiting)
        settle(runtime, lambda: runtime.ledger.execution(waiting)['state'] == 'waiting')
        ordinary = [admit(runtime, 'hold ordinary', 'hold' + str(i)) for i in range(4)]
        tasks.extend(ordinary)
        settle(runtime, lambda: all(t in engine.rows for t in ordinary))
        key, row = decide(handler, waiting)
        assert row['changed'] and row['state'] == 'confirmed'
        settle(runtime, lambda: broker.snapshot()['resume_waiters'] == 1)
        assert handler.store.delivery(key)['state'] == 'not_sent'
        assert runtime.ledger.approval_wait(waiting)['reason'] == 'decision_recorded_waiting_execution'
        assert not engine.rows[waiting]['response'].is_set()
        newer = [admit(runtime, 'independent fifth', 'new' + str(i)) for i in range(3)]
        tasks.extend(newer)
        engine.rows[ordinary[0]]['gate'].set()
        settle(runtime, lambda: runtime.ledger.execution(waiting)['state'] == 'completed')
        assert engine.rows[waiting]['response'].is_set()
        assert handler.store.delivery(key)['state'] == 'delivered'
        assert len(engine.rows[waiting]['resolutions']) == 1
        assert all(count <= 4 for task, count in engine.active_observations)
    finally:
        engine.cancel_test_residents(tasks)
        runtime.close()


@pytest.mark.parametrize('protocol_stopped', [False, True])
def test_unverified_pause_retains_capacity_and_same_thread_after_adapter_returns(tmp_path, protocol_stopped):
    runtime, engine, handler, broker = make_capacity_runtime(tmp_path)
    engine.unverified_pause = True
    engine.propagate_retained_interruption = True
    tasks = []
    try:
        task = admit(runtime); tasks.append(task)
        settle(runtime, lambda: task in engine.rows and engine.rows[task]['returned_retained'].is_set())
        assert str(engine.errors[task]) == 'approval_pause_unverified'
        assert engine.original_protocol_alive(task)
        assert not engine.rows[task]['response'].is_set()
        assert broker.snapshot()['active'] == 1
        assert task in runtime._futures and not runtime._futures[task].done()
        assert task in runtime._active_threads
        # A cancellation signal alone cannot prove that the actual child stopped.
        engine.rows[task]['cancel'].set()
        runtime.tick()
        assert engine.original_protocol_alive(task)
        assert broker.snapshot()['active'] == 1
        with pytest.raises(TimeoutError):
            runtime._futures[task].result(timeout=.1)
        if protocol_stopped:
            engine.rows[task]['protocol'].close()
            assert engine.rows[task]['protocol']._stopped.is_set()
            assert engine.rows[task]['child'].poll() is None
            runtime.tick()
            assert broker.snapshot()['active'] == 1
            assert task in runtime._futures and not runtime._futures[task].done()
            with pytest.raises(TimeoutError):
                runtime._futures[task].result(timeout=.1)
        same = admit(runtime, 'independent fifth', 'same'); tasks.append(same)
        with runtime.ledger.transaction():
            runtime.ledger.db.execute('UPDATE root_channels SET thread_key=? WHERE task=?',
                (runtime.ledger.root_channel(task)['thread_key'], same))
        fifth = admit(runtime, 'independent fifth', 'fifth'); tasks.append(fifth)
        settle(runtime, lambda: fifth in engine.rows and runtime.ledger.execution(fifth)['state'] == 'completed')
        fifth_future=runtime._futures.get(fifth)
        if fifth_future is not None:fifth_future.result(timeout=2)
        fifth_resident=runtime._residents.get(fifth)
        if fifth_resident is not None:
            fifth_resident.join(timeout=2)
            assert not fifth_resident.is_alive()
        assert runtime.ledger.execution(fifth)['final_response'] == 'FIFTH_REAL_RESULT'
        assert same not in engine.rows and runtime.ledger.job(same)['state'] == 'pending'
        assert broker.snapshot()['active'] == 1
        assert engine.rows[task]['child'].poll() is None
        engine.cancel_test_residents([task])
        settle(runtime, lambda: same in engine.rows and runtime.ledger.execution(same)['state'] == 'completed')
        same_future=runtime._futures.get(same)
        if same_future is not None:same_future.result(timeout=2)
        same_resident=runtime._residents.get(same)
        if same_resident is not None:
            same_resident.join(timeout=2)
            assert not same_resident.is_alive()
        assert not runtime._futures.get(task) or runtime._futures[task].done()
        assert broker.snapshot()['active'] == 0
    finally:
        engine.cancel_test_residents(tasks)
        runtime.close()


def test_completed_same_thread_task_waits_for_its_original_resident_cleanup(tmp_path,monkeypatch):
    from threading import Event,current_thread
    import sys
    module=sys.modules[__name__]
    original_maker=make_capacity_runtime
    host_thread=current_thread()
    entered,release=Event(),Event()
    proof={};captured={'futures':{}}
    def observed_maker(path):
        runtime,engine,handler,broker=original_maker(path)
        captured.update(runtime=runtime,engine=engine,broker=broker)
        original_wait=runtime.approval_recovery.wait_for_retained_processes
        original_launch=runtime._launch_resident
        original_snapshot=broker.snapshot
        def wait_for_cleanup(task,attempt):
            original_wait(task,attempt)
            if runtime.ledger.root_channel(task)['source_message_id']=='om_root_same':
                original_task=next(j['task'] for j in runtime.ledger.jobs()
                    if runtime.ledger.root_channel(j['task'])['source_message_id']=='om_root_1')
                proof.update(task=task,attempt=attempt,execution=runtime.ledger.execution(task)['state'],
                    final_response=runtime.ledger.execution(task)['final_response'],
                    child_exit=engine.rows[task]['child'].poll(),leases=original_snapshot()['active_tasks'],
                    original_task=original_task,original_child_exit=engine.rows[original_task]['child'].poll(),
                    original_future_done=captured['futures'][original_task].done(),
                    stage='retained_check_returned_before_permit_release')
                with runtime._permit_lock:proof['permit_task']=runtime._permits[task].task
                entered.set()
                assert release.wait(3), 'fixture original cleanup boundary was not released'
        def launch(task,attempt,permit,resume_generation=None):
            future=original_launch(task,attempt,permit,resume_generation)
            captured['futures'][task]=future
            if runtime.ledger.root_channel(task)['source_message_id']=='om_root_fifth':captured['fifth']=task
            if runtime.ledger.root_channel(task)['source_message_id']=='om_root_same':
                captured['future']=future
                original_result=future.result
                def wait_original_future(timeout=None):
                    assert entered.wait(2)
                    proof['future_pending_before_cleanup']=not future.done()
                    proof['joined_original_future']=True
                    release.set()
                    return original_result(timeout=timeout)
                future.result=wait_original_future
            return future
        def snapshot():
            value=original_snapshot()
            # Isolate the later same-thread cleanup window from the identical
            # earlier fifth-output race, using that actual worker's Future.
            fifth=captured.get('fifth')
            if (current_thread() is host_thread and fifth in value['active_tasks']
                    and runtime.ledger.execution(fifth)['state']=='completed' and not entered.is_set()):
                proof['fifth_pending_sample']=value['active_tasks']
                captured['futures'][fifth].result(timeout=2)
                value=original_snapshot()
            if (current_thread() is host_thread and entered.is_set() and not release.is_set()):
                proof['sampled_before_future_completion']=True
                proof['sampled_leases']=value['active_tasks']
                release.set()  # Cleanup can finish; the old sample still proves its race.
            return value
        runtime.approval_recovery.wait_for_retained_processes=wait_for_cleanup
        runtime._launch_resident=launch;broker.snapshot=snapshot
        return runtime,engine,handler,broker
    monkeypatch.setattr(module,'make_capacity_runtime',observed_maker)
    try:
        try:test_unverified_pause_retains_capacity_and_same_thread_after_adapter_returns(tmp_path,True)
        except AssertionError as exc:
            if proof.get('sampled_before_future_completion'):
                raise AssertionError('completed same-thread worker still owns its exact cleanup lease: '+str(proof)) from exc
            raise
        assert entered.is_set()
        assert proof['execution']=='completed' and proof['final_response']=='FIFTH_REAL_RESULT'
        assert proof['child_exit']==0
        assert proof['original_child_exit'] is not None and proof['original_future_done']
        assert proof['stage']=='retained_check_returned_before_permit_release'
        assert proof['leases']==[proof['task']] and proof['permit_task']==proof['task']
        assert proof['future_pending_before_cleanup'] and proof['joined_original_future']
        assert not proof.get('sampled_before_future_completion',False)
        assert captured['future'].done()
        assert captured['broker'].snapshot()['active']==0
    finally:release.set()
