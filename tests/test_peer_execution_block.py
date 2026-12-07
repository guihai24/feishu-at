"""A native technical block must be visible upstream without finishing or replaying work."""
import pytest

from collab_probe.runtime import Runtime
from collab_probe.shared_ledger import SharedTaskLedger, SingleFlightBusyError
from test_execution_wait import peer_assignment
from test_natural_collab import CODEX_EP
from test_runtime import Engine, Sender, settle


def make_runtime(state, shared, engine):
    return Runtime(CODEX_EP, state, engine, Sender(), natural_collab=True, shared_ledger=shared)


@pytest.mark.parametrize('stage', ['prepare', 'run'])
def test_peer_technical_block_is_visible_to_other_connection_and_keeps_dependency(tmp_path, stage):
    calls = []

    class FailingEngine(Engine):
        def prepare(self, task, attempt):
            if stage == 'prepare':
                calls.append('prepare')
                raise TimeoutError('private provider diagnostic')
            return super().prepare(task, attempt)

        def run(self, ctx, prompt):
            calls.append('run')
            raise TimeoutError('private provider diagnostic')

    with SharedTaskLedger(tmp_path / 'shared') as shared, SharedTaskLedger(tmp_path / 'shared') as upstream:
        row, request = peer_assignment(shared)
        with make_runtime(tmp_path / 'worker', shared, FailingEngine()) as runtime:
            task = runtime.run_peer_natural(**request)
            settle(runtime, lambda: runtime.ledger.job(task)['state'] == 'blocked')
            runtime.tick()
            actual = upstream.get(row['task_id'])
            assert actual['status'] == 'blocked'
            assert actual['waiting_reason'] == 'local_execution:TimeoutError'
            assert actual['result_body'] is None and actual['reply_message_id'] is None
            assert actual['terminal_reason'] == '' and actual['business_deadline'] is None
            assert runtime.ledger.execution(task)['final_response'] is None
            assert runtime.sender.sent == []
            with pytest.raises(SingleFlightBusyError):
                upstream.create_dispatch(root_id='new-root', parent_task_id=None, chat_id=CODEX_EP.chat_id,
                    from_bot=row['from_bot'], to_bot=CODEX_EP.app_id,
                    from_agent=row['from_agent'], to_agent=CODEX_EP.agent)
            assert shared.match_reply(chat_id=CODEX_EP.chat_id, from_bot=row['from_bot'],
                to_agent=CODEX_EP.agent, parent_id=request['message_id'], text='actual late result',
                reply_message_id='om_late')['status'] == 'done'
            runtime.tick()
            assert upstream.get(row['task_id'])['status'] == 'done'
        assert calls == [stage]


def test_reopen_reconciles_persisted_peer_block_without_replaying_engine(tmp_path):
    calls = []

    def crash(*args):
        calls.append('run')
        raise TimeoutError('original runtime request lost')

    with SharedTaskLedger(tmp_path / 'shared') as shared:
        row, request = peer_assignment(shared)
        with make_runtime(tmp_path / 'worker', shared, Engine(crash)) as runtime:
            task = runtime.run_peer_natural(**request)
            settle(runtime, lambda: runtime.ledger.job(task)['state'] == 'blocked')
        # Simulate the old producer, or a crash between the two separate commits.
        shared.db.execute("UPDATE shared_tasks SET status='running',waiting_reason='' WHERE task_id=?", (row['task_id'],))
        with make_runtime(tmp_path / 'worker', shared, Engine(crash)) as reopened:
            reopened.tick()
            assert shared.get(row['task_id'])['status'] == 'blocked'
            assert reopened.ledger.execution(task)['state'] == 'blocked'
            assert reopened.sender.sent == []
            before = shared.get(row['task_id'])
            reopened.tick()
            assert shared.get(row['task_id']) == before
        assert calls == ['run']


def test_failed_shared_mirror_preserves_local_block_then_reconciles_on_existing_tick(tmp_path):
    calls = []

    def crash(*args):
        calls.append('run')
        raise TimeoutError('native failure')

    with SharedTaskLedger(tmp_path / 'shared') as shared:
        row, request = peer_assignment(shared)
        shared.db.execute("""CREATE TRIGGER unavailable_block_mirror BEFORE UPDATE ON shared_tasks
            WHEN NEW.status='blocked' BEGIN SELECT RAISE(ABORT, 'test storage unavailable'); END""")
        with make_runtime(tmp_path / 'worker', shared, Engine(crash)) as runtime:
            task = runtime.run_peer_natural(**request)
            settle(runtime, lambda: runtime.ledger.job(task)['state'] == 'blocked')
            assert runtime.ledger.execution(task)['state'] == 'blocked'
            assert shared.get(row['task_id'])['status'] == 'running'
            shared.db.execute('DROP TRIGGER unavailable_block_mirror')
            runtime.tick()
            assert shared.get(row['task_id'])['status'] == 'blocked'
            assert runtime.sender.sent == []
            assert calls == ['run']


@pytest.mark.parametrize('field,value', [('chat_id', 'oc_other'), ('from_bot', 'cli_other'),
    ('to_bot', 'cli_other'), ('root_id', 'foreign-root'), ('dispatch_message_id', 'foreign-message')])
def test_corrupt_shared_link_cannot_block_another_assignment(tmp_path, field, value):
    def crash(*args):
        shared.db.execute('UPDATE shared_tasks SET ' + field + '=? WHERE task_id=?', (value, row['task_id']))
        raise TimeoutError('native failure')

    with SharedTaskLedger(tmp_path / 'shared') as shared:
        row, request = peer_assignment(shared)
        with make_runtime(tmp_path / 'worker', shared, Engine(crash)) as runtime:
            task = runtime.run_peer_natural(**request)
            settle(runtime, lambda: runtime.ledger.job(task)['state'] == 'blocked')
            runtime.tick()
            assert shared.get(row['task_id'])['status'] == 'running'
            assert runtime.sender.sent == []


@pytest.mark.parametrize('terminal', ['cancelled', 'done'])
def test_technical_block_cannot_reopen_shared_terminal(tmp_path, terminal):
    def crash(*args):
        if terminal == 'cancelled':
            shared.cancel(row['task_id'])
        else:
            shared.match_reply(chat_id=CODEX_EP.chat_id, from_bot=row['from_bot'],
                to_agent=CODEX_EP.agent, parent_id=request['message_id'], text='real result',
                reply_message_id='om_result')
        raise TimeoutError('late native failure')

    with SharedTaskLedger(tmp_path / 'shared') as shared:
        row, request = peer_assignment(shared)
        with make_runtime(tmp_path / 'worker', shared, Engine(crash)) as runtime:
            task = runtime.run_peer_natural(**request)
            settle(runtime, lambda: runtime.ledger.job(task)['state'] == 'blocked')
            before = shared.get(row['task_id'])
            runtime.tick()
            assert shared.get(row['task_id']) == before
            assert before['status'] == terminal
            assert runtime.sender.sent == []


def test_tick_after_close_does_not_touch_peer_databases(tmp_path):
    with SharedTaskLedger(tmp_path / 'shared') as shared:
        runtime = make_runtime(tmp_path / 'worker', shared, Engine())
        runtime.close()
        runtime.tick()


@pytest.mark.parametrize('field,value', [('chat_id', 'oc_other'), ('from_bot', 'cli_other'),
    ('to_bot', 'cli_other'), ('root_id', 'foreign-root'), ('dispatch_message_id', 'foreign-message')])
def test_shared_identity_change_after_read_is_not_overwritten(tmp_path, field, value):
    class ChangingShared(SharedTaskLedger):
        armed = False
        def get(self, task_id):
            old = super().get(task_id)
            if self.armed:
                self.armed = False
                self.db.execute('UPDATE shared_tasks SET ' + field + '=? WHERE task_id=?', (value, task_id))
            return old

    def crash(*args):
        shared.armed = True
        raise TimeoutError('native failure')

    with ChangingShared(tmp_path / 'shared') as shared:
        row, request = peer_assignment(shared)
        with make_runtime(tmp_path / 'worker', shared, Engine(crash)) as runtime:
            task = runtime.run_peer_natural(**request)
            settle(runtime, lambda: runtime.ledger.job(task)['state'] == 'blocked')
            runtime.tick()
            assert shared.get(row['task_id'])['status'] == 'running'


@pytest.mark.parametrize('change', ['completed', 'new_attempt'])
def test_stale_execution_snapshot_cannot_block_current_execution(tmp_path, change):
    from threading import Event
    changed = Event()
    class ChangingShared(SharedTaskLedger):
        armed = False
        def get(self, task_id):
            old = super().get(task_id)
            if self.armed:
                self.armed = False
                if change == 'completed':
                    with runtime.ledger.transaction():
                        runtime.ledger.db.execute("UPDATE executions SET state='completed',final_response='actual completed result' WHERE task=?", (task,))
                        runtime.ledger.db.execute("UPDATE jobs SET state='completed' WHERE task=?", (task,))
                else:
                    runtime.ledger.db.execute("UPDATE executions SET attempt='new-attempt',state='bound' WHERE task=?", (task,))
                changed.set()
            return old

    def crash(*args):
        shared.armed = True
        raise TimeoutError('native failure')

    with ChangingShared(tmp_path / 'shared') as shared:
        row, request = peer_assignment(shared)
        with make_runtime(tmp_path / 'worker', shared, Engine(crash)) as runtime:
            task = runtime.run_peer_natural(**request)
            settle(runtime, lambda: changed.is_set() and (task not in runtime._futures or runtime._futures[task].done()))
            runtime.tick()
            assert shared.get(row['task_id'])['status'] == 'running'


def test_control_tick_and_close_share_original_runtime_lock(tmp_path):
    from threading import Event,Thread
    entered,release,closing=Event(),Event(),Event()
    observations,errors=[],[]
    with SharedTaskLedger(tmp_path/'shared') as shared:
        runtime=make_runtime(tmp_path/'worker',shared,Engine())
        original=runtime.task_control.reconcile_source_fences
        def boundary():
            observations.append(runtime._tick_lock._is_owned())
            entered.set();assert release.wait(2)
            # A missing production lock fails the observation without racing sqlite close.
            return original() if observations[-1] else None
        runtime.task_control.reconcile_source_fences=boundary
        def tick():
            try:runtime.tick()
            except BaseException as exc:errors.append(exc)
        def close():
            closing.set();runtime.close()
        ticker=Thread(target=tick);closer=Thread(target=close)
        ticker.start()
        try:
            assert entered.wait(1);closer.start();assert closing.wait(1)
        finally:
            release.set();ticker.join(3)
            if closer.ident:closer.join(3)
            runtime.close()
        assert not ticker.is_alive() and not closer.is_alive()
        assert observations==[True]
        assert errors==[]
