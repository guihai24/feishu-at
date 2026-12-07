"""A foreign shared-ledger sweep must not strand the owning runtime's child."""
import json

import pytest

import collab_probe.shared_ledger as shared_module
from collab_probe.runtime import Runtime, EngineOutput
from collab_probe.shared_ledger import SharedTaskLedger
from collab_probe.task_lifecycle import BusinessDeadline
from test_natural_collab import AGY_EP, CODEX_EP, DispatchingAgyStub, DirectAnswerCodexStub
from test_runtime import Sender, settle


class DeadlineAwareEngine(DispatchingAgyStub):
    def resume(self, context, history, notice):
        result = self.tools.call('collab_results', {'generation':notice['generation'], 'wait_seconds':0}, context)
        self.resumed.append(result)
        control = result['results'][0]
        assert control['source'] == 'host_lifecycle'
        assert control['kind'] == 'timed_out'
        return EngineOutput('已到用户指定截止时间', history)


@pytest.mark.parametrize('sweeper', ['foreign_runtime', 'foreign_reply_matcher'])
def test_owner_reconciles_timeout_committed_by_another_shared_connection(tmp_path, monkeypatch, sweeper):
    clock = [1000.0]
    monkeypatch.setattr(shared_module.time, 'time', lambda: clock[0])
    path = tmp_path / 'shared.sqlite3'
    sender = Sender()
    with (
        SharedTaskLedger(path) as owner_shared,
        SharedTaskLedger(path) as foreign_shared,
        Runtime(AGY_EP, tmp_path / 'agy', DeadlineAwareEngine(), sender,
                natural_collab=True, shared_ledger=owner_shared) as owner,
        Runtime(CODEX_EP, tmp_path / 'codex', DirectAnswerCodexStub(), Sender(),
                natural_collab=True, shared_ledger=foreign_shared) as foreign,
    ):
        root = owner.run_local('请协作', requester='ou_human', message_id='om_human')
        settle(owner, lambda: owner.ledger.execution(root)['state'] == 'waiting')
        row = owner_shared.find_by_dispatch_message('om_1')
        assert row and row['status'] == 'pending'
        assert owner_shared.set_business_deadline(row['task_id'],
            BusinessDeadline(1030.0, AGY_EP.app_id, 'ou_human', 'om_human'))
        clock[0] = 1031.0
        if sweeper == 'foreign_runtime':
            foreign.tick()
        else:
            foreign_shared.match_reply(chat_id='oc_team', from_bot=CODEX_EP.app_id,
                to_agent='agy', parent_id=None, text='unrelated',
                reply_message_id='om_unrelated')
        assert owner_shared.get(row['task_id'])['status'] == 'timed_out'
        assert foreign.ledger.db.execute('SELECT count(*) FROM children').fetchone()[0] == 0

        owner._sweep_shared_timeouts()
        terminal = owner.ledger.db.execute('SELECT terminal FROM children WHERE child=?',
            (row['local_child_id'],)).fetchone()[0]
        assert terminal is None, 'deadline is a host control fact, not a fabricated agent result'
        control = owner.ledger.db.execute('SELECT * FROM local_child_outcomes WHERE child=?',
            (row['local_child_id'],)).fetchone()
        assert control is not None
        assert (control['kind'],control['reason']) == ('timed_out','business_deadline')
        results = json.loads(owner.ledger.batch(root,1)['body'])
        assert results == [{'task_id':row['local_child_id'],'parent_task_id':root,
            'root_task_id':root,'kind':'timed_out','source':'host_lifecycle','reason':'business_deadline'}]
        assert owner_shared.get(row['task_id'])['terminal_reason'] == 'business_deadline'
        settle(owner, lambda: owner.ledger.job(root)['state'] == 'completed')
        assert owner.ledger.execution(root)['final_response'] is not None
        assert len(sender.sent) == 3
        controls=[request for request in sender.sent if request.reply_to_message_id=='om_1']
        assert len(controls)==1
        assert controls[0].mention_id==AGY_EP.bindings['codex']
        assert '停止任务'+row['task_id'] in controls[0].content
        for _ in range(3):
            owner.tick()
        count = owner.ledger.db.execute('SELECT count(*) FROM receipts WHERE message=?',
            ('timeout:' + row['task_id'],)).fetchone()[0]
        assert count == 0
        assert len(sender.sent) == 3
