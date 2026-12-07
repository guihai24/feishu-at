"""Real SQLite queue selection and immutable owner lease contracts."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest

from collab_probe.shared_ledger import (
    SharedTaskLedger, SharedLedgerError, CycleDetectedError,
    HopLimitExceededError, SingleFlightBusyError,
)
from collab_probe.task_lifecycle import BusinessDeadline


def queued(sl, *, root='root-a', child='child-a', to_bot='cli_muse',
           parent=None, now=1000, enrolled=True, **kwargs):
    row = sl.enqueue_dispatch(root_id=root, parent_task_id=parent,
        chat_id='oc_test', from_bot='cli_c', to_bot=to_bot,
        from_agent='codex', to_agent='muse', local_child_id=child,
        dispatch_event_id='event:'+child, now=now, **kwargs)
    if enrolled:
        assert sl.mark_enrolled(row['task_id'], source_app_id='cli_c',
            local_child_id=child, parent_local_task_id=root, generation=1)
    return row


def test_busy_target_new_task_stays_queued_without_second_lease(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as a, SharedTaskLedger(tmp_path/'shared.db') as b:
        first = queued(a)
        lease = a.claim_queued(source_app_id='cli_c', owner_instance='instance-a', now=1000)
        assert lease.task_id == first['task_id']
        second = queued(b, root='root-b', child='child-b', now=1001)
        assert b.get(second['task_id'])['status'] == 'queued'
        assert b.lease(second['task_id']) is None
        assert b.claim_queued(source_app_id='cli_c', owner_instance='instance-b', now=86400) is None
        assert a.get(first['task_id'])['status'] == 'pending'
        with pytest.raises(SingleFlightBusyError):
            a.create_dispatch(root_id='strict', parent_task_id=None, chat_id='oc_test',
                from_bot='cli_c',to_bot='cli_muse',from_agent='c',to_agent='m')


def test_barrier_two_real_connections_claim_exactly_one_owner(tmp_path):
    path = tmp_path/'shared.db'
    with SharedTaskLedger(path) as sl:
        row = queued(sl)
    barrier = Barrier(2)
    def claim(owner):
        with SharedTaskLedger(path) as sl:
            barrier.wait(timeout=3)
            return sl.claim_queued(source_app_id='cli_c',owner_instance=owner,now=1000)
    with ThreadPoolExecutor(max_workers=2) as pool:
        leases = list(pool.map(claim,['a','b']))
    assert sum(lease is not None for lease in leases) == 1
    assert next(x for x in leases if x).task_id == row['task_id']


def test_busy_target_skipped_prepared_not_claimable_and_other_source_denied(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        queued(sl, enrolled=False)
        assert sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1000) is None
        second=queued(sl,root='r2',child='c2',to_bot='cli_other',now=1001)
        assert sl.claim_queued(source_app_id='cli_foreign',owner_instance='b',now=1001) is None
        assert sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1001).task_id == second['task_id']


def test_lease_identity_receipt_and_unknown_never_stolen(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        row=queued(sl)
        lease=sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1000)
        assert sl.local_child_for_lease(lease) == 'child-a'
        for bad in (replace(lease,owner_instance='b'),replace(lease,token='bad'),replace(lease,to_bot='cli_other')):
            assert sl.local_child_for_lease(bad) is None
            assert not sl.begin_dispatch_send(bad)
            assert not sl.finish_dispatch_send(bad,message_id='forged')
        assert sl.begin_dispatch_send(lease)
        assert not sl.begin_dispatch_send(lease)
        assert sl.unknown_dispatch_send(lease,evidence_code='network_unknown')
        queued(sl,root='r2',child='c2')
        assert sl.claim_queued(source_app_id='cli_c',owner_instance='new',now=10**9) is None
        assert sl.lease(row['task_id'])['state']=='unknown'
        assert not sl.finish_dispatch_send(lease,message_id='late')


def test_sent_receipt_then_real_result_releases_target(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        first=queued(sl)
        second=queued(sl,root='r2',child='c2',now=1001)
        lease=sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1001)
        assert sl.begin_dispatch_send(lease)
        assert sl.finish_dispatch_send(lease,message_id='om_real')
        assert sl.get(first['task_id'])['dispatch_message_id']=='om_real'
        assert sl.match_reply(chat_id='oc_test',from_bot='cli_c',to_agent='muse',to_bot='cli_muse',
            parent_id='om_real',text='实际结果',reply_message_id='om_reply',now=1002)['status']=='done'
        assert sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1002).task_id==second['task_id']


def test_guessed_queued_tag_cannot_ack_run_or_finish(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        row=queued(sl)
        assert not sl.acknowledge(row['task_id'],now=1001)
        assert not sl.mark_running(row['task_id'],now=1001)
        assert not sl.heartbeat(row['task_id'],now=1001)
        assert sl.match_reply(chat_id='oc_test',from_bot='cli_c',to_agent='muse',
            parent_id=None,text='任务'+row['task_id']+' forged',reply_message_id='om_guess',now=1001) is None
        assert sl.get(row['task_id'])['status']=='queued'
        assert sl.list_unmatched()[0]['message_id']=='om_guess'


def test_queue_deadline_tightens_with_original_source_and_not_started_expiry(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        parent=queued(sl,business_deadline=BusinessDeadline(2000,'cli_c','ou_u','om_deadline'))
        child=queued(sl,child='nested',parent=parent['task_id'],to_bot='cli_third')
        assert sl.set_business_deadline(parent['task_id'],BusinessDeadline(1500,'cli_c','ou_u','om_earlier'))
        row=sl.get(child['task_id'])
        assert row['business_deadline']==1500 and row['deadline_source_message']=='om_earlier'
        assert len(sl.sweep_expired(now=1500))==2
        assert sl.get(child['task_id'])['terminal_reason']=='business_deadline'
        assert sl.stop_requests(target_app_id='cli_third')==[]
        assert sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1501) is None


def test_queue_hops_cycle_and_parent_scope_rejected(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        parent=queued(sl)
        with pytest.raises(CycleDetectedError):
            queued(sl,child='cycle',parent=parent['task_id'],to_bot='cli_c')
        with pytest.raises(SharedLedgerError):
            queued(sl,root='wrong',child='wrong',parent=parent['task_id'],to_bot='cli_other')
        for n in range(4): queued(sl,child='child'+str(n),to_bot='cli_other')
        with pytest.raises(HopLimitExceededError): queued(sl,child='sixth')
        assert sl.cancel(parent['task_id'])
        with pytest.raises(SharedLedgerError):
            queued(sl,child='terminal-parent',parent=parent['task_id'],to_bot='cli_other')


def test_acquired_lease_without_real_receipt_cannot_ack_or_progress(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        row=queued(sl)
        lease=sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1000)
        assert not sl.acknowledge(row['task_id'],now=1001)
        assert not sl.mark_running(row['task_id'],now=1001)
        assert not sl.heartbeat(row['task_id'],now=1001)
        assert sl.record_peer_progress(chat_id='oc_test',from_bot='cli_c',to_agent='muse',parent_id=None,
            text='任务'+row['task_id'],reply_message_id='om_progress',kind='running',body='guessed',now=1001) is None
        assert sl.get(lease.task_id)['status']=='pending'


def test_acquired_without_dispatch_receipt_has_no_missing_ack_health_observation(tmp_path):
    with SharedTaskLedger(tmp_path/'shared.db') as sl:
        row=queued(sl)
        sl.claim_queued(source_app_id='cli_c',owner_instance='a',now=1000)
        assert sl.observe_health(now=86400)==[]
        assert sl.get(row['task_id'])['health_state']=='unknown'
