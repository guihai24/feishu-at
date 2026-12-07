"""Four model rounds, exact leases and FIFO recovery; no native doubles here."""
from dataclasses import replace
from threading import Event, Thread
import importlib.util
import time

import pytest


def broker():
    assert importlib.util.find_spec('collab_probe.run_permits') is not None, 'run permit broker missing'
    from collab_probe.run_permits import RunPermitBroker
    return RunPermitBroker()


def eventually(check):
    end = time.monotonic() + 2
    while time.monotonic() < end:
        if check():
            return
        time.sleep(.005)
    assert check()


def test_only_four_rounds_and_exact_token_can_release():
    b = broker()
    permits = [b.try_acquire(str(i), 'attempt', 0) for i in range(4)]
    assert all(permits)
    assert b.try_acquire('fifth', 'attempt', 0) is None
    assert not b.release(replace(permits[0], task='other'))
    assert not b.release(replace(permits[0], generation=1))
    assert b.release(permits[0])
    assert not b.release(permits[0])
    newer = b.try_acquire('0', 'attempt', 0)
    assert newer.token != permits[0].token
    assert not b.release(permits[0])
    assert b.snapshot()['active'] == 4
    b.close()


def test_recovery_fifo_deduplicates_ticket_and_precedes_new_admission():
    b = broker()
    held = [b.try_acquire(str(i), 'a', 0) for i in range(4)]
    cancel = Event()
    resumed = []
    threads = [Thread(target=lambda: resumed.append(b.reacquire('resident', 'a', 0, cancel_event=cancel))) for _ in range(2)]
    for t in threads:
        t.start()
    eventually(lambda: b.snapshot()['resume_waiters'] == 1)
    assert b.try_acquire('new', 'a', 0) is None
    b.release(held[0])
    for t in threads:
        t.join(2)
    assert len(resumed) == 2 and resumed[0] == resumed[1]
    assert b.snapshot()['active'] == 4
    assert b.snapshot()['resume_waiters'] == 0
    b.close()


def test_cancelled_and_closed_recovery_wake_without_consuming_round():
    b = broker()
    held = [b.try_acquire(str(i), 'a', 0) for i in range(4)]
    cancel, result = Event(), []
    t = Thread(target=lambda: result.append(b.reacquire('waiting', 'a', 0, cancel_event=cancel)))
    t.start()
    eventually(lambda: b.snapshot()['resume_waiters'] == 1)
    cancel.set()
    t.join(1)
    assert result == [None]
    assert b.snapshot()['resume_waiters'] == 0
    stop, stopped = Event(), []
    t = Thread(target=lambda: stopped.append(b.reacquire('other', 'a', 0, cancel_event=stop)))
    t.start()
    eventually(lambda: b.snapshot()['resume_waiters'] == 1)
    b.close()
    t.join(1)
    assert stopped == [None]
    assert b.try_acquire('new', 'a', 0) is None
    assert b.snapshot()['active'] == 4


def test_capacity_cannot_be_increased():
    b = broker()
    from collab_probe.run_permits import RunPermitBroker
    with pytest.raises(ValueError):
        RunPermitBroker(5)
    b.close()
