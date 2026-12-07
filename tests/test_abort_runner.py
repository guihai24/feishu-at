"""A stopped runtime must be exclusively owned and backed up before reconciliation."""
import fcntl
import os
import sqlite3

import pytest

from collab_probe.ledger import Ledger, LedgerError
from test_coordinator import C
from test_operator_abort import waiting


def setup_state(tmp_path):
    state = tmp_path / 'state'
    state.mkdir(mode=0o700)
    (state / 'owner.lock').touch(mode=0o600)
    with Ledger(state / 'ledger.sqlite3') as db:
        waiting(db)
    return state


def run(state, backup, pid=None):
    from scripts.abort_root import reconcile_stopped_runtime
    return reconcile_stopped_runtime(state, C.scope, 'p', 'failed-test', backup,
                                     owner_pid=pid)


def test_runner_saves_consistent_before_state_and_keeps_backup_on_retry(tmp_path):
    state = setup_state(tmp_path)
    backup = tmp_path / 'before.sqlite3'
    result = run(state, backup)
    assert result['state'] == 'operator_aborted'
    with sqlite3.connect(backup) as db:
        assert db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
        assert db.execute("SELECT state FROM jobs WHERE task='p'").fetchone()[0] == 'waiting'
        assert db.execute('SELECT count(*) FROM root_aborts').fetchone()[0] == 0
    assert backup.stat().st_mode & 0o077 == 0
    contents = backup.read_bytes()
    with pytest.raises(FileExistsError):
        run(state, backup)
    assert backup.read_bytes() == contents


@pytest.mark.parametrize('busy', ['owner_lock', 'live_pid'])
def test_runner_refuses_live_owner_before_backup_or_state_change(tmp_path, busy):
    state = setup_state(tmp_path)
    backup = tmp_path / 'before.sqlite3'
    with (state / 'owner.lock').open('r+') as owner:
        if busy == 'owner_lock':
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises((LedgerError, BlockingIOError)):
            run(state, backup, os.getpid() if busy == 'live_pid' else None)
    assert not backup.exists()
    with Ledger(state / 'ledger.sqlite3') as db:
        assert db.job('p')['state'] == 'waiting'


def test_runner_keeps_before_snapshot_when_unknown_delivery_blocks_abort(tmp_path):
    state = setup_state(tmp_path)
    with Ledger(state / 'ledger.sqlite3') as db:
        item = db.claim_outgoing()
        db.unknown_send(item['event_id'])
    backup = tmp_path / 'before.sqlite3'
    with pytest.raises(LedgerError):
        run(state, backup)
    with sqlite3.connect(backup) as db:
        assert db.execute("SELECT count(*) FROM sends WHERE state='unknown'").fetchone()[0] == 1
        assert db.execute("SELECT state FROM jobs WHERE task='p'").fetchone()[0] == 'blocked'
        assert db.execute('SELECT count(*) FROM root_aborts').fetchone()[0] == 0
    with Ledger(state / 'ledger.sqlite3') as db:
        assert db.job('p')['state'] == 'blocked'
        assert db.db.execute("SELECT count(*) FROM execution_blocks WHERE task='p' AND reason='delivery_unknown'").fetchone()[0] == 1
        assert db.db.execute('SELECT count(*) FROM root_aborts').fetchone()[0] == 0
