"""Reconcile a stopped local runtime, holding its owner lock through backup and abort.

Stop the service and its model processes first. This script never stops services,
retries an unknown send, or generates an agent outcome.
Run from the release root with: python -m scripts.abort_root ...
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import sqlite3

from collab_probe.ledger import Ledger, LedgerError
from collab_probe.operator_abort import abort_root


def reconcile_stopped_runtime(state, scope, root, reason, backup, *, owner_pid=None):
    state, backup = Path(state).absolute(), Path(backup).absolute()
    if owner_pid is not None:
        if type(owner_pid) is not int or owner_pid <= 0:
            raise LedgerError('positive previous owner PID required')
        try:
            os.kill(owner_pid, 0)
        except ProcessLookupError:
            pass
        else:
            raise LedgerError('previous owner process is still running')
    database = state / 'ledger.sqlite3'
    if (state.is_symlink() or not state.is_dir() or state.stat().st_uid != os.getuid()
            or database.is_symlink() or not database.is_file()):
        raise LedgerError('existing owned runtime state required')
    fd = os.open(state / 'owner.lock', os.O_RDWR | os.O_NOFOLLOW)
    with os.fdopen(fd, 'r+') as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Exclusive creation preserves every earlier snapshot, including retries.
        backup_fd = os.open(backup, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        os.close(backup_fd)
        with sqlite3.connect(database.as_uri() + '?mode=rw', uri=True) as source:
            with sqlite3.connect(backup) as destination:
                source.backup(destination)
                if destination.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                    raise LedgerError('backup integrity check failed')
        with Ledger(database) as ledger:
            result = abort_root(ledger, scope, root, reason, owner_stopped=True)
        return dict(result, backup=str(backup))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('state', 'scope', 'root', 'reason', 'backup'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--owner-pid', type=int, required=True)
    args = parser.parse_args(argv)
    try:
        result = reconcile_stopped_runtime(args.state, args.scope, args.root, args.reason,
                                          args.backup, owner_pid=args.owner_pid)
    except Exception as exc:
        print(json.dumps({'error': type(exc).__name__}))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
