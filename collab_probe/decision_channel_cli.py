"""Default-off main helpers; validate local inputs before SDK or schema effects."""
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import stat
import sys
import tomllib
from uuid import UUID

from .ledger import LedgerError


ARGUMENTS = {
    'decision-register': {'message_id', 'purpose', 'impact', 'reason', 'risk', 'risk_basis'},
    'decision-record': {'key', 'confirmation_message_id'},
    'decision-check': {'key'},
    'decision-match': {'message_id'},
    'decision-reconcile': {'key', 'channel', 'start_time', 'end_time'},
    'decision-flush': set(),
    'decision-status': set(),
}


def load_decision_channel_config(path):
    agent = tomllib.loads(Path(path).read_text())['agent']
    enabled = agent.get('decision_channels_enabled', False)
    if type(enabled) is not bool:
        raise ValueError('decision_channels_enabled must be bool')
    if enabled and any(type(agent.get(name)) is not bool or agent[name] is not True
                       for name in ('notification_enabled', 'confirmation_enabled')):
        raise ValueError('decision channels require enabled notifications and confirmations')
    return enabled


def _arguments(command):
    from .muse_cli import read_arguments
    required = ARGUMENTS[command]
    if not required:
        # These helpers have no caller-controlled arguments, including JSON {}.
        text = sys.stdin.read(32769)
        if len(text.encode()) > 32768 or text.strip():
            raise ValueError('empty decision helper stdin required')
        return {}
    arguments = read_arguments(required)
    for name in ('message_id', 'confirmation_message_id'):
        if name in arguments and (not isinstance(arguments[name], str)
                or not re.fullmatch(r'om_[A-Za-z0-9_]{1,157}', arguments[name])):
            raise ValueError('official decision message ID required')
    if 'key' in arguments:
        key = arguments['key']
        if not isinstance(key, str) or str(UUID(key)) != key:
            raise ValueError('canonical decision key required')
    if command == 'decision-register':
        from .notification_service import NotificationService
        try:
            NotificationService._disclosure('confirmation_required', 'confirm_current',
                **{name: value for name, value in arguments.items() if name != 'message_id'})
        except LedgerError as exc:
            raise ValueError('bounded decision disclosure required') from exc
    if command == 'decision-reconcile':
        start, end = arguments['start_time'], arguments['end_time']
        if (arguments['channel'] not in ('dm', 'group') or type(start) is not int
                or type(end) is not int or start < 0 or end <= start):
            raise ValueError('supported channel and ordered integer time window required')
    return arguments


def _private_state(state):
    if state.is_symlink():
        raise LedgerError('private single-link decision state required')
    if not state.exists():
        return False
    info = state.stat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_mode & 0o077
            or state.parent.stat().st_mode & 0o077):
        raise LedgerError('private single-link decision state required')
    return True


def _preflight(endpoint, peers, state):
    """Validate runtime/roster without DDL; find already registered sent notices."""
    with closing(sqlite3.connect(state.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        tables = {row['name'] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {'runtime_identity', 'muse_identity'} <= tables:
            raise LedgerError('existing configured decision runtime required')
        identity = db.execute('SELECT scope FROM runtime_identity').fetchall()
        bindings = db.execute('SELECT binding FROM muse_identity').fetchall()
        expected = dict(agent=endpoint.agent, scope=endpoint.scope,
                        bindings=dict(endpoint.bindings), apps=dict(peers))
        if (len(identity) != 1 or identity[0]['scope'] != endpoint.scope or len(bindings) != 1
                or json.loads(bindings[0]['binding']) != expected):
            raise LedgerError('configured decision runtime identity mismatch')
        channel_tables = {'decision_channel_operations', 'decision_channel_deliveries', 'decision_channel_decisions'}
        if not channel_tables <= tables:
            return False
        return db.execute("""SELECT 1 FROM decision_channel_deliveries d
            JOIN decision_channel_operations o ON o.key=d.key
            WHERE d.state='sent' AND d.receipt IS NOT NULL AND d.chat_id IS NOT NULL
            LIMIT 1""").fetchone() is not None


def channel_command(command, config, endpoint, peers, state, env_names, allowed_users):
    if command not in ARGUMENTS:
        raise ValueError('supported decision command required')
    enabled = load_decision_channel_config(config)
    if command != 'decision-status' and not enabled:
        return {'enabled': False}
    arguments = _arguments(command)
    state = Path(state)
    exists = _private_state(state)
    if command == 'decision-status':
        from .decision_channel_store import read_channel_status
        return read_channel_status(endpoint, state)
    if not exists:
        if command in ('decision-match', 'decision-flush'):
            return None
        raise LedgerError('existing configured decision runtime required')
    registered = _preflight(endpoint, peers, state)
    if command == 'decision-match' and not registered:
        return None
    from .ledger import Ledger
    from .notification_service import NotificationService
    from .decision_channel_service import DecisionChannelService
    from .decision_channel_transport import FeishuDecisionChannelTransport
    from . import muse_cli
    with Ledger(state) as ledger:
        notifications = NotificationService(ledger, endpoint, peers, allowed_users=allowed_users,
                                            confirmation_enabled=True)
        service = DecisionChannelService(notifications)
        if command == 'decision-flush' and not ledger.db.execute(
                "SELECT 1 FROM decision_channel_deliveries WHERE state IN ('pending','attempting') LIMIT 1").fetchone():
            return None
        client = muse_cli.sdk_client(endpoint, env_names, timeout=5)
        api = muse_cli.FeishuMessageAPI(endpoint.app_id, client)
        if command == 'decision-register':
            return service.register(api=api, **arguments)
        if command == 'decision-record':
            return service.record(api=api, **arguments)
        if command == 'decision-check':
            return service.check(api=api, **arguments)
        if command == 'decision-match':
            return service.match(api=api, **arguments)
        transport = FeishuDecisionChannelTransport(endpoint, client)
        if command == 'decision-flush':
            return service.flush_one(transport, api)
        return service.reconcile(transport=transport, api=api, **arguments)
