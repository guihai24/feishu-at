"""Small local CLI for Muse's trusted worker and bearer-authorized task helpers."""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import tomllib

from .muse_adapter import MuseAdapter
from .muse_api import FeishuMessageAPI
from .roster import Endpoint
from .transport import FeishuSender


def load_config(path):
    path = Path(path).resolve()
    config = tomllib.loads(path.read_text())
    agent, peers = config["agent"], config["peers"]
    if set(config) != {"agent", "peers"} or set(agent) - {
            "name", "app_id", "chat_id", "state_file", "app_id_env", "app_secret_env", "lease_seconds", "feedback_enabled", "allowed_users", "acceptance_enabled", "notification_enabled", "confirmation_enabled", "decision_channels_enabled"}:
        raise ValueError("unsupported configuration keys")
    if any(set(peer) != {"app_id", "open_id"} for peer in peers.values()):
        raise ValueError("peer needs application and native open_id")
    if any(not isinstance(p["open_id"], str) or not p["open_id"].startswith("ou_") for p in peers.values()):
        raise ValueError("application-scoped open_id required")
    endpoint = Endpoint(agent["name"], agent["app_id"], agent["chat_id"],
                        {name: peer["open_id"] for name, peer in peers.items()})
    env_names = (agent["app_id_env"], agent["app_secret_env"])
    if any(not isinstance(n, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", n) for n in env_names):
        raise ValueError("credential environment variable names required")
    state = Path(agent["state_file"]).expanduser()
    if not state.is_absolute():
        state = path.parent / state
    return endpoint, {name: peer["app_id"] for name, peer in peers.items()}, state, env_names, agent.get("lease_seconds", 900)


def load_feedback_config(path):
    agent = tomllib.loads(Path(path).read_text())['agent']
    enabled, users = agent.get('feedback_enabled', False), agent.get('allowed_users', [])
    if type(enabled) is not bool:
        raise ValueError('feedback_enabled must be bool')
    if not isinstance(users, list) or any(not isinstance(u, str) or not u.startswith('ou_')
                                         or len(u) <= 3 for u in users):
        raise ValueError('application-scoped human open IDs required')
    return enabled, frozenset(users)


def load_acceptance_config(path):
    enabled = tomllib.loads(Path(path).read_text())['agent'].get('acceptance_enabled', False)
    if type(enabled) is not bool:
        raise ValueError('acceptance_enabled must be bool')
    return enabled


def load_notification_config(path):
    enabled = tomllib.loads(Path(path).read_text())['agent'].get('notification_enabled', False)
    if type(enabled) is not bool:
        raise ValueError('notification_enabled must be bool')
    return enabled


def load_confirmation_config(path):
    enabled = tomllib.loads(Path(path).read_text())['agent'].get('confirmation_enabled', False)
    if type(enabled) is not bool or (enabled and not load_notification_config(path)):
        raise ValueError('confirmation_enabled requires enabled notifications')
    return enabled


def confirmation_command(command, config, endpoint, peers, state, env_names, allowed_users):
    from .confirmation_store import read_confirmation_status
    if command == 'confirmation-status':
        return read_confirmation_status(endpoint,state)
    if not load_confirmation_config(config):
        return {'enabled':False}
    required = {'key','confirmation_message_id'} if command == 'confirmation-record' else {'key'}
    arguments = read_arguments(required)
    from uuid import UUID
    if not isinstance(arguments['key'],str) or str(UUID(arguments['key'])) != arguments['key']:
        raise ValueError('canonical confirmation notification key required')
    if command == 'confirmation-record' and (not isinstance(arguments['confirmation_message_id'],str)
            or not re.fullmatch(r'om_[A-Za-z0-9_]{1,157}',arguments['confirmation_message_id'])):
        raise ValueError('official confirmation message ID required')
    from .ledger import Ledger, LedgerError
    if (not state.exists() or state.is_symlink() or state.stat().st_nlink != 1
            or state.parent.stat().st_mode & 0o077):
        raise LedgerError('existing private regular confirmation state required')
    read_confirmation_status(endpoint,state)
    from .notification_service import NotificationService
    from .confirmation_service import ConfirmationService
    with Ledger(state) as ledger:
        notifications = NotificationService(ledger,endpoint,peers,allowed_users=allowed_users,
                                            confirmation_enabled=True)
        service = ConfirmationService(notifications)
        api = FeishuMessageAPI(endpoint.app_id,sdk_client(endpoint,env_names,timeout=5))
        if command == 'confirmation-record':
            return service.record(api=api,**arguments)
        return service.check(api=api,**arguments)


def notification_command(command, config, endpoint, peers, state, env_names, allowed_users):
    from .notification_store import read_notification_status
    if command == 'notification-status':
        return read_notification_status(endpoint, state)
    if not load_notification_config(config):
        return {'enabled': False}
    from .ledger import Ledger, LedgerError
    from .notification_service import NotificationService
    if command == 'notification-register':
        arguments = read_arguments({'message_id','category','required_action','purpose','impact','reason','risk','risk_basis'})
        NotificationService._disclosure(**{k:v for k,v in arguments.items() if k != 'message_id'})
    elif command == 'notification-reconcile':
        arguments = read_arguments({'key','start_time','end_time'})
    else:
        arguments = {}
    if not state.exists():
        if command == 'notification-flush':
            return None
        raise LedgerError('existing configured runtime required')
    if state.is_symlink() or state.stat().st_nlink != 1 or state.parent.stat().st_mode & 0o077:
        raise LedgerError('private regular notification state required')
    read_notification_status(endpoint, state)  # Validate scope before mutating DDL.
    with Ledger(state) as ledger:
        service = NotificationService(ledger, endpoint, peers, allowed_users=allowed_users,
                                      confirmation_enabled=load_confirmation_config(config))
        if command == 'notification-register':
            api = FeishuMessageAPI(endpoint.app_id, sdk_client(endpoint, env_names, timeout=5))
            return service.register(api=api, **arguments)
        from .notification_transport import FeishuNotificationTransport
        if command == 'notification-flush':
            pending = any(i['state'] == 'pending' for i in service.store.items())
            transport = FeishuNotificationTransport(endpoint, sdk_client(endpoint, env_names, timeout=5)) if pending else None
            return service.flush_one(transport)
        item = service.store.get(arguments['key'])
        if item['state'] not in {'unknown','attempting'}:
            return {'key':item['key'],'state':item['state']}
        return service.reconcile(transport=FeishuNotificationTransport(endpoint,
                                 sdk_client(endpoint,env_names,timeout=5)), **arguments)



def sdk_client(endpoint, env_names, *, timeout=None):
    ident, secret = (os.environ.get(name) for name in env_names)
    if ident != endpoint.app_id or not secret:
        raise ValueError("local application credentials missing or mismatched")
    import lark_oapi as lark
    builder = lark.Client.builder().app_id(ident).app_secret(secret).log_level(lark.LogLevel.ERROR)
    if timeout is not None:
        builder.timeout(timeout)
    return builder.build()


def read_feedback_status(endpoint, state):
    """No schema creation, expiry, recovery or intent mutation in a status query."""
    import sqlite3
    from contextlib import closing
    if not state.exists():
        return {'scope': endpoint.scope, 'items': []}
    with closing(sqlite3.connect(state.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        identity = db.execute('SELECT scope FROM runtime_identity').fetchone()
        if identity is None or identity['scope'] != endpoint.scope:
            raise ValueError('feedback status scope mismatch')
        exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='feedback_items'").fetchone()
        items = [dict(row) for row in db.execute('SELECT * FROM feedback_items ORDER BY rowid')] if exists else []
        return {'scope': endpoint.scope, 'items': items}


def read_arguments(required, optional=()):
    text = sys.stdin.read(32769)
    if len(text.encode()) > 32768:
        raise ValueError("bounded JSON arguments required")
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('duplicate helper argument')
            result[key] = value
        return result
    args = json.loads(text, object_pairs_hook=unique_object)
    if not isinstance(args, dict) or not set(required) <= set(args) or set(args) - set(required) - set(optional):
        raise ValueError("unsupported helper arguments")
    return args


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ingest").add_argument("message_id")
    commands.add_parser("receipt-metadata").add_argument("message_id")
    for name in ("claim", "dispatch", "results", "report", "flush", "status", "feedback-flush", "feedback-status",
                 "describe", "prepare", "activate", "activation-status", "acceptance-sweep",
                 "notification-register", "notification-flush", "notification-status", "notification-reconcile",
                 "confirmation-record", "confirmation-check", "confirmation-status",
                 "decision-register", "decision-flush", "decision-status", "decision-reconcile",
                 "decision-record", "decision-check", "decision-match"):
        commands.add_parser(name)
    abort = commands.add_parser('abort-root')
    abort.add_argument('--root', required=True)
    abort.add_argument('--reason', required=True)
    abort.add_argument('--hook-stopped', action='store_true', required=True)
    commands.add_parser("recover").add_argument("--hook-stopped", action="store_true", required=True)
    args = parser.parse_args(argv)
    try:
        endpoint, peers, state, env_names, lease = load_config(args.config)
        feedback_enabled, allowed_users = load_feedback_config(args.config)
        if args.command.startswith('decision-'):
            from .decision_channel_cli import channel_command
            result = channel_command(args.command, args.config, endpoint, peers, state, env_names, allowed_users)
            print(json.dumps(result, ensure_ascii=False))
            return 0
        if args.command.startswith('confirmation-'):
            result = confirmation_command(args.command,args.config,endpoint,peers,state,env_names,allowed_users)
            print(json.dumps(result,ensure_ascii=False))
            return 0
        if args.command.startswith('notification-'):
            result = notification_command(args.command,args.config,endpoint,peers,state,env_names,allowed_users)
            print(json.dumps(result,ensure_ascii=False))
            return 0
        if args.command == 'feedback-status':
            print(json.dumps(read_feedback_status(endpoint, state), ensure_ascii=False))
            return 0
        if args.command == 'status' and not state.exists():
            # Do not create or scope-bind a new ledger on a read-only status probe.
            print(json.dumps({"scope": endpoint.scope, "tasks": [], "outbox": [], "quarantined": 0}, ensure_ascii=False))
            return 0
        acceptance_enabled = load_acceptance_config(args.config)
        if args.command in {'describe', 'activation-status'}:
            from .muse_receipts import read_description, read_activation_status
            if args.command == 'describe':
                result = read_description(endpoint, peers, state, **read_arguments({'message_id'}))
            else:
                if not acceptance_enabled:
                    raise ValueError('two-phase acceptance is not enabled')
                result = read_activation_status(endpoint, peers, state,
                    **read_arguments({'token', 'message_id', 'body_sha256'}))
            print(json.dumps(result, ensure_ascii=False))
            return 0
        with MuseAdapter(endpoint, peers, state, lease_seconds=lease,
                         feedback_enabled=feedback_enabled, allowed_users=allowed_users,
                         acceptance_enabled=acceptance_enabled) as adapter:
            if args.command == "ingest":
                route = adapter.ingest(args.message_id, FeishuMessageAPI(endpoint.app_id, sdk_client(endpoint, env_names)))
                result = {"route": route}
                if route == "consumed":
                    result["control"] = adapter.receipt_metadata(args.message_id)
            elif args.command == 'prepare':
                result = adapter.prepare_acceptance(**read_arguments({'message_id', 'body_sha256'}))
            elif args.command == 'activate':
                result = adapter.activate_acceptance(**read_arguments({'token', 'message_id', 'body_sha256'}))
            elif args.command == 'acceptance-sweep':
                result = adapter.sweep_acceptances()
            elif args.command == "receipt-metadata":
                result = adapter.receipt_metadata(args.message_id)
            elif args.command == 'feedback-flush':
                result = None
                if feedback_enabled and any(i['state'] == 'pending' for i in adapter.ledger.feedback.items()):
                    from .feedback_transport import FeishuFeedbackTransport
                    transport = FeishuFeedbackTransport(endpoint, sdk_client(endpoint, env_names, timeout=5))
                    result = adapter.feedback_flush_one(transport)
            elif args.command == "flush":
                result = {"message_id": adapter.flush_one(FeishuSender(endpoint.app_id, sdk_client(endpoint, env_names)))}
            elif args.command == "dispatch":
                result = adapter.dispatch(**read_arguments({"token", "target", "body"}))
            elif args.command == "results":
                result = adapter.results(**read_arguments({"token"}))
            elif args.command == "report":
                result = adapter.report(**read_arguments({"token", "body"}, {"kind"}))
            elif args.command == "recover":
                adapter.recover()
                result = adapter.status()
            elif args.command == 'abort-root':
                from .operator_abort import abort_root
                result = abort_root(adapter.ledger, endpoint.scope, args.root, args.reason, owner_stopped=args.hook_stopped)
            else:
                result = getattr(adapter, args.command)()
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception as exc:
        # SDK errors can include credential material or external bodies. Expose
        # only an error category; leave listener input pending on any nonzero exit.
        print(json.dumps({"error": type(exc).__name__}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
