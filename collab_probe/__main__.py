"""Explicit operator entry points. Native Hermes receiver is owned by its plugin."""
import argparse
import json
import logging
import signal
import sys
import threading
import time


def load_config(*args, **kwargs):
    from .config import load_config as _load_config

    return _load_config(*args, **kwargs)


def configure_approval_recovery(runtime, config, engine, sender):
    """Wire approvals before native admission, with no network or model I/O.

    sender is an injected factory taking the new handler and returning its
    card sender; None preserves original-card callbacks without new sending.
    Creating the official SDK client/sender does not send a card.
    The human resolver uses only authenticated persisted source ownership.
    """
    from .approval_card import ApprovalCardHandler
    from .codex_card_runner import CardApprovalBridge
    if engine is not runtime.engine or config.endpoint.app_id != runtime.endpoint.app_id:
        raise ValueError('approval configuration must match runtime engine/application')
    recovery = runtime.approval_recovery
    handler = ApprovalCardHandler(runtime.ledger, runtime.endpoint.app_id, store=recovery.store)
    recovery._handlers.add(handler)
    if sender is None:
        recovery.cold_start(runtime.endpoint.app_id)
        return handler

    def resolve_approver(task_id):
        with runtime.ledger.transaction():
            job = runtime.ledger.db.execute('SELECT * FROM jobs WHERE task=?', (task_id,)).fetchone()
            if not job:
                return None
            root_id = json.loads(job['payload']).get('root_task_id')
            root, channel = runtime.ledger.root(root_id), runtime.ledger.root_channel(root_id)
            guard = recovery.store._guard(task_id)
            if not root or not channel or not guard or not recovery.store._owner_is_active(guard):
                return None
            sources = runtime.ledger.db.execute("""SELECT * FROM approval_human_sources
                WHERE app_id=? AND task_id=? AND root_id=? AND source_kind='human_root'""",
                (runtime.endpoint.app_id, task_id, root_id)).fetchall()
            owners = {source['user_id'] for source in sources
                if source['user_id'] == root['requester'] == guard['expected_user']
                and (guard['app_id'], guard['root_id']) == (source['app_id'], source['root_id'])
                and source['chat_id'] == channel['chat_id']
                and source['message_id'] == channel['source_message_id']
                and source['user_id'] in config.allowed_users
                and source['user_id'] not in runtime.endpoint.bindings.values()}
            return next(iter(owners)) if len(owners) == 1 else None

    bot_open_ids = set(runtime.endpoint.bindings.values())
    single_owners = [
        u for u in config.allowed_users
        if isinstance(u, str) and u.startswith("ou_") and u not in bot_open_ids
    ]
    peer_owner_open_id = single_owners[0] if len(single_owners) == 1 else None
    bridge = CardApprovalBridge(sender(handler), handler, resolve_approver,
        allowed_roots=(config.workspace,) if config.workspace is not None else None,
        strict_workspace_fence=config.strict_workspace_fence,
        agent_name=config.display_name or runtime.endpoint.agent,
        peer_owner_open_id=peer_owner_open_id)
    bridge.approval_recovery = recovery
    if hasattr(engine, 'configure_approval_bridge'):
        engine.configure_approval_bridge(bridge, recovery)
    else:
        engine.approval_bridge = bridge
        engine.approval_recovery = recovery
    recovery.cold_start(runtime.endpoint.app_id)
    return handler


def _run_bridge_cli(argv: list[str]) -> int:
    """Subcommand dispatcher for `feishu-at bridge ...` (transport-only L1 bridge).

    Client subcommands import ONLY `bridge_client` (pure Python stdlib, <100ms cold start).
    Heavy server/SDK modules are lazy-loaded only for `serve` / `selftest-fixtures` / `render-systemd`.
    """
    from pathlib import Path
    from .bridge_client import BridgeClient, DEFAULT_BRIDGE_HOST, DEFAULT_BRIDGE_PORT

    default_retention_hours = 24.0
    default_stale_seconds = 1800.0

    bp = argparse.ArgumentParser(prog="feishu-at bridge", description="Transport-only L1 Feishu bridge daemon & thin CLI")
    sub = bp.add_subparsers(dest="bridge_cmd", required=True)

    def _add_client_args(p: argparse.ArgumentParser) -> None:
        p.add_argument("--state-dir", help="bridge state dir containing bridge.addr and bridge.token")
        p.add_argument("--url", help="explicit bridge base URL (e.g. http://127.0.0.1:18790)")
        p.add_argument("--token-file", help="explicit 0600 bridge.token file path")

    p_serve = sub.add_parser("serve", help="run resident Feishu WS + loopback HTTP bridge daemon")
    p_serve.add_argument("--env-file", required=True, help="0600 credential env file containing APP_ID/APP_SECRET")
    p_serve.add_argument("--env-prefix", default="FEISHU_", help="credential key prefix (default FEISHU_)")
    p_serve.add_argument("--state-dir", required=True, help="0700 bridge state directory (bridge.db, bridge.token, bridge.lock)")
    p_serve.add_argument("--host", default=DEFAULT_BRIDGE_HOST, help="loopback bind host (127.0.0.1, localhost, or ::1 ONLY)")
    p_serve.add_argument("--port", type=int, default=DEFAULT_BRIDGE_PORT, help=f"TCP port (default {DEFAULT_BRIDGE_PORT}; 0 for ephemeral)")
    p_serve.add_argument("--retention-hours", type=float, default=default_retention_hours, help="retention TTL in hours (default 24)")
    p_serve.add_argument("--stale-seconds", type=float, default=default_stale_seconds, help="event age threshold for stale=true flag (default 1800)")
    p_serve.add_argument("--max-disconnect-seconds", type=float, default=300.0, help="exit for supervisor restart if WS stays disconnected longer than N seconds (default 300; 0 disables)")
    p_serve.add_argument("--webhook-url", help="optional best-effort push webhook URL (SQLite /events remains primary)")
    p_serve.add_argument("--media-root", action="append", dest="media_roots", help="allowed local root directory for bridge send --file (repeatable)")
    p_serve.add_argument("--backfill-window-seconds", type=float, default=600.0, help="reconnect missed-message backfill lookback window in seconds (default 600; 0 disables)")
    p_serve.add_argument("--seed-chat-id", action="append", dest="seed_chat_ids", help="seed p2p/group chat_id for cold-start reconnect backfill (repeatable)")

    p_health = sub.add_parser("health", help="fetch bridge health snapshot")
    _add_client_args(p_health)

    p_audit = sub.add_parser("audit", help="summarize recent events, claims, reactions, latencies, and group relay budgets")
    _add_client_args(p_audit)
    p_audit.add_argument("--minutes", type=float, default=60.0, help="lookback window in minutes (default 60)")
    p_audit.add_argument("--relay-limit", type=int, default=10, help="group relay budget cap for display (default 10)")
    p_audit.add_argument("--limit", type=int, default=30, help="max recent message items (default 30)")
    p_audit.add_argument("--json", dest="as_json", action="store_true", help="output machine-readable JSON")

    p_events = sub.add_parser("events", help="pull / long-poll inbound events from bridge")
    _add_client_args(p_events)
    p_events.add_argument("--since-id", type=int, default=0)
    p_events.add_argument("--limit", type=int, default=50)
    p_events.add_argument("--wait-seconds", type=float, default=0.0)

    p_claim = sub.add_parser("claim", help="atomically claim a message_id")
    _add_client_args(p_claim)
    p_claim.add_argument("--message-id", required=True)
    p_claim.add_argument("--decision", required=True, choices=["fast", "escalated", "silent", "blocked"])
    p_claim.add_argument("--owner")
    p_claim.add_argument("--reason")
    p_claim.add_argument("--extra", help="JSON object stored verbatim with the claim (e.g. chat_id/chat_type/reply_mention_user_id)")
    p_claim.add_argument("--allow-escalate-from", choices=["fast"])

    p_claims = sub.add_parser("claims", help="query a single claim or list open/waiting/stale/cancelled claims")
    _add_client_args(p_claims)
    p_claims.add_argument("--message-id")
    p_claims.add_argument("--state", choices=["open", "waiting", "completed", "cancelled"])
    p_claims.add_argument("--decision", choices=["fast", "escalated", "silent", "blocked"])
    p_claims.add_argument("--stale-seconds", type=float)
    p_claims.add_argument("--expired", action="store_true", help="list waiting claims whose wait_until has expired")
    p_claims.add_argument("--chat-id", help="filter claims associated with a specific chat_id")
    p_claims.add_argument("--limit", type=int, default=100)

    p_wait = sub.add_parser("wait-claim", help="mark an open claim as waiting on a peer reply or approval (skipped by 180s watchdog)")
    _add_client_args(p_wait)
    p_wait.add_argument("--message-id", required=True)
    p_wait.add_argument("--waiting-for", help="peer or approval label (e.g. peer:ou_...)")
    p_wait.add_argument("--wait-timeout", dest="wait_timeout_seconds", type=float, default=900.0, help="wait timeout in seconds (default 900)")
    p_wait.add_argument("--owner")
    p_wait.add_argument("--reason")
    p_wait.add_argument("--extra", help="JSON object merged into claim extra")

    p_resume = sub.add_parser("resume-claim", help="transition a waiting claim back to open")
    _add_client_args(p_resume)
    p_resume.add_argument("--message-id", required=True)
    p_resume.add_argument("--owner")
    p_resume.add_argument("--reason")
    p_resume.add_argument("--extra", help="JSON object merged into claim extra")

    p_cancel = sub.add_parser("cancel-claims", help="cancel open/waiting claims for a chat_id or message_id (blocks further bridge sends with 409)")
    _add_client_args(p_cancel)
    p_cancel.add_argument("--chat-id")
    p_cancel.add_argument("--message-id")
    p_cancel.add_argument("--owner")
    p_cancel.add_argument("--reason", default="human_stop")

    p_complete = sub.add_parser("complete-claim", help="explicitly mark a claim completed")
    _add_client_args(p_complete)
    p_complete.add_argument("--message-id", required=True)
    p_complete.add_argument("--owner")
    p_complete.add_argument("--reason")
    p_complete.add_argument("--sent-message-id", action="append", dest="sent_message_ids")

    p_send = sub.add_parser("send", help="send text or media message through bridge single outbound exit")
    _add_client_args(p_send)
    p_send.add_argument("--chat-id", required=True)
    p_send.add_argument("--text", help="message text (required for post/text; optional caption for media)")
    p_send.add_argument("--file", dest="file_path", help="local file path to upload & send via bridge")
    p_send.add_argument("--cover", dest="cover_path", help="optional cover image path for video (--msg-type media)")
    p_send.add_argument("--duration-ms", type=int, help="optional media/audio duration in milliseconds")
    p_send.add_argument("--msg-type", choices=["post", "text", "image", "media", "file", "audio"])
    p_send.add_argument("--receive-id-type", default="chat_id", choices=["chat_id", "open_id"])
    p_send.add_argument("--reply-to", dest="reply_to_message_id")
    p_send.add_argument("--reply-in-thread", action="store_true")
    p_send.add_argument("--mention", dest="mention_user_id", help="single target open_id (ou_...)")
    p_send.add_argument("--origin-message-id", help="anchor for deterministic reply uuid5 & claim completion")
    p_send.add_argument("--claim-id", help="cancel-gate anchor for peer dispatches (checks cancelled -> 409 without completing claim)")
    p_send.add_argument("--idempotency-key", help="deterministic key for proactive non-reply sends")
    p_send.add_argument("--uuid", help="explicit UUID override")
    p_send.add_argument("--owner")
    p_send.add_argument("--strict-owner", action="store_true")
    p_send.add_argument("--react-done", action="store_true", help="best-effort idempotent DONE reaction on origin/reply message after send succeeds")

    p_react = sub.add_parser("react", help="add idempotent emoji reaction (works in both DM and group)")
    _add_client_args(p_react)
    p_react.add_argument("--message-id", required=True)
    p_react.add_argument("--emoji", required=True)
    p_react.add_argument("--claim-id", help="optional cancel-gate claim_id")

    p_bf = sub.add_parser("backfill", help="trigger bounded missed-message backfill across known p2p DMs and group chats")
    _add_client_args(p_bf)
    p_bf.add_argument("--window-seconds", type=float, help="lookback window in seconds (default bridge configured window)")

    p_card = sub.add_parser("send-card", help="send an interactive Feishu decision card with clickable buttons")
    _add_client_args(p_card)
    p_card.add_argument("--chat-id", required=True)
    p_card.add_argument("--title", required=True)
    p_card.add_argument("--body", required=True)
    p_card.add_argument("--option", action="append", dest="options", required=True, help="button option (repeatable; optional :primary or :danger suffix)")
    p_card.add_argument("--allowed-user", action="append", dest="allowed_users", required=True, help="authorized open_id allowed to click (repeatable)")
    p_card.add_argument("--template", default="blue")
    p_card.add_argument("--ttl-seconds", type=float, default=86400.0)
    p_card.add_argument("--receive-id-type", default="chat_id", choices=["chat_id", "open_id"])
    p_card.add_argument("--reply-to", dest="reply_to_message_id")
    p_card.add_argument("--reply-in-thread", action="store_true")
    p_card.add_argument("--origin-message-id")
    p_card.add_argument("--claim-id")
    p_card.add_argument("--idempotency-key")
    p_card.add_argument("--owner")

    p_rcard = sub.add_parser("resolve-card", help="programmatically mark a pending decision card resolved (e.g. after text fallback)")
    _add_client_args(p_rcard)
    p_rcard.add_argument("--card-id", required=True)
    p_rcard.add_argument("--chosen-label", required=True)
    p_rcard.add_argument("--chosen-value")
    p_rcard.add_argument("--resolved-by", default="host_text")

    p_msgs = sub.add_parser("messages", help="read-only Feishu message or chat history proxy")
    _add_client_args(p_msgs)
    p_msgs.add_argument("--message-id")
    p_msgs.add_argument("--chat-id")
    p_msgs.add_argument("--page-size", type=int, default=20)
    p_msgs.add_argument("--sort-type", default="ByCreateTimeDesc")
    p_msgs.add_argument("--start-time")
    p_msgs.add_argument("--end-time")
    p_msgs.add_argument("--page-token")

    p_media = sub.add_parser("media", help="download Feishu message image/file resource via bridge")
    _add_client_args(p_media)
    p_media.add_argument("--message-id", required=True)
    p_media.add_argument("--file-key", required=True)
    p_media.add_argument("--type", dest="resource_type", default="image", choices=["image", "file"])
    p_media.add_argument("--out", required=True, help="output file path to write downloaded bytes")

    p_chats = sub.add_parser("chats", help="list group chats the bot belongs to (p2p DMs are not returned by Feishu)")
    _add_client_args(p_chats)
    p_chats.add_argument("--page-size", type=int, default=20)
    p_chats.add_argument("--page-token")

    p_members = sub.add_parser("chat-members", help="list human members of a group chat (Feishu excludes bots)")
    _add_client_args(p_members)
    p_members.add_argument("--chat-id", required=True)
    p_members.add_argument("--page-size", type=int, default=50)
    p_members.add_argument("--page-token")

    p_peers = sub.add_parser("peers", help="discover group humans and peer bots (history mentions + WS events, no name-merging)")
    _add_client_args(p_peers)
    p_peers.add_argument("--chat-id", required=True)
    p_peers.add_argument("--page-size", type=int, default=50)
    p_peers.add_argument("--max-pages", type=int, default=1)

    p_fix = sub.add_parser("selftest-fixtures", help="run or export the 11 offline synthetic bridge fixtures")
    p_fix.add_argument("--dump", action="store_true", help="dump raw synthetic fixture JSON instead of running selftest")

    p_unit = sub.add_parser("render-systemd", help="render a ready-to-install systemd unit for `feishu-at bridge serve`")
    p_unit.add_argument("--name", default="muse", help="human-friendly node label (default muse)")
    p_unit.add_argument("--env-file", required=True)
    p_unit.add_argument("--env-prefix", default="FEISHU_")
    p_unit.add_argument("--state-dir", required=True)
    p_unit.add_argument("--host", default=DEFAULT_BRIDGE_HOST)
    p_unit.add_argument("--port", type=int, default=DEFAULT_BRIDGE_PORT)
    p_unit.add_argument("--proxy-env-file")
    p_unit.add_argument("--require-proxy-env", action="store_true", help="omit leading '-' on EnvironmentFile to fail fast when proxy.env is missing")
    p_unit.add_argument("--user-unit", action="store_true", help="render WantedBy=default.target for systemd --user instead of system manager")
    p_unit.add_argument("--tz", default="Asia/Shanghai")
    p_unit.add_argument("--retention-hours", type=float, default=default_retention_hours)
    p_unit.add_argument("--stale-seconds", type=float, default=default_stale_seconds)
    p_unit.add_argument("--webhook-url")

    bargs = bp.parse_args(argv)

    if bargs.bridge_cmd == "serve":
        from .bridge import serve_bridge
        logging.basicConfig(level=logging.INFO)
        return serve_bridge(
            env_file=bargs.env_file,
            state_dir=bargs.state_dir,
            env_prefix=bargs.env_prefix,
            host=bargs.host,
            port=bargs.port,
            retention_hours=bargs.retention_hours,
            stale_seconds=bargs.stale_seconds,
            max_disconnect_seconds=bargs.max_disconnect_seconds,
            webhook_url=bargs.webhook_url,
            allowed_media_roots=bargs.media_roots,
            backfill_window_seconds=bargs.backfill_window_seconds,
            seed_chat_ids=bargs.seed_chat_ids,
        )

    if bargs.bridge_cmd == "selftest-fixtures":
        if bargs.dump:
            from .bridge_fixtures import build_synthetic_bridge_fixtures
            print(json.dumps(build_synthetic_bridge_fixtures(), ensure_ascii=False, indent=2), flush=True)
            return 0
        from .bridge import run_bridge_fixture_selftest
        report = run_bridge_fixture_selftest()
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        return 0 if report["ok"] else 1

    if bargs.bridge_cmd == "render-systemd":
        import os
        from .init_scaffold import render_bridge_systemd_unit
        repo_root = Path(__file__).resolve().parents[1]
        unit_text = render_bridge_systemd_unit(
            name=bargs.name,
            python_exe=Path(os.path.abspath(sys.executable)),
            repo_root=repo_root,
            env_file=Path(bargs.env_file).expanduser().resolve(),
            state_dir=Path(bargs.state_dir).expanduser().resolve(),
            host=bargs.host,
            port=bargs.port,
            env_prefix=bargs.env_prefix,
            tz=bargs.tz,
            proxy_env_file=Path(bargs.proxy_env_file).expanduser().resolve() if bargs.proxy_env_file else None,
            require_proxy_env=bargs.require_proxy_env,
            system_unit=not bargs.user_unit,
            retention_hours=bargs.retention_hours,
            stale_seconds=bargs.stale_seconds,
            webhook_url=bargs.webhook_url,
        )
        print(unit_text, end="", flush=True)
        return 0

    client = BridgeClient(
        state_dir=bargs.state_dir,
        base_url=bargs.url,
        token_file=bargs.token_file,
    )
    try:
        if bargs.bridge_cmd == "health":
            status, data = client.health()
        elif bargs.bridge_cmd == "audit":
            from .bridge_client import format_bridge_audit_text
            status, data = client.audit(
                minutes=bargs.minutes,
                relay_limit=bargs.relay_limit,
                limit=bargs.limit,
            )
            if 200 <= status < 300 and not bargs.as_json:
                print(format_bridge_audit_text(data), flush=True)
                return 0
        elif bargs.bridge_cmd == "events":
            status, data = client.events(
                since_id=bargs.since_id,
                limit=bargs.limit,
                wait_seconds=bargs.wait_seconds,
            )
        elif bargs.bridge_cmd == "claim":
            extra_obj = json.loads(bargs.extra) if bargs.extra else None
            status, data = client.claim(
                message_id=bargs.message_id,
                decision=bargs.decision,
                owner=bargs.owner,
                reason=bargs.reason,
                extra=extra_obj,
                allow_escalate_from=bargs.allow_escalate_from,
            )
        elif bargs.bridge_cmd == "claims":
            if bargs.message_id:
                status, data = client.get_claim(bargs.message_id)
            else:
                status, data = client.list_claims(
                    state=bargs.state,
                    decision=bargs.decision,
                    stale_seconds=bargs.stale_seconds,
                    expired=True if bargs.expired else None,
                    chat_id=bargs.chat_id,
                    limit=bargs.limit,
                )
        elif bargs.bridge_cmd == "wait-claim":
            extra_obj = json.loads(bargs.extra) if bargs.extra else None
            status, data = client.wait_claim(
                bargs.message_id,
                waiting_for=bargs.waiting_for,
                wait_timeout_seconds=bargs.wait_timeout_seconds,
                owner=bargs.owner,
                reason=bargs.reason,
                extra=extra_obj,
            )
        elif bargs.bridge_cmd == "resume-claim":
            extra_obj = json.loads(bargs.extra) if bargs.extra else None
            status, data = client.resume_claim(
                bargs.message_id,
                owner=bargs.owner,
                reason=bargs.reason,
                extra=extra_obj,
            )
        elif bargs.bridge_cmd == "cancel-claims":
            if not bargs.chat_id and not bargs.message_id:
                bp.error("cancel-claims requires --chat-id or --message-id")
                return 2
            status, data = client.cancel_claims(
                chat_id=bargs.chat_id,
                message_id=bargs.message_id,
                owner=bargs.owner,
                reason=bargs.reason,
            )
        elif bargs.bridge_cmd == "complete-claim":
            status, data = client.complete_claim(
                bargs.message_id,
                sent_message_ids=bargs.sent_message_ids,
                owner=bargs.owner,
                reason=bargs.reason,
            )
        elif bargs.bridge_cmd == "send":
            if not bargs.text and not bargs.file_path:
                bp.error("send requires --text or --file")
                return 2
            status, data = client.send(
                chat_id=bargs.chat_id,
                text=bargs.text,
                msg_type=bargs.msg_type,
                file_path=bargs.file_path,
                cover_path=bargs.cover_path,
                duration_ms=bargs.duration_ms,
                receive_id_type=bargs.receive_id_type,
                reply_to_message_id=bargs.reply_to_message_id,
                reply_in_thread=bargs.reply_in_thread,
                mention_user_id=bargs.mention_user_id,
                origin_message_id=bargs.origin_message_id,
                claim_id=bargs.claim_id,
                idempotency_key=bargs.idempotency_key,
                uuid=bargs.uuid,
                owner=bargs.owner,
                strict_owner=bargs.strict_owner,
                react_done=bargs.react_done,
            )
        elif bargs.bridge_cmd == "react":
            status, data = client.react(
                message_id=bargs.message_id,
                emoji_type=bargs.emoji,
                claim_id=bargs.claim_id,
            )
        elif bargs.bridge_cmd == "backfill":
            status, data = client.backfill(window_seconds=bargs.window_seconds, force=True)
        elif bargs.bridge_cmd == "send-card":
            status, data = client.send_card(
                chat_id=bargs.chat_id,
                title=bargs.title,
                body=bargs.body,
                options=bargs.options,
                allowed_users=bargs.allowed_users,
                template=bargs.template,
                ttl_seconds=bargs.ttl_seconds,
                receive_id_type=bargs.receive_id_type,
                reply_to_message_id=bargs.reply_to_message_id,
                reply_in_thread=bargs.reply_in_thread,
                origin_message_id=bargs.origin_message_id,
                claim_id=bargs.claim_id,
                idempotency_key=bargs.idempotency_key,
                owner=bargs.owner,
            )
        elif bargs.bridge_cmd == "resolve-card":
            status, data = client.resolve_card(
                bargs.card_id,
                chosen_label=bargs.chosen_label,
                chosen_value=bargs.chosen_value,
                resolved_by=bargs.resolved_by,
            )
        elif bargs.bridge_cmd == "messages":
            if bargs.message_id:
                status, data = client.get_message(bargs.message_id)
            elif bargs.chat_id:
                status, data = client.list_messages(
                    chat_id=bargs.chat_id,
                    page_size=bargs.page_size,
                    sort_type=bargs.sort_type,
                    start_time=bargs.start_time,
                    end_time=bargs.end_time,
                    page_token=bargs.page_token,
                )
            else:
                bp.error("messages requires --message-id or --chat-id")
                return 2
        elif bargs.bridge_cmd == "chats":
            status, data = client.list_chats(page_size=bargs.page_size, page_token=bargs.page_token)
        elif bargs.bridge_cmd == "chat-members":
            status, data = client.list_chat_members(
                chat_id=bargs.chat_id,
                page_size=bargs.page_size,
                page_token=bargs.page_token,
            )
        elif bargs.bridge_cmd == "peers":
            status, data = client.list_chat_peers(
                chat_id=bargs.chat_id,
                page_size=bargs.page_size,
                max_pages=bargs.max_pages,
            )
        elif bargs.bridge_cmd == "media":
            status, blob, ctype = client.download_media(
                message_id=bargs.message_id,
                file_key=bargs.file_key,
                resource_type=bargs.resource_type,
            )
            if status == 200:
                out_path = Path(bargs.out).expanduser().resolve()
                out_path.parent.mkdir(parents=True, exist_ok=True)
                out_path.write_bytes(blob)
                print(json.dumps({"ok": True, "path": str(out_path), "bytes": len(blob), "content_type": ctype}, ensure_ascii=False), flush=True)
                return 0
            print(blob.decode("utf-8", errors="replace"), flush=True)
            return 1
        else:
            bp.error(f"unknown bridge subcommand: {bargs.bridge_cmd}")
            return 2

        print(json.dumps(data, ensure_ascii=False, indent=2), flush=True)
        return 0 if 200 <= status < 300 else 1
    finally:
        client.close()


def main():
    if len(sys.argv) >= 2 and sys.argv[1] == "bridge":
        return _run_bridge_cli(sys.argv[2:])
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["check", "serve", "run", "setup-feishu", "init", "doctor", "status", "up", "bridge"])
    parser.add_argument("--config")
    parser.add_argument("--agent")
    parser.add_argument("--receiver-owner", action="store_true", help="assert previous receiver stopped; own sole SDK connection")
    parser.add_argument("--interactive-approvals", action="store_true", help="enable live Feishu interactive approval cards for Codex commands")
    parser.add_argument("--prompt")
    parser.add_argument("--app-id", help="existing Feishu app_id to repair/add missing permissions and card callbacks, or bind in init")
    parser.add_argument("--name", help="display name when creating a new Feishu bot or initializing config")
    parser.add_argument("--desc", help="description when creating a new Feishu bot")
    parser.add_argument("--env-out", help="optional 0600 env file path to save new bot credentials")
    parser.add_argument("--env-file", help="0600 credential env file path for standalone `doctor`")
    parser.add_argument("--env-prefix", default="FEISHU_", help="credential key prefix (default FEISHU_)")
    parser.add_argument("--timeout", type=int, default=600, help="setup-feishu confirmation timeout in seconds")
    parser.add_argument("--engine", choices=["codex", "agy", "claude"], help="backend engine for init (default inferred from --agent)")
    parser.add_argument("--chat-id", help="primary Feishu group chat_id (oc_...) for init or doctor")
    parser.add_argument("--self-open-id", help="bot open_id (ou_...) in its own app scope for init")
    parser.add_argument("--owner-open-id", help="human owner open_id (ou_...) in this app scope for init")
    parser.add_argument("--state-dir", help="private 0700 state directory for init")
    parser.add_argument("--workspace", help="optional workspace directory fence for init")
    parser.add_argument("--service", choices=["auto", "launchd", "systemd", "none"], default="auto", help="daemon service template for init")
    parser.add_argument("--force", action="store_true", help="allow init to overwrite an existing runtime.toml")
    parser.add_argument("--probe-send", action="store_true", help="opt-in live send + OK reaction + quote-reply probe (auto-recalled) for doctor")
    parser.add_argument("--wait-scopes", action="store_true", help="poll doctor with fresh tokens until 99991672 missing scopes take effect")
    parser.add_argument("--wait-timeout", type=int, default=None, help="max seconds to wait under --wait-scopes (default 180; requires --wait-scopes)")
    parser.add_argument("--json", dest="as_json", action="store_true", help="output machine-readable JSON for doctor/status")
    parser.add_argument("--dry-run", action="store_true", help="preview daemon installation without modifying or starting system services")
    args = parser.parse_args()
    if args.wait_timeout is not None and not args.wait_scopes:
        parser.error("--wait-timeout requires --wait-scopes")
    if args.command == "doctor":
        from .doctor import format_doctor_report, run_doctor, run_doctor_wait_scopes
        doc_kwargs = dict(
            config_path=args.config,
            agent=args.agent,
            env_file=args.env_file,
            env_prefix=args.env_prefix,
            chat_id=args.chat_id,
            probe_send=args.probe_send,
        )
        wait_timeout = 180 if args.wait_timeout is None else args.wait_timeout
        report = (
            run_doctor_wait_scopes(wait_timeout=wait_timeout, **doc_kwargs)
            if args.wait_scopes
            else run_doctor(**doc_kwargs)
        )
        if args.as_json:
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        else:
            print(format_doctor_report(report), flush=True)
        if (report.get("wait_scopes") or {}).get("timed_out"):
            return 2
        return 0 if report["ok"] else 1
    if args.command == "status":
        if not args.config or not args.agent:
            parser.error("status requires --config and --agent")
        from .health import format_status_text, inspect_gateway_status
        info = inspect_gateway_status(args.config, args.agent)
        if args.as_json:
            print(json.dumps(info, ensure_ascii=False, indent=2), flush=True)
        else:
            print(format_status_text(info), flush=True)
        return 0 if info["alive"] and info["ws_connected"] else 1
    if args.command == "up":
        if not args.config or not args.agent:
            parser.error("up requires --config and --agent")
        from .health import install_and_start_service
        result = install_and_start_service(args.config, args.agent, dry_run=args.dry_run)
        print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
        return 0
    if args.command == "setup-feishu":
        from .setup_feishu import run_setup_feishu
        result = run_setup_feishu(
            app_id=args.app_id,
            name=args.name,
            desc=args.desc,
            env_out=args.env_out,
            env_prefix=args.env_prefix,
            timeout_seconds=args.timeout,
        )
        print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
        return 0
    if args.command == "init":
        if not args.agent:
            parser.error("init requires --agent (e.g. --agent codex, --agent claude, or --agent agy)")
        from .init_scaffold import run_init_scaffold
        result = run_init_scaffold(
            agent=args.agent,
            engine=args.engine,
            display_name=args.name,
            app_id=args.app_id,
            chat_id=args.chat_id,
            self_open_id=args.self_open_id,
            owner_open_id=args.owner_open_id,
            state_dir=args.state_dir,
            credential_file=args.env_out,
            credential_prefix=args.env_prefix,
            workspace=args.workspace,
            config_out=args.config,
            service=args.service,
            force=args.force,
        )
        print(json.dumps(result, ensure_ascii=False, indent=2), flush=True)
        return 0
    if not args.config or not args.agent:
        parser.error("--config and --agent are required")
    config = load_config(args.config, args.agent)
    if args.command in {"serve", "run"} and (not args.receiver_owner or config.mode != "gateway"):
        parser.error("explicit single receiver ownership is required; native Hermes runs via its plugin")
    if args.command == "check":
        config.credentials()
        print(json.dumps({"agent": args.agent, "scope": config.endpoint.scope, "mode": config.mode,
                          "state": str(config.state), "allowed_user_count": len(config.allowed_users),
                          "credential_reference_valid": True, "receiver_started": False}, ensure_ascii=False))
        return 0
    if args.command == "run" and not args.prompt:
        parser.error("run requires --prompt")
    import lark_oapi as lark
    from .codex_engine import CodexEngine
    from .root_ingress import RootIngress
    from .peer_ack import PeerAckIngress
    from .receiver import FeishuReceiver
    from .runtime import Runtime
    from .transport import FeishuSender
    from .feedback_transport import FeishuFeedbackTransport
    logging.basicConfig(level=logging.INFO)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    use_cards = bool(args.interactive_approvals or config.interactive_approvals)
    if config.engine == "agy":
        from .agy_engine import AgyEngine
        engine = AgyEngine(config.state, workspace=config.workspace)
    elif config.engine == "claude":
        from .claude_engine import ClaudeEngine
        engine = ClaudeEngine(config.state, workspace=config.workspace)
    else:
        engine = CodexEngine(config.state, config.codex_home, workspace=config.workspace)
    is_natural_collab = config.collab_style in {"clean", "natural", "tagged"}
    is_quiet_protocol = config.collab_style == "clean"
    if is_natural_collab:
        engine.decline_unverified_peer_approvals = True
    import contextlib
    bot_label = config.display_name or config.endpoint.agent
    shared_ledger = None
    if is_natural_collab:
        from .shared_ledger import DEFAULT_SHARED_LEDGER_PATH, SharedTaskLedger
        shared_ledger = SharedTaskLedger(DEFAULT_SHARED_LEDGER_PATH)
    with (shared_ledger if shared_ledger is not None else contextlib.nullcontext()), Runtime(
        config.endpoint,
        config.state,
        engine,
        FeishuSender(config.endpoint.app_id, config.client()),
        feedback_transport=(FeishuFeedbackTransport(config.endpoint, config.client(timeout=5))
                            if config.feedback_enabled else None),
        bot_name=bot_label,
        binding_names=config.binding_names,
        natural_collab=is_natural_collab,
        quiet_protocol=is_quiet_protocol,
        shared_ledger=shared_ledger,
    ) as runtime:
        on_card_action = None
        approval_sender = None
        if use_cards:
            from .approval_card import FeishuApprovalCardSender
            approval_sender = lambda handler: FeishuApprovalCardSender(
                config.endpoint.app_id, config.client(timeout=10), handler)
        card_handler = configure_approval_recovery(runtime, config, engine, approval_sender)
        def _on_stop(*_):
            stop.set()
            card_handler.close()
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, _on_stop)
        # Schema/import and real native flags precede catalog probing/receiver.
        from .model_catalog import ModelCatalog
        from .model_card import ModelPickerCardHandler, send_model_picker_card
        from .roundtable_card import RoundtableCardHandler
        from .team_card import TeamCardHandler, scan_group_history_bots
        if config.engine in {"agy", "claude"}:
            model_catalog = ModelCatalog(config.state, fetcher=engine.fetch_models)
        else:
            model_catalog = ModelCatalog(config.codex_home, cli_path=engine.cli_path)
        model_catalog.warm_async()
        runtime.model_catalog = model_catalog
        model_card_client = config.client(timeout=10)
        card_send_fn = lambda cid, card, uid: send_model_picker_card(
            model_card_client, app_id=config.endpoint.app_id, chat_id=cid, card=card, msg_uuid=uid
        )
        runtime.model_picker_sender = card_send_fn
        runtime.team_card_sender = card_send_fn
        runtime.roundtable_card_sender = card_send_fn
        history_scan_client = config.client(timeout=4)
        runtime.group_history_scanner = lambda cid: scan_group_history_bots(
            history_scan_client,
            cid,
            self_open_id=runtime.endpoint.bindings.get(runtime.endpoint.agent),
            excluded_user_ids=config.allowed_users,
        )
        model_picker_handler = ModelPickerCardHandler(
            runtime.ledger,
            config.endpoint.app_id,
            model_catalog,
            bot_name=bot_label,
            default_model_fn=engine.default_model_info,
        )
        team_card_handler = TeamCardHandler(runtime, config.endpoint.app_id, bot_name=bot_label)
        roundtable_card_handler = RoundtableCardHandler(runtime, config.endpoint.app_id, bot_name=bot_label)

        def _dispatch_card_action(data):
            val = getattr(getattr(getattr(data, "event", None), "action", None), "value", None)
            if isinstance(val, dict) and val.get("kind") == "model_picker":
                return model_picker_handler.handle_trigger(data)
            if isinstance(val, dict) and val.get("kind") == "team_manager":
                return team_card_handler.handle_trigger(data)
            if isinstance(val, dict) and val.get("kind") == "roundtable_confirm":
                return roundtable_card_handler.handle_trigger(data)
            if card_handler is not None:
                return card_handler.handle_trigger(data)
            return None
        on_card_action = _dispatch_card_action
        runtime.start_rpc()
        card_patcher = None
        if card_handler is not None:
            from .approval_card import build_consumed_card
            patch_client = config.client(timeout=10)
            def _patch_on_text_reply(row, decision):
                from lark_oapi.api.im.v1 import PatchMessageRequest, PatchMessageRequestBody
                card = build_consumed_card(
                    row["title"],
                    json.loads(row["disclosure"]),
                    decision,
                    operation_key=row["operation_key"],
                )
                req = (
                    PatchMessageRequest.builder()
                    .message_id(row["message_id"])
                    .request_body(
                        PatchMessageRequestBody.builder()
                        .content(json.dumps(card, ensure_ascii=False))
                        .build()
                    )
                    .build()
                )
                patch_client.im.v1.message.patch(req)
            card_patcher = _patch_on_text_reply
        from .media import download_feishu_image, fetch_feishu_quoted_message
        media_client = config.client(timeout=15)
        ingress = RootIngress(
            runtime,
            config.allowed_users,
            allow_dm=config.dm_enabled,
            card_handler=card_handler,
            card_patcher=card_patcher,
            media_downloader=lambda mid, ik: download_feishu_image(
                media_client, message_id=mid, image_key=ik, media_dir=runtime.media_dir
            ),
            message_fetcher=lambda mid: fetch_feishu_quoted_message(media_client, message_id=mid),
            prompt_unauthorized_group=True,
            max_group_relays=getattr(config, "max_group_relays", 10),
        )
        ack_client = config.client(timeout=5)
        log = logging.getLogger("collab_probe.gateway")
        from .health import write_health_snapshot
        health_started_at = time.time()
        health_meta: dict[str, object] = {
            "last_event_at": None,
            "last_message_id": None,
            "last_verdict": None,
        }
        def _write_health(status_val: str, *, ws_connected: bool) -> None:
            try:
                write_health_snapshot(
                    config.state,
                    agent=args.agent,
                    engine=config.engine,
                    app_id=config.endpoint.app_id,
                    status=status_val,
                    ws_connected=ws_connected,
                    started_at=health_started_at,
                    last_event_at=health_meta["last_event_at"],  # type: ignore[arg-type]
                    last_message_id=health_meta["last_message_id"],  # type: ignore[arg-type]
                    last_verdict=health_meta["last_verdict"],  # type: ignore[arg-type]
                )
            except Exception:
                pass
        _write_health("starting", ws_connected=False)
        def receive(data):
            # This object is provided by the authenticated SDK connection itself.
            try:
                raw = json.loads(lark.JSON.marshal(data))
                verdict = ingress.ingest(raw)
                msg = (raw.get("event") or {}).get("message") or {}
                reason = ingress.last_drop_reason if verdict == "ignored" else None
                health_meta["last_event_at"] = time.time()
                health_meta["last_message_id"] = msg.get("message_id")
                health_meta["last_verdict"] = verdict
                _write_health("ready", ws_connected=True)
                log.info(
                    "incoming message_id=%s type=%s verdict=%s%s",
                    msg.get("message_id"),
                    msg.get("message_type"),
                    verdict,
                    f" reason={reason}" if reason else "",
                )
                if verdict == "root" and not config.feedback_enabled:
                    from lark_oapi.api.im.v1 import CreateMessageReactionRequest, CreateMessageReactionRequestBody, Emoji
                    mid = msg["message_id"]
                    req = (
                        CreateMessageReactionRequest.builder()
                        .message_id(mid)
                        .request_body(
                            CreateMessageReactionRequestBody.builder()
                            .reaction_type(Emoji.builder().emoji_type("OK").build())
                            .build()
                        )
                        .build()
                    )
                    for attempt in range(1, 4):
                        try:
                            ack_client.im.v1.message_reaction.create(req)
                            break
                        except Exception:
                            if attempt == 3:
                                log.warning("OK reaction failed for message_id=%s", mid)
                            else:
                                time.sleep(attempt)
            except Exception:
                log.exception("receive callback failed")
        peer_ack = PeerAckIngress(runtime)
        def on_bot_added(data):
            try:
                raw = json.loads(lark.JSON.marshal(data))
                verdict = ingress.handle_bot_added(raw)
                ev = raw.get("event") or {}
                log.info("bot_added chat_id=%s verdict=%s", ev.get("chat_id"), verdict)
            except Exception:
                log.exception("bot_added callback failed")
        app, secret = config.credentials()
        with FeishuReceiver(app, secret, receive, on_card_action=on_card_action,
                            on_reaction_created=peer_ack.receive_sdk,
                            on_bot_added=on_bot_added) as receiver:
            deadline = time.monotonic() + 30
            while not receiver.ready():
                if receiver.failed.is_set() or stop.is_set() or time.monotonic() >= deadline:
                    raise RuntimeError("receiver did not become ready")
                stop.wait(.1)
            log.info("gateway ready agent=%s interactive_approvals=%s", args.agent, use_cards)
            _write_health("ready", ws_connected=True)
            last_heartbeat_mono = time.monotonic()
            if args.command == "serve" and config.dm_enabled and config.allowed_users:
                from .onboarding_welcome import send_first_boot_welcome
                welcome_client = config.client(timeout=10)
                threading.Thread(
                    target=send_first_boot_welcome,
                    args=(runtime,),
                    kwargs={
                        "client": welcome_client,
                        "engine": config.engine,
                        "engine_obj": engine,
                        "allowed_users": config.allowed_users,
                        "dm_enabled": config.dm_enabled,
                        "workspace": str(config.workspace) if config.workspace else None,
                    },
                    name=f"welcome-dm-{args.agent}",
                    daemon=True,
                ).start()
            root = runtime.run_local(args.prompt) if args.command == "run" else None
            if root:
                print(json.dumps({"task_id": root, "state": "pending"}), flush=True)
            try:
                while not stop.is_set():
                    if receiver.failed.is_set():
                        raise RuntimeError("receiver stopped")
                    runtime.tick()
                    now_mono = time.monotonic()
                    if now_mono - last_heartbeat_mono >= 30.0:
                        _write_health("ready", ws_connected=True)
                        last_heartbeat_mono = now_mono
                    if root:
                        job = runtime.ledger.job(root)
                        if job["state"] in {"completed", "unknown"}:
                            print(json.dumps({"task_id": root, "session": job["session"], "state": job["state"],
                                              "final_response": runtime.ledger.execution(root)["final_response"]}, ensure_ascii=False), flush=True)
                            return 0 if job["state"] == "completed" else 1
                    stop.wait(.1)
            finally:
                _write_health("stopped", ws_connected=False)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, KeyError, OSError) as exc:
        print(f"configuration/runtime error ({type(exc).__name__}): {exc}", file=sys.stderr)
        raise SystemExit(2)
