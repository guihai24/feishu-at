"""Explicit operator entry points. Native Hermes receiver is owned by its plugin."""
import argparse
import json
import logging
import signal
import sys
import threading
import time

from .config import load_config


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


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["check", "serve", "run", "setup-feishu", "init", "doctor", "status", "up"])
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
