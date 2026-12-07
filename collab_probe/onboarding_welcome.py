"""First-boot owner DM onboarding: natural self-introduction, quickstart card, and team discovery."""
import json
import logging
import time
from uuid import NAMESPACE_URL, uuid5

from .node_profile import SafeNodeProfile, collect_safe_node_profile

logger = logging.getLogger(__name__)


def _ensure_notice_table(ledger) -> None:
    with ledger.transaction():
        ledger.db.execute(
            """CREATE TABLE IF NOT EXISTS onboarding_notices (
                key TEXT PRIMARY KEY,
                sent_at REAL NOT NULL,
                detail TEXT NOT NULL DEFAULT ''
            )"""
        )


def _notice_already_recorded(ledger, key: str) -> bool:
    _ensure_notice_table(ledger)
    with ledger._lock:
        row = ledger.db.execute(
            "SELECT 1 FROM onboarding_notices WHERE key=?",
            (key,),
        ).fetchone()
    return row is not None


def _record_notice(ledger, key: str, detail: str = "") -> None:
    _ensure_notice_table(ledger)
    with ledger.transaction():
        ledger.db.execute(
            "INSERT OR IGNORE INTO onboarding_notices(key, sent_at, detail) VALUES (?, ?, ?)",
            (key, time.time(), detail),
        )


def _has_existing_jobs(ledger) -> bool:
    with ledger._lock:
        row = ledger.db.execute("SELECT 1 FROM jobs LIMIT 1").fetchone()
    return row is not None


def _fetch_chat_name(client, chat_id: str | None) -> str | None:
    if client is None or not chat_id or str(chat_id).startswith("oc_REPLACE"):
        return None
    try:
        from lark_oapi.api.im.v1 import GetChatRequest

        req = GetChatRequest.builder().chat_id(chat_id).build()
        resp = client.im.v1.chat.get(req)
        if resp.success() and getattr(resp, "data", None):
            name = (getattr(resp.data, "name", None) or "").strip()
            if name:
                return name
    except Exception:
        return None
    return None


def build_welcome_intro_text(
    *,
    bot_name: str,
    engine: str,
    host_label: str | None = None,
    workspace: str | None = None,
    chat_name: str | None = None,
    bound_peer_names: list[str] | None = None,
    unbound_peer_names: list[str] | None = None,
    profile: SafeNodeProfile | None = None,
    active_model: str | None = None,
) -> str:
    """Compose a warm, informative first-person self-introduction for the owner's DM."""
    prof = profile or collect_safe_node_profile(
        bot_name=bot_name,
        engine=engine,
        workspace=workspace,
        explicit_model=active_model,
        host_name=host_label,
    )
    ws_note = f"当前工作目录：{prof.workspace}" if prof.workspace else "本机通用环境（未限定单一目录）"

    lines = [
        f"你好！我是 {prof.bot_name}，刚刚在 {prof.host_name} 上正式上线，很高兴在飞书里和你见面。",
        "",
        "先简单做个自我介绍，方便你和群里的其他伙伴了解我、给我分工：",
        f"- 引擎与模型：底层由 {prof.engine_label} 驱动，当前使用模型 {prof.active_model}（随时可以发 /model 查看或切换）；",
        f"- 运行环境：{prof.host_name} · {prof.resource_summary()}；{ws_note}；",
        f"- 我能帮你做什么：擅长{prof.capabilities}。所有读操作可直接执行，涉及写文件或敏感命令前会先给你发审批卡片，经你点同意我才会动手；",
    ]
    if chat_name:
        lines.append(
            f"- 群聊协作：我已就位在「{chat_name}」协作群，你可以随时在群里 @ 我做公开自我介绍，或让我和其他 AI 伙伴分工配合。"
        )
    else:
        lines.append(
            "- 群聊协作：把我拉进飞书群后，随时可以 @ 我向大家自我介绍，或让我协调群里其他 AI 伙伴分工配合。"
        )

    bound = [n for n in (bound_peer_names or []) if n]
    unbound = [n for n in (unbound_peer_names or []) if n]
    if unbound:
        preview = "、".join(unbound[:4]) + (f" 等 {len(unbound)} 位" if len(unbound) > 4 else "")
        lines.append("")
        lines.append(
            f"另外，我刚看了一眼协作群，发现群里还有 {preview} 还没和我建立协作绑定。"
            "我把上手速查卡和一键绑定卡片都发在下面了，点一下就能勾上，随时直接回我就行！"
        )
    elif bound:
        preview = "、".join(bound[:4])
        lines.append("")
        lines.append(
            f"我已经和 {preview} 绑定好协作关系了。下面附了一张上手与验收小卡片，照着试两步就能确认一切正常——以后有什么事直接在这里找我就行！"
        )
    else:
        lines.append("")
        lines.append(
            "下面给你准备了一张上手与验收小卡片，照着试两步就能确认一切正常——以后有什么事直接在这里私聊我，或在群里 @ 我就行！"
        )
    return "\n".join(lines)


def build_welcome_quickstart_card(
    *,
    bot_name: str,
    engine: str,
    chat_name: str | None = None,
    chat_id: str | None = None,
    bound_peer_names: list[str] | None = None,
    unbound_peer_count: int = 0,
    profile: SafeNodeProfile | None = None,
) -> dict:
    """Build a concise, scannable Feishu 2.0 onboarding & verification card."""
    prof = profile or collect_safe_node_profile(bot_name=bot_name, engine=engine)
    bound = [n for n in (bound_peer_names or []) if n]
    if bound:
        peer_summary = "、".join(f"`{n}`" for n in bound[:6])
    elif unbound_peer_count > 0:
        peer_summary = f"暂未绑定（已发现 **{unbound_peer_count}** 位群内候选伙伴，见下方卡片一键勾选）"
    else:
        peer_summary = "暂未绑定（后续可在私聊或群里发 `/agents` 添加）"

    group_label = (
        f"「{chat_name}」"
        if chat_name
        else (f"`{chat_id}`" if chat_id and not str(chat_id).startswith("oc_REPLACE") else "暂未绑定群（拉我进群后发 `@我` 即可一键启用）")
    )

    elements = [
        {
            "tag": "markdown",
            "content": (
                f"**当前就绪状态**\n"
                f"- 引擎 / 模型：`{prof.engine_label}` · `{prof.active_model}`\n"
                f"- 运行环境：{prof.host_name}（{prof.resource_summary()}）\n"
                f"- 协作群：{group_label}\n"
                f"- 已绑定伙伴：{peer_summary}"
            ),
        },
        {"tag": "hr"},
        {
            "tag": "markdown",
            "content": (
                "**3 步快速验收（推荐花 1 分钟试一遍）**\n"
                "1. **测私聊对话**：直接在这里回复一句「介绍一下你现在的环境」，确认响应正常。\n"
                "2. **绑协作伙伴**：若下方已弹出群内伙伴卡片，直接点击勾选启用；平时随时发 `/agents` 管理。\n"
                "3. **测群聊协作**：去协作群 `@我` 让我向大家自我介绍，或让我向已绑定伙伴提一个问题。"
            ),
        },
        {"tag": "hr"},
        {
            "tag": "markdown",
            "content": (
                "**常用快捷指令（私聊或群里 @我 均可）**\n"
                "- `/agents` — 绑定/解绑协作伙伴、开关协作群\n"
                "- `/model` — 查看或切换当前底层模型\n"
                "- `/new` — 开启全新对话上下文\n"
                "- `/stop` — 立即中断当前运行中的任务\n"
                "- `/help` — 查看全部指令与排障说明"
            ),
        },
    ]
    return {
        "schema": "2.0",
        "config": {"wide_screen_mode": True},
        "header": {
            "title": {"tag": "plain_text", "content": f"快速上手与验收指引 · {prof.bot_name}"},
            "template": "blue",
        },
        "body": {"elements": elements},
    }


def _send_dm_message(client, *, owner_open_id: str, msg_type: str, content: str, msg_uuid: str) -> str:
    from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody

    req = (
        CreateMessageRequest.builder()
        .receive_id_type("open_id")
        .request_body(
            CreateMessageRequestBody.builder()
            .receive_id(owner_open_id)
            .msg_type(msg_type)
            .content(content)
            .uuid(msg_uuid)
            .build()
        )
        .build()
    )
    resp = None
    for attempt in range(1, 4):
        try:
            resp = client.im.v1.message.create(req)
            break
        except (ConnectionError, TimeoutError, OSError):
            if attempt == 3:
                raise
            time.sleep(attempt)
    if not resp or not resp.success():
        code = getattr(resp, "code", None)
        raise RuntimeError(f"Feishu welcome DM failed msg_type={msg_type} code={code}")
    return getattr(getattr(resp, "data", None), "message_id", "") or ""


def send_first_boot_welcome(
    runtime,
    *,
    client,
    engine: str,
    allowed_users: tuple[str, ...] | list[str],
    dm_enabled: bool = True,
    workspace: str | None = None,
    engine_obj=None,
    skip_if_existing_history: bool = True,
    dm_sender=None,
) -> dict:
    """Send a one-time warm self-introduction + quickstart card (+ unbound team card) to the owner's DM.

    Idempotent per (app_id, owner_open_id). Never raises into the gateway main loop.
    """
    if not dm_enabled:
        return {"status": "skipped_dm_disabled"}

    owners = [
        str(uid).strip()
        for uid in (allowed_users or [])
        if isinstance(uid, str) and str(uid).strip().startswith("ou_")
    ]
    if not owners:
        return {"status": "skipped_no_owner"}

    app_id = runtime.endpoint.app_id
    bot_name = runtime._bot_display_name()
    self_agent = runtime.endpoint.agent
    primary_chat = runtime.endpoint.chat_id

    if callable(getattr(runtime, "group_history_scanner", None)):
        self_oid = runtime.endpoint.bindings.get(self_agent)
        scan_chats = [c["chat_id"] for c in runtime.ledger.list_authorized_chats()[:5]]
        if primary_chat and primary_chat not in scan_chats and not str(primary_chat).startswith("oc_REPLACE"):
            scan_chats.insert(0, primary_chat)
        for scid in scan_chats:
            try:
                for found in runtime.group_history_scanner(scid) or []:
                    runtime.ledger.record_discovered_bot(
                        found["open_id"],
                        display_name=found.get("display_name"),
                        chat_id=found.get("chat_id") or scid,
                        self_open_id=self_oid,
                    )
            except Exception as exc:
                logger.debug("First-boot group bot scan skipped for %s (%s)", scid, type(exc).__name__)

    bindings_rows = runtime.ledger.list_team_bindings(active_only=True)
    discovered_rows = runtime.ledger.list_discovered_bots(exclude_bound=True)
    bound_peer_names = [
        (r.get("display_name") or r["alias"]).strip()
        for r in bindings_rows
        if r.get("alias") != self_agent
    ]
    unbound_peer_names = [
        (r.get("display_name") or r["open_id"]).strip()
        for r in discovered_rows
    ]
    chat_name = _fetch_chat_name(client, primary_chat)
    profile = collect_safe_node_profile(
        bot_name=bot_name,
        engine=engine,
        workspace=workspace,
        engine_obj=engine_obj or getattr(runtime, "engine", None),
    )

    send_fn = dm_sender or (
        lambda oid, mtype, content, uid: _send_dm_message(
            client, owner_open_id=oid, msg_type=mtype, content=content, msg_uuid=uid
        )
    )

    sent_owners: list[str] = []
    skipped_owners: list[str] = []
    for owner in owners[:3]:
        notice_key = f"welcome_dm:{app_id}:{owner}"
        if _notice_already_recorded(runtime.ledger, notice_key):
            skipped_owners.append(owner)
            continue
        if skip_if_existing_history and _has_existing_jobs(runtime.ledger):
            _record_notice(runtime.ledger, notice_key, detail="skipped_existing_history")
            skipped_owners.append(owner)
            continue

        intro_text = build_welcome_intro_text(
            bot_name=bot_name,
            engine=engine,
            workspace=workspace,
            chat_name=chat_name,
            bound_peer_names=bound_peer_names,
            unbound_peer_names=unbound_peer_names,
            profile=profile,
        )
        quickstart_card = build_welcome_quickstart_card(
            bot_name=bot_name,
            engine=engine,
            chat_name=chat_name,
            chat_id=primary_chat,
            bound_peer_names=bound_peer_names,
            unbound_peer_count=len(discovered_rows),
            profile=profile,
        )
        try:
            intro_uuid = str(uuid5(NAMESPACE_URL, f"{app_id}:welcome-intro:{owner}"))
            send_fn(owner, "text", json.dumps({"text": intro_text}, ensure_ascii=False), intro_uuid)

            card_uuid = str(uuid5(NAMESPACE_URL, f"{app_id}:welcome-card:{owner}"))
            send_fn(owner, "interactive", json.dumps(quickstart_card, ensure_ascii=False), card_uuid)

            if discovered_rows:
                from .team_card import build_team_manager_card

                team_card = build_team_manager_card(
                    self_agent=self_agent,
                    bot_name=bot_name,
                    current_chat_id=primary_chat,
                    current_chat_type="p2p",
                    expected_user=owner,
                    bindings=bindings_rows,
                    discovered=discovered_rows,
                    chat_enabled=True,
                    primary_chat_id=primary_chat,
                    authorized_chat_count=len(runtime.ledger.list_authorized_chats()),
                )
                team_uuid = str(uuid5(NAMESPACE_URL, f"{app_id}:welcome-team:{owner}"))
                send_fn(owner, "interactive", json.dumps(team_card, ensure_ascii=False), team_uuid)

            _record_notice(
                runtime.ledger,
                notice_key,
                detail=f"sent:peers={len(bound_peer_names)},discovered={len(discovered_rows)}",
            )
            sent_owners.append(owner)
            logger.info(
                "First-boot welcome DM sent agent=%s owner=%s model=%s discovered_peers=%d",
                self_agent,
                owner,
                profile.active_model,
                len(discovered_rows),
            )
        except Exception as exc:
            logger.warning(
                "First-boot welcome DM failed for agent=%s owner=%s (%s: %s)",
                self_agent,
                owner,
                type(exc).__name__,
                exc,
            )

    return {
        "status": "sent" if sent_owners else "skipped",
        "sent_owners": sent_owners,
        "skipped_owners": skipped_owners,
        "discovered_count": len(discovered_rows),
        "model": profile.active_model,
        "resources": profile.resource_summary(),
    }
