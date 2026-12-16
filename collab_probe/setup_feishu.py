"""Official Feishu one-click bot onboarding and legacy-app permission/callback repair.

Combines lark-oapi's PersonalAgent device-code registration flow with:
- Full bundled scopes (group + DM + read + send)
- Event subscription (`im.message.receive_v1`)
- Interactive card callback (`card.action.trigger`)
- Automatic `/open-apis/bot/v3/info` probing for bot_name and bot_open_id
- Resilient retry on transient TLS/network EOF errors
"""
import json
import os
from pathlib import Path
import sys
import time
from urllib.parse import urlencode

DEFAULT_SCOPES = [
    "im:message:send_as_bot",
    "im:message.p2p_msg:readonly",
    "im:message.group_at_msg:readonly",
    "im:message.group_msg",
    "im:message:readonly",
    "im:message.reactions:write_only",
    "im:resource",
    "im:chat:readonly",
    "im:chat.members:read",
]

DEFAULT_ADDONS = {
    "scopes": {"tenant": DEFAULT_SCOPES},
    "events": {"items": {"tenant": ["im.message.receive_v1"]}},
    "callbacks": {"items": ["card.action.trigger"]},
}


def _post_json_retry(url: str, data: dict, *, max_attempts: int = 5) -> dict:
    import requests

    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = requests.post(
                url,
                data=urlencode(data),
                headers={"Content-Type": "application/x-www-form-urlencoded", "Connection": "close"},
                timeout=15,
            )
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            last_exc = exc
            if attempt == max_attempts:
                raise
            time.sleep(min(2 * attempt, 6))
    raise last_exc


def probe_bot_info(app_id: str, app_secret: str, *, domain: str = "https://open.feishu.cn") -> dict | None:
    """Query /open-apis/bot/v3/info to auto-discover bot_name and bot_open_id."""
    import requests

    try:
        tok = requests.post(
            f"{domain}/open-apis/auth/v3/tenant_access_token/internal",
            json={"app_id": app_id, "app_secret": app_secret},
            headers={"Connection": "close"},
            timeout=10,
        ).json()
        access_token = tok.get("tenant_access_token")
        if not access_token:
            return None
        info = requests.get(
            f"{domain}/open-apis/bot/v3/info",
            headers={"Authorization": f"Bearer {access_token}", "Connection": "close"},
            timeout=10,
        ).json()
        if info.get("code") != 0:
            return None
        bot = info.get("bot") or (info.get("data") or {}).get("bot") or {}
        return {
            "bot_name": bot.get("app_name") or bot.get("bot_name"),
            "bot_open_id": bot.get("open_id"),
        }
    except Exception:
        return None


def _render_qr_terminal(url: str) -> bool:
    try:
        import qrcode  # type: ignore

        qr = qrcode.QRCode()
        qr.add_data(url)
        qr.make(fit=True)
        qr.print_ascii(invert=True)
        return True
    except Exception:
        return False


def write_private_env(path: Path, app_id: str, app_secret: str, *, prefix: str = "FEISHU_") -> None:
    path = Path(path).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    resolved_parent = path.parent.resolve()
    if resolved_parent not in {Path.home().resolve(), Path("/tmp").resolve(), Path("/")}:
        try:
            os.chmod(resolved_parent, 0o700)
        except OSError:
            pass
    tmp = path.with_suffix(path.suffix + ".tmp")
    fd = os.open(tmp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            out.write(f"{prefix}APP_ID={app_id}\n")
            out.write(f"{prefix}APP_SECRET={app_secret}\n")
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def run_setup_feishu(
    *,
    app_id: str | None = None,
    name: str | None = None,
    desc: str | None = None,
    env_out: str | None = None,
    env_prefix: str = "FEISHU_",
    addons: dict | None = None,
    timeout_seconds: int = 600,
    on_url=None,
) -> dict:
    """Run official Feishu PersonalAgent onboarding or idempotent existing-app repair."""
    from lark_oapi.scene.registration import _ENDPOINT, _RegistrationFlow

    app_preset = None
    if app_id is None and (name or desc):
        app_preset = {}
        if name:
            app_preset["name"] = name
        if desc:
            app_preset["desc"] = desc

    flow = _RegistrationFlow(
        on_qr_code=lambda _: None,
        on_status_change=None,
        source="feishu-at",
        domain="https://accounts.feishu.cn",
        lark_domain="https://accounts.larksuite.com",
        app_preset=app_preset,
        addons=addons or DEFAULT_ADDONS,
        app_id=app_id,
    )

    init_res = _post_json_retry(flow._base_url + _ENDPOINT, {"action": "init"})
    if "client_secret" not in (init_res.get("supported_auth_methods") or []):
        raise RuntimeError("Feishu registration environment does not support client_secret auth")

    begin_res = _post_json_retry(
        flow._base_url + _ENDPOINT,
        {
            "action": "begin",
            "archetype": "PersonalAgent",
            "auth_method": "client_secret",
            "request_user_info": "open_id",
        },
    )
    device_code = begin_res.get("device_code")
    if not device_code:
        raise RuntimeError("Feishu registration did not return device_code")

    interval = int(begin_res.get("interval") or 5)
    expire_in = min(int(begin_res.get("expires_in") or 600), int(timeout_seconds))
    url = flow._build_qr_url(begin_res["verification_uri_complete"])

    if callable(on_url):
        on_url(url, expire_in)
    else:
        _render_qr_terminal(url)
        mode_hint = f"修复/补齐已有应用 {app_id} 的私聊与审批卡片回调权限" if app_id else "创建新的飞书协作机器人（自动开通群聊、私聊与审批卡片回调）"
        print(f"\n请用飞书打开以下链接确认（{mode_hint}，{expire_in} 秒内有效）：\n{url}\n", flush=True)

    deadline = time.monotonic() + expire_in
    domain_switched = False
    poll_count = 0
    last_diag = None
    while time.monotonic() < deadline:
        poll_count += 1
        try:
            poll_res = _post_json_retry(flow._base_url + _ENDPOINT, {"action": "poll", "device_code": device_code})
        except Exception as exc:
            diag = f"poll_exception:{type(exc).__name__}:{str(exc)[:160]}"
            if diag != last_diag or poll_count % 12 == 0:
                print(f"[setup-feishu] poll #{poll_count} error: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
                last_diag = diag
            time.sleep(interval)
            continue
        safe_status = (
            f"has_cid={bool(poll_res.get('client_id'))} "
            f"has_csec={bool(poll_res.get('client_secret'))} "
            f"error={poll_res.get('error')!r} "
            f"code={poll_res.get('code')!r} "
            f"brand={((poll_res.get('user_info') or {}).get('tenant_brand'))!r}"
        )
        if safe_status != last_diag or poll_count in (1, 12, 36, 72):
            print(f"[setup-feishu] poll #{poll_count} ({flow._base_url}): {safe_status}", file=sys.stderr, flush=True)
            last_diag = safe_status
        action, result = flow._handle_poll_response(poll_res, domain_switched)
        if action == "success":
            cid = result["client_id"]
            csec = result.get("client_secret")
            user_open_id = (result.get("user_info") or {}).get("open_id") or result.get("open_id")
            if env_out and csec:
                write_private_env(Path(env_out), cid, csec, prefix=env_prefix)
            bot_info = probe_bot_info(cid, csec) if csec else None
            checklist = {
                "preset_scopes": list(DEFAULT_SCOPES),
                "preset_events": ["im.message.receive_v1"],
                "preset_callbacks": ["card.action.trigger"],
                # Verified on real PersonalAgent apps: Feishu pushes these two events by default after
                # scan-to-create, even though they are not part of DEFAULT_ADDONS.
                "platform_default_events": [
                    "im.chat.member.bot.added_v1",
                    "im.message.reaction.created_v1",
                ],
                "manual_events_only_for_manual_apps": [
                    {
                        "event": "im.chat.member.bot.added_v1",
                        "impact_if_missing": "被拉进新群时无法自动发现群 ID 并主动发送进群打招呼（需手动查 /chats 或等首次 @）",
                    },
                    {
                        "event": "im.message.reaction.created_v1",
                        "impact_if_missing": "无法通过表情事件感知同伴 Bot 已贴 OK/Typing 接单 ACK",
                    },
                ],
                "next_command": (
                    f".venv/bin/feishu-at doctor --env-file {env_out} --probe-send"
                    if env_out
                    else ".venv/bin/feishu-at doctor --env-file <你的0600凭据文件> --probe-send"
                ),
            }
            print(
                "\n[setup-feishu 完成体检清单]\n"
                f"  - 已预置权限 ({len(DEFAULT_SCOPES)} 项): 含发消息、群消息(group_msg)、私聊、表情回执、读群列表/成员\n"
                "  - 已预置事件/回调: im.message.receive_v1, card.action.trigger\n"
                "  - 扫码创建后飞书默认还会推送（实测）: im.chat.member.bot.added_v1（进群打招呼）、im.message.reaction.created_v1（感知同伴 OK 表情）\n"
                "  - 仅当你是在开放平台手动建应用、或修复很早以前创建的老应用时，才需手动补开上面两个事件并点击「发布」\n"
                f"  - 下一步自检: {checklist['next_command']}\n",
                file=sys.stderr,
                flush=True,
            )
            return {
                "status": "ok",
                "mode": "repair" if app_id else "create",
                "app_id": cid,
                "user_open_id": user_open_id,
                "bot_name": (bot_info or {}).get("bot_name"),
                "bot_open_id": (bot_info or {}).get("bot_open_id"),
                "env_saved": bool(env_out and csec),
                "post_setup_checklist": checklist,
            }
        if action == "domain_switched":
            domain_switched = True
            continue
        if action == "slow_down":
            interval += 5
        time.sleep(interval)
    raise TimeoutError("Feishu setup timed out waiting for user confirmation")
