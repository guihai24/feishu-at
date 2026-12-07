"""Standalone Feishu L1/L2 self-diagnostic (`feishu-at doctor`).

Works for BOTH:
- Bundled L2 gateways (`--config runtime.toml --agent codex`), AND
- External frameworks with their own Feishu channel (`--env-file ~/.hermes/.env --chat-id oc_...`
  or `FEISHU_APP_ID` / `FEISHU_APP_SECRET` in environment variables).

Runs live Feishu REST probes without needing a second bot, extracts missing scopes and
Open Platform authorization deep-links on error 99991672, and auto-recalls any probe
messages sent under `--probe-send`.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import stat
from typing import Any, Callable
from urllib.parse import quote

from .config import load_config
from .feishu_probe import read_env

FEISHU_OPEN_DOMAIN = "https://open.feishu.cn"
_SCOPE_TOKEN_RE = re.compile(r"\b[a-z][a-z0-9_]*:[a-z0-9_.:-]+\b")

ERROR_HINTS: dict[int, str] = {
    99991672: "权限不足：请在飞书开放平台开通缺失权限后，务必「创建版本并点击发布」，随后重启接收进程。",
    230027: "机器人未在目标群中或超出可用范围：请先在飞书客户端将机器人拉入目标协作群，并检查应用可见范围。",
    230001: "消息参数或 receive_id 无效：请确认使用的 open_id（ou_...）来自本 App ID 视角，严禁复制其他 Bot 的 open_id。",
    99991663: "tenant_access_token 无效或过期：请检查 APP_ID / APP_SECRET 是否匹配且未被重置。",
    99991664: "app_access_token 校验失败：请检查 APP_ID / APP_SECRET 配置。",
    10003: "无效应用凭据（app_id / app_secret 不匹配）。",
}


def _default_http_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    json_body: dict[str, Any] | None = None,
    params: dict[str, Any] | None = None,
    timeout: int = 10,
) -> dict[str, Any]:
    import requests

    req_headers = {"Connection": "close"}
    if headers:
        req_headers.update(headers)
    resp = requests.request(
        method,
        url,
        headers=req_headers,
        json=json_body,
        params=params,
        timeout=timeout,
    )
    try:
        data = resp.json()
    except ValueError:
        data = {"code": resp.status_code, "msg": resp.text[:300]}
    if isinstance(data, dict):
        data.setdefault("_http_status", resp.status_code)
    return data


def extract_missing_scopes(payload: dict[str, Any]) -> list[str]:
    """Extract missing Feishu permission scope names from a 99991672 error payload."""
    scopes: list[str] = []
    seen: set[str] = set()

    def _add(scope: str) -> None:
        s = scope.strip().strip("[]'\",")
        if s and ":" in s and not s.startswith("http") and s not in seen:
            seen.add(s)
            scopes.append(s)

    err = payload.get("error")
    if isinstance(err, dict):
        violations = err.get("permission_violations") or []
        if isinstance(violations, list):
            for item in violations:
                if isinstance(item, dict) and isinstance(item.get("subject"), str):
                    _add(item["subject"])
    msg = str(payload.get("msg") or "")
    # Feishu often embeds "[im:chat:readonly, im:chat.members:read]" inside msg.
    bracket_blocks = re.findall(r"\[([^\]]+)\]", msg)
    for block in bracket_blocks:
        for tok in _SCOPE_TOKEN_RE.findall(block):
            _add(tok)
    if not scopes:
        for tok in _SCOPE_TOKEN_RE.findall(msg):
            if tok.startswith(("im:", "contact:", "bitable:", "drive:", "docx:")):
                _add(tok)
    return scopes


def build_permission_auth_url(app_id: str, scopes: list[str]) -> str | None:
    if not app_id or not scopes:
        return None
    query = ",".join(scopes)
    return f"https://open.feishu.cn/app/{quote(app_id, safe='')}/auth?q={quote(query, safe=',:.')}&op_from=feishu-at&token_type=tenant"


def describe_feishu_error(app_id: str, payload: dict[str, Any]) -> dict[str, Any]:
    code = payload.get("code")
    msg = str(payload.get("msg") or "unknown error")
    info: dict[str, Any] = {"code": code, "msg": msg}
    if isinstance(code, int) and code in ERROR_HINTS:
        info["hint"] = ERROR_HINTS[code]
    if code == 99991672:
        missing = extract_missing_scopes(payload)
        if missing:
            info["missing_scopes"] = missing
            info["auth_url"] = build_permission_auth_url(app_id, missing)
        info["requires_republish"] = True
    return info


def _resolve_credentials(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    env_file: str | Path | None = None,
    env_prefix: str = "FEISHU_",
    chat_id: str | None = None,
    environ: dict[str, str] | None = None,
) -> tuple[str, str, str | None, str, list[str]]:
    """Return (app_id, app_secret, resolved_chat_id, source_label, warnings)."""
    warnings: list[str] = []
    if config_path:
        if not agent:
            raise ValueError("--agent is required when --config is provided")
        cfg = load_config(config_path, agent)
        app_id, app_secret = cfg.credentials()
        resolved_chat = chat_id or cfg.endpoint.chat_id
        return app_id, app_secret, resolved_chat, f"config:{cfg.credential_file}", warnings

    if env_file:
        path = Path(env_file).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"credential env file not found: {path}")
        mode = stat.S_IMODE(path.stat().st_mode)
        if mode & 0o077:
            warnings.append(f"凭据文件权限过宽（当前 {oct(mode)}），建议收紧为 0600：chmod 600 {path}")
        values = read_env(path)
        app_id = (values.get(env_prefix + "APP_ID") or "").strip()
        app_secret = (values.get(env_prefix + "APP_SECRET") or "").strip()
        if not app_id or not app_secret:
            raise ValueError(f"missing {env_prefix}APP_ID or {env_prefix}APP_SECRET in {path}")
        return app_id, app_secret, chat_id, f"env_file:{path}", warnings

    env_map = environ if environ is not None else os.environ
    app_id = (env_map.get(env_prefix + "APP_ID") or "").strip()
    app_secret = (env_map.get(env_prefix + "APP_SECRET") or "").strip()
    if not app_id or not app_secret:
        raise ValueError(
            f"provide --config/--agent, --env-file, or set {env_prefix}APP_ID & {env_prefix}APP_SECRET"
        )
    return app_id, app_secret, chat_id, f"env:{env_prefix}*", warnings


def run_doctor(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    env_file: str | Path | None = None,
    env_prefix: str = "FEISHU_",
    chat_id: str | None = None,
    probe_send: bool = False,
    domain: str = FEISHU_OPEN_DOMAIN,
    http_request: Callable[..., dict[str, Any]] | None = None,
    environ: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Run live Feishu diagnostics and return a structured report (no secrets)."""
    req = http_request or _default_http_request
    checks: list[dict[str, Any]] = []
    warnings: list[str] = []

    def _add_check(
        name: str,
        status: str,
        summary: str,
        *,
        required: bool = True,
        details: dict[str, Any] | None = None,
    ) -> None:
        item: dict[str, Any] = {
            "name": name,
            "status": status,  # pass | warn | fail | skip
            "required": required,
            "summary": summary,
        }
        if details:
            item["details"] = details
        checks.append(item)

    try:
        app_id, app_secret, resolved_chat_id, source_label, cred_warnings = _resolve_credentials(
            config_path=config_path,
            agent=agent,
            env_file=env_file,
            env_prefix=env_prefix,
            chat_id=chat_id,
            environ=environ,
        )
        warnings.extend(cred_warnings)
        _add_check(
            "credentials",
            "warn" if cred_warnings else "pass",
            f"已加载凭据（app_id={app_id}，来源={source_label}）",
            details={"app_id": app_id, "source": source_label, "warnings": cred_warnings} if cred_warnings else {"app_id": app_id, "source": source_label},
        )
    except Exception as exc:
        _add_check("credentials", "fail", f"凭据加载失败：{exc}")
        return _finalize_report(None, None, None, chat_id, checks, warnings)

    # 1. Tenant access token
    try:
        tok_res = req(
            "POST",
            f"{domain}/open-apis/auth/v3/tenant_access_token/internal",
            json_body={"app_id": app_id, "app_secret": app_secret},
            timeout=10,
        )
    except Exception as exc:
        _add_check("tenant_token", "fail", f"请求 tenant_access_token 网络异常：{exc}")
        return _finalize_report(app_id, None, None, resolved_chat_id, checks, warnings)

    token = tok_res.get("tenant_access_token") if tok_res.get("code") == 0 else None
    if not token:
        err = describe_feishu_error(app_id, tok_res)
        _add_check("tenant_token", "fail", f"换取 tenant_access_token 失败（code={err.get('code')}）", details=err)
        return _finalize_report(app_id, None, None, resolved_chat_id, checks, warnings)
    _add_check("tenant_token", "pass", "成功换取 tenant_access_token")

    auth_headers = {"Authorization": f"Bearer {token}"}

    # 2. Bot self info
    bot_name: str | None = None
    bot_open_id: str | None = None
    try:
        bot_res = req("GET", f"{domain}/open-apis/bot/v3/info", headers=auth_headers, timeout=10)
        if bot_res.get("code") == 0:
            bot = bot_res.get("bot") or (bot_res.get("data") or {}).get("bot") or {}
            bot_name = bot.get("app_name") or bot.get("bot_name")
            bot_open_id = bot.get("open_id")
            _add_check(
                "bot_info",
                "pass",
                f"机器人身份正常（name={bot_name}，open_id={bot_open_id}）",
                details={"bot_name": bot_name, "bot_open_id": bot_open_id},
            )
        else:
            err = describe_feishu_error(app_id, bot_res)
            _add_check("bot_info", "fail", f"查询 /bot/v3/info 失败（code={err.get('code')}）", details=err)
    except Exception as exc:
        _add_check("bot_info", "fail", f"查询 /bot/v3/info 网络异常：{exc}")

    # 3. Group list & membership check
    chats: list[dict[str, str]] = []
    try:
        chats_res = req(
            "GET",
            f"{domain}/open-apis/im/v1/chats",
            headers=auth_headers,
            params={"page_size": 20},
            timeout=10,
        )
        if chats_res.get("code") == 0:
            raw_items = (chats_res.get("data") or {}).get("items") or []
            chats = [
                {"chat_id": item.get("chat_id", ""), "name": item.get("name", "")}
                for item in raw_items
                if isinstance(item, dict) and item.get("chat_id")
            ]
            chat_ids = {c["chat_id"] for c in chats}
            if resolved_chat_id and resolved_chat_id not in chat_ids:
                _add_check(
                    "chat_list",
                    "fail",
                    f"目标协作群 {resolved_chat_id} 不在机器人所在群列表中（当前共 {len(chats)} 个群）",
                    details={"target_chat_id": resolved_chat_id, "joined_chats": chats},
                )
            else:
                if not resolved_chat_id and len(chats) == 1:
                    resolved_chat_id = chats[0]["chat_id"]
                _add_check(
                    "chat_list",
                    "pass",
                    f"可读群列表（已加入 {len(chats)} 个群"
                    + (f"，目标群 {resolved_chat_id} 已确认）" if resolved_chat_id else "）"),
                    details={"joined_chats": chats},
                )
        else:
            err = describe_feishu_error(app_id, chats_res)
            _add_check("chat_list", "fail", f"读取群列表失败（code={err.get('code')}）", details=err)
    except Exception as exc:
        _add_check("chat_list", "fail", f"读取群列表网络异常：{exc}")

    # 4. Chat members & chat history (require chat_id)
    if not resolved_chat_id:
        _add_check(
            "chat_members",
            "skip",
            "未指定 --chat-id（且机器人所在群不为 1 个），跳过群成员权限检测",
            required=False,
        )
        _add_check(
            "chat_history",
            "skip",
            "未指定 --chat-id，跳过群历史权限检测",
            required=False,
        )
    else:
        try:
            mem_res = req(
                "GET",
                f"{domain}/open-apis/im/v1/chats/{resolved_chat_id}/members",
                headers=auth_headers,
                params={"page_size": 5},
                timeout=10,
            )
            if mem_res.get("code") == 0:
                items = (mem_res.get("data") or {}).get("items") or []
                _add_check(
                    "chat_members",
                    "pass",
                    f"群成员读取正常（返回 {len(items)} 名人类成员；注意飞书此接口不返回机器人，同伴 open_id 请从 WebSocket 入站事件提取）",
                    required=False,
                )
            else:
                err = describe_feishu_error(app_id, mem_res)
                _add_check(
                    "chat_members",
                    "warn",
                    f"群成员读取受限（code={err.get('code')}）",
                    required=False,
                    details=err,
                )
        except Exception as exc:
            _add_check("chat_members", "warn", f"群成员读取异常：{exc}", required=False)

        try:
            hist_res = req(
                "GET",
                f"{domain}/open-apis/im/v1/messages",
                headers=auth_headers,
                params={
                    "container_id_type": "chat",
                    "container_id": resolved_chat_id,
                    "sort_type": "ByCreateTimeDesc",
                    "page_size": 3,
                },
                timeout=10,
            )
            if hist_res.get("code") == 0:
                _add_check("chat_history", "pass", "群历史消息读取正常（im:message:readonly / im:message.group_msg 已就绪）")
            else:
                err = describe_feishu_error(app_id, hist_res)
                _add_check("chat_history", "fail", f"群历史消息读取失败（code={err.get('code')}）", details=err)
        except Exception as exc:
            _add_check("chat_history", "fail", f"群历史消息读取异常：{exc}")

    # 5. Optional self-contained live L1 probe (send -> OK reaction -> quote-reply -> auto-recall both)
    if probe_send:
        if not resolved_chat_id:
            _add_check("live_l1_probe", "fail", "--probe-send 需要提供 --chat-id（oc_...）")
        else:
            _run_live_probe(req, domain, auth_headers, app_id, resolved_chat_id, _add_check)
    else:
        _add_check(
            "live_l1_probe",
            "skip",
            "未开启实发探针；追加 --probe-send 可单机实测发消息 + OK 表情 + 引用回复（测完自动撤回）",
            required=False,
        )

    return _finalize_report(app_id, bot_name, bot_open_id, resolved_chat_id, checks, warnings)


def _run_live_probe(
    req: Callable[..., dict[str, Any]],
    domain: str,
    auth_headers: dict[str, str],
    app_id: str,
    chat_id: str,
    add_check: Callable[..., None],
) -> None:
    created_ids: list[str] = []
    try:
        send_res = req(
            "POST",
            f"{domain}/open-apis/im/v1/messages",
            headers=auth_headers,
            params={"receive_id_type": "chat_id"},
            json_body={
                "receive_id": chat_id,
                "msg_type": "text",
                "content": json.dumps({"text": "[feishu-at doctor] 探针测试消息（将自动撤回）"}, ensure_ascii=False),
            },
            timeout=10,
        )
        if send_res.get("code") != 0:
            err = describe_feishu_error(app_id, send_res)
            add_check("probe_send", "fail", f"探针发送消息失败（code={err.get('code')}）", details=err)
            return
        root_mid = (send_res.get("data") or {}).get("message_id")
        if not root_mid:
            add_check("probe_send", "fail", "探针发送成功但未返回 message_id")
            return
        created_ids.append(root_mid)
        add_check("probe_send", "pass", f"群内发消息正常（message_id={root_mid}）")

        # Probe OK reaction
        react_res = req(
            "POST",
            f"{domain}/open-apis/im/v1/messages/{root_mid}/reactions",
            headers=auth_headers,
            json_body={"reaction_type": {"emoji_type": "OK"}},
            timeout=10,
        )
        if react_res.get("code") == 0:
            add_check("probe_reaction", "pass", "OK 表情回执正常（im:message.reactions:write_only 已就绪）")
        else:
            err = describe_feishu_error(app_id, react_res)
            add_check("probe_reaction", "fail", f"OK 表情回执失败（code={err.get('code')}）", details=err)

        # Probe quote-reply
        reply_res = req(
            "POST",
            f"{domain}/open-apis/im/v1/messages/{root_mid}/reply",
            headers=auth_headers,
            json_body={
                "msg_type": "text",
                "content": json.dumps({"text": "[feishu-at doctor] 引用回复探针（将自动撤回）"}, ensure_ascii=False),
            },
            timeout=10,
        )
        if reply_res.get("code") == 0:
            reply_mid = (reply_res.get("data") or {}).get("message_id")
            if reply_mid:
                created_ids.append(reply_mid)
            add_check("probe_reply", "pass", "引用回复链路正常")
        else:
            err = describe_feishu_error(app_id, reply_res)
            add_check("probe_reply", "fail", f"引用回复失败（code={err.get('code')}）", details=err)
    finally:
        recalled = 0
        for mid in reversed(created_ids):
            try:
                del_res = req("DELETE", f"{domain}/open-apis/im/v1/messages/{mid}", headers=auth_headers, timeout=10)
                if del_res.get("code") == 0:
                    recalled += 1
            except Exception:
                pass
        if created_ids:
            add_check(
                "probe_cleanup",
                "pass" if recalled == len(created_ids) else "warn",
                f"探针消息自动撤回 {recalled}/{len(created_ids)}",
                required=False,
            )


def _finalize_report(
    app_id: str | None,
    bot_name: str | None,
    bot_open_id: str | None,
    chat_id: str | None,
    checks: list[dict[str, Any]],
    warnings: list[str],
) -> dict[str, Any]:
    failed_required = [c for c in checks if c["status"] == "fail" and c.get("required", True)]
    return {
        "ok": len(failed_required) == 0,
        "app_id": app_id,
        "bot_name": bot_name,
        "bot_open_id": bot_open_id,
        "chat_id": chat_id,
        "checks": checks,
        "warnings": warnings,
    }


def format_doctor_report(report: dict[str, Any]) -> str:
    icon = {"pass": "[PASS]", "warn": "[WARN]", "fail": "[FAIL]", "skip": "[SKIP]"}
    lines = ["feishu-at doctor 自检报告"]
    if report.get("app_id"):
        lines.append(
            f"App ID: {report['app_id']}"
            + (f" | Bot: {report.get('bot_name')} ({report.get('bot_open_id')})" if report.get("bot_open_id") else "")
        )
    if report.get("chat_id"):
        lines.append(f"Target Chat: {report['chat_id']}")
    lines.append("-" * 60)
    for c in report.get("checks") or []:
        lines.append(f"{icon.get(c['status'], '[INFO]')} {c['name']}: {c['summary']}")
        details = c.get("details") or {}
        if details.get("missing_scopes"):
            lines.append(f"       缺失权限: {', '.join(details['missing_scopes'])}")
        if details.get("auth_url"):
            lines.append(f"       一键开通链接: {details['auth_url']}")
        if details.get("hint"):
            lines.append(f"       建议操作: {details['hint']}")
    lines.append("-" * 60)
    lines.append("结论: 全部必检项通过 ✅" if report.get("ok") else "结论: 存在必检失败项，请按上方提示修复后重跑 `feishu-at doctor` ❌")
    return "\n".join(lines)
