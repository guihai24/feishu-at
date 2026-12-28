"""Zero-dependency pure-stdlib loopback HTTP client for `feishu-at bridge`.

Designed for ultra-fast CLI cold starts (<100ms even on low-CPU hosts):
imports ONLY Python standard library modules (`json`, `pathlib`, `urllib`),
never `lark_oapi`, `requests`, or `sqlite3`.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import urllib.error
from urllib.parse import quote, urlencode
import urllib.request

DEFAULT_BRIDGE_HOST = "127.0.0.1"
DEFAULT_BRIDGE_PORT = 18790


class BridgeClient:
    """Thin loopback HTTP client reading `bridge.addr` + `bridge.token` from `state_dir`."""

    def __init__(
        self,
        *,
        state_dir: str | Path | None = None,
        base_url: str | None = None,
        token: str | None = None,
        token_file: str | Path | None = None,
    ) -> None:
        resolved_state = Path(state_dir).expanduser().resolve() if state_dir else None
        if base_url:
            self.base_url = base_url.rstrip("/")
        elif resolved_state and (resolved_state / "bridge.addr").is_file():
            self.base_url = (resolved_state / "bridge.addr").read_text(encoding="utf-8").strip().rstrip("/")
        else:
            self.base_url = f"http://{DEFAULT_BRIDGE_HOST}:{DEFAULT_BRIDGE_PORT}"

        if token:
            self._token = token.strip()
        else:
            tpath = (
                Path(token_file).expanduser().resolve()
                if token_file
                else (resolved_state / "bridge.token" if resolved_state else None)
            )
            if tpath is None or not tpath.is_file():
                raise FileNotFoundError(
                    "bridge token file not found (pass --state-dir or --token-file)"
                )
            self._token = tpath.read_text(encoding="utf-8").strip()
        # Loopback traffic must never traverse an outbound corporate HTTP_PROXY/HTTPS_PROXY.
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def close(self) -> None:
        return None

    def _build_url(self, path: str, params: dict[str, Any] | None = None) -> str:
        url = f"{self.base_url}{path}"
        if params:
            filtered = {k: v for k, v in params.items() if v is not None}
            if filtered:
                url = f"{url}?{urlencode(filtered)}"
        return url

    def _raw_request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float = 35.0,
    ) -> tuple[int, bytes, str]:
        url = self._build_url(path, params)
        headers = {"Authorization": f"Bearer {self._token}"}
        data: bytes | None = None
        if json_body is not None:
            data = json.dumps(json_body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=timeout) as resp:
                ctype = resp.headers.get("Content-Type") or "application/octet-stream"
                return int(resp.status), resp.read(), ctype
        except urllib.error.HTTPError as err:
            ctype = (err.headers.get("Content-Type") if err.headers else None) or "application/octet-stream"
            body = err.read() if err.fp is not None else b""
            return int(err.code), body, ctype

    def request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float = 35.0,
    ) -> tuple[int, dict[str, Any]]:
        status, raw, _ = self._raw_request(
            method,
            path,
            params=params,
            json_body=json_body,
            timeout=timeout,
        )
        if not raw:
            return status, {}
        return status, json.loads(raw.decode("utf-8"))

    def health(self) -> tuple[int, dict[str, Any]]:
        return self.request_json("GET", "/health", timeout=10.0)

    def audit(
        self,
        *,
        minutes: float = 60.0,
        relay_limit: int = 10,
        limit: int = 30,
    ) -> tuple[int, dict[str, Any]]:
        return self.request_json(
            "GET",
            "/audit",
            params={"minutes": minutes, "relay_limit": relay_limit, "limit": limit},
            timeout=15.0,
        )

    def events(
        self,
        *,
        since_id: int = 0,
        limit: int = 50,
        wait_seconds: float = 0.0,
    ) -> tuple[int, dict[str, Any]]:
        timeout = max(15.0, float(wait_seconds) + 15.0)
        return self.request_json(
            "GET",
            "/events",
            params={"since_id": since_id, "limit": limit, "wait_seconds": wait_seconds},
            timeout=timeout,
        )

    def claim(
        self,
        *,
        message_id: str,
        decision: str,
        owner: str | None = None,
        reason: str | None = None,
        extra: dict[str, Any] | None = None,
        allow_escalate_from: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {
            "message_id": message_id,
            "decision": decision,
            "owner": owner,
            "reason": reason,
            "extra": extra,
            "allow_escalate_from": allow_escalate_from,
        }
        return self.request_json("POST", "/claim", json_body=body, timeout=15.0)

    def get_claim(self, message_id: str) -> tuple[int, dict[str, Any]]:
        return self.request_json("GET", f"/claims/{quote(message_id, safe='')}", timeout=15.0)

    def list_claims(
        self,
        *,
        state: str | None = None,
        decision: str | None = None,
        stale_seconds: float | None = None,
        expired: bool | None = None,
        chat_id: str | None = None,
        limit: int = 100,
    ) -> tuple[int, dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit}
        if state:
            params["state"] = state
        if decision:
            params["decision"] = decision
        if stale_seconds is not None:
            params["stale_seconds"] = stale_seconds
        if expired is not None:
            params["expired"] = "true" if expired else "false"
        if chat_id:
            params["chat_id"] = chat_id
        return self.request_json("GET", "/claims", params=params, timeout=15.0)

    def wait_claim(
        self,
        message_id: str,
        *,
        waiting_for: str | None = None,
        wait_timeout_seconds: float = 900.0,
        owner: str | None = None,
        reason: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {"wait_timeout_seconds": wait_timeout_seconds}
        if waiting_for is not None:
            body["waiting_for"] = waiting_for
        if owner is not None:
            body["owner"] = owner
        if reason is not None:
            body["reason"] = reason
        if extra is not None:
            body["extra"] = extra
        return self.request_json(
            "POST",
            f"/claims/{quote(message_id, safe='')}/wait",
            json_body=body,
            timeout=15.0,
        )

    def resume_claim(
        self,
        message_id: str,
        *,
        owner: str | None = None,
        reason: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {}
        if owner is not None:
            body["owner"] = owner
        if reason is not None:
            body["reason"] = reason
        if extra is not None:
            body["extra"] = extra
        return self.request_json(
            "POST",
            f"/claims/{quote(message_id, safe='')}/resume",
            json_body=body,
            timeout=15.0,
        )

    def cancel_claims(
        self,
        *,
        chat_id: str | None = None,
        message_id: str | None = None,
        owner: str | None = None,
        reason: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {}
        if chat_id is not None:
            body["chat_id"] = chat_id
        if message_id is not None:
            body["message_id"] = message_id
        if owner is not None:
            body["owner"] = owner
        if reason is not None:
            body["reason"] = reason
        return self.request_json("POST", "/claims/cancel", json_body=body, timeout=15.0)

    def complete_claim(
        self,
        message_id: str,
        *,
        sent_message_ids: list[str] | None = None,
        owner: str | None = None,
        reason: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {}
        if sent_message_ids is not None:
            body["sent_message_ids"] = sent_message_ids
        if owner is not None:
            body["owner"] = owner
        if reason is not None:
            body["reason"] = reason
        return self.request_json(
            "POST",
            f"/claims/{quote(message_id, safe='')}/complete",
            json_body=body,
            timeout=15.0,
        )

    def merge_claim_extra(
        self,
        message_id: str,
        extra: dict[str, Any],
    ) -> tuple[int, dict[str, Any]]:
        return self.request_json(
            "POST",
            f"/claims/{quote(message_id, safe='')}/extra",
            json_body={"extra": extra},
            timeout=15.0,
        )

    def send(
        self,
        *,
        chat_id: str,
        text: str | None = None,
        msg_type: str | None = None,
        file_path: str | None = None,
        cover_path: str | None = None,
        duration_ms: int | None = None,
        receive_id_type: str = "chat_id",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
        mention_user_id: str | None = None,
        origin_message_id: str | None = None,
        claim_id: str | None = None,
        idempotency_key: str | None = None,
        uuid: str | None = None,
        owner: str | None = None,
        strict_owner: bool = False,
        react_done: bool = False,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "msg_type": msg_type or ("image" if file_path else "post"),
            "receive_id_type": receive_id_type,
            "reply_to_message_id": reply_to_message_id,
            "reply_in_thread": reply_in_thread,
            "mention_user_id": mention_user_id,
            "origin_message_id": origin_message_id,
            "claim_id": claim_id,
            "idempotency_key": idempotency_key,
            "uuid": uuid,
            "owner": owner,
            "strict_owner": strict_owner,
            "react_done": bool(react_done),
        }
        if file_path is not None:
            body["file_path"] = file_path
        if cover_path is not None:
            body["cover_path"] = cover_path
        if duration_ms is not None:
            body["duration_ms"] = int(duration_ms)
        return self.request_json("POST", "/send", json_body=body, timeout=90.0 if file_path else 30.0)

    def react(
        self,
        *,
        message_id: str,
        emoji_type: str,
        claim_id: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {"message_id": message_id, "emoji_type": emoji_type}
        if claim_id is not None:
            body["claim_id"] = claim_id
        return self.request_json(
            "POST",
            "/react",
            json_body=body,
            timeout=15.0,
        )

    def backfill(
        self,
        *,
        window_seconds: float | None = None,
        force: bool = True,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {"force": bool(force)}
        if window_seconds is not None:
            body["window_seconds"] = float(window_seconds)
        return self.request_json("POST", "/backfill", json_body=body, timeout=60.0)

    def send_card(
        self,
        *,
        chat_id: str,
        title: str,
        body: str,
        options: list[Any],
        allowed_users: list[str],
        template: str = "blue",
        ttl_seconds: float = 86400.0,
        receive_id_type: str = "chat_id",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
        origin_message_id: str | None = None,
        claim_id: str | None = None,
        idempotency_key: str | None = None,
        owner: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "title": title,
            "body": body,
            "options": options,
            "allowed_users": allowed_users,
            "template": template,
            "ttl_seconds": float(ttl_seconds),
            "receive_id_type": receive_id_type,
            "reply_to_message_id": reply_to_message_id,
            "reply_in_thread": reply_in_thread,
            "origin_message_id": origin_message_id,
            "claim_id": claim_id,
            "idempotency_key": idempotency_key,
            "owner": owner,
        }
        return self.request_json("POST", "/send-card", json_body=payload, timeout=30.0)

    def resolve_card(
        self,
        card_id: str,
        *,
        chosen_label: str,
        chosen_value: str | None = None,
        resolved_by: str = "host_text",
    ) -> tuple[int, dict[str, Any]]:
        payload: dict[str, Any] = {
            "chosen_label": chosen_label,
            "chosen_value": chosen_value or chosen_label,
            "resolved_by": resolved_by,
        }
        return self.request_json("POST", f"/cards/{quote(card_id, safe='')}/resolve", json_body=payload, timeout=15.0)

    def get_message(self, message_id: str, *, timeout: float = 15.0) -> tuple[int, dict[str, Any]]:
        return self.request_json("GET", f"/messages/{quote(message_id, safe='')}", timeout=float(timeout))

    def list_messages(
        self,
        *,
        chat_id: str,
        page_size: int = 20,
        sort_type: str = "ByCreateTimeDesc",
        start_time: str | None = None,
        end_time: str | None = None,
        page_token: str | None = None,
        timeout: float = 20.0,
    ) -> tuple[int, dict[str, Any]]:
        params: dict[str, Any] = {
            "chat_id": chat_id,
            "page_size": page_size,
            "sort_type": sort_type,
        }
        if start_time:
            params["start_time"] = start_time
        if end_time:
            params["end_time"] = end_time
        if page_token:
            params["page_token"] = page_token
        return self.request_json("GET", "/messages", params=params, timeout=float(timeout))

    def list_chats(
        self,
        *,
        page_size: int = 20,
        page_token: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        params: dict[str, Any] = {"page_size": page_size}
        if page_token:
            params["page_token"] = page_token
        return self.request_json("GET", "/chats", params=params, timeout=15.0)

    def list_chat_members(
        self,
        *,
        chat_id: str,
        page_size: int = 50,
        page_token: str | None = None,
    ) -> tuple[int, dict[str, Any]]:
        params: dict[str, Any] = {"page_size": page_size}
        if page_token:
            params["page_token"] = page_token
        return self.request_json(
            "GET",
            f"/chats/{quote(chat_id, safe='')}/members",
            params=params,
            timeout=15.0,
        )

    def list_chat_peers(
        self,
        *,
        chat_id: str,
        page_size: int = 50,
        max_pages: int = 1,
    ) -> tuple[int, dict[str, Any]]:
        return self.request_json(
            "GET",
            f"/chats/{quote(chat_id, safe='')}/peers",
            params={"page_size": page_size, "max_pages": max_pages},
            timeout=25.0,
        )

    def download_media(
        self,
        *,
        message_id: str,
        file_key: str,
        resource_type: str = "image",
    ) -> tuple[int, bytes, str]:
        return self._raw_request(
            "GET",
            f"/messages/{quote(message_id, safe='')}/resources/{quote(file_key, safe='')}",
            params={"type": resource_type},
            timeout=35.0,
        )


def format_bridge_audit_text(report: dict[str, Any]) -> str:
    """Render a concise human-readable Chinese audit report from `GET /audit`."""
    win = report.get("window_minutes", 60)
    st = report.get("claims_by_state") or {}
    dec = report.get("claims_by_decision") or {}
    lines = [
        f"feishu-at bridge audit（最近 {win:g} 分钟）",
        f"  入站事件: {report.get('events_count', 0)} | 认领记录: {report.get('claims_count', 0)} | 表情回执: {report.get('reactions_count', 0)}",
        f"  认领状态: open={st.get('open', 0)} | waiting={st.get('waiting', 0)} | completed={st.get('completed', 0)} | cancelled={st.get('cancelled', 0)}",
        f"  判定分布: fast={dec.get('fast', 0)} | escalated={dec.get('escalated', 0)} | silent={dec.get('silent', 0)} | blocked={dec.get('blocked', 0)}",
    ]
    budgets = report.get("relay_budgets") or {}
    if budgets:
        lines.append("  群聊中继预算（自最近人类发言起，仅计带原生 @ 的 Bot 消息）:")
        for cid, b in budgets.items():
            flag = " [已触顶暂停]" if b.get("exhausted") else ""
            lines.append(
                f"    - {cid}: {b.get('used_with_at', 0)}/{b.get('limit', 10)}{flag}"
                f"（锚点={b.get('anchor_message_id') or '-'}，全部 Bot 消息={b.get('total_bot_messages', 0)}）"
            )
    items = report.get("recent_items") or []
    if items:
        lines.append("  最近入站明细（最新在前）:")
        for it in items[:15]:
            rx = ",".join(it.get("reactions") or []) or "-"
            lat = f"{it['latency_seconds']}s" if it.get("latency_seconds") is not None else "-"
            dec_s = f"{it.get('claim_decision') or '-'}/{it.get('claim_state') or '-'}"
            reason_s = f" ({it['claim_reason']})" if it.get("claim_reason") else ""
            stale_s = " [STALE]" if it.get("stale") else ""
            lines.append(
                f"    - #{it.get('seq')} {it.get('message_id')} [{it.get('chat_type')}/{it.get('sender_type')}]{stale_s}"
                f" -> {dec_s}{reason_s} | 表情={rx} | 发出={it.get('sent_count', 0)} | 耗时={lat}"
            )
    return "\n".join(lines)
