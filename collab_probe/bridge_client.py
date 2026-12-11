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

    def send(
        self,
        *,
        chat_id: str,
        text: str,
        msg_type: str = "post",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
        mention_user_id: str | None = None,
        origin_message_id: str | None = None,
        claim_id: str | None = None,
        idempotency_key: str | None = None,
        uuid: str | None = None,
        owner: str | None = None,
        strict_owner: bool = False,
    ) -> tuple[int, dict[str, Any]]:
        body: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "msg_type": msg_type,
            "reply_to_message_id": reply_to_message_id,
            "reply_in_thread": reply_in_thread,
            "mention_user_id": mention_user_id,
            "origin_message_id": origin_message_id,
            "claim_id": claim_id,
            "idempotency_key": idempotency_key,
            "uuid": uuid,
            "owner": owner,
            "strict_owner": strict_owner,
        }
        return self.request_json("POST", "/send", json_body=body, timeout=30.0)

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

    def get_message(self, message_id: str) -> tuple[int, dict[str, Any]]:
        return self.request_json("GET", f"/messages/{quote(message_id, safe='')}", timeout=15.0)

    def list_messages(
        self,
        *,
        chat_id: str,
        page_size: int = 20,
        sort_type: str = "ByCreateTimeDesc",
        start_time: str | None = None,
        end_time: str | None = None,
        page_token: str | None = None,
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
        return self.request_json("GET", "/messages", params=params, timeout=20.0)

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
