"""Offline unit & loopback HTTP integration tests for `v0.2.0` `feishu-at bridge`."""
from __future__ import annotations

import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import threading
import time
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import pytest
import requests

from collab_probe.bridge import (
    BRIDGE_VERSION,
    BridgeClient,
    BridgeFeishuError,
    BridgeHTTPServer,
    BridgeProcessLock,
    BridgeService,
    BridgeStore,
    BridgeTokenAuth,
    FeishuBridgeApi,
    derive_chunk_uuid,
    derive_reply_fallback_uuid,
    derive_reply_uuid,
    derive_send_uuid,
    run_bridge_fixture_selftest,
    validate_bind_host,
)
from collab_probe.bridge_fixtures import (
    SYNTHETIC_APP_ID,
    SYNTHETIC_DM_CHAT_ID,
    SYNTHETIC_GROUP_CHAT_ID,
    SYNTHETIC_OWNER_OPEN_ID,
    build_synthetic_bridge_fixtures,
)
from collab_probe.init_scaffold import render_bridge_systemd_unit


class _FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        json_data: dict[str, Any] | None = None,
        content: bytes = b"",
        headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._json_data = json_data
        self._content = content
        self.headers = headers or {"Content-Type": "application/json", "X-Tt-Logid": "req_test_01"}
        self.closed = False

    def json(self) -> dict[str, Any]:
        if self._json_data is None:
            raise ValueError("not json")
        return self._json_data

    def iter_content(self, chunk_size: int = 65536):
        for i in range(0, len(self._content), chunk_size):
            yield self._content[i : i + chunk_size]

    def close(self) -> None:
        self.closed = True


class _FakeSession:
    def __init__(self, handler) -> None:
        self._handler = handler
        self.closed = False

    def post(self, url: str, json=None, timeout=None, headers=None):
        return self._handler("POST", url, headers=headers, params=None, json_body=json)

    def get(self, url: str, headers=None, params=None, stream=False, timeout=None):
        return self._handler("GET", url, headers=headers, params=params, json_body=None)

    def request(self, method: str, url: str, headers=None, params=None, json=None, timeout=None):
        return self._handler(method, url, headers=headers, params=params, json_body=json)

    def close(self) -> None:
        self.closed = True


def _start_test_bridge(tmp_path: Path, feishu_handler, *, webhook_url: str | None = None, clock=None):
    state = tmp_path / "bridge-state"
    state.mkdir(mode=0o700)
    store = BridgeStore(state / "bridge.db", retention_hours=24.0, stale_seconds=1800.0, clock=clock)
    auth = BridgeTokenAuth(state / "bridge.token")
    sessions: list[_FakeSession] = []

    def _sess_factory():
        s = _FakeSession(feishu_handler)
        sessions.append(s)
        return s

    api = FeishuBridgeApi(
        SYNTHETIC_APP_ID,
        "sec_synthetic_only",
        session_factory=_sess_factory,
    )
    rx_state = {
        "connected": True,
        "failed": False,
        "last_error": None,
        "connected_since": 1700000000.0,
        "last_event_at": 1700000123.4,
    }
    service = BridgeService(
        app_id=SYNTHETIC_APP_ID,
        store=store,
        api=api,
        auth=auth,
        receiver_health_fn=lambda: dict(rx_state),
        bot_open_id="ou_bot_self",
        webhook_url=webhook_url,
    )
    httpd = BridgeHTTPServer(("127.0.0.1", 0), service)
    port = httpd.server_address[1]
    (state / "bridge.addr").write_text(f"http://127.0.0.1:{port}\n", encoding="utf-8")
    os.chmod(state / "bridge.addr", 0o600)
    t = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    t.start()
    client = BridgeClient(state_dir=state)
    return {
        "state": state,
        "store": store,
        "auth": auth,
        "api": api,
        "service": service,
        "httpd": httpd,
        "thread": t,
        "client": client,
        "sessions": sessions,
        "rx_state": rx_state,
    }


def _stop_test_bridge(ctx: dict[str, Any]) -> None:
    ctx["client"].close()
    ctx["httpd"].shutdown()
    ctx["httpd"].server_close()
    ctx["thread"].join(timeout=3.0)
    ctx["service"].close()
    ctx["api"].close()
    ctx["store"].close()


def test_bind_host_loopback_fail_closed():
    assert validate_bind_host("127.0.0.1") == "127.0.0.1"
    assert validate_bind_host("localhost") == "localhost"
    assert validate_bind_host("::1") == "::1"
    for bad in ("0.0.0.0", "::", "192.168.1.5", "", "example.com"):
        with pytest.raises(ValueError, match="loopback"):
            validate_bind_host(bad)


def test_uuid_formulas_match_transport_contract():
    base = derive_reply_uuid("cli_app1", "om_123")
    assert base == str(uuid5(NAMESPACE_URL, "cli_app1:reply:om_123"))
    assert derive_send_uuid("cli_app1", "cron-daily-09") == str(
        uuid5(NAMESPACE_URL, "cli_app1:send:cron-daily-09")
    )
    assert derive_chunk_uuid(base, 0) == base
    assert derive_chunk_uuid(base, 1) == str(uuid5(NAMESPACE_URL, f"{base}:chunk:1"))
    assert derive_reply_fallback_uuid(base) == str(uuid5(NAMESPACE_URL, f"{base}:reply-fallback"))


def test_token_permissions_and_hot_rotation_grace_window(tmp_path: Path):
    now = [1000.0]
    tpath = tmp_path / "bridge.token"
    auth = BridgeTokenAuth(tpath, grace_seconds=60.0, clock=lambda: now[0])
    assert (tpath.stat().st_mode & 0o777) == 0o600
    old_tok = auth.current_token
    assert auth.verify(f"Bearer {old_tok}") is True
    assert auth.verify("Bearer wrong") is False
    assert auth.verify(None) is False

    # Rotate token on disk and reload
    tpath.write_text("rotated-secret-token-value-12345\n", encoding="utf-8")
    assert auth.reload(force=True) is True
    assert auth.verify("Bearer rotated-secret-token-value-12345") is True
    # Previous token remains valid during 60s grace window
    now[0] = 1059.0
    assert auth.verify(f"Bearer {old_tok}") is True
    # Previous token expires after grace window
    now[0] = 1061.0
    assert auth.verify(f"Bearer {old_tok}") is False


def test_process_lock_prevents_dual_bridge_on_same_state_dir(tmp_path: Path):
    lock1 = BridgeProcessLock(tmp_path / "st")
    lock2 = BridgeProcessLock(tmp_path / "st")
    lock1.acquire()
    try:
        with pytest.raises(Exception, match="already holds"):
            lock2.acquire()
    finally:
        lock1.release()
    # Acquirable again after release
    lock2.acquire()
    lock2.release()


def test_http_auth_health_and_long_poll_events(tmp_path: Path):
    calls: list[tuple[str, str]] = []

    def handler(method, url, headers=None, params=None, json_body=None):
        calls.append((method, url))
        return _FakeResponse(json_data={"code": 0, "tenant_access_token": "t_tok_1", "expire": 7200})

    ctx = _start_test_bridge(tmp_path, handler)
    try:
        # Unauthorized request must fail 401
        r_unauth = requests.get(f"{ctx['client'].base_url}/health", timeout=5, proxies={"http": None, "https": None})
        assert r_unauth.status_code == 401

        # Authorized /health exposes exact 5 health_snapshot fields + bridge stats
        code, health = ctx["client"].health()
        assert code == 200
        assert health["ok"] is True
        assert health["version"] == BRIDGE_VERSION
        for k in ("connected", "failed", "last_error", "connected_since", "last_event_at"):
            assert k in health
        assert health["bot_open_id"] == "ou_bot_self"

        # Long-poll wakes up immediately when a new event arrives
        result_box: dict[str, Any] = {}

        def _poll():
            c, d = ctx["client"].events(since_id=0, limit=10, wait_seconds=5.0)
            result_box["code"] = c
            result_box["data"] = d

        pt = threading.Thread(target=_poll)
        t0 = time.monotonic()
        pt.start()
        time.sleep(0.15)
        fx = build_synthetic_bridge_fixtures()
        dm_raw = next(c for c in fx if c["id"] == "09_dm_ordinary_text")["events"][0]
        ctx["service"].ingest_raw_event(dm_raw, event_type="im.message.receive_v1")
        pt.join(timeout=3.0)
        elapsed = time.monotonic() - t0
        assert elapsed < 2.0
        assert result_box["code"] == 200
        evs = result_box["data"]["events"]
        assert len(evs) == 1
        assert evs[0]["message_id"] == "om_09_dm_ordinary_text"
        assert evs[0]["stale"] is False
        assert isinstance(evs[0]["create_time_ms"], int)
        assert evs[0]["raw"] == dm_raw

        # Stale event (1 hour old) is STILL stored and marked stale=True (never silently dropped)
        stale_raw = next(c for c in fx if c["id"] == "10_stale_redelivered_event")["events"][0]
        rec, inserted = ctx["service"].ingest_raw_event(stale_raw, event_type="im.message.receive_v1")
        assert inserted is True
        assert rec is not None and rec["stale"] is True
        assert rec["event_age_seconds"] >= 3500.0
    finally:
        _stop_test_bridge(ctx)


def test_claim_atomic_extra_escalation_and_stale_query(tmp_path: Path):
    now = [2000.0]

    def handler(method, url, headers=None, params=None, json_body=None):
        return _FakeResponse(json_data={"code": 0, "tenant_access_token": "t_tok_1", "expire": 7200})

    ctx = _start_test_bridge(tmp_path, handler, clock=lambda: now[0])
    try:
        # 1. First claim with free-form extra -> 201 Created
        extra = {
            "chat_id": SYNTHETIC_GROUP_CHAT_ID,
            "chat_type": "group",
            "reply_mention_user_id": SYNTHETIC_OWNER_OPEN_ID,
        }
        code, data = ctx["client"].claim(
            message_id="om_claim_01",
            decision="fast",
            owner="daemon",
            reason="initial_fast_path",
            extra=extra,
        )
        assert code == 201
        assert data["claimed"] is True
        assert data["claim"]["state"] == "open"
        assert data["claim"]["extra"] == extra

        # 2. Competing claim without escalation -> 409 Conflict
        code2, data2 = ctx["client"].claim(
            message_id="om_claim_01",
            decision="fast",
            owner="worker",
            reason="duplicate",
        )
        assert code2 == 409
        assert data2["claimed"] is False
        assert data2["claim"]["owner"] == "daemon"

        # 3. Atomic one-way escalation fast -> escalated merges extra -> 200 OK
        now[0] = 2010.0
        code3, data3 = ctx["client"].claim(
            message_id="om_claim_01",
            decision="escalated",
            owner="worker",
            reason="needs_deep_tools",
            extra={"escalated_queue": "hook-v1"},
            allow_escalate_from="fast",
        )
        assert code3 == 200
        assert data3["claimed"] is True
        assert data3["claim"]["decision"] == "escalated"
        assert data3["claim"]["extra"]["chat_id"] == SYNTHETIC_GROUP_CHAT_ID
        assert data3["claim"]["extra"]["escalated_queue"] == "hook-v1"

        # 4. GET /claims/{mid} returns full extra verbatim
        code4, data4 = ctx["client"].get_claim("om_claim_01")
        assert code4 == 200
        assert data4["claim"]["extra"]["reply_mention_user_id"] == SYNTHETIC_OWNER_OPEN_ID

        # 5. Stale escalated watchdog query (`stale_seconds=120`)
        now[0] = 2135.0
        code5, data5 = ctx["client"].list_claims(state="open", decision="escalated", stale_seconds=120)
        assert code5 == 200
        assert data5["count"] == 1
        assert data5["claims"][0]["message_id"] == "om_claim_01"

        # 6. Silent decision immediately closes claim
        code6, data6 = ctx["client"].claim(
            message_id="om_silent_01",
            decision="silent",
            owner="daemon",
            reason="closing_ack",
        )
        assert code6 == 201
        assert data6["claim"]["state"] == "completed"

        # 7. Explicit completion closes open claim
        code7, data7 = ctx["client"].complete_claim("om_claim_01", owner="worker", reason="cancelled")
        assert code7 == 200
        assert data7["claim"]["state"] == "completed"

        # 8. Oversized extra (>16 KiB) rejected with 400
        code8, _ = ctx["client"].claim(
            message_id="om_big_extra",
            decision="fast",
            extra={"blob": "x" * 20000},
        )
        assert code8 == 400
    finally:
        _stop_test_bridge(ctx)


def test_send_dedupe_chunking_retry_and_react_idempotency(tmp_path: Path):
    recorded_calls: list[dict[str, Any]] = []
    fail_once = {"send": True}
    token_fetches = {"count": 0}

    def handler(method, url, headers=None, params=None, json_body=None):
        if "/auth/v3/tenant_access_token/internal" in url:
            token_fetches["count"] += 1
            return _FakeResponse(json_data={"code": 0, "tenant_access_token": f"tok_{token_fetches['count']}", "expire": 7200})

        if "/reactions" in url:
            recorded_calls.append({"kind": "react", "url": url, "body": json_body})
            if "om_already_reacted" in url:
                return _FakeResponse(json_data={"code": 231003, "msg": "reaction already exists"})
            return _FakeResponse(json_data={"code": 0, "data": {"reaction_id": "rx_001"}})

        if "/messages/" in url and url.endswith("/reply"):
            if fail_once["send"]:
                fail_once["send"] = False
                raise http.client.RemoteDisconnected("proxy dropped idle socket")
            recorded_calls.append({"kind": "reply", "url": url, "body": json_body})
            if "om_recalled_parent" in url:
                return _FakeResponse(json_data={"code": 230011, "msg": "message recalled"})
            return _FakeResponse(json_data={"code": 0, "data": {"message_id": f"om_sent_{len(recorded_calls)}"}})

        if url.endswith("/open-apis/im/v1/messages") and method == "POST":
            recorded_calls.append({"kind": "create", "url": url, "params": params, "body": json_body})
            return _FakeResponse(json_data={"code": 0, "data": {"message_id": f"om_sent_{len(recorded_calls)}"}})

        return _FakeResponse(status_code=404, json_data={"code": 404, "msg": "unexpected"})

    ctx = _start_test_bridge(tmp_path, handler)
    try:
        # 1. Bare send without origin_message_id / idempotency_key / uuid -> 400
        c0, _ = ctx["client"].send(chat_id=SYNTHETIC_GROUP_CHAT_ID, text="no key")
        assert c0 == 400

        # 2. Multi-mention rejected (L1 §1.2) -> 400
        c_bad_at, _ = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="hi",
            idempotency_key="k1",
            mention_user_id="ou_a,ou_b",
        )
        assert c_bad_at == 400

        # 3. Reply with fresh-session 1x retry + single-target @ post format
        c1, d1 = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="任务已完成",
            reply_to_message_id="om_origin_1",
            origin_message_id="om_origin_1",
            mention_user_id=SYNTHETIC_OWNER_OPEN_ID,
            owner="daemon",
        )
        assert c1 == 200
        assert d1["ok"] is True
        assert d1["deduped"] is False
        assert d1["claim_completed"] is True
        assert d1["uuid"] == derive_reply_uuid(SYNTHETIC_APP_ID, "om_origin_1")
        # Fresh session created on retry!
        assert len(ctx["sessions"]) >= 2
        # Verify post structure has `at` element first followed by `md`
        sent_post = json.loads(recorded_calls[-1]["body"]["content"])
        rows = sent_post["zh_cn"]["content"]
        assert rows[0] == [{"tag": "at", "user_id": SYNTHETIC_OWNER_OPEN_ID}]
        assert rows[1][0]["tag"] == "md"

        # 4. Second send for SAME origin_message_id short-circuits (0 extra Feishu calls!)
        calls_before = len(recorded_calls)
        c2, d2 = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="重复发送不应发出去",
            reply_to_message_id="om_origin_1",
            origin_message_id="om_origin_1",
            owner="main_session",
        )
        assert c2 == 200
        assert d2["deduped"] is True
        assert d2["message_ids"] == d1["message_ids"]
        assert len(recorded_calls) == calls_before

        # 5. Long text (>7500 chars) auto-chunks with deterministic :chunk:{idx} UUIDs
        long_text = ("第一段长文本内容用于测试自动分片。\n\n" * 450)
        c3, d3 = ctx["client"].send(
            chat_id=SYNTHETIC_DM_CHAT_ID,
            text=long_text,
            idempotency_key="long-report-01",
            mention_user_id=SYNTHETIC_OWNER_OPEN_ID,
        )
        assert c3 == 200
        assert d3["chunks"] >= 2
        chunk_calls = recorded_calls[-d3["chunks"] :]
        base_long_uuid = derive_send_uuid(SYNTHETIC_APP_ID, "long-report-01")
        assert chunk_calls[0]["body"]["uuid"] == base_long_uuid
        assert chunk_calls[1]["body"]["uuid"] == derive_chunk_uuid(base_long_uuid, 1)
        # Only chunk 0 carries native @
        assert json.loads(chunk_calls[0]["body"]["content"])["zh_cn"]["content"][0][0]["tag"] == "at"
        assert json.loads(chunk_calls[1]["body"]["content"])["zh_cn"]["content"][0][0]["tag"] == "md"

        # 6. Recalled parent reply falls back once to create with :reply-fallback UUID
        c_fb, d_fb = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="fallback test",
            reply_to_message_id="om_recalled_parent",
            idempotency_key="fb-case-1",
        )
        assert c_fb == 200
        assert recorded_calls[-1]["kind"] == "create"
        assert recorded_calls[-1]["body"]["uuid"] == derive_reply_fallback_uuid(
            derive_send_uuid(SYNTHETIC_APP_ID, "fb-case-1")
        )

        # 7. Idempotent /react: first call hits Feishu, second hits SQLite cache (deduped=True)
        rc1, rd1 = ctx["client"].react(message_id="om_dm_1", emoji_type="OK")
        assert rc1 == 200 and rd1["deduped"] is False and rd1["reaction_id"] == "rx_001"
        calls_before_rx = len(recorded_calls)
        rc2, rd2 = ctx["client"].react(message_id="om_dm_1", emoji_type="OK")
        assert rc2 == 200 and rd2["deduped"] is True
        assert len(recorded_calls) == calls_before_rx
        # Remote already-exists (231003) returns 200 + deduped=True
        rc3, rd3 = ctx["client"].react(message_id="om_already_reacted", emoji_type="OK")
        assert rc3 == 200 and rd3["deduped"] is True

        # Tenant token was cached in-process and only fetched ONCE across all operations!
        assert token_fetches["count"] == 1
    finally:
        _stop_test_bridge(ctx)


def test_read_proxies_messages_media_and_token_auto_refresh(tmp_path: Path):
    png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
    token_calls = {"count": 0}
    expired_once = {"flag": True}

    def handler(method, url, headers=None, params=None, json_body=None):
        if "/auth/v3/tenant_access_token/internal" in url:
            token_calls["count"] += 1
            return _FakeResponse(json_data={"code": 0, "tenant_access_token": f"tok_{token_calls['count']}", "expire": 7200})

        if url.endswith("/open-apis/im/v1/messages/om_single_1"):
            if expired_once["flag"]:
                expired_once["flag"] = False
                return _FakeResponse(json_data={"code": 99991663, "msg": "token expired"})
            return _FakeResponse(json_data={"code": 0, "data": {"items": [{"message_id": "om_single_1", "body": {"content": '{"text":"hello"}'}}]}})

        if url.endswith("/open-apis/im/v1/messages") and method == "GET":
            return _FakeResponse(
                json_data={
                    "code": 0,
                    "data": {
                        "items": [
                            {"message_id": "om_h1", "chat_id": params["container_id"]},
                            {"message_id": "om_h2", "chat_id": params["container_id"]},
                        ],
                        "has_more": False,
                    },
                }
            )

        if "/resources/img_key_1" in url:
            return _FakeResponse(
                status_code=200,
                content=png_bytes,
                headers={"Content-Type": "image/png", "X-Tt-Logid": "req_media_1"},
            )

        if "/messages/om_err_1" in url:
            return _FakeResponse(json_data={"code": 230001, "msg": "invalid chat or message"})

        return _FakeResponse(status_code=404, json_data={"code": 404, "msg": "not found"})

    ctx = _start_test_bridge(tmp_path, handler)
    try:
        # 1. GET /messages/{id} with automatic 99991663 token refresh
        c1, d1 = ctx["client"].get_message("om_single_1")
        assert c1 == 200 and d1["ok"] is True
        assert d1["data"]["items"][0]["message_id"] == "om_single_1"
        assert token_calls["count"] == 2

        # 2. GET /messages?chat_id=...
        c2, d2 = ctx["client"].list_messages(chat_id=SYNTHETIC_DM_CHAT_ID, page_size=10)
        assert c2 == 200 and len(d2["data"]["items"]) == 2

        # 3. GET /messages/{id}/resources/{file_key}?type=image
        c3, blob, ctype = ctx["client"].download_media(
            message_id="om_single_1",
            file_key="img_key_1",
            resource_type="image",
        )
        assert c3 == 200
        assert ctype == "image/png"
        assert blob == png_bytes

        # 4. Feishu API business error propagates as structured 502 with feishu_code/feishu_msg
        c4, d4 = ctx["client"].get_message("om_err_1")
        assert c4 == 502
        assert d4["feishu_code"] == 230001
        assert "invalid" in d4["feishu_msg"]
    finally:
        _stop_test_bridge(ctx)


def test_retention_pruning_keeps_open_claims_and_flags_truncated_events(tmp_path: Path):
    now = [10_000.0]
    store = BridgeStore(tmp_path / "bridge.db", retention_hours=1.0, stale_seconds=1800.0, clock=lambda: now[0])
    try:
        fx = build_synthetic_bridge_fixtures(now=now[0])
        ev1 = fx[0]["events"][0]
        ev2 = fx[1]["events"][0]
        r1, _ = store.record_event(ev1, now=now[0])
        assert r1 is not None and r1["seq"] == 1
        store.claim(message_id="om_open_long", decision="escalated", owner="worker", now=now[0])
        store.claim(message_id="om_done_old", decision="silent", owner="daemon", now=now[0])

        # Advance 2 hours past 1h TTL and record a new event (triggers automatic lazy prune)
        now[0] += 7200.0
        r2, _ = store.record_event(ev2, now=now[0])
        assert r2 is not None and r2["seq"] == 2
        page_after_ev2 = store.list_events(since_id=0, limit=10)
        assert [e["seq"] for e in page_after_ev2["events"]] == [2]

        # Open claim MUST survive TTL pruning; completed claim was pruned
        assert store.get_claim("om_open_long") is not None
        assert store.get_claim("om_done_old") is None

        # Advance 2 more hours and add seq 3 so seq 2 is also pruned -> since_id=1 sees truncated=True
        now[0] += 7200.0
        ev3 = fx[2]["events"][0]
        r3, _ = store.record_event(ev3, now=now[0])
        assert r3 is not None and r3["seq"] == 3
        page = store.list_events(since_id=1, limit=10)
        assert page["oldest_seq"] == 3
        assert page["truncated"] is True
        assert [e["seq"] for e in page["events"]] == [3]
    finally:
        store.close()


def test_webhook_push_optional_delivery(tmp_path: Path):
    received: list[dict[str, Any]] = []
    got = threading.Event()

    class _HookHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A002
            pass

        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            received.append({"token": self.headers.get("X-Bridge-Token"), "body": body})
            self.send_response(200)
            self.end_headers()
            got.set()

    hook_srv = HTTPServer(("127.0.0.1", 0), _HookHandler)
    hook_port = hook_srv.server_address[1]
    ht = threading.Thread(target=hook_srv.serve_forever, daemon=True)
    ht.start()

    ctx = _start_test_bridge(
        tmp_path,
        lambda *a, **k: _FakeResponse(json_data={"code": 0, "tenant_access_token": "t", "expire": 7200}),
        webhook_url=f"http://127.0.0.1:{hook_port}/hook",
    )
    try:
        ev = build_synthetic_bridge_fixtures()[1]["events"][0]
        ctx["service"].ingest_raw_event(ev, event_type="im.message.receive_v1")
        assert got.wait(timeout=3.0)
        assert len(received) == 1
        assert received[0]["token"] == ctx["auth"].current_token
        assert received[0]["body"]["message_id"] == "om_02_group_human_at_self"
    finally:
        _stop_test_bridge(ctx)
        hook_srv.shutdown()
        hook_srv.server_close()
        ht.join(timeout=2.0)


def test_offline_synthetic_fixtures_selftest_all_11_cases_pass():
    report = run_bridge_fixture_selftest()
    assert report["ok"] is True
    assert report["total_cases"] == 11
    assert report["passed_cases"] == 11
    by_id = {r["id"]: r for r in report["results"]}
    assert by_id["07_group_relay_11_hops"]["events_ingested"] == 11
    assert by_id["10_stale_redelivered_event"]["expected_stale"] is True
    assert by_id["11_bot_added_event"]["events_ingested"] == 1


def test_render_bridge_systemd_unit_flags(tmp_path: Path):
    unit_strict = render_bridge_systemd_unit(
        name="muse-2",
        python_exe=Path("/opt/fac/.venv/bin/python"),
        repo_root=Path("/opt/fac"),
        env_file=tmp_path / "feishu.env",
        state_dir=tmp_path / "bridge",
        port=18791,
        require_proxy_env=True,
        system_unit=True,
    )
    assert "bridge serve" in unit_strict
    assert "--port 18791" in unit_strict
    assert f"EnvironmentFile={tmp_path / 'bridge' / 'proxy.env'}" in unit_strict
    assert "WantedBy=multi-user.target" in unit_strict
    assert "ExecReload=/bin/kill -HUP $MAINPID" in unit_strict


def test_bridge_cli_client_import_isolation():
    """Bridge client CLI must stay pure stdlib (no lark_oapi, requests, sqlite3, or server module)."""
    import subprocess
    import sys

    code = (
        "import sys, collab_probe.__main__, collab_probe.bridge_client; "
        "bad = [m for m in ('lark_oapi', 'requests', 'sqlite3', 'collab_probe.bridge', 'collab_probe.config') "
        "if m in sys.modules]; "
        "assert not bad, f'unexpected heavy imports: {bad}'"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr


def test_bridge_cli_health_subprocess_bypasses_proxy_and_never_imports_lark(tmp_path: Path):
    import subprocess
    import sys

    ctx = _start_test_bridge(
        tmp_path,
        lambda *a, **k: _FakeResponse(json_data={"code": 0, "tenant_access_token": "t", "expire": 7200}),
    )
    try:
        env = dict(os.environ)
        # Poison outbound proxy vars to verify BridgeClient loopback traffic ignores them.
        env["HTTP_PROXY"] = "http://127.0.0.1:1"
        env["HTTPS_PROXY"] = "http://127.0.0.1:1"
        res = subprocess.run(
            [sys.executable, "-m", "collab_probe", "bridge", "health", "--state-dir", str(ctx["state"])],
            capture_output=True,
            text=True,
            env=env,
            timeout=10,
            check=False,
        )
        assert res.returncode == 0, res.stderr
        payload = json.loads(res.stdout)
        assert payload["ok"] is True
        assert payload["version"] == BRIDGE_VERSION
    finally:
        _stop_test_bridge(ctx)


def test_events_normalize_mentions_both_ws_and_rest_shapes_with_is_self(tmp_path: Path):
    from collab_probe.bridge import normalize_mentions

    ws_shape = [
        {"key": "@_user_1", "id": {"open_id": "ou_bot_self"}, "name": "Muse"},
        {"key": "@_user_2", "id": {"open_id": "ou_peer_1"}, "name": "Mini-Codex"},
    ]
    rest_shape = [
        {"key": "@_user_1", "id": "ou_bot_self", "id_type": "open_id", "name": "Muse"},
        {"key": "@_user_2", "id": "ou_peer_1", "id_type": "open_id", "name": "Mini-Codex"},
    ]
    expected = [
        {"key": "@_user_1", "open_id": "ou_bot_self", "name": "Muse", "is_self": True},
        {"key": "@_user_2", "open_id": "ou_peer_1", "name": "Mini-Codex", "is_self": False},
    ]
    assert normalize_mentions(ws_shape, bot_open_id="ou_bot_self") == expected
    assert normalize_mentions(rest_shape, bot_open_id="ou_bot_self") == expected

    # Verify /events returns top-level message_type, sender_type, sender_open_id, mentions with is_self
    ctx = _start_test_bridge(
        tmp_path,
        lambda *a, **k: _FakeResponse(json_data={"code": 0, "tenant_access_token": "t", "expire": 7200}),
    )
    try:
        fx = build_synthetic_bridge_fixtures()
        ev_at = next(c for c in fx if c["id"] == "02_group_human_at_self")["events"][0]
        ctx["service"].ingest_raw_event(ev_at, event_type="im.message.receive_v1")
        code, data = ctx["client"].events(since_id=0, limit=10)
        assert code == 200
        item = data["events"][0]
        assert item["chat_type"] == "group"
        assert item["message_type"] == "text"
        assert item["sender_type"] == "user"
        assert item["sender_open_id"] == SYNTHETIC_OWNER_OPEN_ID
        assert item["mentions"] == [
            {"key": "@_user_1", "open_id": "ou_bot_self", "name": "TestBot", "is_self": True}
        ]
    finally:
        _stop_test_bridge(ctx)


def test_chats_members_and_peers_discovery_no_heuristic_name_merge(tmp_path: Path):
    def handler(method, url, headers=None, params=None, json_body=None):
        if "/auth/v3/tenant_access_token/internal" in url:
            return _FakeResponse(json_data={"code": 0, "tenant_access_token": "tok", "expire": 7200})
        if url.endswith("/open-apis/im/v1/chats") and method == "GET":
            return _FakeResponse(
                json_data={
                    "code": 0,
                    "data": {
                        "items": [{"chat_id": SYNTHETIC_GROUP_CHAT_ID, "name": "Agent Team"}],
                        "page_token": "next_p2",
                        "has_more": True,
                    },
                }
            )
        if f"/open-apis/im/v1/chats/{SYNTHETIC_GROUP_CHAT_ID}/members" in url:
            return _FakeResponse(
                json_data={
                    "code": 0,
                    "data": {
                        "items": [{"member_id": SYNTHETIC_OWNER_OPEN_ID, "name": "Owner"}],
                        "has_more": False,
                    },
                }
            )
        if url.endswith("/open-apis/im/v1/messages") and method == "GET":
            pt = (params or {}).get("page_token")
            if not pt:
                return _FakeResponse(
                    json_data={
                        "code": 0,
                        "data": {
                            "items": [
                                {
                                    "message_id": "om_hist_1",
                                    "sender": {"sender_type": "user", "id": SYNTHETIC_OWNER_OPEN_ID, "id_type": "open_id"},
                                    "mentions": [
                                        {"key": "@_user_1", "id": "ou_peer_codex", "id_type": "open_id", "name": "Mini-Codex"},
                                        {"key": "@_user_2", "id": "ou_bot_self", "id_type": "open_id", "name": "Muse"},
                                    ],
                                },
                                {
                                    "message_id": "om_hist_2",
                                    "sender": {"sender_type": "app", "id": "cli_peer_codex", "id_type": "app_id"},
                                    "mentions": [
                                        {"key": "@_user_1", "id": SYNTHETIC_OWNER_OPEN_ID, "id_type": "open_id", "name": "Owner"},
                                    ],
                                },
                            ],
                            "has_more": True,
                            "page_token": "hist_page_2",
                        },
                    }
                )
            return _FakeResponse(
                json_data={
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "message_id": "om_hist_3",
                                "sender": {"sender_type": "user", "id": SYNTHETIC_OWNER_OPEN_ID, "id_type": "open_id"},
                                "mentions": [
                                    {"key": "@_user_1", "id": "ou_peer_hermes", "id_type": "open_id", "name": "Mini-Hermes"},
                                ],
                            }
                        ],
                        "has_more": False,
                    },
                }
            )
        return _FakeResponse(status_code=404, json_data={"code": 404, "msg": "unexpected"})

    ctx = _start_test_bridge(tmp_path, handler)
    try:
        # Also inject a live WS bot sender event for ou_peer_codex to verify exact open_id merge
        ws_bot_ev = next(c for c in build_synthetic_bridge_fixtures() if c["id"] == "04_group_bot_at_self")["events"][0]
        ws_bot_ev["event"]["sender"]["sender_id"]["open_id"] = "ou_peer_codex"
        ctx["service"].ingest_raw_event(ws_bot_ev, event_type="im.message.receive_v1")

        # 1. GET /chats (with pagination + p2p exclusion note)
        c1, d1 = ctx["client"].list_chats(page_size=20)
        assert c1 == 200 and d1["ok"] is True
        assert d1["data"]["items"][0]["chat_id"] == SYNTHETIC_GROUP_CHAT_ID
        assert d1["data"]["page_token"] == "next_p2"
        assert "p2p" in d1["note"]

        # 2. GET /chats/{id}/members
        c2, d2 = ctx["client"].list_chat_members(chat_id=SYNTHETIC_GROUP_CHAT_ID)
        assert c2 == 200 and d2["data"]["items"][0]["member_id"] == SYNTHETIC_OWNER_OPEN_ID
        assert "human" in d2["note"].lower()

        # 3. GET /chats/{id}/peers with max_pages=2 scans BOTH pages and NEVER merges cli_peer_codex by name
        c3, d3 = ctx["client"].list_chat_peers(chat_id=SYNTHETIC_GROUP_CHAT_ID, page_size=2, max_pages=2)
        assert c3 == 200 and d3["ok"] is True
        assert d3["scanned_messages"] == 3
        bots = {b["open_id"]: b for b in d3["discovered_bots"]}
        assert set(bots.keys()) == {"ou_peer_codex", "ou_peer_hermes"}
        assert bots["ou_peer_codex"]["display_name"] == "Mini-Codex"
        assert bots["ou_peer_codex"]["app_id"] is None
        assert bots["ou_peer_codex"]["tentative"] is False
        assert "history_mention" in bots["ou_peer_codex"]["source"]
        assert "ws_event" in bots["ou_peer_codex"]["source"]
        # Self bot and human owner MUST NOT appear in discovered_bots
        assert "ou_bot_self" not in bots
        assert SYNTHETIC_OWNER_OPEN_ID not in bots
        # History Bot app_id stays strictly separate in observed_bot_apps
        assert d3["observed_bot_apps"] == [{"app_id": "cli_peer_codex", "source": "history_sender"}]
        assert "Discovery != Trust" in d3["note"]
    finally:
        _stop_test_bridge(ctx)


def test_legacy_muse_ingest_fails_closed_when_bridge_active(tmp_path: Path):
    from collab_probe.muse_adapter import ActiveBridgeConflictError, MuseAdapter
    from collab_probe.roster import Endpoint

    state_dir = tmp_path / "muse-node"
    state_dir.mkdir(mode=0o700)
    db_path = state_dir / "muse.db"
    ep = Endpoint("muse", "cli_muse_active", "oc_dm_1", {"muse": "ou_muse"})
    peer_apps = {"muse": "cli_muse_active"}

    class _FailIfCalledApi:
        app_id = "cli_muse_active"

        def get_message(self, mid):
            raise AssertionError("get_message MUST NOT be called when active bridge conflict triggers!")

    # Case 1: Active sibling bridge/bridge.lock held -> fail closed immediately
    br_lock = BridgeProcessLock(state_dir / "bridge")
    br_lock.acquire()
    try:
        with MuseAdapter(ep, peer_apps, db_path) as adapter:
            with pytest.raises(ActiveBridgeConflictError, match="Active feishu-at bridge"):
                adapter.ingest("om_123", _FailIfCalledApi(), process_lister=lambda: [])
    finally:
        br_lock.release()

    # Case 2: Stale leftover bridge.lock after bridge stops + different-app bridge process -> does NOT trigger conflict
    other_env = tmp_path / "other.env"
    other_env.write_text("FEISHU_APP_ID=cli_other_app\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    same_env = tmp_path / "same.env"
    same_env.write_text("FEISHU_APP_ID=cli_muse_active\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")

    class _OrdinaryApi:
        app_id = "cli_muse_active"

        def get_message(self, mid):
            return {
                "code": 0,
                "data": {
                    "items": [
                        {
                            "message_id": mid,
                            "chat_id": "oc_dm_1",
                            "msg_type": "text",
                            "body": {"content": json.dumps({"text": "hello"})},
                            "sender": {"id": "ou_owner", "id_type": "open_id", "sender_type": "user"},
                        }
                    ]
                },
            }

    with MuseAdapter(ep, peer_apps, db_path) as adapter:
        # Different app_id bridge running -> allowed
        res = adapter.ingest(
            "om_ok_1",
            _OrdinaryApi(),
            process_lister=lambda: [
                (8001, 1, f"/opt/.venv/bin/feishu-at bridge serve --env-file {other_env} --state-dir /tmp/o")
            ],
        )
        assert res == "ordinary"

        # Same app_id bridge process running -> fail closed immediately!
        with pytest.raises(ActiveBridgeConflictError, match="PID=8002"):
            adapter.ingest(
                "om_block_1",
                _FailIfCalledApi(),
                process_lister=lambda: [
                    (8002, 1, f"/opt/.venv/bin/feishu-at bridge serve --env-file {same_env} --state-dir /tmp/s")
                ],
            )


def test_waiting_claim_skips_180s_watchdog_expires_and_never_resurrects_terminal(tmp_path: Path):
    now = [50_000.0]
    feishu_sends: list[dict[str, Any]] = []

    def handler(method, url, headers=None, params=None, json_body=None):
        if "/auth/v3/tenant_access_token/internal" in url:
            return _FakeResponse(json_data={"code": 0, "tenant_access_token": "tok", "expire": 7200})
        if method == "POST" and ("/messages" in url):
            feishu_sends.append({"url": url, "body": json_body})
            return _FakeResponse(json_data={"code": 0, "data": {"message_id": f"om_out_{len(feishu_sends)}"}})
        return _FakeResponse(status_code=404, json_data={"code": 404, "msg": "unexpected"})

    ctx = _start_test_bridge(tmp_path, handler, clock=lambda: now[0])
    try:
        # 1. Create open escalated claim
        c1, d1 = ctx["client"].claim(
            message_id="om_count_root",
            decision="escalated",
            owner="daemon",
            extra={"chat_id": SYNTHETIC_GROUP_CHAT_ID, "chat_type": "group"},
        )
        assert c1 == 201 and d1["claim"]["state"] == "open"

        # 2. Worker dispatches to peer using claim_id (MUST NOT complete claim!) then marks claim waiting
        cs, ds = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="1（任务C001）",
            idempotency_key="count-hop-1",
            claim_id="om_count_root",
            mention_user_id="ou_peer_hermes",
        )
        assert cs == 200 and ds["claim_completed"] is False
        _, chk_open = ctx["client"].get_claim("om_count_root")
        assert chk_open["claim"]["state"] == "open"

        cw, dw = ctx["client"].wait_claim(
            "om_count_root",
            waiting_for="peer:ou_peer_hermes",
            wait_timeout_seconds=900,
            owner="worker",
            reason="waiting_peer_reply",
            extra={"dispatched_to": "ou_peer_hermes"},
        )
        assert cw == 200 and dw["claim"]["state"] == "waiting"
        assert dw["claim"]["waiting_for"] == "peer:ou_peer_hermes"
        assert dw["claim"]["wait_until"] == 50_900.0
        assert dw["claim"]["extra"]["chat_id"] == SYNTHETIC_GROUP_CHAT_ID
        assert dw["claim"]["extra"]["dispatched_to"] == "ou_peer_hermes"

        # 3. Advance 200s (>180s): 180s stale escalated watchdog MUST skip waiting claims!
        now[0] = 50_200.0
        _, stale_open = ctx["client"].list_claims(state="open", decision="escalated", stale_seconds=180)
        assert stale_open["count"] == 0
        _, exp_before = ctx["client"].list_claims(state="waiting", expired=True)
        assert exp_before["count"] == 0
        _, health = ctx["client"].health()
        assert health["waiting_claims"] == 1
        assert health["expired_waiting_claims"] == 0

        # 4. Advance past 900s wait timeout -> expired=true returns it; TTL prune NEVER deletes waiting claims!
        now[0] = 50_950.0
        _, exp_after = ctx["client"].list_claims(state="waiting", expired=True)
        assert exp_after["count"] == 1
        assert exp_after["claims"][0]["message_id"] == "om_count_root"
        ctx["store"].prune_expired(now=now[0] + 200_000.0, force=True)
        assert ctx["store"].get_claim("om_count_root") is not None

        # 5. Resume transitions waiting -> open cleanly
        cr, dr = ctx["client"].resume_claim("om_count_root", owner="worker", reason="peer_replied")
        assert cr == 200 and dr["claim"]["state"] == "open"
        assert dr["claim"]["waiting_for"] is None

        # 6. Final send completes claim; late wait/resume MUST return 409 and NEVER resurrect completed claim!
        cf, df = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="已完成汇报",
            origin_message_id="om_count_root",
            reply_to_message_id="om_count_root",
            mention_user_id=SYNTHETIC_OWNER_OPEN_ID,
        )
        assert cf == 200 and df["claim_completed"] is True

        cw_late, dw_late = ctx["client"].wait_claim("om_count_root", waiting_for="peer:late")
        assert cw_late == 409 and dw_late["error"] == "claim_not_open"
        cr_late, dr_late = ctx["client"].resume_claim("om_count_root")
        assert cr_late == 409 and dr_late["error"] == "claim_not_waiting"
        assert ctx["store"].get_claim("om_count_root")["state"] == "completed"
    finally:
        _stop_test_bridge(ctx)


def test_cancel_claims_physically_blocks_send_claim_id_origin_and_react(tmp_path: Path):
    api_calls: list[str] = []

    def handler(method, url, headers=None, params=None, json_body=None):
        if "/auth/v3/tenant_access_token/internal" in url:
            return _FakeResponse(json_data={"code": 0, "tenant_access_token": "tok", "expire": 7200})
        api_calls.append(f"{method} {url}")
        return _FakeResponse(json_data={"code": 0, "data": {"message_id": "om_unexpected", "reaction_id": "rx_x"}})

    ctx = _start_test_bridge(tmp_path, handler)
    try:
        # Claim 1 in group via extra.chat_id (open)
        ctx["client"].claim(
            message_id="om_stop_open",
            decision="escalated",
            owner="daemon",
            extra={"chat_id": SYNTHETIC_GROUP_CHAT_ID},
        )
        # Claim 2 in group via ingested bridge_event.chat_id (waiting, no chat_id in extra)
        ev = next(c for c in build_synthetic_bridge_fixtures() if c["id"] == "02_group_human_at_self")["events"][0]
        ctx["service"].ingest_raw_event(ev, event_type="im.message.receive_v1")
        ctx["client"].claim(message_id="om_02_group_human_at_self", decision="escalated", owner="daemon")
        ctx["client"].wait_claim("om_02_group_human_at_self", waiting_for="peer:ou_peer")

        # Claim 3 in DM (different chat_id -> must NOT be cancelled!)
        ctx["client"].claim(
            message_id="om_dm_keep",
            decision="escalated",
            owner="daemon",
            extra={"chat_id": SYNTHETIC_DM_CHAT_ID},
        )
        # Claim 4 in DM dispatched to the group (extra.dispatched_chat_id == group -> MUST be cancelled by group stop!)
        ctx["client"].claim(
            message_id="om_dm_dispatched_to_group",
            decision="escalated",
            owner="daemon",
            extra={"chat_id": SYNTHETIC_DM_CHAT_ID},
        )
        ctx["client"].wait_claim(
            "om_dm_dispatched_to_group",
            waiting_for="peer:ou_peer",
            extra={"dispatched_chat_id": SYNTHETIC_GROUP_CHAT_ID},
        )

        # Human says stop in group -> cancel_claims(chat_id=SYNTHETIC_GROUP_CHAT_ID)
        cc, dc = ctx["client"].cancel_claims(chat_id=SYNTHETIC_GROUP_CHAT_ID, owner="daemon", reason="human_stop")
        assert cc == 200 and dc["cancelled_count"] == 3
        assert set(dc["cancelled_message_ids"]) == {
            "om_stop_open",
            "om_02_group_human_at_self",
            "om_dm_dispatched_to_group",
        }
        assert ctx["store"].get_claim("om_dm_keep")["state"] == "open"
        assert ctx["store"].get_claim("om_dm_dispatched_to_group")["state"] == "cancelled"

        # Physical Gate 1: Peer dispatch with claim_id pointing to cancelled claim -> 409, ZERO Feishu calls!
        c_p, d_p = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="11（不应发出）",
            idempotency_key="hop-after-stop",
            claim_id="om_02_group_human_at_self",
            mention_user_id="ou_peer_hermes",
        )
        assert c_p == 409 and d_p["error"] == "claim_cancelled"

        # Physical Gate 2: Final reply with origin_message_id cancelled -> 409, ZERO Feishu calls!
        c_o, d_o = ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="汇报（不应发出）",
            origin_message_id="om_stop_open",
        )
        assert c_o == 409 and d_o["error"] == "claim_cancelled"

        # Physical Gate 3: /react against cancelled message_id OR claim_id -> 409, ZERO Feishu calls!
        c_r1, d_r1 = ctx["client"].react(message_id="om_stop_open", emoji_type="Typing")
        assert c_r1 == 409 and d_r1["error"] == "claim_cancelled"
        c_r2, d_r2 = ctx["client"].react(
            message_id="om_peer_hop_msg",
            emoji_type="DONE",
            claim_id="om_02_group_human_at_self",
        )
        assert c_r2 == 409 and d_r2["error"] == "claim_cancelled"

        # Terminal cancelled claim cannot be resurrected by wait/resume
        assert ctx["client"].wait_claim("om_stop_open")[0] == 409
        assert ctx["client"].resume_claim("om_stop_open")[0] == 409

        # ZERO outbound Feishu messages or reactions were sent!
        assert api_calls == []
    finally:
        _stop_test_bridge(ctx)


def test_bridge_store_migrates_legacy_claims_schema_in_place(tmp_path: Path):
    import sqlite3

    db = tmp_path / "legacy_bridge.db"
    conn = sqlite3.connect(str(db))
    conn.executescript(
        """
        CREATE TABLE bridge_claims (
            message_id TEXT PRIMARY KEY,
            decision TEXT NOT NULL,
            state TEXT NOT NULL,
            owner TEXT,
            reason TEXT,
            extra_json TEXT NOT NULL DEFAULT '{}',
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            completed_at REAL,
            sent_message_ids_json TEXT
        );
        INSERT INTO bridge_claims VALUES ('om_old_1', 'escalated', 'open', 'daemon', 'r', '{}', 1000.0, 1000.0, NULL, NULL);
        """
    )
    conn.commit()
    conn.close()

    store = BridgeStore(db)
    try:
        st, res = store.wait_claim("om_old_1", waiting_for="peer:ou_1", wait_timeout_seconds=600, now=1100.0)
        assert st == 200
        assert res["claim"]["state"] == "waiting"
        assert res["claim"]["wait_until"] == 1700.0
    finally:
        store.close()


def test_bridge_audit_endpoint_includes_relay_budget_claims_and_reactions(tmp_path: Path):
    from collab_probe.bridge_client import format_bridge_audit_text

    now = [80_000.0]

    def handler(method, url, headers=None, params=None, json_body=None):
        if "/auth/v3/tenant_access_token/internal" in url:
            return _FakeResponse(json_data={"code": 0, "tenant_access_token": "tok", "expire": 7200})
        if "/reactions" in url:
            return _FakeResponse(json_data={"code": 0, "data": {"reaction_id": "rx_1"}})
        if "/messages" in url and method == "POST":
            return _FakeResponse(json_data={"code": 0, "data": {"message_id": "om_reply_1"}})
        return _FakeResponse(status_code=404, json_data={"code": 404, "msg": "unexpected"})

    ctx = _start_test_bridge(tmp_path, handler, clock=lambda: now[0])
    try:
        fx = {c["id"]: c for c in build_synthetic_bridge_fixtures(now=now[0])}
        # Human anchor in group -> accepted & completed
        ev_h = fx["02_group_human_at_self"]["events"][0]
        ctx["service"].ingest_raw_event(ev_h, event_type="im.message.receive_v1")
        ctx["client"].claim(message_id="om_02_group_human_at_self", decision="fast", owner="daemon", extra={"chat_id": SYNTHETIC_GROUP_CHAT_ID})
        ctx["client"].react(message_id="om_02_group_human_at_self", emoji_type="OK")
        now[0] += 2.5
        ctx["client"].send(
            chat_id=SYNTHETIC_GROUP_CHAT_ID,
            text="好的",
            origin_message_id="om_02_group_human_at_self",
            reply_to_message_id="om_02_group_human_at_self",
        )
        # Bot echo without @ (must not burn relay budget)
        ctx["service"].ingest_raw_event(fx["03_group_bot_no_mention"]["events"][0], event_type="im.message.receive_v1")
        # Bot closing ack with @ (counts toward bot @, claimed silent with 0 reactions)
        ctx["service"].ingest_raw_event(fx["05_group_bot_closing_ack"]["events"][0], event_type="im.message.receive_v1")
        ctx["client"].claim(message_id="om_05_group_bot_closing_ack", decision="silent", owner="daemon", reason="closing_ack")

        code, audit = ctx["client"].audit(minutes=60, relay_limit=10)
        assert code == 200 and audit["ok"] is True
        assert audit["claims_by_decision"]["silent"] == 1
        assert audit["claims_by_state"]["completed"] == 2
        budget = audit["relay_budgets"][SYNTHETIC_GROUP_CHAT_ID]
        assert budget["anchor_message_id"] == "om_02_group_human_at_self"
        assert budget["used_with_at"] == 1
        assert budget["total_bot_messages"] == 2
        assert budget["exhausted"] is False

        by_mid = {it["message_id"]: it for it in audit["recent_items"]}
        assert by_mid["om_02_group_human_at_self"]["reactions"] == ["OK"]
        assert by_mid["om_02_group_human_at_self"]["latency_seconds"] == 2.5
        assert by_mid["om_05_group_bot_closing_ack"]["claim_decision"] == "silent"
        assert by_mid["om_05_group_bot_closing_ack"]["reactions"] == []

        rendered = format_bridge_audit_text(audit)
        assert "群聊中继预算" in rendered
        assert "1/10" in rendered
        assert "silent/completed" in rendered
    finally:
        _stop_test_bridge(ctx)


def test_bridge_send_react_done_posts_done_and_fails_open_on_reaction_error(tmp_path: Path):
    fail_react = [False]
    reactions_seen: list[tuple[str, str]] = []

    def handler(method, url, headers=None, params=None, json_body=None):
        if "/auth/v3/tenant_access_token/internal" in url:
            return _FakeResponse(json_data={"code": 0, "tenant_access_token": "tok", "expire": 7200})
        if "/reactions" in url and method == "POST":
            if fail_react[0]:
                return _FakeResponse(status_code=500, json_data={"code": 99999, "msg": "reaction_unavailable"})
            mid = url.split("/messages/")[1].split("/reactions")[0]
            emoji = (json_body or {}).get("reaction_type", {}).get("emoji_type", "")
            reactions_seen.append((mid, emoji))
            return _FakeResponse(json_data={"code": 0, "data": {"reaction_id": "rx_done_1"}})
        if "/messages" in url and method == "POST":
            return _FakeResponse(json_data={"code": 0, "data": {"message_id": "om_sent_done_1"}})
        return _FakeResponse(status_code=404, json_data={"code": 404, "msg": "unexpected"})

    ctx = _start_test_bridge(tmp_path, handler)
    try:
        # 1. Happy path: react_done=True posts DONE automatically after send succeeds
        ctx["client"].claim(message_id="om_orig_1", decision="escalated", owner="daemon")
        st1, res1 = ctx["client"].send(
            chat_id=SYNTHETIC_DM_CHAT_ID,
            text="2026年12月15日",
            reply_to_message_id="om_orig_1",
            origin_message_id="om_orig_1",
            react_done=True,
        )
        assert st1 == 200 and res1["ok"] is True
        assert res1["claim_completed"] is True
        assert res1["done_reacted"] is True
        assert reactions_seen == [("om_orig_1", "DONE")]

        # 2. Fail-open: reaction error MUST NOT fail the send (returns 200 with done_reacted=False)
        fail_react[0] = True
        ctx["client"].claim(message_id="om_orig_2", decision="escalated", owner="daemon")
        st2, res2 = ctx["client"].send(
            chat_id=SYNTHETIC_DM_CHAT_ID,
            text="依然成功发出",
            reply_to_message_id="om_orig_2",
            origin_message_id="om_orig_2",
            react_done=True,
        )
        assert st2 == 200 and res2["ok"] is True
        assert res2["claim_completed"] is True
        assert res2["done_reacted"] is False
    finally:
        _stop_test_bridge(ctx)
