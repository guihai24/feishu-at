"""Offline unit tests for feishu-at v0.2.5 reconnect backfill & coalesced single-reply turns."""
from __future__ import annotations

import json
from pathlib import Path
import time

from collab_probe.bridge import BridgeService, BridgeStore, BridgeTokenAuth, FeishuBridgeApi
from collab_probe.bridge_backfill import coalesce_backfill_events, filter_and_sort_backfill_messages
from collab_probe.bridge_host import BridgeHostRuntime


def _rest_msg(
    mid: str,
    text: str,
    create_s: int,
    *,
    sender_type: str = "user",
    sender_id: str = "ou_owner",
    parent_id: str | None = None,
    mentions: list[dict] | None = None,
) -> dict:
    item = {
        "message_id": mid,
        "msg_type": "text",
        "create_time": str(create_s * 1000),
        "sender": {"sender_type": sender_type, "id": sender_id},
        "body": {"content": json.dumps({"text": text}, ensure_ascii=False)},
    }
    if parent_id:
        item["parent_id"] = parent_id
    if mentions:
        item["mentions"] = mentions
    return item


class _FakeBackfillApi(FeishuBridgeApi):
    """Stub ONLY the lowest `_request_json` seam so real `list_chats`/`list_messages` signatures run."""

    def __init__(self, chats: list[dict], messages_by_chat: dict[str, list[dict] | Exception]) -> None:
        super().__init__("cli_test", "sec_test")
        self._chats = chats
        self._messages_by_chat = messages_by_chat

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params=None,
        json_body=None,
        timeout: float = 15.0,
        allow_error_codes=frozenset(),
    ) -> dict:
        if path == "/open-apis/im/v1/chats":
            return {"code": 0, "data": {"items": list(self._chats), "has_more": False}}
        if path == "/open-apis/im/v1/messages":
            cid = str((params or {}).get("container_id") or "")
            val = self._messages_by_chat.get(cid, [])
            if isinstance(val, Exception):
                raise val
            return {"code": 0, "data": {"items": list(val), "has_more": False}}
        raise AssertionError(f"unexpected Feishu path in backfill test: {method} {path}")


def test_filter_and_sort_guardrails_replied_proactive_stop_and_bots():
    now_s = int(time.time())
    items = [
        # Out-of-order descending items (as Feishu returns)
        _rest_msg("om_3", "第三条新任务", now_s - 60),
        # Proactive bot broadcast AFTER om_2 with NO parent_id must NOT falsely mark om_2 as replied
        _rest_msg("om_bot_broadcast", "定时播报", now_s - 90, sender_type="app", sender_id="cli_test"),
        _rest_msg("om_2", "第二条补充", now_s - 120),
        # Exact self reply to om_1 -> om_1 MUST be skipped
        _rest_msg("om_bot_reply_1", "好的已处理", now_s - 150, sender_type="app", sender_id="cli_test", parent_id="om_1"),
        _rest_msg("om_1", "第一条已回复过", now_s - 180),
        # Unverifiable peer bot message (REST only has cli_other) -> MUST be skipped fail-closed
        _rest_msg("om_peer_bot", "同伴发来的", now_s - 100, sender_type="app", sender_id="cli_other"),
    ]
    out = filter_and_sort_backfill_messages(
        items,
        chat_id="oc_dm1",
        chat_type="p2p",
        self_app_id="cli_test",
        min_create_ms=(now_s - 600) * 1000,
    )
    mids = [r["event"]["message"]["message_id"] for r in out]
    assert mids == ["om_2", "om_3"]

    # Same-batch owner /stop drops all obsolete messages at or before /stop, keeping only post-stop message
    items_with_stop = [
        _rest_msg("om_after_stop", "重新帮我查天气", now_s - 20),
        _rest_msg("om_stop", "/stop", now_s - 40),
        _rest_msg("om_obsolete", "帮我重构整个仓库", now_s - 80),
    ]
    out2 = filter_and_sort_backfill_messages(
        items_with_stop,
        chat_id="oc_dm1",
        chat_type="p2p",
        self_app_id="cli_test",
        owner_open_ids={"ou_owner"},
        min_create_ms=(now_s - 600) * 1000,
    )
    assert [r["event"]["message"]["message_id"] for r in out2] == ["om_after_stop"]


def test_bridge_reconnect_backfill_dm_dedup_fail_open_and_cooldown(tmp_path: Path):
    now_s = int(time.time())
    fake_mono = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db")
    auth = BridgeTokenAuth(tmp_path / "bridge.token")
    api = _FakeBackfillApi(
        chats=[{"chat_id": "oc_broken_group"}],
        messages_by_chat={
            "oc_owner_dm": [
                _rest_msg("om_dm_3", "顺便调成 16:9", now_s - 60),
                _rest_msg("om_dm_2", "背景换暖色一点", now_s - 120),
                _rest_msg("om_dm_1", "帮我改一下头像图", now_s - 180),
                _rest_msg("om_too_old", "半小时前的旧消息", now_s - 2400),
            ],
            "oc_broken_group": RuntimeError("99991672 missing im:message.group_msg"),
        },
    )
    svc = BridgeService(
        app_id="cli_test",
        store=store,
        api=api,
        auth=auth,
        bot_open_id="ou_self",
        backfill_window_seconds=600.0,
        backfill_cooldown_seconds=30.0,
        seed_chat_ids=["oc_owner_dm"],
        clock=lambda: fake_mono[0],
    )

    # First backfill succeeds even though oc_broken_group fails (fail-open), recovers all 3 DM messages in ascending order
    res1 = svc.backfill_missed_messages(now_epoch=float(now_s))
    assert res1["ok"] is True and res1["skipped"] is False
    assert res1["inserted"] == 3
    assert len(res1["errors"]) == 1

    page = store.list_events(since_id=0, limit=50, bot_open_id="ou_self")
    evs = page["events"]
    assert [e["message_id"] for e in evs] == ["om_dm_1", "om_dm_2", "om_dm_3"]
    assert all(e["backfilled"] is True for e in evs)
    assert all(e["stale"] is False for e in evs)

    # Immediate automatic backfill inside 30s cooldown is skipped
    res_cd = svc.backfill_missed_messages(now_epoch=float(now_s))
    assert res_cd["skipped"] is True and res_cd["reason"] == "cooldown_active"

    # Forced repeat backfill inserts 0 duplicates (UNIQUE message_id)
    res_dup = svc.backfill_missed_messages(force=True, now_epoch=float(now_s))
    assert res_dup["inserted"] == 0

    # Health exposes last_backfill summary
    assert svc.health_payload()["last_backfill"]["inserted"] == 0
    store.close()


def test_bridge_host_coalesces_3_backfilled_messages_into_single_turn_and_silences_ack(tmp_path: Path):
    claims: list[dict] = []
    reactions: list[tuple[str, str]] = []
    turns: list[tuple[dict, dict]] = []

    class _FakeClient:
        def health(self):
            return 200, {"ok": True, "app_id": "cli_test", "bot_open_id": "ou_self"}

        def claim(self, **kwargs):
            claims.append(kwargs)
            return 201, {"ok": True, "claimed": True, "claim": {"message_id": kwargs["message_id"]}}

        def react(self, *, message_id: str, emoji_type: str, claim_id=None):
            reactions.append((message_id, emoji_type))
            return 200, {"ok": True}

        def list_messages(self, *args, **kwargs):
            return 200, {"ok": True, "items": []}

        def list_claims(self, **kwargs):
            return 200, {"ok": True, "claims": []}

    rt = BridgeHostRuntime(
        name="Shiyu",
        client=_FakeClient(),
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        trusted_peer_open_ids=set(),
        owner_label="Shiyu",
        on_turn=lambda c, ev, v, ctx: turns.append((ev, ctx)),
    )

    def _bf_ev(seq: int, mid: str, text: str) -> dict:
        return {
            "seq": seq,
            "event_type": "im.message.receive_v1",
            "message_id": mid,
            "chat_id": "oc_owner_dm",
            "chat_type": "p2p",
            "sender_type": "user",
            "sender_open_id": "ou_owner",
            "mentions": [],
            "stale": False,
            "backfilled": True,
            "raw": {"event": {"message": {"message_type": "text", "content": json.dumps({"text": text}, ensure_ascii=False)}}},
        }

    # Case 1: 3 identical messages + 1 closing ack during disconnect -> ack silenced, 3 messages merged into 1 single turn!
    batch = [
        _bf_ev(1, "om_a1", "在吗"),
        _bf_ev(2, "om_a2", "在吗"),
        _bf_ev(3, "om_a3", "在吗"),
        _bf_ev(4, "om_ack", "收到，谢谢"),
    ]
    outcomes = rt.process_event_batch(batch)
    assert len(turns) == 1
    anchor_ev, turn_ctx = turns[0]
    assert anchor_ev["message_id"] == "om_a3"
    cb = turn_ctx["coalesced_backfill"]
    assert cb["count"] == 3
    assert cb["superseded_message_ids"] == ["om_a1", "om_a2"]
    assert "连续发送 3 次相同内容" in cb["summary"]

    # om_a1 & om_a2 are silent-claimed as backfill_coalesced; om_ack gets CheckMark, om_a3 gets OK.
    silent_reasons = {c["message_id"]: c.get("reason") for c in claims if c.get("decision") == "silent"}
    assert silent_reasons["om_a1"] == "backfill_coalesced_into:om_a3"
    assert silent_reasons["om_a2"] == "backfill_coalesced_into:om_a3"
    assert "om_ack" in silent_reasons
    assert reactions == [("om_ack", "CheckMark"), ("om_a3", "OK")]
    assert "silent" in outcomes

    # Case 2: 3 distinct follow-up messages -> numbered coalesced summary
    distinct = [_bf_ev(10, "om_b1", "改头像"), _bf_ev(11, "om_b2", "换暖色"), _bf_ev(12, "om_b3", "16:9")]
    grouped = coalesce_backfill_events(distinct)
    assert len(grouped) == 1 and grouped[0]["kind"] == "coalesced"
    assert "1. 改头像" in grouped[0]["summary"] and "3. 16:9" in grouped[0]["summary"]
