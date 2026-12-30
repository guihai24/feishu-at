"""Offline unit tests for feishu-at v0.2.10:
1. Worker never starts -> 45s auto-redispatch (capped at 2), 90s origin-return progress notice,
   180s stale alert (deduped when origin is already owner DM), zero duplicate formal replies.
2. Worker starts then dies -> heartbeat timeout triggers redispatch -> single formal reply.
3. Strict origin-return for group & DM notices; `waiting` claims are NEVER mis-redispatched.
4. Per-chat single-flight queue: 3 rapid follow-ups serialized & coalesced (preserving parent_ids,
   marking superseded claims silent so zero claims stay open); overflow notice; `/stop` & `/help`
   bypass the queue immediately; cross-chat stays parallel.
5. Deterministic OK ACK on BOTH owner `@self` AND owner `@all` trust-all; reaction failures appear
   in `BridgeStore.audit_summary()["reaction_failures"]`.
6. `merge_claim_extra` preserves existing keys & stamps `timings.schema_version = 1`; 4-stage
   `stage_latencies` computes p50/p95 + slow (>60s) without treating missing stages as 0.
"""
from __future__ import annotations

import json
from pathlib import Path
import time

from collab_probe.bridge import (
    BridgeFeishuError,
    BridgeService,
    BridgeStore,
    BridgeTokenAuth,
    FeishuBridgeApi,
)
from collab_probe.bridge_host import BridgeHostRuntime


def _make_ev(
    seq: int,
    mid: str,
    text: str,
    *,
    chat_id: str = "oc_group1",
    chat_type: str = "group",
    sender_open_id: str = "ou_owner",
    parent_id: str | None = None,
    mentions: list[dict] | None = None,
    mentions_all: bool = False,
) -> dict:
    if mentions is None:
        mentions = [{"open_id": "ou_self", "name": "Shiyu", "is_self": True}] if chat_type == "group" and not mentions_all else []
    msg = {
        "message_id": mid,
        "chat_id": chat_id,
        "chat_type": chat_type,
        "message_type": "text",
        "content": json.dumps({"text": text}, ensure_ascii=False),
    }
    if parent_id:
        msg["parent_id"] = parent_id
    return {
        "seq": seq,
        "event_type": "im.message.receive_v1",
        "message_id": mid,
        "chat_id": chat_id,
        "chat_type": chat_type,
        "sender_type": "user",
        "sender_open_id": sender_open_id,
        "mentions": mentions,
        "mentions_all": mentions_all,
        "parent_id": parent_id,
        "received_at": 1000.0 + seq,
        "stale": False,
        "raw": {"event": {"message": msg}},
    }


class _InMemoryBridgeClient:
    """In-memory BridgeClient backed by a real BridgeStore for realistic single-flight & watchdog tests."""

    def __init__(self, store: BridgeStore) -> None:
        self.store = store
        self.sent: list[dict] = []
        self.reactions: list[tuple[str, str]] = []

    def health(self):
        return 200, {"ok": True, "app_id": "cli_test", "bot_open_id": "ou_self"}

    def claim(self, **kwargs):
        claimed, code, cl_obj = self.store.claim(
            message_id=kwargs["message_id"],
            decision=kwargs["decision"],
            owner=kwargs.get("owner"),
            reason=kwargs.get("reason"),
            extra=kwargs.get("extra"),
        )
        return code, {"ok": claimed, "claimed": claimed, "claim": cl_obj}

    def get_claim(self, message_id: str):
        cl = self.store.get_claim(message_id)
        if cl is None:
            return 404, {"ok": False}
        return 200, {"ok": True, "claim": cl}

    def list_claims(self, **kwargs):
        rows = self.store.list_claims(
            state=kwargs.get("state"),
            decision=kwargs.get("decision"),
            stale_seconds=kwargs.get("stale_seconds"),
            expired=bool(kwargs.get("expired", False)),
        )
        return 200, {"ok": True, "claims": rows}

    def cancel_claims(self, **kwargs):
        res = self.store.cancel_claims(
            chat_id=kwargs.get("chat_id"),
            message_id=kwargs.get("message_id"),
            owner=kwargs.get("owner"),
            reason=kwargs.get("reason"),
        )
        return 200, res

    def merge_claim_extra(self, message_id: str, extra: dict):
        cl = self.store.merge_claim_extra(message_id, extra)
        return (200, {"ok": True, "claim": cl}) if cl else (404, {"ok": False})

    def react(self, *, message_id: str, emoji_type: str, claim_id=None):
        self.reactions.append((message_id, emoji_type))
        return 200, {"ok": True}

    def send(self, **kwargs):
        self.sent.append(kwargs)
        omid = kwargs.get("origin_message_id")
        if omid:
            self.store.mark_sent_claim(omid, sent_message_ids=[f"om_reply_{len(self.sent)}"])
        return 200, {"ok": True, "message_ids": [f"om_reply_{len(self.sent)}"]}

    def list_messages(self, *args, **kwargs):
        return 200, {"ok": True, "items": []}


def test_watchdog_worker_never_starts_redispatch_90s_notice_and_180s_dm_dedup(tmp_path: Path):
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    client = _InMemoryBridgeClient(store)
    stale_callbacks: list[tuple[str, str]] = []
    dispatches: list[str] = []

    rt = BridgeHostRuntime(
        name="Shiyu",
        client=client,
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        owner_dm_chat_id="oc_owner_dm",
        on_turn=lambda c, ev, v, ctx: dispatches.append(ev["message_id"]),
        on_stale_claim=lambda cl, stage, info: stale_callbacks.append((cl["message_id"], stage)),
        stale_redispatch_seconds=45.0,
        escalated_notice_seconds=90.0,
        stale_alert_seconds=180.0,
        max_redispatch_attempts=2,
        clock=lambda: now[0],
    )

    # 1. Group message arrives; worker never starts (no ack_worker_start called)
    ev_grp = _make_ev(1, "om_grp_1", "帮我查一下日志", chat_id="oc_group1", chat_type="group")
    assert rt.process_event(ev_grp) == "accept"
    assert ("om_grp_1", "OK") in client.reactions
    assert dispatches == ["om_grp_1"]

    # At t+46s -> Tier 1 1st redispatch fires (redispatch 1/2, remaining 1)
    now[0] = 1046.0
    rt.run_watchdog_once(now=now[0])
    assert sum(1 for m, s in stale_callbacks if m == "om_grp_1" and s == "redispatch") == 1

    # At t+95s -> Tier 1 2nd redispatch fires (redispatch 2/2, remaining 0) AND Tier 2 90s progress notice sent strictly to oc_group1
    now[0] = 1095.0
    rt.run_watchdog_once(now=now[0])
    assert sum(1 for m, s in stale_callbacks if m == "om_grp_1" and s == "redispatch") == 2
    prog_msgs = [s for s in client.sent if str(s.get("idempotency_key") or "").startswith("escalated-progress:")]
    assert len(prog_msgs) == 1
    assert prog_msgs[0]["chat_id"] == "oc_group1"
    assert prog_msgs[0].get("origin_message_id") is None
    cl_after_prog = store.get_claim("om_grp_1")
    assert cl_after_prog["state"] == "open"
    assert cl_after_prog["extra"]["progress_notice"]["sent"] is True

    # At t+145s -> capped at max_redispatch_attempts=2, NO 3rd redispatch!
    now[0] = 1145.0
    rt.run_watchdog_once(now=now[0])
    assert sum(1 for m, s in stale_callbacks if m == "om_grp_1" and s == "redispatch") == 2

    # At t+185s -> Tier 3 180s alert fires AND sends owner DM (because origin was a group, NOT owner DM)
    now[0] = 1185.0
    rt.run_watchdog_once(now=now[0])
    assert sum(1 for m, s in stale_callbacks if m == "om_grp_1" and s == "redispatch") == 2
    assert ("om_grp_1", "alert") in stale_callbacks
    alert_msgs = [s for s in client.sent if str(s.get("idempotency_key") or "").startswith("stale-alert:om_grp_1")]
    assert len(alert_msgs) == 1 and alert_msgs[0]["chat_id"] == "oc_owner_dm"

    audit = store.audit_summary(now=now[0])
    assert audit["progress_notices"]["sent_count"] == 1
    assert audit["progress_notices"]["failed_count"] == 0

    # 2. Owner DM message arrives; worker never starts -> 90s notice goes to oc_owner_dm, 180s alert is DEDUPED (no second DM!)
    now[0] = 2000.0
    ev_dm = _make_ev(2, "om_dm_1", "私聊任务", chat_id="oc_owner_dm", chat_type="p2p")
    assert rt.process_event(ev_dm) == "accept"

    now[0] = 2095.0
    rt.run_watchdog_once(now=now[0])
    dm_prog = [s for s in client.sent if s.get("idempotency_key") == "escalated-progress:om_dm_1"]
    assert len(dm_prog) == 1 and dm_prog[0]["chat_id"] == "oc_owner_dm"

    now[0] = 2185.0
    rt.run_watchdog_once(now=now[0])
    assert ("om_dm_1", "alert") in stale_callbacks
    dm_alerts = [s for s in client.sent if s.get("idempotency_key") == "stale-alert:om_dm_1"]
    assert len(dm_alerts) == 0  # Deduplicated with 90s progress notice in same owner DM!

    # 3. Waiting claim MUST NEVER be mis-redispatched!
    now[0] = 3000.0
    store.claim(message_id="om_wait_1", decision="escalated", owner="Shiyu", extra={"chat_id": "oc_group1", "chat_type": "group"})
    store.wait_claim("om_wait_1", waiting_for="peer", wait_timeout_seconds=900.0)
    now[0] = 3200.0
    rt.run_watchdog_once(now=now[0])
    assert all(m != "om_wait_1" for m, _ in stale_callbacks)
    store.close()


def test_watchdog_worker_dies_after_start_heartbeat_timeout_redispatches(tmp_path: Path):
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    client = _InMemoryBridgeClient(store)
    dispatches: list[str] = []

    rt = BridgeHostRuntime(
        name="Shiyu",
        client=client,
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: dispatches.append(ev["message_id"]),
        stale_redispatch_seconds=45.0,
        worker_heartbeat_timeout_seconds=60.0,
        max_redispatch_attempts=2,
    )

    ev = _make_ev(1, "om_die_1", "长任务", chat_id="oc_dm1", chat_type="p2p")
    assert rt.process_event(ev) == "accept"
    # Worker starts and acks at t=1005
    rec = rt.ack_worker_start("om_die_1", worker_id="w-1", now=1005.0)
    assert rec is not None and rec["state"] == "running"

    # At t=1050 (45s since start, < 60s heartbeat timeout) -> NOT redispatched yet!
    now[0] = 1050.0
    rt.run_watchdog_once(now=now[0])
    assert len(dispatches) == 1

    # Worker dies silently -> at t=1070 (65s since heartbeat) -> detected as heartbeat_timeout and auto-redispatched!
    now[0] = 1070.0
    rt.run_watchdog_once(now=now[0])
    assert len(dispatches) == 2
    assert dispatches == ["om_die_1", "om_die_1"]
    store.close()


def test_per_chat_serial_queue_coalesces_followups_preserves_parent_ids_and_control_bypasses(tmp_path: Path):
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    client = _InMemoryBridgeClient(store)
    turns: list[tuple[str, dict]] = []

    rt = BridgeHostRuntime(
        name="Shiyu",
        client=client,
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: turns.append((ev["message_id"], ctx)),
        chat_queue_max_pending=3,
    )

    # Active turn 1 in oc_group1 (async: stays open)
    assert rt.process_event(_make_ev(1, "om_1", "主任务", chat_id="oc_group1")) == "accept"
    # Cross-chat in oc_group2 runs in parallel immediately!
    assert rt.process_event(_make_ev(2, "om_other_chat", "另一个群的任务", chat_id="oc_group2")) == "accept"
    assert [m for m, _ in turns] == ["om_1", "om_other_chat"]

    # 3 rapid follow-ups in oc_group1 -> queued (NOT competing stale claims!)
    assert rt.process_event(_make_ev(3, "om_f1", "追问1", chat_id="oc_group1", parent_id="om_1")) == "queued"
    assert rt.process_event(_make_ev(4, "om_f2", "追问2", chat_id="oc_group1", parent_id="om_f1")) == "queued"
    assert rt.process_event(_make_ev(5, "om_f3", "追问3", chat_id="oc_group1", parent_id="om_f2")) == "queued"
    # 4th follow-up exceeds max_pending=3 -> explicit overflow notice!
    assert rt.process_event(_make_ev(6, "om_f4", "追问4", chat_id="oc_group1")) == "queue_overflow"
    assert any("队列上限" in s["text"] for s in client.sent)

    # Control command `/help` bypasses the queue immediately!
    assert rt.process_event(_make_ev(7, "om_help", "/help", chat_id="oc_group1")) == "help"

    # Complete turn 1 -> queued 3 follow-ups drain & coalesce into 1 turn preserving all parent_ids,
    # and om_f1/om_f2 are claimed silent (no open claims left behind!)
    store.mark_sent_claim("om_1", sent_message_ids=["om_reply_1"])
    outcomes = rt.complete_chat_turn("oc_group1", message_id="om_1", now=now[0])
    assert outcomes == ["followup_coalesced", "followup_coalesced", "accept"]
    last_mid, last_ctx = turns[-1]
    assert last_mid == "om_f3"
    cb = last_ctx["coalesced_backfill"]
    assert cb["count"] == 3
    assert [it["parent_id"] for it in cb["items"]] == ["om_1", "om_f1", "om_f2"]
    assert store.get_claim("om_f1")["decision"] == "silent"
    assert store.get_claim("om_f2")["decision"] == "silent"

    # `/stop` bypasses queue immediately and clears any queued follow-ups
    assert rt.process_event(_make_ev(8, "om_f5", "再来一条", chat_id="oc_group1")) == "queued"
    assert rt.process_event(_make_ev(9, "om_stop", "/stop", chat_id="oc_group1")) == "stop"
    assert rt.chat_queue.pending_count("oc_group1") == 0
    store.close()


def test_trust_all_ok_ack_reaction_error_audit_and_4stage_latency_stats(tmp_path: Path):
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    auth = BridgeTokenAuth(tmp_path / "bridge.token")

    class _FailReactApi(FeishuBridgeApi):
        def __init__(self) -> None:
            super().__init__("cli_test", "sec_test")

        def add_reaction(self, message_id: str, emoji_type: str) -> dict:
            raise BridgeFeishuError(99991672, "missing im:message.reactions:write_only")

    svc = BridgeService(app_id="cli_test", store=store, api=_FailReactApi(), auth=auth)

    # Reaction failure is recorded into bridge_reaction_errors and surfaced in audit_summary
    try:
        svc.handle_react({"message_id": "om_rx_1", "emoji_type": "OK"})
    except BridgeFeishuError:
        pass

    # Merge claim extra preserves existing keys + stamps schema_version=1
    store.claim(message_id="om_t1", decision="escalated", owner="Shiyu", extra={"chat_id": "oc_dm1", "keep": "yes"})
    updated = store.merge_claim_extra(
        "om_t1",
        {"timings": {"event_at": 1000.0, "claim_at": 1001.0, "dispatch_at": 1002.0, "worker_start_at": 1070.0, "send_at": 1085.0}},
    )
    assert updated["extra"]["keep"] == "yes"
    assert updated["extra"]["timings"]["schema_version"] == 1

    # Second claim with missing worker_start_at -> MUST be counted in missing_count, NOT treated as 0!
    store.claim(message_id="om_t2", decision="escalated", owner="Shiyu", extra={"chat_id": "oc_dm1"})
    store.merge_claim_extra("om_t2", {"timings": {"event_at": 1100.0, "claim_at": 1102.0, "dispatch_at": 1103.0}})

    audit = store.audit_summary(now=1200.0)
    assert audit["reaction_failures_count"] == 1
    assert audit["reaction_failures"][0]["error_code"] == "99991672"

    sl = audit["stage_latencies"]
    assert sl["dispatch_to_worker_start"]["count"] == 1
    assert sl["dispatch_to_worker_start"]["missing_count"] == 1
    assert sl["dispatch_to_worker_start"]["p50"] == 68.0
    assert sl["dispatch_to_worker_start"]["slow"] is True
    assert "dispatch_to_worker_start" in sl["slow_stages"]
    assert sl["event_to_claim"]["count"] == 2
    assert sl["event_to_claim"]["slow"] is False

    # Verify `@所有人互信` posts OK reaction deterministically
    client = _InMemoryBridgeClient(store)
    rt = BridgeHostRuntime(
        name="Shiyu",
        client=client,
        host_state_dir=tmp_path / "host2",
        owner_open_ids={"ou_owner"},
    )
    ev_trust_all = _make_ev(10, "om_all_1", "@_all 互信", chat_id="oc_group1", chat_type="group", mentions_all=True)
    assert rt.process_event(ev_trust_all) == "trust_all_checkin"
    assert ("om_all_1", "OK") in client.reactions
    store.close()


def test_progress_notice_failure_observable_in_audit_and_warning_log(tmp_path: Path, caplog):
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])

    class _FailProgressClient(_InMemoryBridgeClient):
        def send(self, **kwargs):
            if str(kwargs.get("idempotency_key") or "").startswith("escalated-progress:"):
                return 500, {"ok": False, "error": "upstream_timeout"}
            return super().send(**kwargs)

    client = _FailProgressClient(store)
    rt = BridgeHostRuntime(
        name="Shiyu",
        client=client,
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: None,
        stale_redispatch_seconds=45.0,
        escalated_notice_seconds=90.0,
        clock=lambda: now[0],
    )
    assert rt.process_event(_make_ev(1, "om_fail_pn", "任务", chat_id="oc_group1", chat_type="group")) == "accept"

    now[0] = 1095.0
    with caplog.at_level("WARNING"):
        rt.run_watchdog_once(now=now[0])
    assert any("escalated progress notice failed" in rec.message and "upstream_timeout" in rec.message for rec in caplog.records)

    audit = store.audit_summary(now=now[0])
    assert audit["progress_notices"]["sent_count"] == 0
    assert audit["progress_notices"]["failed_count"] == 1
    assert audit["progress_notices"]["failures"][0]["message_id"] == "om_fail_pn"
    assert "upstream_timeout" in audit["progress_notices"]["failures"][0]["error"]
    store.close()


def test_host_dedup_must_allow_redispatch_wake_and_single_formal_reply(tmp_path: Path):
    """Regression: host event-file write + wake-dedup hook must re-wake worker on redispatch and still send 1 formal reply."""
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    client = _InMemoryBridgeClient(store)
    events_dir = tmp_path / "events"
    events_dir.mkdir(parents=True, exist_ok=True)
    last_wake_mtime: dict[str, float] = {}
    wake_count = [0]

    def host_on_turn(c, ev, verdict, ctx):
        mid = ev["message_id"]
        ev_file = events_dir / f"{mid}.json"
        # Overwrite event file on initial dispatch AND on redispatch, bumping mtime to current logical time
        ev_file.write_text(f'{{"message_id": "{mid}", "dispatched_at": {now[0]}}}', encoding="utf-8")
        os.utime(ev_file, (now[0], now[0]))
        mtime = ev_file.stat().st_mtime
        if mtime > last_wake_mtime.get(mid, -1.0):
            last_wake_mtime[mid] = mtime
            wake_count[0] += 1

    import os
    rt = BridgeHostRuntime(
        name="Shiyu",
        client=client,
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        on_turn=host_on_turn,
        stale_redispatch_seconds=45.0,
        max_redispatch_attempts=2,
        clock=lambda: now[0],
    )

    # Initial dispatch -> wake #1 (simulate dropped wake, worker doesn't start)
    assert rt.process_event(_make_ev(1, "om_wake_1", "检查任务", chat_id="oc_group1", chat_type="group")) == "accept"
    assert wake_count[0] == 1

    # At t+46s -> 1st redispatch rewrites event file with newer mtime -> wake #2 succeeds!
    now[0] = 1046.0
    rt.run_watchdog_once(now=now[0])
    assert wake_count[0] == 2

    # Worker now starts and sends formal reply (idempotent)
    rt.ack_worker_start("om_wake_1", worker_id="w-2", now=1048.0)
    client.send(chat_id="oc_group1", text="结果：已完成", origin_message_id="om_wake_1")
    formal_replies = [s for s in client.sent if s.get("origin_message_id") == "om_wake_1"]
    assert len(formal_replies) == 1
    assert store.get_claim("om_wake_1")["state"] == "completed"
    store.close()


def test_v02102_defaults_and_redispatch_preserves_first_dispatch_at(tmp_path: Path):
    """v0.2.10.2: default progress notice 30s, redispatch 120s (max 1), and redispatch preserves first dispatch_at."""
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    client = _InMemoryBridgeClient(store)
    dispatches: list[str] = []

    rt = BridgeHostRuntime(
        name="Shiyu",
        client=client,
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        on_turn=lambda c, ev, v, ctx: dispatches.append(ev["message_id"]),
        clock=lambda: now[0],
    )
    assert rt.escalated_notice_seconds == 30.0
    assert rt.stale_redispatch_seconds == 120.0
    assert rt.max_redispatch_attempts == 1

    assert rt.process_event(_make_ev(1, "om_def_1", "测试默认值", chat_id="oc_group1", chat_type="group")) == "accept"
    assert len(dispatches) == 1
    first_dispatch_at = store.get_claim("om_def_1")["extra"]["timings"]["dispatch_at"]
    assert first_dispatch_at == 1000.0

    # At t+35s -> 30s progress notice fires, NO redispatch yet (< 120s)
    now[0] = 1035.0
    rt.run_watchdog_once(now=now[0])
    assert len(dispatches) == 1
    assert any(s.get("idempotency_key") == "escalated-progress:om_def_1" for s in client.sent)

    # At t+125s -> 1st (and only) redispatch fires; dispatch_at preserved, last_redispatch_at recorded
    now[0] = 1125.0
    rt.run_watchdog_once(now=now[0])
    assert len(dispatches) == 2
    timings = store.get_claim("om_def_1")["extra"]["timings"]
    assert timings["dispatch_at"] == first_dispatch_at
    assert timings["last_redispatch_at"] == 1125.0
    assert timings["redispatch_count"] == 1

    # At t+250s -> capped at max_redispatch_attempts=1, NO 2nd redispatch
    now[0] = 1250.0
    rt.run_watchdog_once(now=now[0])
    assert len(dispatches) == 2
    store.close()


def test_v02103_stalled_claim_releases_chat_queue_lock_and_unbound_peer_name_hint(tmp_path: Path):
    """v0.2.10.3: Tier 3 worker_stalled releases _active_chat_claim so chat never deadlocks; unbound card extracts name hint."""
    from collab_probe.unbound_peer import build_unbound_peer_decision_card_spec

    spec = build_unbound_peer_decision_card_spec(
        self_name="Muse",
        chat_id="oc_group1",
        chat_name="Agent Team",
        peer_open_id="ou_fake_peer_6a1065",
        peer_name=None,
        message_excerpt="连通性验收：请引用本消息并原生 @Dot 回复「结果：已收到 Dot 的消息」",
    )
    assert "尾号 6a1065，正文提及 Dot" in spec["body"]

    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    client = _InMemoryBridgeClient(store)
    dispatches: list[str] = []

    rt = BridgeHostRuntime(
        name="Muse",
        client=client,
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        owner_dm_chat_id="oc_owner_dm",
        on_turn=lambda c, ev, v, ctx: dispatches.append(ev["message_id"]),
        stale_redispatch_seconds=120.0,
        escalated_notice_seconds=30.0,
        stale_alert_seconds=180.0,
        max_redispatch_attempts=1,
        clock=lambda: now[0],
    )

    # Turn 1 arrives and worker never starts -> locks oc_group1
    assert rt.process_event(_make_ev(1, "om_stuck_1", "任务1", chat_id="oc_group1", chat_type="group")) == "accept"
    assert dispatches == ["om_stuck_1"]

    # Turn 2 arrives while Turn 1 is stuck -> queued
    now[0] = 1020.0
    assert rt.process_event(_make_ev(2, "om_next_2", "任务2", chat_id="oc_group1", chat_type="group")) == "queued"
    assert dispatches == ["om_stuck_1"]

    # At t+185s -> Turn 1 hits Tier 3 worker_stalled -> releases oc_group1 lock AND drains Turn 2 immediately!
    now[0] = 1185.0
    rt.run_watchdog_once(now=now[0])
    assert "om_next_2" in dispatches
    assert rt._active_chat_claim.get("oc_group1") == "om_next_2"

    # Subsequent watchdog tick does NOT redispatch already-alerted om_stuck_1
    stuck_dispatches_before = dispatches.count("om_stuck_1")
    now[0] = 1320.0
    rt.run_watchdog_once(now=now[0])
    assert dispatches.count("om_stuck_1") == stuck_dispatches_before

    # Targeted `@OtherBot 停止` in group MUST be ignored by unrelated bots
    ev_stop_other = _make_ev(
        3,
        "om_stop_other",
        "@_user_1 停止",
        chat_id="oc_group1",
        chat_type="group",
        mentions=[{"open_id": "ou_other_bot", "name": "OtherBot", "is_self": False}],
    )
    sent_before = len(client.sent)
    assert rt.process_event(ev_stop_other) == "ignore"
    assert len(client.sent) == sent_before

    # Untargeted bare `停止` in group with 0 running tasks stays silent (no idle spam)
    store.cancel_claims(chat_id="oc_group1", owner="Muse", reason="cleanup")
    ev_stop_bare = _make_ev(4, "om_stop_bare", "停止", chat_id="oc_group1", chat_type="group", mentions=[])
    sent_before = len(client.sent)
    assert rt.process_event(ev_stop_bare) == "stop"
    assert len(client.sent) == sent_before
    store.close()
