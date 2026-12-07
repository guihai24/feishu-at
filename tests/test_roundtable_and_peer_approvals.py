"""Tests for roundtable multi-@, peer session continuity, peer-owner DM approval cards,
lark-cli mutating high-risk detection, and blocked-task failure notifications.
"""
from __future__ import annotations

import json
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.claude_engine import ClaudeEngine, classify_claude_tool
from collab_probe.codex_card_runner import (
    APPROVAL_METHOD,
    CardApprovalBridge,
    _command_is_lark_mutating,
)
from collab_probe.root_ingress import RootIngress, _is_closing_ack
from collab_probe.roster import Endpoint
from collab_probe.runtime import EngineOutput, Runtime
from tests.test_claude_engine import _DummySender, _FakeCardSender, _make_fake_cli, _wait_job_done


class _RecordingEngine:
    supports_native_continuation = True

    def __init__(self, *, fail_with: Exception | None = None):
        self.fail_with = fail_with
        self.calls: list[dict] = []
        self._continuations: dict[str, tuple[str, str]] = {}
        self._sessions: dict[str, str] = {}
        self.counter = 0

    def set_continuation(self, task, session_task, engine_session):
        self._continuations[task] = (session_task, engine_session)

    def session_owner_task(self, task):
        cont = self._continuations.get(task)
        return cont[0] if cont else task

    def engine_session_id(self, task):
        return self._sessions.get(task)

    def prepare(self, task, attempt):
        cont = self._continuations.get(task)
        if cont:
            sid = cont[1]
        else:
            self.counter += 1
            sid = f"sess_{self.counter}"
        self._sessions[task] = sid
        return sid

    def run(self, context, prompt):
        self.calls.append({
            "task": context.task,
            "prompt": prompt,
            "continuation": self._continuations.get(context.task),
        })
        if self.fail_with is not None:
            raise self.fail_with
        return EngineOutput("ok", [{"session": self._sessions[context.task]}])

    def close(self):
        pass


def _make_endpoint():
    return Endpoint(
        "agy",
        "cli_agy_app",
        "oc_group_1",
        {"agy": "ou_bot_agy", "codex": "ou_bot_codex", "muse": "ou_bot_muse"},
        app_bindings={"agy": "cli_agy_app", "codex": "cli_codex_app", "muse": "cli_muse_app"},
    )


def _group_event(*, app_id: str, chat_id: str, msg_id: str, sender_type: str, sender_oid: str,
                 text: str, mentions: list[dict], parent_id: str | None = None):
    msg = {
        "message_id": msg_id,
        "chat_id": chat_id,
        "chat_type": "group",
        "message_type": "text",
        "content": json.dumps({"text": text}, ensure_ascii=False),
        "mentions": mentions,
    }
    if parent_id:
        msg["parent_id"] = parent_id
    return {
        "header": {"app_id": app_id, "event_type": "im.message.receive_v1", "event_id": f"ev_{msg_id}"},
        "event": {
            "sender": {"sender_type": sender_type, "sender_id": {"open_id": sender_oid}},
            "message": msg,
        },
    }


def test_lark_cli_mutating_classified_high_risk(tmp_path: Path):
    ws = tmp_path / "ws"
    ws.mkdir()

    # Mutating / auth lark-cli commands -> high risk, no task grant
    for cmd in [
        "lark-cli docs +create --title test",
        "lark-cli task +delete --task-id t1",
        "lark-cli im +send --chat-id oc_1 --text hi",
        "lark-cli api /open-apis/docx/v1/documents -X POST",
        "lark-cli auth login",
    ]:
        assert _command_is_lark_mutating(cmd) is not None
        cat, disc, title, grant = classify_claude_tool(
            "t1", "Bash", {"command": cmd}, cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False
        )
        assert cat == "confirmation"
        assert disc["risk"] == "high"
        assert grant is False
        assert "高风险" in title

    # Read-only lark-cli commands -> still require approval (never auto-approved!), medium risk for human
    assert _command_is_lark_mutating("lark-cli docs +search --page-size 10 --format json") is None
    bridge = CardApprovalBridge(None, None, None, allowed_roots=(ws,))
    cat, disc, _, _ = bridge._classify_codex(
        "t1",
        {"method": APPROVAL_METHOD, "params": {"kind": "command", "command": "lark-cli docs +search", "cwd": str(ws)}},
    )
    assert cat == "confirmation"
    assert disc["risk"] == "medium"


def test_closing_ack_catches_stop_continuing_phrases():
    # Genuine closing ACKs & no-reply handshakes -> suppressed
    assert _is_closing_ack("收到，docs 搜索这一步要 Owner 直接授权，我转告他，你先不用继续这轮。") is True
    assert _is_closing_ack("好的，先暂停本轮吧。") is True
    assert _is_closing_ack("辛苦了") is True
    assert _is_closing_ack("明白") is True
    assert _is_closing_ack("大家好，我是 Mini-Codex（已就绪，无需回复）。") is True
    # Actionable directives & quoted phrases (Codex counterexamples) -> NEVER suppressed!
    assert _is_closing_ack("收到，请帮我再核查一下今天的日志") is False
    assert _is_closing_ack("收到，第二轮重新评审方案B。") is False
    assert _is_closing_ack("请分析日志中的“无需回复”为什么触发误判。") is False
    assert _is_closing_ack("缓存先不用处理，请把重点放在鉴权逻辑并给出 patch。") is False
    assert _is_closing_ack("Thanks, investigate the regression.") is False


def test_human_multi_mention_roundtable_and_command_isolation(tmp_path: Path):
    ep = _make_endpoint()
    engine = _RecordingEngine()
    sender = _DummySender()
    with Runtime(ep, tmp_path / "state", engine, sender, bot_name="Mini-AGY", natural_collab=True) as rt:
        ingress = RootIngress(rt, frozenset({"ou_owner"}))
        mentions = [
            {"key": "@_user_1", "id": {"open_id": "ou_bot_codex"}, "name": "Mini-Codex"},
            {"key": "@_user_2", "id": {"open_id": "ou_bot_agy"}, "name": "Mini-AGY"},
            {"key": "@_user_3", "id": {"open_id": "ou_bot_muse"}, "name": "Muse"},
        ]

        # 1) Normal human roundtable broadcast: admitted even when self is 2nd mention!
        ev_normal = _group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_human_multi_1",
            sender_type="user", sender_oid="ou_owner",
            text="@_user_1 @_user_2 @_user_3 各自评审一下 v8 方案",
            mentions=mentions,
        )
        assert ingress.ingest(ev_normal) == "root"
        job = rt.ledger.jobs()[-1]
        body = json.loads(job["payload"])["body"]
        assert "群内多人同时被 @" in body
        assert "各自评审一下 v8 方案" in body

        # 2) Slash command `/team add @Mini-AGY` where self is 2nd mention: MUST BE IGNORED!
        ev_cmd = _group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_human_cmd_1",
            sender_type="user", sender_oid="ou_owner",
            text="@_user_1 /team add @_user_2",
            mentions=mentions[:2],
        )
        assert ingress.ingest(ev_cmd) == "ignored"

        # 3) `@所有人` announcement: MUST BE IGNORED!
        ev_all = _group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_human_all_1",
            sender_type="user", sender_oid="ou_owner",
            text="@_all @_user_2 通知一下",
            mentions=[{"key": "@_all", "id": {"open_id": "all"}, "name": "所有人"}, mentions[1]],
        )
        assert ingress.ingest(ev_all) == "ignored"


def test_guarded_bot_multi_mention_roundtable_and_guardrails(tmp_path: Path):
    ep = _make_endpoint()
    engine = _RecordingEngine()
    sender = _DummySender()
    with Runtime(ep, tmp_path / "state", engine, sender, bot_name="Mini-AGY", natural_collab=True) as rt:
        ingress = RootIngress(rt, frozenset({"ou_owner"}))
        mentions = [
            {"key": "@_user_1", "id": {"open_id": "ou_bot_codex"}, "name": "Mini-Codex"},
            {"key": "@_user_2", "id": {"open_id": "ou_bot_agy"}, "name": "Mini-AGY"},
        ]

        # 1) Bound peer Muse broadcasts roundtable review -> admitted with strict anti-fanout framing
        ev_roundtable = _group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_muse_multi_1",
            sender_type="app", sender_oid="ou_bot_muse",
            text="@_user_1 @_user_2 请各自评审 v8 全文",
            mentions=mentions,
        )
        assert ingress.ingest(ev_roundtable) == "peer_natural"
        job = rt.ledger.jobs()[-1]
        body = json.loads(job["payload"])["body"]
        assert "多人圆桌征求意见" in body
        assert "严禁调用 collab_dispatch" in body

        # 2) Peer multi-@ with terminal prefix `结果：` -> MUST BE IGNORED
        ev_terminal = _group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_muse_multi_2",
            sender_type="app", sender_oid="ou_bot_muse",
            text="@_user_1 @_user_2 结果：汇总如下",
            mentions=mentions,
        )
        assert ingress.ingest(ev_terminal) == "ignored"

        # 3) Peer `@所有人` -> MUST BE IGNORED
        ev_all = _group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_muse_all_1",
            sender_type="app", sender_oid="ou_bot_muse",
            text="@_all @_user_2 同步进展",
            mentions=[{"key": "@_all", "id": {"open_id": "all"}, "name": "所有人"}, mentions[1]],
        )
        assert ingress.ingest(ev_all) == "ignored"


def test_peer_session_continues_within_ttl_and_resets_after_expiry(tmp_path: Path):
    ep = _make_endpoint()
    engine = _RecordingEngine()
    sender = _DummySender()
    with Runtime(ep, tmp_path / "state", engine, sender, bot_name="Mini-AGY", natural_collab=True) as rt:
        # Turn 1 from Muse
        t1 = rt.run_peer_natural(
            peer_alias="muse", peer_open_id="ou_bot_muse",
            prompt="v6 全文在这里", message_id="om_m1", chat_id=ep.chat_id,
        )
        _wait_job_done(rt, t1)
        assert engine.calls[0]["continuation"] is None

        # Turn 2 from Muse 1 minute later -> MUST continue Turn 1's session!
        t2 = rt.run_peer_natural(
            peer_alias="muse", peer_open_id="ou_bot_muse",
            prompt="补充：加上背景音乐", message_id="om_m2", chat_id=ep.chat_id,
        )
        _wait_job_done(rt, t2)
        assert engine.calls[1]["continuation"] == (t1, "sess_1")

        # Simulate > 2h elapsed on conversation_sessions -> Turn 3 starts fresh
        with rt.ledger.transaction():
            rt.ledger.db.execute(
                "UPDATE conversation_sessions SET updated_at=? WHERE thread_key=?",
                (time.time() - 9000.0, f"peer:{ep.chat_id}:muse"),
            )
        t3 = rt.run_peer_natural(
            peer_alias="muse", peer_open_id="ou_bot_muse",
            prompt="全新话题", message_id="om_m3", chat_id=ep.chat_id,
        )
        _wait_job_done(rt, t3)
        assert engine.calls[2]["continuation"] is None


def test_blocked_engine_failure_sends_concise_failure_reply(tmp_path: Path):
    ep = _make_endpoint()
    engine = _RecordingEngine(fail_with=RuntimeError("Codex turn ended with status=failed"))
    sender = _DummySender()
    with Runtime(ep, tmp_path / "state", engine, sender, bot_name="Mini-Codex", natural_collab=True) as rt:
        t1 = rt.run_peer_natural(
            peer_alias="muse", peer_open_id="ou_bot_muse",
            prompt="请确认第 8 镜时长", message_id="om_fail_1", chat_id=ep.chat_id,
        )
        _wait_job_done(rt, t1)
        assert rt.ledger.execution(t1)["state"] == "blocked"
        assert len(sender.sent) == 1
        sent = sender.sent[0]
        assert sent.reply_to_message_id == "om_fail_1"
        assert "失败：" in sent.content
        assert "RuntimeError" in sent.content


def test_peer_task_routes_single_use_dm_approval_card_to_single_owner(tmp_path: Path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    state = tmp_path / "state"
    fake_cli = _make_fake_cli(tmp_path)

    tools_seq = [{"tool_name": "Bash", "input": {"command": "lark-cli docs +search --page-size 5"}}]
    monkeypatch.setenv("FAKE_CLAUDE_MODE", "can_use_tool")
    monkeypatch.setenv("FAKE_CLAUDE_TOOLS", json.dumps(tools_seq))

    ep = Endpoint(
        "claude", "cli_claude_app", "oc_group_1",
        {"claude": "ou_bot_claude", "muse": "ou_bot_muse"},
        app_bindings={"claude": "cli_claude_app", "muse": "cli_muse_app"},
    )
    engine = ClaudeEngine(state, workspace=ws, cli_path=str(fake_cli))
    engine.decline_unverified_peer_approvals = True
    sender = _DummySender()

    with Runtime(ep, state, engine, sender, bot_name="Claude-Code", binding_names={"muse": "Muse"}, natural_collab=True) as rt:
        handler = ApprovalCardHandler(rt.ledger, ep.app_id, store=rt.approval_recovery.store)
        card_sender = _FakeCardSender(handler, auto_action="approve")
        bridge = CardApprovalBridge(
            card_sender,
            handler,
            lambda tid: None,  # No direct human_root because Muse sent it!
            allowed_roots=(ws,),
            agent_name="Claude-Code",
            peer_owner_open_id="ou_owner_owner",
        )
        engine.configure_approval_bridge(bridge, rt.approval_recovery)

        task_id = rt.run_peer_natural(
            peer_alias="muse",
            peer_open_id="ou_bot_muse",
            prompt="帮我查一下这份文档",
            message_id="om_muse_doc_1",
            chat_id="oc_group_1",
        )
        _wait_job_done(rt, task_id)
        ex = rt.ledger.execution(task_id)
        assert ex["state"] == "completed"
        assert ex["final_response"] == "decisions=Bash:allow"
        assert len(card_sender.sent) == 1
        card = card_sender.sent[0]
        assert card["user_open_id"] == "ou_owner_owner"
        assert card["allow_task_grant"] is False
        assert card["disclosure"]["risk"] == "high"
        assert card["disclosure"]["expand_details"] is True
        assert "Muse" in card["title"]
        assert "Muse" in card["disclosure"]["impact"]


FAKE_CODEX_429_SERVER = r'''
import json
import os
import sys

mode = os.environ.get("FAKE_CODEX_429_MODE", "recover")
turns = 0

def send(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    req_id = req.get("id")
    method = req.get("method")
    if method == "initialize":
        send({"id": req_id, "result": {"serverInfo": {"name": "fake-codex"}}})
    elif method == "thread/start":
        send({
            "id": req_id,
            "result": {
                "thread": {"id": "thr_429_1"},
                "approvalPolicy": "on-request",
                "approvalsReviewer": "user",
            },
        })
    elif method == "turn/start":
        turns += 1
        tid = f"turn_429_{turns}"
        send({"id": req_id, "result": {"turn": {"id": tid}}})
        if turns == 1:
            if mode == "side_effect":
                send({
                    "method": "item/started",
                    "params": {"threadId": "thr_429_1", "turnId": tid, "item": {"id": "it_cmd_1", "type": "commandExecution"}},
                })
                send({
                    "method": "item/completed",
                    "params": {"threadId": "thr_429_1", "turnId": tid, "item": {"id": "it_cmd_1", "type": "commandExecution"}},
                })
            send({
                "method": "turn/completed",
                "params": {
                    "threadId": "thr_429_1",
                    "turn": {
                        "id": tid,
                        "status": "failed",
                        "error": {"message": "exceeded retry limit, last status: 429 Too Many Requests"},
                    },
                },
            })
        else:
            send({
                "method": "item/completed",
                "params": {
                    "threadId": "thr_429_1",
                    "turnId": tid,
                    "item": {"id": "it_msg_2", "type": "agentMessage", "phase": "final_answer", "text": "recovered after 429"},
                },
            })
            send({
                "method": "turn/completed",
                "params": {"threadId": "thr_429_1", "turn": {"id": tid, "status": "completed"}},
            })
'''


def test_codex_runner_retries_once_on_zero_side_effect_429_and_never_retries_after_side_effect(tmp_path: Path, monkeypatch):
    import subprocess, sys
    from collab_probe.codex_card_runner import InteractiveCodexRunner
    from tests.test_codex_card_runner import NativeFixtureRuntime, _prepare_native_host

    srv = tmp_path / "fake_codex_429.py"
    srv.write_text(FAKE_CODEX_429_SERVER, encoding="utf-8")
    ws = tmp_path / "ws"
    ws.mkdir()
    orig_home = tmp_path / "orig_home"
    orig_home.mkdir()
    codex_home = tmp_path / "codex_home"
    codex_home.mkdir()

    def _run_case(mode: str):
        monkeypatch.setenv("FAKE_CODEX_429_MODE", mode)
        ep = Endpoint("codex", f"cli_codex_{mode}", "oc_group_429", {"codex": "ou_bot_codex"})
        engine = _RecordingEngine()
        sender = _DummySender()
        with NativeFixtureRuntime(ep, tmp_path / f"state_{mode}", engine, sender, natural_collab=True) as rt:
            task_id = rt.run_local("test prompt", requester="ou_owner", message_id=f"om_429_{mode}", chat_id="oc_group_429")
            _prepare_native_host(rt, task_id, "att_1", "interactive-session")
            bridge = CardApprovalBridge(None, None, lambda _: None, allowed_roots=(ws,))
            runner = InteractiveCodexRunner(
                bridge,
                approval_recovery=rt.approval_recovery,
                child_factory=lambda cwd, env: subprocess.Popen(
                    [sys.executable, str(srv)],
                    cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                    start_new_session=True, bufsize=0,
                ),
                rate_limit_backoff_s=0.05,
            )
            return runner.run_turn(
                task_id=task_id,
                work_dir=ws,
                codex_home=codex_home,
                original_home=orig_home,
                prompt_text="review this",
                instructions="be brief",
                timeout=30.0,
                session_started=lambda sid, turn=None: rt._record_engine_session(task_id, sid, turn),
            )

    # Case 1: Zero-side-effect 429 -> automatically backs off and succeeds on retry #1!
    tid, out = _run_case("recover")
    assert tid == "thr_429_1"
    assert out.final_response == "recovered after 429"

    # Case 2: Side-effect occurred before 429 -> MUST NOT retry, AND must surface 429 in error!
    with pytest.raises(RuntimeError, match="429 Too Many Requests"):
        _run_case("side_effect")


def test_runtime_failure_notification_surfaces_readable_429_summary(tmp_path: Path):
    ep = _make_endpoint()
    engine = _RecordingEngine(
        fail_with=RuntimeError("interactive Codex turn did not complete (status=failed): exceeded retry limit, last status: 429 Too Many Requests")
    )
    sender = _DummySender()
    with Runtime(ep, tmp_path / "state", engine, sender, bot_name="Mini-Codex", natural_collab=True) as rt:
        t1 = rt.run_peer_natural(
            peer_alias="muse", peer_open_id="ou_bot_muse",
            prompt="再评审一下", message_id="om_fail_429", chat_id=ep.chat_id,
        )
        _wait_job_done(rt, t1)
        assert len(sender.sent) == 1
        assert "429 限流" in sender.sent[0].content
        assert "失败：" in sender.sent[0].content


def test_human_anchored_budget_dedups_roundtable_never_auto_resets_and_notifies_once(tmp_path: Path):
    from collab_probe.shared_ledger import SharedTaskLedger

    shared_path = tmp_path / "shared.sqlite3"
    ep_agy = Endpoint(
        "agy", "cli_agy", "oc_rt_group",
        {"agy": "ou_agy_self", "codex": "ou_codex_a", "muse": "ou_muse_a"},
        app_bindings={"agy": "cli_agy", "codex": "cli_codex", "muse": "cli_muse"},
    )
    ep_codex = Endpoint(
        "codex", "cli_codex", "oc_rt_group",
        {"codex": "ou_codex_self", "agy": "ou_agy_c", "muse": "ou_muse_c"},
        app_bindings={"codex": "cli_codex", "agy": "cli_agy", "muse": "cli_muse"},
    )
    with (
        SharedTaskLedger(shared_path) as s1,
        SharedTaskLedger(shared_path) as s2,
        Runtime(ep_agy, tmp_path / "agy", _RecordingEngine(), _DummySender(), natural_collab=True, shared_ledger=s1) as rt_agy,
        Runtime(ep_codex, tmp_path / "codex", _RecordingEngine(), _DummySender(), natural_collab=True, shared_ledger=s2) as rt_codex,
    ):
        ing_agy = RootIngress(rt_agy, {"ou_owner"}, max_group_relays=2)
        ing_codex = RootIngress(rt_codex, {"ou_owner"}, max_group_relays=2)

        # Round 1: ONE roundtable broadcast mentioning both co-located bots counts as ONLY 1 relay!
        mentions_a = [
            {"key": "@_user_1", "id": {"open_id": "ou_agy_self"}, "name": "Mini-AGY"},
            {"key": "@_user_2", "id": {"open_id": "ou_codex_a"}, "name": "Mini-Codex"},
        ]
        mentions_c = [
            {"key": "@_user_1", "id": {"open_id": "ou_agy_c"}, "name": "Mini-AGY"},
            {"key": "@_user_2", "id": {"open_id": "ou_codex_self"}, "name": "Mini-Codex"},
        ]
        assert ing_agy.ingest(_group_event(
            app_id="cli_agy", chat_id="oc_rt_group", msg_id="om_rt_1",
            sender_type="app", sender_oid="ou_muse_a", text="@_user_1 @_user_2 评审第1轮", mentions=mentions_a,
        )) == "peer_natural"
        assert ing_codex.ingest(_group_event(
            app_id="cli_codex", chat_id="oc_rt_group", msg_id="om_rt_1",
            sender_type="app", sender_oid="ou_muse_c", text="@_user_1 @_user_2 评审第1轮", mentions=mentions_c,
        )) == "peer_natural"

        # Duplicate WebSocket delivery of om_rt_1 -> ignored:duplicate, zero extra charge!
        assert ing_agy.ingest(_group_event(
            app_id="cli_agy", chat_id="oc_rt_group", msg_id="om_rt_1",
            sender_type="app", sender_oid="ou_muse_a", text="@_user_1 @_user_2 评审第1轮", mentions=mentions_a,
        )) == "ignored"
        assert ing_agy.last_drop_reason == "ignored:duplicate"

        # Round 2: counts as relay #2 (hits cap=2).
        assert ing_agy.ingest(_group_event(
            app_id="cli_agy", chat_id="oc_rt_group", msg_id="om_rt_2",
            sender_type="app", sender_oid="ou_muse_a", text="@_user_1 @_user_2 评审第2轮", mentions=mentions_a,
        )) == "peer_natural"
        assert ing_codex.ingest(_group_event(
            app_id="cli_codex", chat_id="oc_rt_group", msg_id="om_rt_2",
            sender_type="app", sender_oid="ou_muse_c", text="@_user_1 @_user_2 评审第2轮", mentions=mentions_c,
        )) == "peer_natural"

        # Even +1000s later with NO human message -> STILL blocked (no 300s timer auto-reset)!
        allowed, count = s1.consume_group_relay_budget("oc_rt_group", max_relays=2, source_message_id="om_rt_late", now=time.time() + 1000.0)
        assert allowed is False and count == 2

        # Round 3 hits relay budget -> ignored:relay_budget AND emits AT MOST ONE non-@ pause notice!
        assert ing_agy.ingest(_group_event(
            app_id="cli_agy", chat_id="oc_rt_group", msg_id="om_rt_3",
            sender_type="app", sender_oid="ou_muse_a", text="@_user_1 @_user_2 评审第3轮", mentions=mentions_a,
        )) == "ignored"
        assert ing_agy.last_drop_reason == "ignored:relay_budget"
        assert ing_codex.ingest(_group_event(
            app_id="cli_codex", chat_id="oc_rt_group", msg_id="om_rt_3",
            sender_type="app", sender_oid="ou_muse_c", text="@_user_1 @_user_2 评审第3轮", mentions=mentions_c,
        )) == "ignored"
        assert ing_codex.last_drop_reason == "ignored:relay_budget"
        total_notices = len(rt_agy.sender.sent) + len(rt_codex.sender.sent)
        assert total_notices == 1
        notice_req = (rt_agy.sender.sent + rt_codex.sender.sent)[0]
        assert notice_req.mention_id is None
        assert "无需回复" in notice_req.content

        # Same human message_id observed later by 2nd gateway must NOT wipe counts already consumed!
        s1.reset_group_relay_budget("oc_rt_group", human_message_id="om_human_1")
        assert s1.consume_group_relay_budget("oc_rt_group", max_relays=2, source_message_id="om_after_h1") == (True, 1)
        s2.reset_group_relay_budget("oc_rt_group", human_message_id="om_human_1")
        assert s1.peek_group_relay_budget("oc_rt_group", max_relays=2) == (True, 1)


def test_roundtable_broadcast_host_enforces_no_collab_dispatch_and_human_mention_is_not_broadcast(tmp_path: Path):
    ep = _make_endpoint()
    engine = _RecordingEngine()
    sender = _DummySender()
    with Runtime(ep, tmp_path / "state", engine, sender, bot_name="Mini-AGY", natural_collab=True) as rt:
        ingress = RootIngress(rt, frozenset({"ou_owner"}))
        # 1) Peer roundtable with another bot -> host restricts collab_dispatch!
        assert ingress.ingest(_group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_bcast_1",
            sender_type="app", sender_oid="ou_bot_muse",
            text="@_user_1 @_user_2 评审",
            mentions=[
                {"key": "@_user_1", "id": {"open_id": "ou_bot_codex"}, "name": "Mini-Codex"},
                {"key": "@_user_2", "id": {"open_id": "ou_bot_agy"}, "name": "Mini-AGY"},
            ],
        )) == "peer_natural"
        task_bcast = rt.ledger.jobs()[-1]["task"]
        assert rt.ledger.task_dispatch_restriction(task_bcast) == "roundtable_broadcast"
        rt.ledger.claim_job(task_bcast, "att1")
        rt.ledger.record_job_started(task_bcast, "att1", "sess1")
        ctx = rt._context(task_bcast)
        with pytest.raises(ValueError, match="collab_dispatch disabled"):
            rt.tools.call("collab_dispatch", {"tasks": [{"agent": "codex", "body": "fanout"}]}, ctx)

        # 2) Peer message mentioning @Self and human @Owner -> NOT a multi-bot roundtable!
        assert ingress.ingest(_group_event(
            app_id=ep.app_id, chat_id=ep.chat_id, msg_id="om_human_cc_1",
            sender_type="app", sender_oid="ou_bot_muse",
            text="@_user_1 帮 @_user_2 查一下",
            mentions=[
                {"key": "@_user_1", "id": {"open_id": "ou_bot_agy"}, "name": "Mini-AGY"},
                {"key": "@_user_2", "id": {"open_id": "ou_owner"}, "name": "Owner"},
            ],
        )) == "peer_natural"
        task_human_cc = rt.ledger.jobs()[-1]["task"]
        assert rt.ledger.task_dispatch_restriction(task_human_cc) is None


def test_shared_ledger_fail_closed_conflicts_ambiguity_and_unacknowledged_sweep(tmp_path: Path):
    from collab_probe.shared_ledger import SharedTaskLedger

    with SharedTaskLedger(tmp_path / "shared.sqlite3") as sl:
        t_a = sl.create_dispatch(
            root_id="root1", parent_task_id=None, chat_id="oc_1",
            from_bot="cli_a", to_bot="cli_b", from_agent="agy", to_agent="hermes",
            task_id="A1B2", now=1000.0,
        )
        sl.bind_dispatch_message(task_id="A1B2", message_id="om_disp_A")
        t_c = sl.create_dispatch(
            root_id="root1", parent_task_id=None, chat_id="oc_1",
            from_bot="cli_a", to_bot="cli_c", from_agent="agy", to_agent="hermes",
            task_id="C3D4", now=1001.0,
        )
        sl.bind_dispatch_message(task_id="C3D4", message_id="om_disp_C")

        # 1) Parent references A1B2 while body explicitly cites C3D4 -> conflict rejected (None)!
        assert sl.match_reply(
            chat_id="oc_1", from_bot="cli_a", to_agent="hermes",
            parent_id="om_disp_A", text="结果：完成任务C3D4", reply_message_id="om_rep_conflict",
            now=1005.0,
        ) is None

        # 2) No parent and body mentions BOTH A1B2 and C3D4 -> ambiguous rejected (None)!
        assert sl.match_reply(
            chat_id="oc_1", from_bot="cli_a", to_agent="hermes",
            parent_id=None, text="结果：对比任务A1B2与任务C3D4", reply_message_id="om_rep_ambig",
            now=1006.0,
        ) is None

        # 3) Acknowledge C3D4 (e.g., OK reaction received) while A1B2 stays completely unacknowledged.
        assert sl.acknowledge("C3D4", now=1010.0) is True

        # After ack_deadline (1030) + grace (150) = 1180:
        # - A1B2 (unacknowledged pending) IS released so single-flight lock to cli_b unlocks!
        # - C3D4 (acknowledged) is NEVER touched!
        released = sl.sweep_unacknowledged(grace_s=150.0, now=1200.0)
        assert [r["task_id"] for r in released] == ["A1B2"]
        assert sl.get("A1B2")["status"] == "timed_out"
        assert sl.get("A1B2")["terminal_reason"] == "ack_not_observed"
        assert sl.get("C3D4")["status"] == "acknowledged"


def test_openclaw_interactive_card_text_extraction_for_v1_v2_and_flattened_cards():
    from collab_probe.root_ingress import _extract_natural_text

    # 1) Feishu receive_v1 flattened interactive card payload
    flattened = {
        "message_type": "interactive",
        "content": json.dumps({
            "title": "评审结论",
            "elements": [[{"tag": "text", "text": "结果：方案 B 风险更低（任务A1B2 · 结果）"}]],
        }, ensure_ascii=False),
    }
    txt1 = _extract_natural_text(flattened, [])
    assert txt1 is not None and "结果：方案 B 风险更低" in txt1 and "任务A1B2" in txt1

    # 2) OpenClaw Card JSON 2.0 payload (renderMode="card" / "auto")
    card_v2 = {
        "message_type": "interactive",
        "content": json.dumps({
            "schema": "2.0",
            "header": {"title": {"tag": "plain_text", "content": "OpenClaw Review"}},
            "body": {"elements": [{"tag": "markdown", "content": "@_user_1 结果：已完成代码审查"}]},
        }, ensure_ascii=False),
    }
    txt2 = _extract_natural_text(card_v2, [{"key": "@_user_1", "id": {"open_id": "ou_bot_agy"}}])
    assert txt2 is not None and "结果：已完成代码审查" in txt2 and "@_user_1" not in txt2



