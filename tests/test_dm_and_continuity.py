"""Tests for DM (p2p) ingress, multi-turn conversation continuity, /new reset, and thread/resume."""
import json
from threading import Event
import time

import pytest

from collab_probe.codex_card_runner import InteractiveCodexRunner
from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import EngineOutput, Runtime
from test_codex_card_runner import build_bridge, launch_script
from test_coordinator import C
from test_runtime import Sender, settle


def dm_event(msg_id, text, *, user="ou_user", chat_id="oc_dm_1", msg_type="text", parent_id=None, mentions=None):
    content = (
        json.dumps({"text": text}, ensure_ascii=False)
        if msg_type == "text"
        else json.dumps({"title": "", "content": [[{"tag": "text", "text": text}]]}, ensure_ascii=False)
    )
    msg = {
        "chat_id": chat_id,
        "chat_type": "p2p",
        "message_id": msg_id,
        "message_type": msg_type,
        "content": content,
    }
    if parent_id is not None:
        msg["parent_id"] = parent_id
    if mentions is not None:
        msg["mentions"] = mentions
    return {
        "header": {"app_id": "cli_c", "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": user}},
            "message": msg,
        },
    }


def group_event(msg_id, text, *, user="ou_user", parent_id=None):
    msg = {
        "chat_id": "oc_test",
        "chat_type": "group",
        "message_id": msg_id,
        "message_type": "text",
        "content": json.dumps({"text": f"@_user_1 {text}"}, ensure_ascii=False),
        "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_c_c"}, "mentioned_type": "bot"}],
    }
    if parent_id is not None:
        msg["parent_id"] = parent_id
    return {
        "header": {"app_id": "cli_c", "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": user}},
            "message": msg,
        },
    }


class MultiTurnEngine:
    """Stub engine that tracks continuations and simulates Codex thread IDs."""
    deferred_native_session = True

    def __init__(self, *, slow_first: Event | None = None):
        self.tools = None
        self.slow_first = slow_first
        self.calls = []
        self._continuations = {}
        self._sessions = {}
        self._counter = 0

    def set_continuation(self, task, session_task, engine_session):
        self._continuations[task] = (session_task, engine_session)

    def session_owner_task(self, task):
        cont = self._continuations.get(task)
        return cont[0] if cont else task

    def engine_session_id(self, task):
        return self._sessions.get(task)

    def prepare(self, task, attempt):
        return f"interactive-{task}"

    def run(self, context, prompt):
        cont = self._continuations.get(context.task)
        if cont is None:
            self._counter += 1
            tid = f"thr-{self._counter}"
        else:
            tid = cont[1]
        self._sessions[context.task] = tid
        self.session_started(context.task, tid)
        if self.slow_first is not None and len(self.calls) == 0:
            self.slow_first.wait(3)
        self.calls.append({
            "task": context.task,
            "prompt": prompt,
            "continuation": cont,
            "thread_id": tid,
            "owner_task": self.session_owner_task(context.task),
        })
        return EngineOutput(f"[{tid}] {prompt}", [])

    def close(self):
        pass


def test_dm_ingress_authorization_and_reply_routing(tmp_path):
    sender = Sender()
    engine = MultiTurnEngine()
    with Runtime(C, tmp_path, engine, sender) as runtime:
        # allow_dm=False rejects DM by default.
        assert RootIngress(runtime, {"ou_user"}, allow_dm=False).ingest(dm_event("om_d0", "hi")) == "ignored"
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)
        # Foreign user in DM is rejected.
        assert ingress.ingest(dm_event("om_d_bad", "hi", user="ou_stranger")) == "ignored"
        # Mentioning another bot in DM is rejected.
        assert ingress.ingest(
            dm_event("om_d_other", "@_user_1 hi", mentions=[{"key": "@_user_1", "id": {"open_id": "ou_h_c"}}])
        ) == "ignored"
        # Authorized user plain DM text & post are admitted and replied to DM chat without @ tag.
        assert ingress.ingest(dm_event("om_d1", "你好")) == "root"
        settle(runtime, lambda: len(sender.sent) == 1)
        assert sender.sent[0].chat_id == "oc_dm_1"
        post = json.loads(sender.sent[0].content)["zh_cn"]["content"]
        tags = [item["tag"] for row in post for item in row]
        assert "at" not in tags
        assert post[0][0]["text"] == "[thr-1] 你好"

        # Second DM message (rich post) automatically resumes thr-1!
        assert ingress.ingest(dm_event("om_d2", "接着说", msg_type="post")) == "root"
        settle(runtime, lambda: len(sender.sent) == 2)
        assert sender.sent[1].chat_id == "oc_dm_1"
        assert engine.calls[1]["thread_id"] == "thr-1"
        assert engine.calls[1]["owner_task"] == engine.calls[0]["task"]


def test_reset_commands_and_quote_reply_session_branching(tmp_path):
    sender = Sender()
    engine = MultiTurnEngine()
    with Runtime(C, tmp_path, engine, sender) as runtime:
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)

        # Turn 1 in group -> thr-1, bot replies with om_1.
        assert ingress.ingest(group_event("om_g1", "第一轮")) == "root"
        settle(runtime, lambda: len(sender.sent) == 1)
        reply_1_id = runtime.ledger.root(engine.calls[0]["task"])["message"]
        assert reply_1_id == "om_1"
        assert sender.sent[0].chat_id == "oc_test"

        # Standalone /new clears session and immediately replies without invoking engine.
        assert ingress.ingest(group_event("om_g_reset", "/new")) == "root"
        settle(runtime, lambda: len(sender.sent) == 2)
        assert len(engine.calls) == 1
        assert "已开启新对话" in sender.sent[1].content

        # Turn 2 after /new starts fresh thread thr-2.
        assert ingress.ingest(group_event("om_g2", "全新话题")) == "root"
        settle(runtime, lambda: len(sender.sent) == 3)
        assert engine.calls[1]["thread_id"] == "thr-2"
        assert engine.calls[1]["continuation"] is None

        # Turn 3 quote-replies to Turn 1's bot reply (om_1) -> jumps back to thr-1!
        assert ingress.ingest(group_event("om_g3", "回到第一轮继续", parent_id=reply_1_id)) == "root"
        settle(runtime, lambda: len(sender.sent) == 4)
        assert engine.calls[2]["thread_id"] == "thr-1"
        assert engine.calls[2]["owner_task"] == engine.calls[0]["task"]

        # "/new 带着新需求" resets and immediately runs in fresh thr-3.
        assert ingress.ingest(group_event("om_g4", "/new 带着新需求")) == "root"
        settle(runtime, lambda: len(sender.sent) == 5)
        assert engine.calls[3]["thread_id"] == "thr-3"
        assert engine.calls[3]["prompt"] == "带着新需求"
        assert engine.calls[3]["continuation"] is None


def test_rapid_fire_same_thread_turns_serialize_and_chain_session(tmp_path):
    release = Event()
    sender = Sender()
    engine = MultiTurnEngine(slow_first=release)
    with Runtime(C, tmp_path, engine, sender) as runtime:
        ingress = RootIngress(runtime, {"ou_user"}, allow_dm=True)
        assert ingress.ingest(dm_event("om_r1", "第一句")) == "root"
        assert ingress.ingest(dm_event("om_r2", "第二句")) == "root"
        # Kick tick so Turn 1 starts while Turn 2 stays pending (same thread_key serialized).
        runtime.tick()
        runtime.tick()
        time.sleep(0.05)
        assert len(engine.calls) == 0
        release.set()
        settle(runtime, lambda: len(sender.sent) == 2)
        assert len(engine.calls) == 2
        assert engine.calls[0]["thread_id"] == "thr-1"
        assert engine.calls[1]["thread_id"] == "thr-1"
        assert engine.calls[1]["owner_task"] == engine.calls[0]["task"]


def test_interactive_codex_runner_resume_enforces_user_approval_policy(tmp_path):
    from test_codex_card_runner import hosted_codex_runner

    work = tmp_path / "work"
    work.mkdir()
    codex_home = work / "codex-home"
    codex_home.mkdir()
    orig_home = tmp_path / "orig"
    orig_home.mkdir()

    script = """
import json, sys
def recv(): return json.loads(sys.stdin.readline())
def send(x): print(json.dumps(x), flush=True)
init = recv()
send({'id': init['id'], 'result': {}})
assert recv()['method'] == 'initialized'
res = recv()
assert res['method'] == 'thread/resume'
assert res['params']['threadId'] == 'thr-existing'
assert res['params']['approvalPolicy'] == 'on-request'
assert res['params']['approvalsReviewer'] == 'user'
send({'id': res['id'], 'result': {'approvalPolicy': 'on-request', 'approvalsReviewer': 'user', 'thread': {'id': 'thr-existing'}}})
turn = recv()
send({'id': turn['id'], 'result': {'turn': {'id': 'turn-2', 'status': 'inProgress'}}})
send({'method': 'item/completed', 'params': {'threadId': 'thr-existing', 'turnId': 'turn-2', 'item': {'type': 'agentMessage', 'id': 'm1', 'phase': 'final_answer', 'text': 'RESUMED_OK'}}})
send({'method': 'turn/completed', 'params': {'threadId': 'thr-existing', 'turn': {'id': 'turn-2', 'status': 'completed'}}})
# Real codex app-server stays alive until host closes stdin after turn completion.
sys.stdin.readline()
"""
    ledger, handler, bridge, _, _ = build_bridge(tmp_path, allowed_roots=(work,))
    with ledger:
        runner = hosted_codex_runner(bridge, child_factory=launch_script(script))
        tid, output = runner.run_turn(
            task_id=ledger._approval_test_task,
            work_dir=work,
            codex_home=codex_home,
            original_home=orig_home,
            prompt_text="continue",
            instructions="test",
            session_id="thr-existing",
            timeout=10,
        )
        assert tid == "thr-existing"
        assert output.final_response == "RESUMED_OK"
