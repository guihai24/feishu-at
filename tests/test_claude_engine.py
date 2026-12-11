"""Comprehensive tests for native ClaudeEngine (`engine = "claude"`).

Exercises the real Claude Code CLI `stream-json` bidirectional control protocol
using a fake subprocess script, plus live Runtime + ApprovalCardHandler integration,
config/init_scaffold wiring, and real installed `claude` CLI model probe (when present).
"""
import base64
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from collab_probe.approval_card import ApprovalCardHandler
from collab_probe.claude_engine import (
    ClaudeEngine,
    classify_claude_tool,
    is_collab_mcp_tool,
    parse_claude_models_from_init,
)
from collab_probe.codex_card_runner import CardApprovalBridge, TaskCancelledError
from collab_probe.config import load_config
from collab_probe.init_scaffold import run_init_scaffold
from collab_probe.media import build_claude_user_content, format_image_attachments, save_image_bytes
from collab_probe.root_ingress import RootIngress
from collab_probe.roster import Endpoint
from collab_probe.runtime import Runtime
from collab_probe.task_tools import TaskContext


FAKE_CLAUDE_SCRIPT = r'''
import json
import os
import sys
import time

args = sys.argv[1:]
mode = os.environ.get("FAKE_CLAUDE_MODE", "echo")
log_file = os.environ.get("FAKE_CLAUDE_LOG")
record = {"args": args, "frames": [], "control_responses": []}

def emit(obj):
    sys.stdout.write(json.dumps(obj, ensure_ascii=False) + "\n")
    sys.stdout.flush()

def save_log():
    if log_file:
        with open(log_file, "w", encoding="utf-8") as fh:
            json.dump(record, fh, ensure_ascii=False)

def read_frame():
    line = sys.stdin.readline()
    if not line:
        return None
    obj = json.loads(line)
    record["frames"].append(obj)
    return obj

session_id = "sess_claude_001"
if "--resume" in args:
    idx = args.index("--resume")
    if idx + 1 < len(args):
        session_id = args[idx + 1]

# Wait for initialize + user message
user_msg = None
while user_msg is None:
    frame = read_frame()
    if frame is None:
        save_log()
        sys.exit(0)
    if frame.get("type") == "control_request":
        req_id = frame["request_id"]
        sub = (frame.get("request") or {}).get("subtype")
        if sub == "initialize":
            emit({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": req_id,
                    "response": {
                        "models": [
                            {"value": "default", "resolvedModel": "claude-opus-5-5", "displayName": "Default", "supportedEffortLevels": ["low", "medium", "high", "max"]},
                            {"value": "opus", "resolvedModel": "claude-opus-5-5", "displayName": "Opus", "supportedEffortLevels": ["low", "medium", "high", "max"]},
                            {"value": "sonnet", "resolvedModel": "claude-sonnet-5-5", "displayName": "Sonnet", "supportedEffortLevels": ["low", "medium", "high", "max"]},
                        ],
                    },
                },
            })
    elif frame.get("type") == "user":
        user_msg = frame

emit({"type": "system", "subtype": "init", "session_id": session_id})

if mode == "slow":
    save_log()
    time.sleep(30)
    sys.exit(0)

if mode == "can_use_tool":
    tools_to_ask = json.loads(os.environ.get("FAKE_CLAUDE_TOOLS", "[]"))
    decisions = []
    for i, item in enumerate(tools_to_ask):
        req_id = f"perm_{i}"
        emit({
            "type": "control_request",
            "request_id": req_id,
            "request": {
                "subtype": "can_use_tool",
                "tool_name": item["tool_name"],
                "input": item.get("input") or {},
                "tool_use_id": f"toolu_{i}",
            },
        })
        resp = read_frame()
        if resp is None:
            break
        record["control_responses"].append(resp)
        inner = (resp.get("response") or {}).get("response") or {}
        decisions.append(f"{item['tool_name']}:{inner.get('behavior')}")
    save_log()
    final = "decisions=" + ",".join(decisions)
    emit({"type": "assistant", "session_id": session_id, "message": {"role": "assistant", "content": [{"type": "text", "text": final}]}})
    emit({"type": "result", "subtype": "success", "is_error": False, "session_id": session_id, "result": final})
    sys.exit(0)

content = (user_msg.get("message") or {}).get("content")
if isinstance(content, list):
    types = [b.get("type") for b in content if isinstance(b, dict)]
    text = f"multimodal:{','.join(types)}"
else:
    text = f"reply:{content}"

save_log()
emit({"type": "assistant", "session_id": session_id, "message": {"role": "assistant", "content": [{"type": "text", "text": text}]}})
emit({"type": "result", "subtype": "success", "is_error": False, "session_id": session_id, "result": text})
'''


def _make_fake_cli(tmp_path: Path) -> Path:
    script = tmp_path / "fake_claude.py"
    script.write_text(FAKE_CLAUDE_SCRIPT, encoding="utf-8")
    wrapper = tmp_path / "fake-claude"
    wrapper.write_text(f"#!/bin/sh\nexec {sys.executable} {script} \"$@\"\n", encoding="utf-8")
    os.chmod(wrapper, 0o755)
    return wrapper


class _FakeCardSender:
    def __init__(self, handler: ApprovalCardHandler, *, auto_action: str = "approve"):
        self.handler = handler
        self.auto_action = auto_action
        self.sent: list[dict] = []

    def send_dm(self, operation_key: str, *, user_open_id: str, disclosure: dict, title: str | None = None, allow_task_grant: bool = False):
        mid = f"om_card_{len(self.sent) + 1}"
        cid = "oc_dm_test"
        self.sent.append({
            "operation_key": operation_key,
            "user_open_id": user_open_id,
            "disclosure": disclosure,
            "title": title,
            "allow_task_grant": allow_task_grant,
            "message_id": mid,
        })
        store = self.handler.store
        with store.ledger.transaction():
            store._prepare_card_send(
                operation_key,
                app_id=self.handler.app_id,
                expected_user=user_open_id,
                receive_id_type="open_id",
                receive_id=user_open_id,
            )
            claim = f"claim_{len(self.sent)}"
            store.claim_card_send(operation_key, owner_claim=claim)
            row = self.handler.register_card(
                operation_key,
                chat_id=cid,
                message_id=mid,
                expected_user=user_open_id,
                disclosure=disclosure,
                title=title,
            )
            store.finish_card_send(operation_key, owner_claim=claim, message_id=mid, chat_id=cid)
            if allow_task_grant:
                self.handler.allow_task_grant_for(operation_key)

        if self.auto_action in {"approve", "approve_task", "reject"}:
            def _click():
                time.sleep(0.03)
                data = SimpleNamespace(
                    header=SimpleNamespace(app_id=self.handler.app_id, event_id=f"evt_{operation_key}"),
                    event=SimpleNamespace(
                        operator=SimpleNamespace(open_id=user_open_id),
                        context=SimpleNamespace(open_message_id=mid, open_chat_id=cid),
                        action=SimpleNamespace(value={"action": self.auto_action, "operation_key": operation_key}),
                        token=f"tok_{operation_key}",
                    ),
                )
                self.handler.handle_trigger(data)

            threading.Thread(target=_click, daemon=True).start()
        return row


class _DummySender:
    def __init__(self):
        self.sent = []

    def send(self, req):
        self.sent.append(req)
        return f"om_reply_{len(self.sent)}"


def _admit_human_root(runtime: Runtime, *, chat_id: str, user_id: str, message_id: str, prompt: str) -> str:
    ingress = RootIngress(runtime, frozenset({user_id}))
    raw = {
        "header": {"app_id": runtime.endpoint.app_id, "event_type": "im.message.receive_v1", "event_id": f"ev_{message_id}"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": user_id}},
            "message": {
                "message_id": message_id,
                "chat_id": chat_id,
                "chat_type": "group",
                "message_type": "text",
                "content": json.dumps({"text": f"@_user_1 {prompt}"}, ensure_ascii=False),
                "mentions": [{"key": "@_user_1", "id": {"open_id": runtime.endpoint.bindings[runtime.endpoint.agent]}, "name": "Claude-Code"}],
            },
        },
    }
    assert ingress.ingest(raw) == "root"
    jobs = runtime.ledger.jobs()
    assert jobs
    return jobs[-1]["task"]


def _wait_job_done(runtime: Runtime, task_id: str, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        runtime.tick()
        job = runtime.ledger.job(task_id)
        if job and job["state"] in {"completed", "unknown", "blocked"}:
            return job
        ex = runtime.ledger.execution(task_id)
        if ex and ex["state"] in {"completed", "blocked"}:
            return job
        time.sleep(0.03)
    raise AssertionError(f"task {task_id} did not finish within {timeout}s")


def test_parse_claude_models_from_init():
    models, def_id, def_eff = parse_claude_models_from_init({
        "models": [
            {"value": "default", "resolvedModel": "claude-sonnet-5-5", "displayName": "Default", "supportedEffortLevels": ["low", "medium", "high"]},
            {"value": "opus", "resolvedModel": "claude-opus-5-5", "displayName": "Opus", "supportedEffortLevels": ["low", "medium", "high", "max"]},
            {"value": "sonnet", "resolvedModel": "claude-sonnet-5-5", "displayName": "Sonnet", "supportedEffortLevels": ["low", "medium", "high"]},
        ]
    })
    assert [m["id"] for m in models] == ["opus", "sonnet"]
    assert def_id == "sonnet"
    assert def_eff == "high"
    assert models[1]["is_default"] is True
    assert models[0]["is_default"] is False
    assert "claude-opus-5-5" in models[0]["display_name"]


def test_classify_claude_tool_three_tiers(tmp_path: Path):
    ws = tmp_path / "workspace"
    ws.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("hi", encoding="utf-8")

    # 1. Collaboration MCP auto-approved
    assert is_collab_mcp_tool("mcp__collaboration__collab_dispatch")
    assert not is_collab_mcp_tool("Bash")
    cat, _, _, _ = classify_claude_tool(
        "t1", "mcp__collaboration__collab_dispatch", {"tasks": []},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=True,
    )
    assert cat == "policy_accept"

    # 2. Safe read-only Bash & Read inside workspace auto-approved
    cat, _, _, _ = classify_claude_tool(
        "t1", "Bash", {"command": "git status"},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False,
    )
    assert cat == "policy_accept"
    cat, _, _, _ = classify_claude_tool(
        "t1", "Read", {"file_path": str(ws / "README.md")},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False,
    )
    assert cat == "policy_accept"

    # 3. Tier-1 hard redlines auto-declined (SSH keys / root wipe)
    cat, _, _, _ = classify_claude_tool(
        "t1", "Read", {"file_path": "~/.ssh/id_rsa"},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False,
    )
    assert cat == "policy_decline"
    cat, _, _, _ = classify_claude_tool(
        "t1", "Bash", {"command": "rm -rf /"},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False,
    )
    assert cat == "policy_decline"

    # 4. Mutating Edit inside workspace -> medium confirmation with task grant allowed
    cat, disc, title, grant = classify_claude_tool(
        "t1", "Edit", {"file_path": str(ws / "app.py")},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False,
    )
    assert cat == "confirmation"
    assert disc["risk"] == "medium"
    assert grant is True

    # 5. Destructive Bash or WebFetch -> high-risk confirmation, task grant disallowed
    cat, disc, title, grant = classify_claude_tool(
        "t1", "Bash", {"command": "rm -rf build/"},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False,
    )
    assert cat == "confirmation"
    assert disc["risk"] == "high"
    assert grant is False
    assert "高风险" in title

    cat, disc, title, grant = classify_claude_tool(
        "t1", "WebFetch", {"url": "https://example.com"},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=False,
    )
    assert cat == "confirmation"
    assert disc["risk"] == "high"
    assert grant is False

    # 6. Strict workspace fence blocks outside reads & network
    cat, _, _, _ = classify_claude_tool(
        "t1", "Read", {"file_path": str(outside)},
        cwd=str(ws), allowed_roots=(ws,), strict_workspace_fence=True,
    )
    assert cat == "policy_decline"


def test_claude_engine_basic_turn_resume_model_and_multimodal(tmp_path: Path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    state = tmp_path / "state"
    fake_cli = _make_fake_cli(tmp_path)
    log_path = tmp_path / "run.json"
    monkeypatch.setenv("FAKE_CLAUDE_MODE", "echo")
    monkeypatch.setenv("FAKE_CLAUDE_LOG", str(log_path))

    engine = ClaudeEngine(state, workspace=ws, cli_path=str(fake_cli))
    engine.media_dir = state / "media"
    started_sessions = []
    engine.session_started = lambda task, sid: started_sessions.append((task, sid))

    # Turn 1 with model prefs
    engine.set_task_model_prefs("task-1", "sonnet", "max")
    engine.prepare("task-1", "att-1")
    ctx1 = TaskContext("task-1", "claude-task-1", "claude", "task-1")
    out1 = engine.run(ctx1, "hello claude")
    assert out1.final_response == "reply:hello claude"
    assert engine.engine_session_id("task-1") == "sess_claude_001"
    assert started_sessions == [("task-1", "sess_claude_001")]

    logged1 = json.loads(log_path.read_text(encoding="utf-8"))
    assert "--model" in logged1["args"]
    assert "sonnet" in logged1["args"]
    assert "--effort" in logged1["args"]
    assert "max" in logged1["args"]
    assert "--permission-prompt-tool" in logged1["args"]

    # Cached models populated from initialize handshake
    models = engine.fetch_models()
    assert [m["id"] for m in models] == ["opus", "sonnet"]

    # Turn 2 continues session via --resume AND attaches multimodal PNG image
    png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32
    img_path = save_image_bytes(png_bytes, message_id="om_1", image_key="img_1", media_dir=engine.media_dir)
    assert img_path is not None
    prompt_with_img = f"请看这张图\n{format_image_attachments([img_path])}"
    blocks = build_claude_user_content(prompt_with_img, allowed_media_dir=engine.media_dir)
    assert isinstance(blocks, list)
    assert blocks[1]["type"] == "image"
    assert blocks[1]["source"]["media_type"] == "image/png"
    assert base64.b64decode(blocks[1]["source"]["data"]) == png_bytes

    engine.set_continuation("task-2", "task-1", "sess_claude_001")
    engine.prepare("task-2", "att-2")
    ctx2 = TaskContext("task-2", "claude-task-2", "claude", "task-2")
    out2 = engine.run(ctx2, prompt_with_img)
    assert out2.final_response == "multimodal:text,image"
    logged2 = json.loads(log_path.read_text(encoding="utf-8"))
    assert "--resume" in logged2["args"]
    assert "sess_claude_001" in logged2["args"]


def test_claude_engine_approvals_mcp_and_task_grant_via_runtime(tmp_path: Path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    state = tmp_path / "state"
    fake_cli = _make_fake_cli(tmp_path)
    log_path = tmp_path / "perm_run.json"

    tools_seq = [
        {"tool_name": "mcp__collaboration__collab_dispatch", "input": {"tasks": [{"agent": "codex", "body": "ping"}]}},
        {"tool_name": "Bash", "input": {"command": "git status"}},
        {"tool_name": "Bash", "input": {"command": "rm -rf /"}},
        {"tool_name": "Edit", "input": {"file_path": str(ws / "a.py"), "old_string": "a", "new_string": "b"}},
        {"tool_name": "Write", "input": {"file_path": str(ws / "b.py"), "content": "x = 1"}},
    ]
    monkeypatch.setenv("FAKE_CLAUDE_MODE", "can_use_tool")
    monkeypatch.setenv("FAKE_CLAUDE_TOOLS", json.dumps(tools_seq))
    monkeypatch.setenv("FAKE_CLAUDE_LOG", str(log_path))

    ep = Endpoint("claude", "cli_test_claude", "oc_group_1", {"claude": "ou_bot_claude", "codex": "ou_bot_codex"})
    engine = ClaudeEngine(state, workspace=ws, cli_path=str(fake_cli))
    sender = _DummySender()

    with Runtime(ep, state, engine, sender, bot_name="Claude-Code", natural_collab=True) as rt:
        handler = ApprovalCardHandler(rt.ledger, ep.app_id, store=rt.approval_recovery.store)
        card_sender = _FakeCardSender(handler, auto_action="approve_task")
        bridge = CardApprovalBridge(
            card_sender,
            handler,
            lambda tid: "ou_human_owner",
            allowed_roots=(ws,),
            agent_name="Claude-Code",
        )
        engine.configure_approval_bridge(bridge, rt.approval_recovery)

        task_id = _admit_human_root(
            rt,
            chat_id="oc_group_1",
            user_id="ou_human_owner",
            message_id="om_human_1",
            prompt="帮我修改 a.py 和 b.py",
        )
        _wait_job_done(rt, task_id)
        ex = rt.ledger.execution(task_id)
        assert ex["state"] == "completed"
        assert ex["final_response"] == (
            "decisions="
            "mcp__collaboration__collab_dispatch:allow,"
            "Bash:allow,"
            "Bash:deny,"
            "Edit:allow,"
            "Write:allow"
        )
        # Only ONE card was sent (for Edit); Write was auto-approved via "本任务免再问" task grant!
        assert len(card_sender.sent) == 1
        assert card_sender.sent[0]["allow_task_grant"] is True

        # Verify updatedInput preserved exact original arguments (never empty {})
        logged = json.loads(log_path.read_text(encoding="utf-8"))
        edit_resp = logged["control_responses"][3]["response"]["response"]
        assert edit_resp["behavior"] == "allow"
        assert edit_resp["updatedInput"]["file_path"] == str(ws / "a.py")


def test_claude_engine_approval_card_reject_via_runtime(tmp_path: Path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    state = tmp_path / "state"
    fake_cli = _make_fake_cli(tmp_path)

    tools_seq = [
        {"tool_name": "Bash", "input": {"command": "rm -rf build/"}},
    ]
    monkeypatch.setenv("FAKE_CLAUDE_MODE", "can_use_tool")
    monkeypatch.setenv("FAKE_CLAUDE_TOOLS", json.dumps(tools_seq))

    ep = Endpoint("claude", "cli_test_claude_rej", "oc_group_2", {"claude": "ou_bot_claude"})
    engine = ClaudeEngine(state, workspace=ws, cli_path=str(fake_cli))
    sender = _DummySender()

    with Runtime(ep, state, engine, sender, bot_name="Claude-Code", natural_collab=True) as rt:
        handler = ApprovalCardHandler(rt.ledger, ep.app_id, store=rt.approval_recovery.store)
        card_sender = _FakeCardSender(handler, auto_action="reject")
        bridge = CardApprovalBridge(
            card_sender,
            handler,
            lambda tid: "ou_human_owner",
            allowed_roots=(ws,),
            agent_name="Claude-Code",
        )
        engine.configure_approval_bridge(bridge, rt.approval_recovery)

        task_id = _admit_human_root(
            rt,
            chat_id="oc_group_2",
            user_id="ou_human_owner",
            message_id="om_human_rej_1",
            prompt="删掉 build 目录",
        )
        _wait_job_done(rt, task_id)
        ex = rt.ledger.execution(task_id)
        assert ex["state"] == "completed"
        assert ex["final_response"] == "decisions=Bash:deny"
        assert len(card_sender.sent) == 1
        assert card_sender.sent[0]["allow_task_grant"] is False
        assert card_sender.sent[0]["disclosure"]["risk"] == "high"


def test_claude_engine_unverified_peer_declines_mutating_tool(tmp_path: Path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    state = tmp_path / "state"
    fake_cli = _make_fake_cli(tmp_path)

    tools_seq = [{"tool_name": "Edit", "input": {"file_path": str(ws / "a.py")}}]
    monkeypatch.setenv("FAKE_CLAUDE_MODE", "can_use_tool")
    monkeypatch.setenv("FAKE_CLAUDE_TOOLS", json.dumps(tools_seq))

    bridge = CardApprovalBridge(
        object(), object(), lambda tid: None, allowed_roots=(ws,), agent_name="Claude-Code"
    )
    engine = ClaudeEngine(state, workspace=ws, cli_path=str(fake_cli), approval_bridge=bridge)
    engine.decline_unverified_peer_approvals = True
    engine.prepare("peer-task", "att-1")
    ctx = TaskContext("peer-task", "claude-peer-task", "claude", "peer-task")
    out = engine.run(ctx, "edit file")
    assert out.final_response == "decisions=Edit:deny"


def test_claude_engine_cancel_task_interrupts_cleanly(tmp_path: Path, monkeypatch):
    ws = tmp_path / "ws"
    ws.mkdir()
    state = tmp_path / "state"
    fake_cli = _make_fake_cli(tmp_path)
    monkeypatch.setenv("FAKE_CLAUDE_MODE", "slow")

    engine = ClaudeEngine(state, workspace=ws, cli_path=str(fake_cli), timeout=30.0)
    engine.prepare("slow-task", "att-1")
    ctx = TaskContext("slow-task", "claude-slow-task", "claude", "slow-task")

    err_box = {}

    def _runner():
        try:
            engine.run(ctx, "sleep")
        except BaseException as exc:
            err_box["exc"] = exc

    t = threading.Thread(target=_runner, daemon=True)
    t.start()
    time.sleep(0.25)
    assert engine.has_unsafe_native_execution() is True
    assert engine.cancel_task("slow-task") is True
    t.join(timeout=3.0)
    assert not t.is_alive()
    assert isinstance(err_box.get("exc"), TaskCancelledError)
    assert engine.has_unsafe_native_execution() is False


def test_claude_engine_mcp_config_permissions(tmp_path: Path):
    ws = tmp_path / "ws"
    ws.mkdir()
    state = tmp_path / "state"
    engine = ClaudeEngine(state, workspace=ws)

    class _FakeRPC:
        path = state / "tools.sock"

        def reserve(self):
            return "secret_cap_token_123"

        def bind(self, token, ctx):
            pass

    engine.rpc = _FakeRPC()
    engine.prepare("mcp-task", "att-1")
    cfg_path = engine._work("mcp-task") / "mcp-config.json"
    assert cfg_path.exists()
    mode = stat.S_IMODE(cfg_path.stat().st_mode)
    assert mode == 0o600
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    collab = cfg["mcpServers"]["collaboration"]
    assert collab["command"] == sys.executable
    assert "--socket" in collab["args"]
    assert "--token-file" in collab["args"]
    assert collab["env"]["COLLAB_CAPABILITY"] == "secret_cap_token_123"


def test_init_scaffold_and_config_support_claude(tmp_path: Path):
    state_dir = tmp_path / "claude-state"
    res = run_init_scaffold(
        agent="claude",
        app_id="cli_claude_app",
        chat_id="oc_group_123",
        self_open_id="ou_claude_self",
        owner_open_id="ou_owner_123",
        state_dir=state_dir,
        workspace=tmp_path,
        service="none",
    )
    assert res["engine"] == "claude"
    assert res["display_name"] == "Claude-Code"
    cfg = load_config(res["config_path"], "claude")
    assert cfg.engine == "claude"
    assert cfg.display_name == "Claude-Code"
    assert cfg.mode == "gateway"


@pytest.mark.skipif(not shutil.which("claude"), reason="claude CLI not installed")
def test_real_claude_cli_model_probe(tmp_path: Path):
    engine = ClaudeEngine(tmp_path / "state", workspace=tmp_path)
    models = engine.fetch_models()
    assert len(models) >= 2
    assert any(m["is_default"] for m in models)
    assert all(m.get("id") and m.get("efforts") for m in models)


def test_claude_engine_resolves_claudex_settings_and_raises_on_is_error_result(tmp_path: Path, monkeypatch):
    fake_home = tmp_path / "home"
    (fake_home / ".config" / "claudex-cli").mkdir(parents=True)
    (fake_home / ".claude").mkdir(parents=True)
    (fake_home / ".config" / "claudex-cli" / "current-provider").write_text("myprov\n", encoding="utf-8")
    settings_path = fake_home / ".claude" / "settings.myprov.json"
    settings_path.write_text('{"env": {}}', encoding="utf-8")
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("CLAUDE_SETTINGS_FILE", raising=False)

    engine = ClaudeEngine(tmp_path / "state", workspace=tmp_path)
    assert engine._resolve_settings_file() == settings_path
    cmd = engine._build_command(
        mcp_config_path=None, sys_prompt="", prior_session_id=None, model=None, effort=None,
    )
    assert "--settings" in cmd and str(settings_path) in cmd

    # Explicit ANTHROPIC_AUTH_TOKEN takes precedence over settings file discovery.
    monkeypatch.setenv("ANTHROPIC_AUTH_TOKEN", "test-tok")
    assert engine._resolve_settings_file() is None
    monkeypatch.delenv("ANTHROPIC_AUTH_TOKEN", raising=False)

    # A result frame with is_error=True and non-empty result text MUST raise RuntimeError
    # (e.g. "Not logged in · Please run /login"), never return a successful EngineOutput.
    err_cli = tmp_path / "err_claude.py"
    err_cli.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    frame = json.loads(line)\n"
        "    if frame.get('type') == 'user':\n"
        "        print(json.dumps({'type': 'result', 'subtype': 'success', 'is_error': True, 'result': 'Not logged in · Please run /login'}), flush=True)\n"
        "        break\n",
        encoding="utf-8",
    )
    err_cli.chmod(0o755)
    err_engine = ClaudeEngine(tmp_path / "state2", workspace=tmp_path, cli_path=str(err_cli))
    err_engine.prepare("t-err", "att-1")
    with pytest.raises(RuntimeError, match="未登录"):
        err_engine.run(TaskContext("t-err", "claude-t-err", "claude", "t-err"), "hi")


@pytest.mark.parametrize("exit_code", [0, 1])
def test_claude_stream_premature_exit_with_partial_chunk_fails_closed(tmp_path, caplog, exit_code):
    """If Claude CLI exits after streaming partial text without a terminal `result` frame,
    ClaudeEngine MUST fail closed (raise + log warning) and NEVER emit truncated text."""
    trunc_cli = tmp_path / f"trunc_claude_{exit_code}.py"
    trunc_cli.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    frame = json.loads(line)\n"
        "    if frame.get('type') == 'user':\n"
        "        print(json.dumps({'type': 'assistant', 'message': {'content': [{'type': 'text', 'text': '天生我材必'}]}}), flush=True)\n"
        f"        sys.exit({exit_code})\n",
        encoding="utf-8",
    )
    trunc_cli.chmod(0o755)
    engine = ClaudeEngine(tmp_path / f"state_trunc_{exit_code}", workspace=tmp_path, cli_path=str(trunc_cli))
    engine.prepare(f"t-trunc-{exit_code}", "att-1")
    with caplog.at_level("WARNING", logger="collab_probe.claude_engine"):
        with pytest.raises(RuntimeError, match="partial_chars=5"):
            engine.run(TaskContext(f"t-trunc-{exit_code}", "claude-trunc", "claude", f"t-trunc-{exit_code}"), "写一首诗")
    assert any("without terminal result event" in rec.message and "partial_chars=5" in rec.message for rec in caplog.records)


def test_claude_stream_normal_completion_with_result_frame_succeeds(tmp_path):
    ok_cli = tmp_path / "ok_claude.py"
    ok_cli.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "for line in sys.stdin:\n"
        "    frame = json.loads(line)\n"
        "    if frame.get('type') == 'user':\n"
        "        print(json.dumps({'type': 'assistant', 'message': {'content': [{'type': 'text', 'text': '天生我材必有用'}]}}), flush=True)\n"
        "        print(json.dumps({'type': 'result', 'subtype': 'success', 'is_error': False, 'session_id': 'sid-ok', 'result': '天生我材必有用'}), flush=True)\n"
        "        break\n",
        encoding="utf-8",
    )
    ok_cli.chmod(0o755)
    engine = ClaudeEngine(tmp_path / "state_ok", workspace=tmp_path, cli_path=str(ok_cli))
    engine.prepare("t-ok", "att-1")
    out = engine.run(TaskContext("t-ok", "claude-ok", "claude", "t-ok"), "写一首诗")
    assert out.final_response == "天生我材必有用"

