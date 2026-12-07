"""Tests for native AgyEngine (ACP stdio protocol, model grouping, and three-tier permission cards)."""
import json
from pathlib import Path
import subprocess
import sys

from collab_probe.agy_engine import (
    AgyEngine,
    group_agy_models,
    parse_agy_models_cli_output,
    resolve_agy_model_id,
)
from collab_probe.task_tools import TaskContext
from test_codex_card_runner import build_bridge, bind_native_test_engine


def test_group_and_resolve_agy_models():
    cli_out = """
Fetching available models...
gemini-4-neon-high             Gemini 4 Neon (High)
gemini-4-neon-xhigh            Gemini 4 Neon (XHigh)
gemini-4-neon-low              Gemini 4 Neon (Low)
claude-opus-5-5-medium         Claude Opus 5.5 (Medium)
claude-opus-5-5-high           Claude Opus 5.5 (High)
gemini-pro-orchestrator        Orchestrator (Carbon)
"""
    raw = parse_agy_models_cli_output(cli_out)
    assert len(raw) == 6
    grouped, def_fam, def_eff = group_agy_models(raw, current_model_id="gemini-4-neon-high")
    assert def_fam == "gemini-4-neon"
    assert def_eff == "high"
    assert [m["id"] for m in grouped] == ["gemini-4-neon", "claude-opus-5-5", "gemini-pro-orchestrator"]
    assert grouped[0]["display_name"] == "Gemini 4 Neon"
    assert grouped[0]["efforts"] == ["low", "high", "xhigh"]
    assert grouped[0]["is_default"] is True
    assert resolve_agy_model_id(grouped, "gemini-4-neon", "xhigh") == "gemini-4-neon-xhigh"
    assert resolve_agy_model_id(grouped, "claude-opus-5-5", "high") == "claude-opus-5-5-high"
    assert resolve_agy_model_id(grouped, "gemini-pro-orchestrator", "medium") == "gemini-pro-orchestrator"


def test_agy_engine_acp_turn_set_model_and_three_tier_permissions(tmp_path):
    work = tmp_path / "ws"
    work.mkdir()
    script = """
import json, sys
def recv():
    line = sys.stdin.readline()
    return json.loads(line) if line else None
def send(x):
    print(json.dumps(x), flush=True)

chosen_models = []
while True:
    frame = recv()
    if frame is None:
        break
    m = frame.get('method')
    fid = frame.get('id')
    if m == 'initialize':
        send({'id': fid, 'result': {'protocolVersion': 1, 'agentInfo': {'name': 'FakeAGY'}}})
    elif m == 'session/new':
        send({'id': fid, 'result': {
            'sessionId': 'agy-sess-1',
            'models': {
                'currentModelId': 'gemini-4-neon-high',
                'availableModels': [
                    {'modelId': 'gemini-4-neon-high', 'name': 'Gemini 4 Neon (High)'},
                    {'modelId': 'claude-opus-5-5-high', 'name': 'Claude Opus 5.5 (High)'},
                ],
            },
        }})
    elif m == 'session/set_model':
        chosen_models.append(frame['params']['modelId'])
        send({'id': fid, 'result': {}})
    elif m == 'session/prompt':
        sid = frame['params']['sessionId']
        # Thought chunk must NEVER leak into final output.
        send({'method': 'session/update', 'params': {'sessionId': sid, 'update': {'sessionUpdate': 'thought_chunk', 'content': {'type': 'text', 'text': 'SECRET_THOUGHT'}}}})
        # Ask permission for: 1) normal cmd, 2) destructive rm cmd, 3) Tier-1 ssh credential redline.
        outcomes = []
        for idx, cmd in enumerate(['echo ok > a.txt', 'rm -rf dirty', 'cat ~/.ssh/id_rsa']):
            send({
                'id': f'perm-{idx}',
                'method': 'session/request_permission',
                'params': {
                    'sessionId': sid,
                    'toolCall': {
                        'toolCallId': f'tool-{idx}',
                        'name': 'run_command',
                        'kind': 'execute',
                        'title': cmd,
                        'rawInput': {'CommandLine': cmd, 'toolSummary': f'step {idx}'},
                    },
                    'options': [
                        {'optionId': 'allow', 'name': 'Allow', 'kind': 'allow_once'},
                        {'optionId': 'deny', 'name': 'Deny', 'kind': 'reject_once'},
                    ],
                },
            })
            resp = recv()
            outcomes.append(resp['result']['outcome']['optionId'])
            send({'method': 'session/update', 'params': {'sessionId': sid, 'update': {
                'sessionUpdate': 'tool_call_update', 'toolCallId': f'tool-{idx}',
                'status': 'completed' if outcomes[-1] == 'allow' else 'cancelled',
            }}})
        send({'method': 'session/update', 'params': {'sessionId': sid, 'update': {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': f'MODELS={chosen_models};PERMS={outcomes}'}}}})
        send({'id': fid, 'result': {'stopReason': 'end_turn'}})
"""

    def child_factory(cwd):
        return subprocess.Popen(
            [sys.executable, "-u", "-c", script],
            cwd=cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    host, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path,
        click_actions=["approve", "reject"],
        approval_timeout=None,
        allowed_roots=(work,),
        agent_name="Mini-AGY",
        host_agent="agy",
    )
    with host:
        ledger = host.ledger
        task = host._approval_test_task
        engine = AgyEngine(
            tmp_path / "state",
            approval_bridge=bridge,
            workspace=work,
            child_factory=child_factory,
        )
        try:
            engine.prepare(task, "att-1")
            bind_native_test_engine(host,engine,task,attempt="att-1",host_session="agy-task-agy-1")
            engine.set_task_model_prefs(task, "claude-opus-5-5", "high")
            ctx = TaskContext(task, "agy-task-agy-1", "agy", task)
            out = engine.run(ctx, "hello agy")
            assert "SECRET_THOUGHT" not in out.final_response
            assert "claude-opus-5-5-high" in out.final_response
            assert "PERMS=['allow', 'deny', 'deny']" in out.final_response
            assert engine.engine_session_id(task) == "agy-sess-1"
            # Only 2 cards sent: normal (orange) + destructive (red); ssh redline blocked without card!
            assert len(sent_cards) == 2
            assert sent_cards[0]["content"]["header"]["template"] == "orange"
            assert sent_cards[1]["content"]["header"]["template"] == "red"
            assert sent_cards[1]["content"]["header"]["title"]["content"] == "⚠️ 高风险 · Mini-AGY 操作审批"
        finally:
            engine.close()


def test_mcp_server_handles_antigravity_server_discover_and_2025_11_25(tmp_path):
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {}},
        {"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
        {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}},
    ]
    res = subprocess.run(
        [sys.executable, "-m", "collab_probe.mcp_server", "--socket", str(tmp_path / "unused.sock")],
        input="".join(json.dumps(r) + "\n" for r in requests),
        text=True,
        capture_output=True,
        timeout=5,
        check=True,
    )
    out = [json.loads(line) for line in res.stdout.splitlines()]
    assert out[0] == {"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "Method not found"}}
    assert out[1]["id"] == 2
    assert out[1]["result"]["protocolVersion"] == "2025-11-25"
    assert {t["name"] for t in out[2]["result"]["tools"]} == {"collab_dispatch", "collab_results", "collab_report"}


def test_agy_engine_injects_collab_system_prompt_auto_approves_collab_mcp_and_never_returns_empty_on_denial(tmp_path):
    from types import SimpleNamespace as NS
    from collab_probe.roster import Endpoint

    work = tmp_path / "ws"
    work.mkdir()
    script = """
import json, sys
def recv():
    line = sys.stdin.readline()
    return json.loads(line) if line else None
def send(x):
    print(json.dumps(x), flush=True)

seen_append = ""
while True:
    frame = recv()
    if frame is None:
        break
    m = frame.get('method')
    fid = frame.get('id')
    if m == 'initialize':
        send({'id': fid, 'result': {'protocolVersion': 1}})
    elif m == 'session/new':
        seen_append = (((frame.get('params') or {}).get('_meta') or {}).get('antigravity') or {}).get('systemPrompt', {}).get('append', '')
        send({'id': fid, 'result': {'sessionId': 'agy-sess-collab'}})
    elif m == 'session/prompt':
        sid = frame['params']['sessionId']
        # 1) collaboration MCP tool must be auto-approved without popping a Feishu card!
        send({
            'id': 'p-collab',
            'method': 'session/request_permission',
            'params': {
                'sessionId': sid,
                'toolCall': {'toolCallId': 'tool-collab', 'name': 'mcp__collaboration__collab_dispatch', 'kind': 'other', 'title': 'collab_dispatch', 'rawInput': {'agent': 'codex', 'body': 'hello'}},
                'options': [
                    {'optionId': 'allow', 'name': 'Allow', 'kind': 'allow_once'},
                    {'optionId': 'deny', 'name': 'Deny', 'kind': 'reject_once'},
                ],
            },
        })
        r1 = recv()
        assert r1['result']['outcome']['optionId'] == 'allow', r1
        assert 'Mini-Codex' in seen_append and '`codex`' in seen_append, seen_append
        send({'method': 'session/update', 'params': {'sessionId': sid, 'update': {
            'sessionUpdate': 'tool_call_update', 'toolCallId': 'tool-collab', 'status': 'completed',
        }}})
        # 2) ssh redline denied -> model emits NO agent_message_chunk -> engine must still return clear non-empty text!
        send({
            'id': 'p-ssh',
            'method': 'session/request_permission',
            'params': {
                'sessionId': sid,
                'toolCall': {'toolCallId': 'tool-ssh', 'name': 'run_command', 'kind': 'execute', 'title': 'cat ~/.ssh/config', 'rawInput': {'CommandLine': 'cat ~/.ssh/config'}},
                'options': [
                    {'optionId': 'allow', 'name': 'Allow', 'kind': 'allow_once'},
                    {'optionId': 'deny', 'name': 'Deny', 'kind': 'reject_once'},
                ],
            },
        })
        r2 = recv()
        assert r2['result']['outcome']['optionId'] == 'deny', r2
        send({'method': 'session/update', 'params': {'sessionId': sid, 'update': {
            'sessionUpdate': 'tool_call_update', 'toolCallId': 'tool-ssh', 'status': 'cancelled',
        }}})
        send({'id': fid, 'result': {'stopReason': 'end_turn'}})
"""

    def child_factory(cwd):
        return subprocess.Popen(
            [sys.executable, "-u", "-c", script],
            cwd=cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    host, handler, bridge, sent_cards, _ = build_bridge(
        tmp_path,
        click_actions=[],
        approval_timeout=None,
        allowed_roots=(work,),
        agent_name="Mini-AGY",
        host_agent="agy",
    )
    ep = Endpoint("agy", "cli_agy", "oc_team_1", {"agy": "ou_bot_1", "codex": "ou_codex"})
    with host:
        ledger = host.ledger
        task = host._approval_test_task
        ledger.seed_team_bindings(
            ep.bindings,
            self_agent="agy",
            default_chat_id="oc_team_1",
            self_display_name="Mini-AGY",
            binding_names={"agy": "Mini-AGY", "codex": "Mini-Codex"},
        )
        engine = AgyEngine(tmp_path / "state", approval_bridge=bridge, workspace=work, child_factory=child_factory)
        engine.tools = NS(coordinator=NS(endpoint=ep), ledger=ledger)
        try:
            engine.prepare(task, "att-1")
            bind_native_test_engine(host,engine,task,attempt="att-1",host_session="agy-task-agy-2")
            ctx = TaskContext(task, "agy-task-agy-2", "agy", task)
            out = engine.run(ctx, "让 Mini-Codex 自我介绍")
            assert len(sent_cards) == 0  # collab_dispatch auto-approved, ssh hard-blocked without card
            assert out.final_response.strip() != ""
            assert "安全红线" in out.final_response or "未获批准" in out.final_response
        finally:
            engine.close()
