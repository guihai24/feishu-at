import json
import os
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from collab_probe.coordinator import Coordinator
from collab_probe.ledger import Ledger
from collab_probe.task_tools import TaskTools
from collab_probe.tool_rpc import ToolRPC, rpc_call
from test_coordinator import C
from test_task_tools import context


@pytest.fixture
def socket_dir():
    # macOS AF_UNIX paths are limited to 104 bytes; pytest's default path exceeds that.
    with tempfile.TemporaryDirectory(prefix="fac-", dir="/private/tmp" if Path("/private/tmp").is_dir() else "/tmp") as path:
        yield Path(path)


def test_socket_capability_binds_actual_session_and_rejects_forgery(tmp_path, socket_dir):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db)
        with ToolRPC(socket_dir / "tools.sock", TaskTools(Coordinator(C, db))) as server:
            token = server.issue(ctx)
            result = rpc_call(server.path, token, "collab_dispatch", {"tasks": [{"agent": "hermes", "body": "工作"}]})
            assert result["generation"] == 1
            assert len(db.outgoing()) == 1
            for bad in ("", "forged"):
                with pytest.raises(RuntimeError):
                    rpc_call(server.path, bad, "collab_results", {"generation": 1})
            with pytest.raises(RuntimeError):
                rpc_call(server.path, token, "ingest", {"raw": {}})
            with pytest.raises(RuntimeError):
                rpc_call(server.path, token, "collab_results", {"generation": 1, "task": "other"})
            server.revoke(token)
            with pytest.raises(RuntimeError):
                rpc_call(server.path, token, "collab_results", {"generation": 1})


def test_capability_is_not_valid_until_thread_is_bound(tmp_path, socket_dir):
    with Ledger(tmp_path / "db") as db:
        ctx = context(db)
        with ToolRPC(socket_dir / "s.sock", TaskTools(Coordinator(C, db))) as server:
            token = server.reserve()
            with pytest.raises(RuntimeError): rpc_call(server.path, token, "collab_results", {"generation": 1})
            server.bind(token, ctx)
            assert rpc_call(server.path, token, "collab_dispatch", {"tasks": [{"agent": "hermes", "body": "工作"}]})["generation"] == 1


@pytest.mark.parametrize("capability", ["test_capability", "-test_capability"])
def test_stdio_mcp_initialization_list_and_real_tool_call(tmp_path, socket_dir, monkeypatch, capability):
    monkeypatch.setattr("collab_probe.tool_rpc.secrets.token_urlsafe", lambda _: capability)
    with Ledger(tmp_path / "db") as db:
        ctx = context(db)
        with ToolRPC(socket_dir / "s.sock", TaskTools(Coordinator(C, db))) as server:
            token = server.issue(ctx)
            requests = [
                {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}}},
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
                {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "collab_dispatch", "arguments": {"tasks": [{"agent": "hermes", "body": "工作"}]}}},
            ]
            # Match CodexEngine's production environment transport. A URL-safe
            # capability can start with '-', which argparse treats as an option.
            result = subprocess.run([sys.executable, "-m", "collab_probe.mcp_server", "--socket", str(server.path)],
                                    env={**os.environ, "COLLAB_CAPABILITY": token},
                                    input="".join(json.dumps(r) + "\n" for r in requests), text=True, capture_output=True, timeout=5)
            assert result.returncode == 0, result.stderr
            output = [json.loads(line) for line in result.stdout.splitlines()]
            assert output[0]["result"]["capabilities"] == {"tools": {}}
            assert {t["name"] for t in output[1]["result"]["tools"]} == {"collab_dispatch", "collab_results", "collab_report"}
            assert json.loads(output[2]["result"]["content"][0]["text"])["generation"] == 1
            assert len(db.outgoing()) == 1
