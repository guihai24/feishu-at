"""Offline tests for `feishu-at doctor`, `status`, `up`, and setup-feishu reaction scope."""
from __future__ import annotations

import fcntl
import os
from pathlib import Path
import subprocess
import time

from collab_probe.doctor import (
    build_permission_auth_url,
    extract_missing_scopes,
    format_doctor_report,
    run_doctor,
)
from collab_probe.health import (
    format_status_text,
    inspect_gateway_status,
    install_and_start_service,
    write_health_snapshot,
)
from collab_probe.init_scaffold import run_init_scaffold
from collab_probe.setup_feishu import DEFAULT_SCOPES


def _write_env(path: Path, app_id: str = "cli_test_app", secret: str = "sec_test_123", mode: int = 0o600) -> Path:
    path.write_text(f"FEISHU_APP_ID={app_id}\nFEISHU_APP_SECRET={secret}\n", encoding="utf-8")
    os.chmod(path, mode)
    return path


def test_setup_feishu_includes_reaction_write_scope():
    assert "im:message.reactions:write_only" in DEFAULT_SCOPES
    assert "im:chat.members:read" in DEFAULT_SCOPES
    assert "im:message.group_msg" in DEFAULT_SCOPES


def test_extract_missing_scopes_from_violations_and_msg():
    payload = {
        "code": 99991672,
        "msg": "Access denied. One of the following scopes is required: [im:chat:readonly, im:chat.members:read].",
        "error": {"permission_violations": [{"subject": "im:message.group_msg"}]},
    }
    scopes = extract_missing_scopes(payload)
    assert scopes == ["im:message.group_msg", "im:chat:readonly", "im:chat.members:read"]
    url = build_permission_auth_url("cli_test_app", scopes)
    assert url is not None
    assert "open.feishu.cn/app/cli_test_app/auth?q=" in url
    assert "im:message.group_msg" in url


def test_doctor_standalone_env_and_probe_send_auto_recalls(tmp_path):
    env_file = _write_env(tmp_path / "hermes.env", mode=0o600)
    calls: list[tuple[str, str]] = []

    def fake_http(method, url, *, headers=None, json_body=None, params=None, timeout=10):
        calls.append((method, url))
        if url.endswith("/tenant_access_token/internal"):
            return {"code": 0, "tenant_access_token": "t-fake-token"}
        if url.endswith("/bot/v3/info"):
            return {"code": 0, "bot": {"app_name": "Test-Bot", "open_id": "ou_bot_self"}}
        if url.endswith("/im/v1/chats"):
            return {"code": 0, "data": {"items": [{"chat_id": "oc_group1", "name": "Agent Team"}]}}
        if url.endswith("/im/v1/chats/oc_group1/members"):
            return {"code": 0, "data": {"items": [{"member_id": "ou_owner"}]}}
        if url.endswith("/im/v1/messages") and method == "GET":
            return {"code": 0, "data": {"items": []}}
        if url.endswith("/im/v1/messages") and method == "POST":
            return {"code": 0, "data": {"message_id": "om_probe_root"}}
        if url.endswith("/im/v1/messages/om_probe_root/reactions"):
            return {"code": 0, "data": {"reaction_id": "r_1"}}
        if url.endswith("/im/v1/messages/om_probe_root/reply"):
            return {"code": 0, "data": {"message_id": "om_probe_reply"}}
        if method == "DELETE" and "/im/v1/messages/" in url:
            return {"code": 0}
        raise AssertionError(f"unexpected call: {method} {url}")

    report = run_doctor(env_file=env_file, chat_id="oc_group1", probe_send=True, http_request=fake_http)
    assert report["ok"] is True
    assert report["bot_open_id"] == "ou_bot_self"
    assert ("DELETE", "https://open.feishu.cn/open-apis/im/v1/messages/om_probe_reply") in calls
    assert ("DELETE", "https://open.feishu.cn/open-apis/im/v1/messages/om_probe_root") in calls
    rendered = format_doctor_report(report)
    assert "全部必检项通过" in rendered
    assert "sec_test_123" not in rendered


def test_doctor_reports_99991672_scopes_and_auth_url_and_recalls_partial_probe(tmp_path):
    env_file = _write_env(tmp_path / "loose.env", mode=0o644)
    deleted: list[str] = []

    def fake_http(method, url, *, headers=None, json_body=None, params=None, timeout=10):
        if url.endswith("/tenant_access_token/internal"):
            return {"code": 0, "tenant_access_token": "t-fake"}
        if url.endswith("/bot/v3/info"):
            return {"code": 0, "bot": {"app_name": "Test-Bot", "open_id": "ou_bot_self"}}
        if url.endswith("/im/v1/chats"):
            return {"code": 0, "data": {"items": [{"chat_id": "oc_group1", "name": "Team"}]}}
        if url.endswith("/im/v1/chats/oc_group1/members"):
            return {
                "code": 99991672,
                "msg": "Access denied. Required: [im:chat.members:read]",
            }
        if url.endswith("/im/v1/messages") and method == "GET":
            return {
                "code": 99991672,
                "msg": "Access denied.",
                "error": {"permission_violations": [{"subject": "im:message.group_msg"}]},
            }
        if url.endswith("/im/v1/messages") and method == "POST":
            return {"code": 0, "data": {"message_id": "om_root_only"}}
        if url.endswith("/im/v1/messages/om_root_only/reactions"):
            return {
                "code": 99991672,
                "msg": "Access denied: [im:message.reactions:write_only]",
            }
        if url.endswith("/im/v1/messages/om_root_only/reply"):
            return {"code": 0, "data": {"message_id": "om_reply_2"}}
        if method == "DELETE":
            deleted.append(url.rsplit("/", 1)[-1])
            return {"code": 0}
        raise AssertionError(f"unexpected call: {method} {url}")

    report = run_doctor(env_file=env_file, chat_id="oc_group1", probe_send=True, http_request=fake_http)
    assert report["ok"] is False
    assert report["warnings"]  # 0644 permission warning
    assert deleted == ["om_reply_2", "om_root_only"]
    hist_check = next(c for c in report["checks"] if c["name"] == "chat_history")
    assert hist_check["status"] == "fail"
    assert hist_check["details"]["missing_scopes"] == ["im:message.group_msg"]
    assert "open.feishu.cn/app/cli_test_app/auth?q=" in hist_check["details"]["auth_url"]
    assert hist_check["details"]["requires_republish"] is True
    text = format_doctor_report(report)
    assert "一键开通链接" in text
    assert "创建版本并点击发布" in text


def test_status_distinguishes_stopped_vs_live_owner_lock(tmp_path):
    state = tmp_path / "state"
    cred = _write_env(tmp_path / "feishu.env")
    res = run_init_scaffold(
        agent="codex",
        app_id="cli_test_app",
        chat_id="oc_group1",
        self_open_id="ou_bot_self",
        owner_open_id="ou_owner",
        state_dir=state,
        credential_file=cred,
        service="none",
    )
    cfg = Path(res["config_path"])

    # Even if a stale health.json says ws_connected=True, without owner.lock status MUST be stopped.
    now = time.time()
    write_health_snapshot(
        state,
        agent="codex",
        engine="codex",
        app_id="cli_test_app",
        status="ready",
        ws_connected=True,
        started_at=now - 120,
        last_event_at=now - 10,
        last_message_id="om_1",
        last_verdict="root",
        pid=999999,
    )
    stopped = inspect_gateway_status(cfg, "codex", now=now)
    assert stopped["alive"] is False
    assert stopped["status"] == "stopped"
    assert stopped["ws_connected"] is False

    # Hold owner.lock in a real child process (flock is per-open-file-description; child guarantees cross-process lock).
    lock_file = state / "owner.lock"
    holder = subprocess.Popen(
        [
            "python3",
            "-c",
            (
                "import fcntl, sys, time; "
                "f = open(sys.argv[1], 'a+'); "
                "fcntl.flock(f, fcntl.LOCK_EX); "
                "print('LOCKED', flush=True); "
                "sys.stdin.readline()"
            ),
            str(lock_file),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "LOCKED"
        live = inspect_gateway_status(cfg, "codex", now=now)
        assert live["alive"] is True
        assert live["ws_connected"] is True
        assert live["status"] == "running"
        rendered = format_status_text(live)
        assert "运行中" in rendered
        assert "cli_test_app" in rendered
    finally:
        if holder.stdin:
            holder.stdin.write("bye\n")
            holder.stdin.flush()
        holder.wait(timeout=5)


def test_up_installs_launchd_and_systemd_services(tmp_path):
    state = tmp_path / "state"
    cred = _write_env(tmp_path / "feishu.env")
    res = run_init_scaffold(
        agent="claude",
        engine="claude",
        app_id="cli_test_app",
        chat_id="oc_group1",
        self_open_id="ou_bot_self",
        owner_open_id="ou_owner",
        state_dir=state,
        credential_file=cred,
        service="none",
    )
    cfg = Path(res["config_path"])

    # Dry-run on Linux does not touch filesystem or run commands
    dry = install_and_start_service(cfg, "claude", dry_run=True, platform="linux", home_dir=tmp_path / "home_dry")
    assert dry["service_kind"] == "systemd"
    assert dry["started"] is False
    assert not Path(dry["service_path"]).exists()

    # Live install on Linux with fake runner
    linux_cmds: list[list[str]] = []

    def fake_runner(cmd, **kwargs):
        linux_cmds.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    linux_res = install_and_start_service(
        cfg, "claude", platform="linux", home_dir=tmp_path / "home_linux", runner=fake_runner
    )
    assert linux_res["started"] is True
    assert Path(linux_res["service_path"]).is_file()
    assert linux_cmds == [
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", "fac-claude.service"],
    ]

    # Live install on macOS: bootout returning 1 is allowed (first-time load)
    mac_cmds: list[list[str]] = []

    def fake_mac_runner(cmd, **kwargs):
        mac_cmds.append(cmd)
        rc = 1 if cmd[1] == "bootout" else 0
        return subprocess.CompletedProcess(cmd, rc, "", "")

    mac_res = install_and_start_service(
        cfg, "claude", platform="darwin", home_dir=tmp_path / "home_mac", runner=fake_mac_runner
    )
    assert mac_res["started"] is True
    assert Path(mac_res["service_path"]).is_file()
    assert [c[1] for c in mac_cmds] == ["bootout", "bootstrap", "kickstart"]
