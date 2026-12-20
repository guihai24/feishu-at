"""Offline tests for `feishu-at doctor`, `status`, `up`, and setup-feishu reaction scope."""
from __future__ import annotations

import fcntl
import os
from pathlib import Path
import subprocess
import sys
import time

from collab_probe.doctor import (
    _classify_process,
    build_permission_auth_url,
    describe_feishu_error,
    extract_missing_scopes,
    format_doctor_report,
    run_doctor,
    run_doctor_wait_scopes,
    scan_local_receivers,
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

    report = run_doctor(
        env_file=env_file,
        chat_id="oc_group1",
        probe_send=True,
        http_request=fake_http,
        process_lister=lambda: [],
    )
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

    report = run_doctor(
        env_file=env_file,
        chat_id="oc_group1",
        probe_send=True,
        http_request=fake_http,
        process_lister=lambda: [],
    )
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


def test_230001_error_hint_is_context_aware():
    chat_err = describe_feishu_error("cli_test", {"code": 230001, "msg": "invalid param"}, context="chat_history")
    assert "chat_id" in chat_err["hint"]
    assert "open_id" not in chat_err["hint"]

    user_err = describe_feishu_error("cli_test", {"code": 230001, "msg": "invalid param"}, context="user_dm")
    assert "open_id" in user_err["hint"]


def test_scan_local_receivers_handles_multi_bot_duplicate_and_bare_foreground(tmp_path):
    cfg = tmp_path / "runtime.toml"
    cfg.write_text("", encoding="utf-8")

    # 1. Healthy multi-bot host (3 distinct agents, target codex supervised by systemd cgroup): PASS
    healthy_procs = [
        (101, 1, f"/venv/bin/python -m collab_probe serve --config {cfg} --agent codex --receiver-owner"),
        (102, 1, "/venv/bin/python -m collab_probe serve --config /other/agy.toml --agent agy --receiver-owner"),
        (103, 1, "/venv/bin/python -m collab_probe serve --config /other/claude.toml --agent claude --receiver-owner"),
    ]
    res_ok = scan_local_receivers(
        config_path=cfg,
        agent="codex",
        process_lister=lambda: healthy_procs,
        cgroup_reader=lambda pid: "0::/user.slice/user-1000.slice/user@1000.service/app.slice/fac-codex.service\n",
        home_dir=tmp_path,
        platform="linux",
    )
    assert res_ok[0]["status"] == "pass"

    # 1b. nohup process reparented to ppid=1 in session scope is NOT supervised: WARN
    res_nohup = scan_local_receivers(
        config_path=cfg,
        agent="codex",
        process_lister=lambda: healthy_procs,
        cgroup_reader=lambda pid: "0::/user.slice/user-1000.slice/session-42.scope\n",
        home_dir=tmp_path,
        platform="linux",
    )
    assert res_nohup[0]["status"] == "warn"
    assert "nohup" in res_nohup[0]["summary"]

    # 2. Duplicate independent processes for same agent: hard FAIL with copy-pasteable kill snippet
    dup_procs = [
        (201, 1, f"/venv/bin/python -m collab_probe serve --config {cfg} --agent codex"),
        (202, 99, f"/venv/bin/python -m collab_probe serve --config {cfg} --agent codex"),
    ]
    res_dup = scan_local_receivers(
        config_path=cfg,
        agent="codex",
        process_lister=lambda: dup_procs,
        cgroup_reader=lambda pid: None,
        home_dir=tmp_path,
        platform="linux",
    )
    assert res_dup[0]["status"] == "fail"
    assert res_dup[0]["required"] is True
    assert "kill 202" in res_dup[0]["details"]["fix_snippet"]

    # 3. Real-world Hermes 3-process wrapper tree with inline Python containing "checkout" AND an
    #    unrelated interactive Hermes CLI session whose inline `-c` code embeds `/root/.hermes/hermes-agent`
    #    (interactive CLI must be IGNORED; gateway tree must collapse sh -> python -> python into 1 instance!)
    hermes_tree_procs = [
        (256, 55, "python3 -c 'root = \"/root/.hermes/hermes-agent\"; import hermes_cli.chat'"),
        (257, 55, "python3 -c 'root = \"/root/.hermes/hermes-agent\"; print(\"cron\")' cron run"),
        (300, 1, "/bin/sh -c 'hermes gateway run'"),
        (301, 300, "python3 -c 'msg = \"interrupted hermes update checkout\"; root = \"/root/.hermes/hermes-agent\"' gateway run"),
        (302, 301, "/opt/hermes/.venv/bin/python -m hermes_cli.gateway run --status-file /tmp/s"),
        (399, 1, "/venv/bin/python -m collab_probe doctor --env-file /tmp/e"),
    ]
    # 3a. Bare / nohup cgroup -> 1 instance (PIDs 256/257 NOT counted!), WARN unsupervised (NOT duplicate!)
    res_bare = scan_local_receivers(
        process_lister=lambda: hermes_tree_procs,
        cgroup_reader=lambda pid: "0::/user.slice/user-1000.slice/session-7.scope\n",
        home_dir=tmp_path,
        platform="linux",
    )
    assert res_bare[0]["status"] == "warn"
    assert len(res_bare[0]["details"]["detected"]["hermes"]) == 1
    assert res_bare[0]["details"]["detected"]["hermes"][0]["pids"] == [300, 301, 302]
    assert "未由系统守护托管" in res_bare[0]["summary"]
    assert "独立实例" not in res_bare[0]["summary"]

    # 3b. Supervised by systemd cgroup -> 1 logical instance, PASS!
    res_sup = scan_local_receivers(
        process_lister=lambda: hermes_tree_procs,
        cgroup_reader=lambda pid: "0::/system.slice/hermes-gateway.service\n",
        home_dir=tmp_path,
        platform="linux",
    )
    assert res_sup[0]["status"] == "pass"
    assert len(res_sup[0]["details"]["detected"]["hermes"]) == 1

    # 3c. Container cgroup (`0::/` or `kubepods`) -> SKIP with restart=always guidance (neither WARN nor fake PASS)
    for cg in ("0::/\n", "0::/kubepods.slice/kubepods-besteffort.slice/pod123\n"):
        res_ctr = scan_local_receivers(
            process_lister=lambda: hermes_tree_procs,
            cgroup_reader=lambda pid, c=cg: c,
            home_dir=tmp_path,
            platform="linux",
        )
        assert res_ctr[0]["status"] == "skip"
        assert "容器" in res_ctr[0]["summary"]
        assert "restart=always" in res_ctr[0]["summary"]

    # 3d. Two independent Hermes trees -> warns about 2 independent instances
    two_hermes = hermes_tree_procs + [(401, 1, "python3 /usr/local/bin/hermes gateway run")]
    res_two = scan_local_receivers(
        process_lister=lambda: two_hermes,
        cgroup_reader=lambda pid: "0::/system.slice/hermes-gateway.service\n",
        home_dir=tmp_path,
        platform="linux",
    )
    assert res_two[0]["status"] == "warn"
    assert "2 个独立实例" in res_two[0]["summary"]


def test_wait_timeout_without_wait_scopes_errors():
    res = subprocess.run(
        [sys.executable, "-m", "collab_probe", "doctor", "--wait-timeout", "15"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 2
    assert "--wait-timeout requires --wait-scopes" in res.stderr


def test_classify_process_launchers_modules_and_control_subcmds(tmp_path):
    # Real-world launcher variants MUST match
    assert _classify_process("python3 -m hermes_cli.main gateway run")[0] == "hermes"
    assert _classify_process("python3 -m hermes_cli gateway start")[0] == "hermes"
    assert _classify_process("npx -y openclaw gateway run")[0] == "openclaw"
    assert _classify_process("pnpm dlx openclaw gateway run")[0] == "openclaw"
    assert _classify_process("bunx hermes gateway run")[0] == "hermes"
    assert _classify_process("uv run hermes gateway run")[0] == "hermes"

    # Control / status / stop / restart commands MUST NOT be counted as live gateways
    assert _classify_process("hermes gateway status")[0] is None
    assert _classify_process("hermes gateway stop")[0] is None
    assert _classify_process("hermes gateway restart")[0] is None
    assert _classify_process("hermes gateway install")[0] is None
    assert _classify_process("npx openclaw gateway status")[0] is None
    assert _classify_process("python3 -m hermes_cli.main gateway status")[0] is None

    # Mixed cgroup in a tree: unsupervised PID must NOT be masked by a container PID
    mixed_tree = [
        (500, 1, "hermes gateway run"),
        (501, 500, "python3 -m hermes_cli.gateway run"),
    ]
    res_mixed = scan_local_receivers(
        process_lister=lambda: mixed_tree,
        cgroup_reader=lambda pid: "0::/\n" if pid == 500 else "0::/user.slice/user-1000.slice/session-9.scope\n",
        home_dir=tmp_path,
        platform="linux",
    )
    assert res_mixed[0]["status"] == "warn"
    assert "未由系统守护托管" in res_mixed[0]["summary"]


def test_macos_custom_launchagent_plist_matched_by_config_and_colocated_summary(tmp_path):
    cfg = tmp_path / "mini-codex" / "runtime.toml"
    cfg.parent.mkdir(parents=True)
    cfg.write_text("", encoding="utf-8")
    la_dir = tmp_path / "Library" / "LaunchAgents"
    la_dir.mkdir(parents=True)
    # Custom plist filename (`com.fac.mini-codex.plist` instead of `com.fac.codex.plist`) referencing cfg
    (la_dir / "com.fac.mini-codex.plist").write_text(
        f"<plist><dict><string>{cfg}</string></dict></plist>", encoding="utf-8"
    )
    (la_dir / "ai.hermes.gateway.plist").write_text("<plist><dict/></plist>", encoding="utf-8")

    procs = [
        (1668, 1, "/Users/demo/.hermes/bin/hermes gateway run --external-supervisor"),
        (26478, 1, f"/venv/bin/python -m collab_probe serve --config {cfg} --agent codex --receiver-owner"),
        (26476, 1, "/venv/bin/python -m collab_probe serve --config /other/agy.toml --agent agy --receiver-owner"),
    ]
    res_codex = scan_local_receivers(
        config_path=cfg,
        agent="codex",
        process_lister=lambda: procs,
        home_dir=tmp_path,
        platform="darwin",
    )
    assert res_codex[0]["status"] == "pass"

    res_ext = scan_local_receivers(
        process_lister=lambda: procs,
        home_dir=tmp_path,
        platform="darwin",
    )
    assert res_ext[0]["status"] == "pass"
    assert "同机共存 feishu-at 网关" in res_ext[0]["summary"]
    assert "codex:PID=26478" in res_ext[0]["summary"]
    assert "agy:PID=26476" in res_ext[0]["summary"]


def test_doctor_wait_scopes_succeeds_after_refresh_and_warns_event_subscription(tmp_path):
    env_file = _write_env(tmp_path / "ext.env", mode=0o600)
    token_calls = 0
    clock = [0.0]

    def fake_http(method, url, *, headers=None, json_body=None, params=None, timeout=10):
        nonlocal token_calls
        if url.endswith("/tenant_access_token/internal"):
            token_calls += 1
            return {"code": 0, "tenant_access_token": f"t-fresh-{token_calls}"}
        if url.endswith("/bot/v3/info"):
            return {"code": 0, "bot": {"app_name": "Hermes", "open_id": "ou_hermes"}}
        if url.endswith("/im/v1/chats"):
            return {"code": 0, "data": {"items": [{"chat_id": "oc_group1", "name": "Team"}]}}
        if url.endswith("/im/v1/chats/oc_group1/members"):
            return {"code": 0, "data": {"items": []}}
        if url.endswith("/im/v1/messages") and method == "GET":
            if token_calls == 1:
                return {"code": 99991672, "msg": "Access denied: [im:message.group_msg]"}
            return {"code": 0, "data": {"items": []}}
        raise AssertionError(f"unexpected: {method} {url}")

    def fake_sleep(sec):
        clock[0] += sec

    report = run_doctor_wait_scopes(
        wait_timeout=30,
        wait_interval=5,
        sleep_fn=fake_sleep,
        monotonic_fn=lambda: clock[0],
        env_file=env_file,
        chat_id="oc_group1",
        http_request=fake_http,
        process_lister=lambda: [],
    )
    assert report["ok"] is True
    assert token_calls == 2
    assert report["wait_scopes"] == {"attempts": 2, "timed_out": False}
    notice = next(c for c in report["checks"] if c["name"] == "event_subscription_notice")
    assert "im.message.receive_v1" in notice["summary"]


def test_doctor_wait_scopes_times_out_cleanly(tmp_path):
    env_file = _write_env(tmp_path / "ext.env", mode=0o600)
    clock = [0.0]

    def fake_http(method, url, *, headers=None, json_body=None, params=None, timeout=10):
        if url.endswith("/tenant_access_token/internal"):
            return {"code": 0, "tenant_access_token": "t-stale"}
        if url.endswith("/bot/v3/info"):
            return {"code": 0, "bot": {"app_name": "Hermes", "open_id": "ou_hermes"}}
        if url.endswith("/im/v1/chats"):
            return {"code": 0, "data": {"items": [{"chat_id": "oc_group1", "name": "Team"}]}}
        if url.endswith("/im/v1/chats/oc_group1/members"):
            return {"code": 0, "data": {"items": []}}
        if url.endswith("/im/v1/messages") and method == "GET":
            return {"code": 99991672, "msg": "Access denied: [im:message.group_msg]"}
        raise AssertionError(f"unexpected: {method} {url}")

    report = run_doctor_wait_scopes(
        wait_timeout=10,
        wait_interval=5,
        sleep_fn=lambda s: clock.__setitem__(0, clock[0] + s),
        monotonic_fn=lambda: clock[0],
        env_file=env_file,
        chat_id="oc_group1",
        http_request=fake_http,
        process_lister=lambda: [],
    )
    assert report["ok"] is False
    assert report["wait_scopes"]["timed_out"] is True
    assert "im:message.group_msg" in report["wait_scopes"]["missing_scopes"]


def test_doctor_p2p_dm_chat_not_in_group_list_passes_when_history_readable(tmp_path):
    env_file = tmp_path / "feishu.env"
    env_file.write_text("FEISHU_APP_ID=cli_dm\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    os.chmod(env_file, 0o600)

    def fake_http(method, url, *, headers=None, params=None, json_body=None, timeout=10):
        if url.endswith("/tenant_access_token/internal"):
            return {"code": 0, "tenant_access_token": "t-ok"}
        if url.endswith("/bot/v3/info"):
            return {"code": 0, "bot": {"app_name": "Muse", "open_id": "ou_muse"}}
        if url.endswith("/im/v1/chats"):
            return {"code": 0, "data": {"items": []}}
        if "/members" in url:
            return {"code": 0, "data": {"items": [{"member_id": "ou_owner"}]}}
        if url.endswith("/im/v1/messages") and method == "GET":
            return {"code": 0, "data": {"items": []}}
        raise AssertionError(f"unexpected {method} {url}")

    # 0 groups + no chat_id explains p2p DM chat_id must come from WS event
    r0 = run_doctor(env_file=env_file, http_request=fake_http, process_lister=lambda: [])
    c0 = {c["name"]: c for c in r0["checks"]}
    assert c0["chat_list"]["status"] == "pass"
    assert "不返回私聊" in c0["chat_list"]["summary"]

    # Explicit p2p DM chat_id passes when chat_history succeeds
    r_dm = run_doctor(env_file=env_file, chat_id="oc_dm_1", http_request=fake_http, process_lister=lambda: [])
    cdm = {c["name"]: c for c in r_dm["checks"]}
    assert r_dm["ok"] is True
    assert cdm["chat_list"]["status"] == "pass"
    assert "私聊 p2p" in cdm["chat_list"]["summary"]


def test_doctor_probe_cleanup_retries_and_reports_remaining_ids(tmp_path, monkeypatch):
    import collab_probe.doctor as doctor_mod

    monkeypatch.setattr(doctor_mod.time, "sleep", lambda _: None)
    env_file = tmp_path / "feishu.env"
    env_file.write_text("FEISHU_APP_ID=cli_probe\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    os.chmod(env_file, 0o600)

    delete_calls = {"om_root": 0, "om_reply": 0}

    def fake_http(method, url, *, headers=None, params=None, json_body=None, timeout=10):
        if url.endswith("/tenant_access_token/internal"):
            return {"code": 0, "tenant_access_token": "t-ok"}
        if url.endswith("/bot/v3/info"):
            return {"code": 0, "bot": {"app_name": "Muse", "open_id": "ou_muse"}}
        if url.endswith("/im/v1/chats"):
            return {"code": 0, "data": {"items": [{"chat_id": "oc_g1", "name": "Team"}]}}
        if "/members" in url:
            return {"code": 0, "data": {"items": []}}
        if url.endswith("/im/v1/messages") and method == "GET":
            return {"code": 0, "data": {"items": []}}
        if url.endswith("/im/v1/messages") and method == "POST":
            return {"code": 0, "data": {"message_id": "om_root"}}
        if "/reactions" in url and method == "POST":
            return {"code": 0, "data": {"reaction_id": "r1"}}
        if "/reply" in url and method == "POST":
            return {"code": 0, "data": {"message_id": "om_reply"}}
        if method == "DELETE":
            mid = url.rsplit("/", 1)[-1]
            delete_calls[mid] += 1
            if mid == "om_reply" and delete_calls[mid] == 1:
                raise ConnectionError("transient proxy disconnect")
            if mid == "om_reply":
                return {"code": 0}
            raise ConnectionError("persistent proxy error")
        raise AssertionError(f"unexpected {method} {url}")

    report = run_doctor(
        env_file=env_file,
        chat_id="oc_g1",
        probe_send=True,
        http_request=fake_http,
        process_lister=lambda: [],
    )
    by_name = {c["name"]: c for c in report["checks"]}
    assert delete_calls["om_reply"] == 2  # succeeded on retry
    assert delete_calls["om_root"] == 3  # exhausted all 3 retries
    assert by_name["probe_cleanup"]["status"] == "warn"
    assert "om_root" in by_name["probe_cleanup"]["summary"]
    assert by_name["probe_cleanup"]["details"]["remaining_message_ids"] == ["om_root"]


def test_classify_process_macos_osascript_and_pm_launcher_boundaries():
    from collab_probe.doctor import _classify_process

    osascript_live = (
        '/usr/bin/osascript -l JavaScript -e ObjC.import("stdlib"); '
        'const status=$.system("exec /opt/hermes/bin/hermes --run-module hermes_cli.stderr_timestamp -- '
        '/opt/hermes/bin/hermes gateway run --external-supervisor >> /tmp/gw.log");'
    )
    osascript_status = (
        '/usr/bin/osascript -l JavaScript -e ObjC.import("stdlib"); '
        '$.system("exec /opt/hermes/bin/hermes gateway status");'
    )
    pm_gateway = "/opt/hermes/python3 -I -c import os, re, sys\nfrom hermes_cli.main import main\nsys.exit(main())\n gateway run --external-supervisor"
    pm_chat = "/opt/hermes/python3 -I -c import os, re, sys\nfrom hermes_cli.main import main\nsys.exit(main())\n chat"

    assert _classify_process(osascript_live)[0] == "hermes"
    assert _classify_process(osascript_status)[0] is None
    assert _classify_process(pm_gateway)[0] == "hermes"
    assert _classify_process(pm_chat)[0] is None


def test_scan_local_receivers_native_three_layer_osascript_tree_and_appid_collision(tmp_path):
    from collab_probe.doctor import scan_local_receivers

    home = tmp_path / "home"
    (home / ".hermes").mkdir(parents=True, mode=0o700)
    (home / ".hermes" / ".env").write_text("FEISHU_APP_ID=cli_hermes_real\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    (home / "Library" / "LaunchAgents").mkdir(parents=True)
    (home / "Library" / "LaunchAgents" / "ai.hermes.gateway.plist").write_text("<plist>hermes</plist>", encoding="utf-8")

    # Copied credential file in an unrelated path to prove App ID comparison beats path heuristics.
    copied_env = tmp_path / "custom-copied.env"
    copied_env.write_text("FEISHU_APP_ID=cli_hermes_real\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    os.chmod(copied_env, 0o600)

    codex_env = tmp_path / "codex.env"
    codex_env.write_text("FEISHU_APP_ID=cli_codex_other\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    os.chmod(codex_env, 0o600)

    cfg_path = tmp_path / "runtime.toml"
    cfg_path.write_text(
        f"""
[agents.hermes]
mode = "native"
app_id = "cli_hermes_real"
chat_id = "oc_team"
state = "{tmp_path / 'st_hermes'}"
credential_file = "{copied_env}"
credential_prefix = "FEISHU_"
[agents.hermes.bindings]
hermes = "ou_h"

[agents.hermes_gw_conflict]
mode = "gateway"
app_id = "cli_hermes_real"
chat_id = "oc_team"
state = "{tmp_path / 'st_conflict'}"
credential_file = "{copied_env}"
credential_prefix = "FEISHU_"
[agents.hermes_gw_conflict.bindings]
hermes_gw_conflict = "ou_h"

[agents.codex]
mode = "gateway"
app_id = "cli_codex_other"
chat_id = "oc_team"
state = "{tmp_path / 'st_codex'}"
credential_file = "{codex_env}"
credential_prefix = "FEISHU_"
[agents.codex.bindings]
codex = "ou_c"
""",
        encoding="utf-8",
    )
    (home / "Library" / "LaunchAgents" / "com.fac.codex.plist").write_text(str(cfg_path), encoding="utf-8")

    procs = [
        (36331, 1, '/usr/bin/osascript -l JavaScript -e ObjC.import("stdlib"); $.system("exec /opt/hermes/bin/hermes gateway run --external-supervisor");'),
        (36335, 36331, "/opt/hermes/python3 -I -c import os\n -- /opt/hermes/bin/hermes gateway run --external-supervisor"),
        (36361, 36335, "/opt/hermes/python3 -I -c import os\nfrom hermes_cli.main import main\n gateway run --external-supervisor"),
        (40001, 1, f"/venv/bin/python -m collab_probe serve --config {cfg_path} --agent codex --receiver-owner"),
    ]

    # 1) mode=native with 3-layer macOS Hermes tree -> PASS, collapsed into 1 tree [36331, 36335, 36361], no `feishu-at up`
    res_native = scan_local_receivers(
        config_path=cfg_path,
        agent="hermes",
        environ={},
        process_lister=lambda: procs,
        home_dir=home,
        platform="darwin",
        current_pid=99999,
    )
    assert res_native[0]["status"] == "pass"
    assert res_native[0]["details"]["pid"] == 36331
    assert res_native[0]["details"]["pids"] == [36331, 36335, 36361]
    assert "feishu-at up" not in str(res_native[0].get("details", {}).get("fix_snippet", ""))

    # 2) mode=gateway for Mini-Codex (different App ID) -> PASS, unaffected by running Mini-Hermes
    res_codex = scan_local_receivers(
        config_path=cfg_path,
        agent="codex",
        environ={},
        process_lister=lambda: procs,
        home_dir=home,
        platform="darwin",
        current_pid=99999,
    )
    assert res_codex[0]["status"] == "pass"
    assert res_codex[0]["details"]["pid"] == 40001

    # 3) mode=gateway sharing the SAME App ID as running Hermes (even via renamed env file) -> FAIL, no `feishu-at up`
    res_conflict = scan_local_receivers(
        config_path=cfg_path,
        agent="hermes_gw_conflict",
        environ={},
        process_lister=lambda: procs,
        home_dir=home,
        platform="darwin",
        current_pid=99999,
    )
    assert res_conflict[0]["status"] == "fail"
    assert res_conflict[0]["required"] is True
    assert "同一 App ID 双 WebSocket 会互相抢事件" in res_conflict[0]["summary"]
    assert "feishu-at up" not in str(res_conflict[0].get("details", {}).get("fix_snippet", ""))

    # 4) mode=native when Hermes is stopped -> WARN with native command, NEVER `feishu-at up`
    res_stopped = scan_local_receivers(
        config_path=cfg_path,
        agent="hermes",
        environ={},
        process_lister=lambda: [],
        home_dir=home,
        platform="darwin",
        current_pid=99999,
    )
    assert res_stopped[0]["status"] == "warn"
    assert "hermes gateway install" in res_stopped[0]["details"]["fix_snippet"]
    assert "feishu-at up" not in res_stopped[0]["details"]["fix_snippet"]

    # 5) Two feishu-at processes with different --agent names but SAME App ID -> FAIL
    dup_procs = procs + [
        (50001, 1, f"/venv/bin/python -m collab_probe serve --config {cfg_path} --agent hermes_gw_conflict --receiver-owner"),
    ]
    res_native_dup = scan_local_receivers(
        config_path=cfg_path,
        agent="hermes",
        environ={},
        process_lister=lambda: dup_procs,
        home_dir=home,
        platform="darwin",
        current_pid=99999,
    )
    assert res_native_dup[0]["status"] == "fail"
    assert "同一 App ID 双 WebSocket 会互相抢事件" in res_native_dup[0]["summary"]


def test_doctor_broken_toml_uses_raw_app_id_and_warns_when_unparseable(tmp_path):
    """Regression for Mini-Hermes P3 finding: never fabricate same-App FAIL on broken TOML."""
    home = tmp_path / "home"
    (home / ".hermes").mkdir(parents=True)
    hermes_env = home / ".hermes" / ".env"
    hermes_env.write_text("FEISHU_APP_ID=cli_hermes_real\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")

    # Case A: config fails full load_config (missing self binding) but has DIFFERENT app_id in TOML
    broken_crossapp = tmp_path / "runtime-crossapp.toml"
    broken_crossapp.write_text(
        """
[agents.hermes-shadow]
mode = "gateway"
engine = "codex"
app_id = "cli_codex_different"
chat_id = "oc_g1"
[agents.hermes-shadow.bindings]
other_bot = "ou_other"
""",
        encoding="utf-8",
    )
    procs = [(36331, 1, "/opt/hermes/bin/hermes gateway run")]
    res_cross = scan_local_receivers(
        config_path=broken_crossapp,
        agent="hermes-shadow",
        environ={},
        process_lister=lambda: procs,
        home_dir=home,
        platform="linux",
        cgroup_reader=lambda pid: "0::/system.slice/hermes-gateway.service",
        current_pid=99999,
    )
    assert res_cross[0]["status"] != "fail"

    # Case B: completely unparseable TOML -> WARN (never fabricate "占用同一 App ID" FAIL)
    corrupt_toml = tmp_path / "runtime-corrupt.toml"
    corrupt_toml.write_text("[[[not valid toml", encoding="utf-8")
    res_corrupt = scan_local_receivers(
        config_path=corrupt_toml,
        agent="hermes-shadow",
        environ={},
        process_lister=lambda: procs,
        home_dir=home,
        platform="linux",
        cgroup_reader=lambda pid: "0::/system.slice/hermes-gateway.service",
        current_pid=99999,
    )
    assert res_corrupt[0]["status"] == "warn"
    assert "无法解析" in res_corrupt[0]["summary"]


def test_doctor_recognizes_feishu_at_bridge_and_detects_same_app_conflict(tmp_path):
    assert _classify_process("/opt/fac/.venv/bin/feishu-at bridge serve --env-file /x.env --state-dir /s")[0] == "feishu-at-bridge"
    assert _classify_process("/opt/fac/.venv/bin/python -m collab_probe bridge serve --env-file /x.env --state-dir /s")[0] == "feishu-at-bridge"
    assert _classify_process("/opt/fac/.venv/bin/feishu-at bridge health --state-dir /s")[0] is None
    assert _classify_process("/opt/fac/.venv/bin/feishu-at bridge send --state-dir /s --chat-id oc_1 --text hi")[0] is None

    env1 = tmp_path / "muse1.env"
    env1.write_text("FEISHU_APP_ID=cli_muse_one\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    env2 = tmp_path / "muse2.env"
    env2.write_text("FEISHU_APP_ID=cli_muse_two\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")

    # Two bridges with DIFFERENT App IDs under systemd -> PASS
    procs_distinct = [
        (7001, 1, f"/opt/fac/.venv/bin/feishu-at bridge serve --env-file {env1} --state-dir /st1 --port 18790"),
        (7002, 1, f"/opt/fac/.venv/bin/feishu-at bridge serve --env-file {env2} --state-dir /st2 --port 18791"),
    ]
    res_ok = scan_local_receivers(
        target_app_id="cli_muse_one",
        process_lister=lambda: procs_distinct,
        cgroup_reader=lambda pid: "0::/system.slice/fac-bridge.service",
        home_dir=tmp_path,
        platform="linux",
        current_pid=99999,
    )
    assert res_ok[0]["status"] == "pass"
    assert "feishu-at-bridge" in res_ok[0]["summary"]

    # Two bridges with SAME App ID -> hard FAIL
    procs_dup = [
        (7001, 1, f"/opt/fac/.venv/bin/feishu-at bridge serve --env-file {env1} --state-dir /st1 --port 18790"),
        (7003, 1, f"/opt/fac/.venv/bin/feishu-at bridge serve --env-file {env1} --state-dir /st3 --port 18792"),
    ]
    res_dup = scan_local_receivers(
        target_app_id="cli_muse_one",
        process_lister=lambda: procs_dup,
        cgroup_reader=lambda pid: "0::/system.slice/fac-bridge.service",
        home_dir=tmp_path,
        platform="linux",
        current_pid=99999,
    )
    assert res_dup[0]["status"] == "fail"
    assert "同一 App ID" in res_dup[0]["summary"]


def test_up_linux_missing_user_bus_error_is_actionable(tmp_path):
    import pytest

    env = _write_env(tmp_path / "codex.env", app_id="cli_codex_up", secret="sec_up")
    cfg = tmp_path / "runtime.toml"
    cfg.write_text(
        f"""
[agents.codex]
mode = "gateway"
engine = "codex"
app_id = "cli_codex_up"
chat_id = "oc_g1"
state = "{tmp_path / 'st_codex'}"
credential_file = "{env}"
credential_prefix = "FEISHU_"
[agents.codex.bindings]
codex = "ou_c"
""",
        encoding="utf-8",
    )

    class _FailBus:
        returncode = 1
        stdout = ""
        stderr = "Failed to connect to bus: No medium found"

    with pytest.raises(RuntimeError, match="systemd --user D-Bus is unavailable"):
        install_and_start_service(
            cfg,
            "codex",
            dry_run=False,
            platform="linux",
            home_dir=tmp_path / "home",
            repo_root=tmp_path,
            python_exe=tmp_path / "py",
            runner=lambda *a, **k: _FailBus(),
        )


def test_doctor_external_approval_policy_all_branches_multiprofile_and_crossapp(tmp_path):
    import json
    from collab_probe.doctor import check_external_approval_policy

    home = tmp_path / "home"
    hermes_dir = home / ".hermes"
    hermes_dir.mkdir(parents=True)
    hermes_env = _write_env(hermes_dir / ".env", app_id="cli_hermes_main", secret="sec")
    cfg_yaml = hermes_dir / "config.yaml"

    # 1. Config file missing -> SKIP
    c_missing = check_external_approval_policy(env_file=hermes_env, target_app_id="cli_hermes_main", home_dir=home, environ={})
    assert c_missing is not None and c_missing["status"] == "skip"

    # 2. timeout: 60 (<600) -> WARN + fix_snippet + manual terminal hint + zero PII leak
    cfg_yaml.write_text(
        "approvals:\n  mode: manual\n  timeout: 60\n  approvers:\n    - ou_secret_approver_pii\n",
        encoding="utf-8",
    )
    c_60 = check_external_approval_policy(env_file=hermes_env, target_app_id="cli_hermes_main", home_dir=home, environ={})
    assert c_60 is not None and c_60["status"] == "warn"
    assert c_60["details"]["fix_snippet"] == "hermes config set approvals.timeout 3600"
    assert "终端手动执行" in c_60["summary"]
    assert "ou_secret_approver_pii" not in json.dumps(c_60, ensure_ascii=False)

    # 3. timeout: 0 (<=0 is immediate timeout, NOT unlimited) -> WARN
    cfg_yaml.write_text("approvals:\n  mode: manual\n  timeout: 0\n", encoding="utf-8")
    c_zero = check_external_approval_policy(env_file=hermes_env, target_app_id="cli_hermes_main", home_dir=home, environ={})
    assert c_zero is not None and c_zero["status"] == "warn"
    assert "立即超时" in c_zero["summary"]

    # 4. timeout key missing -> WARN
    cfg_yaml.write_text("approvals:\n  mode: manual\n", encoding="utf-8")
    c_nokey = check_external_approval_policy(env_file=hermes_env, target_app_id="cli_hermes_main", home_dir=home, environ={})
    assert c_nokey is not None and c_nokey["status"] == "warn"
    assert "300s" in c_nokey["summary"]

    # 5. mode: off -> SKIP (never PASS) with risk warning
    cfg_yaml.write_text("approvals:\n  mode: off\n  timeout: 60\n", encoding="utf-8")
    c_off = check_external_approval_policy(env_file=hermes_env, target_app_id="cli_hermes_main", home_dir=home, environ={})
    assert c_off is not None and c_off["status"] == "skip"
    assert "无人把关" in c_off["summary"]

    # 6. timeout: 3600 (>=600) + approvers_only: true -> PASS
    cfg_yaml.write_text(
        "approvals:\n  mode: manual\n  timeout: 3600\n  approvers_only: true\n  approvers:\n    - ou_secret_approver_pii\n",
        encoding="utf-8",
    )
    c_ok = check_external_approval_policy(env_file=hermes_env, target_app_id="cli_hermes_main", home_dir=home, environ={})
    assert c_ok is not None and c_ok["status"] == "pass"
    assert "3600s" in c_ok["summary"]
    assert "ou_secret_approver_pii" not in json.dumps(c_ok, ensure_ascii=False)

    # 7. Multi-profile isolation: top-level is 3600, profile 'work' is 60 -> profile check must WARN
    prof_dir = hermes_dir / "profiles" / "work"
    prof_dir.mkdir(parents=True)
    prof_env = _write_env(prof_dir / ".env", app_id="cli_hermes_work", secret="sec")
    (prof_dir / "config.yaml").write_text("approvals:\n  mode: manual\n  timeout: 60\n", encoding="utf-8")
    c_prof = check_external_approval_policy(target_app_id="cli_hermes_work", home_dir=home, environ={})
    assert c_prof is not None and c_prof["status"] == "warn"
    assert str(prof_dir / "config.yaml") in c_prof["details"]["config_path"]

    # 8. Cross-app isolation: L2 gateway (codex) or standalone Muse env MUST NOT trigger Hermes check
    muse_env = _write_env(tmp_path / "muse.env", app_id="cli_muse_other", secret="sec")
    c_muse = check_external_approval_policy(env_file=muse_env, target_app_id="cli_muse_other", home_dir=home, environ={})
    assert c_muse is None

    codex_cfg = tmp_path / "codex.toml"
    codex_cfg.write_text(
        f"""
[agents.codex]
mode = "gateway"
engine = "codex"
app_id = "cli_codex_other"
chat_id = "oc_g1"
state = "{tmp_path / 'st_c'}"
credential_file = "{muse_env}"
[agents.codex.bindings]
codex = "ou_c"
""",
        encoding="utf-8",
    )
    c_codex = check_external_approval_policy(
        config_path=codex_cfg,
        agent="codex",
        target_app_id="cli_codex_other",
        home_dir=home,
        environ={},
    )
    assert c_codex is None

    # 9. Native Hermes node in runtime.toml triggers and resolves exact profile
    native_cfg = tmp_path / "native.toml"
    native_cfg.write_text(
        f"""
[agents.hermes]
mode = "native"
engine = "codex"
app_id = "cli_hermes_work"
chat_id = "oc_g1"
state = "{tmp_path / 'st_h'}"
credential_file = "{prof_env}"
[agents.hermes.bindings]
hermes = "ou_h"
""",
        encoding="utf-8",
    )
    c_native = check_external_approval_policy(
        config_path=native_cfg,
        agent="hermes",
        target_app_id="cli_hermes_work",
        home_dir=home,
        environ={},
    )
    assert c_native is not None and c_native["status"] == "warn"
    assert str(prof_dir / "config.yaml") in c_native["details"]["config_path"]


def test_doctor_external_hermes_config_consistency_and_skip_when_missing(tmp_path):
    import json
    from collab_probe.doctor import check_external_hermes_config

    home = tmp_path / "home"
    hermes_dir = home / ".hermes"
    hermes_dir.mkdir(parents=True)

    # 1. Missing both config.yaml and .env -> SKIP (never FAIL)
    missing_env = hermes_dir / ".env"
    c_skip = check_external_hermes_config(
        env_file=missing_env,
        target_app_id="cli_hermes_absent",
        local_receiver_checks=[{"details": {"detected": {"hermes": [1234]}}}],
        home_dir=home,
        environ={},
    )
    assert c_skip is not None and c_skip["status"] == "skip"

    # 2. Missing allow_bots & bot_replies_expect_reply -> WARN (2 issues; tool_progress: true MUST NOT warn!)
    missing_env.write_text(
        "FEISHU_APP_ID=cli_hermes_cfg\nFEISHU_APP_SECRET=super_secret_should_never_leak\n",
        encoding="utf-8",
    )
    (hermes_dir / "config.yaml").write_text(
        "gateway:\n  bot_loop_guard:\n    bot_replies_expect_reply: false\ndisplay:\n  platforms:\n    feishu:\n      tool_progress: true\n",
        encoding="utf-8",
    )
    c_warn = check_external_hermes_config(
        env_file=missing_env,
        target_app_id="cli_hermes_cfg",
        home_dir=home,
        environ={},
    )
    assert c_warn is not None and c_warn["status"] == "warn"
    assert len(c_warn["details"]["issues"]) == 2
    assert "FEISHU_ALLOW_BOTS=mentions" in c_warn["details"]["fix_snippet"]
    assert "tool_progress" not in c_warn["details"]["fix_snippet"]
    assert "hermes_native" in c_warn["details"]["reaction_owner"]
    assert "super_secret_should_never_leak" not in json.dumps(c_warn, ensure_ascii=False)

    # 3. Interop essentials aligned (even with tool_progress: true and native reactions) -> PASS
    missing_env.write_text(
        "FEISHU_APP_ID=cli_hermes_cfg\nFEISHU_APP_SECRET=sec\nFEISHU_ALLOW_BOTS=mentions\n",
        encoding="utf-8",
    )
    (hermes_dir / "config.yaml").write_text(
        "gateway:\n  bot_loop_guard:\n    bot_replies_expect_reply: true\ndisplay:\n  platforms:\n    feishu:\n      tool_progress: true\n",
        encoding="utf-8",
    )
    c_pass = check_external_hermes_config(
        env_file=missing_env,
        target_app_id="cli_hermes_cfg",
        home_dir=home,
        environ={},
    )
    assert c_pass is not None and c_pass["status"] == "pass"
    assert "hermes_native" in c_pass["details"]["reaction_owner"]

    # 4. Non-Hermes app -> None (even when env_file sits inside ~/.hermes/cache/scratch TMPDIR!)
    muse_env = _write_env(tmp_path / "muse.env", app_id="cli_muse_only", secret="sec")
    assert check_external_hermes_config(env_file=muse_env, target_app_id="cli_muse_only", home_dir=home, environ={}) is None
    (hermes_dir / "cache" / "scratch").mkdir(parents=True, exist_ok=True)
    scratch_env = _write_env(hermes_dir / "cache" / "scratch" / "muse.env", app_id="cli_muse_scratch", secret="sec")
    assert check_external_hermes_config(env_file=scratch_env, target_app_id="cli_muse_scratch", home_dir=home, environ={}) is None


def test_doctor_external_approval_policy_warns_on_wildcard_approvers_zero_pii(tmp_path):
    import json
    from collab_probe.doctor import check_external_approval_policy

    home = tmp_path / "home"
    hermes_dir = home / ".hermes"
    hermes_dir.mkdir(parents=True)
    env_file = _write_env(hermes_dir / ".env", app_id="cli_hermes_wc", secret="sec")
    (hermes_dir / "config.yaml").write_text(
        "approvals:\n  mode: manual\n  timeout: 3600\n  approvers:\n    - '*'\n    - ou_secret_approver_never_leak\n",
        encoding="utf-8",
    )
    res = check_external_approval_policy(
        env_file=env_file,
        target_app_id="cli_hermes_wc",
        home_dir=home,
        environ={},
    )
    assert res is not None
    assert res["status"] == "warn"
    assert res["details"]["wildcard_approvers"] is True
    dumped = json.dumps(res, ensure_ascii=False)
    assert "ou_secret_approver_never_leak" not in dumped
    assert '["*"]' in dumped or "*" in dumped
