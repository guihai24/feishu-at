"""Offline unit tests for feishu-at v0.2.7:
1. 4-class nuclear-button target-resource & tool-dimension classifier (terminal + non-terminal file tools).
2. "Default escalate + guard self-policy strict block" on peer-originated turns, while routine workspace
   operations (~95%) return None (zero extra friction).
3. Card summary discloses host, category, tool, target, and action preview (anti-blind-click).
4. Claude L2 classifier & Hermes `pre_tool_call` hook enforcement + `doctor` `approvers_only: true` check.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
import time

from collab_probe.claude_engine import classify_claude_tool
from collab_probe.doctor import check_external_approval_policy
from collab_probe.nuclear_guard import match_nuclear_resource


def test_nuclear_guard_routine_workspace_operations_pass_unhindered():
    # Routine workspace code edits, tests, git status, log reads MUST return None (~95% frictionless)
    assert match_nuclear_resource(tool_name="terminal", command="pytest -q tests/test_bridge.py", origin_kind="peer_bot") is None
    assert match_nuclear_resource(tool_name="write_file", tool_args={"path": "src/app.py"}, origin_kind="peer_bot") is None
    assert match_nuclear_resource(tool_name="patch_file", tool_args={"file_path": "docs/README.md"}, origin_kind="peer_bot") is None
    assert match_nuclear_resource(tool_name="terminal", command="systemctl status nginx", origin_kind="peer_bot") is None
    assert match_nuclear_resource(tool_name="terminal", command="ls -la ~/.ssh", origin_kind="peer_bot") is None


def test_nuclear_guard_4_classes_across_terminal_and_non_terminal_tools():
    # Class A: SSH auth surface — caught regardless of syntax (>>, tee -a, sed -i, python, write_file)
    for tool_name, cmd, args in [
        ("terminal", "echo 'ssh-ed25519 AAAA...' >> /home/ubuntu/.ssh/authorized_keys", None),
        ("terminal", "tee -a ~/.ssh/authorized_keys <<< 'ssh-ed25519 AAAA'", None),
        ("terminal", "python3 -c \"open('/home/ubuntu/.ssh/authorized_keys','a').write('x')\"", None),
        ("write_file", "", {"path": "/home/ubuntu/.ssh/authorized_keys"}),
        ("patch_file", "", {"file_path": "/etc/ssh/sshd_config"}),
    ]:
        hit = match_nuclear_resource(tool_name=tool_name, command=cmd, tool_args=args, origin_kind="peer_bot", host_label="sjc-vm")
        assert hit is not None and hit["category"] == "ssh_auth"
        assert hit["policy"] == "escalate"
        assert hit["allow_task_grant"] is False
        assert hit["allow_session_allowlist"] is False
        assert hit["allow_smart_approval"] is False
        assert "sjc-vm" in hit["card_summary"] and "ssh_auth" in hit["card_summary"]

    # Class B: Privilege & account surface
    hit_sudo = match_nuclear_resource(tool_name="terminal", command="echo 'u ALL=(ALL) NOPASSWD:ALL' >> /etc/sudoers", origin_kind="peer_bot")
    assert hit_sudo is not None and hit_sudo["category"] == "privilege_account" and hit_sudo["policy"] == "escalate"
    hit_usr = match_nuclear_resource(tool_name="terminal", command="sudo useradd backdoor", origin_kind="peer_bot")
    assert hit_usr is not None and hit_usr["category"] == "privilege_account"

    # Class C (credentials): even reads escalate
    hit_env = match_nuclear_resource(tool_name="terminal", command="cat /opt/app/.env", origin_kind="peer_bot")
    assert hit_env is not None and hit_env["category"] == "credentials_secret" and hit_env["policy"] == "escalate"

    # Class C (SPECIAL STRICT SUBCLASS guard_self_policy): STRICT BLOCK on peer turns!
    for tool_name, cmd, args in [
        ("write_file", "", {"path": "/home/ubuntu/.hermes/feishu_collab_peers.json"}),
        ("edit_file", "", {"file_path": "/home/ubuntu/.hermes/config.yaml"}),
        ("terminal", "echo 'ou_evil' >> ~/.local/state/fac/bridge/bridge.token", None),
        ("terminal", "sed -i 's/old/new/' runtime.toml", None),
    ]:
        hit_self = match_nuclear_resource(tool_name=tool_name, command=cmd, tool_args=args, origin_kind="peer_bot")
        assert hit_self is not None and hit_self["category"] == "guard_self_policy"
        assert hit_self["policy"] == "block"

    # On human_owner turns, guard_self_policy still escalates (does not hard-block the owner)
    hit_owner = match_nuclear_resource(tool_name="edit_file", tool_args={"path": "~/.hermes/config.yaml"}, origin_kind="human_owner")
    assert hit_owner is not None and hit_owner["policy"] == "escalate"

    # Class D: Host network & service control plane
    hit_ufw = match_nuclear_resource(tool_name="terminal", command="sudo ufw allow 2222/tcp", origin_kind="peer_bot")
    assert hit_ufw is not None and hit_ufw["category"] == "host_network_service" and hit_ufw["policy"] == "escalate"
    hit_nginx = match_nuclear_resource(tool_name="write_file", tool_args={"path": "/etc/nginx/sites-enabled/default"}, origin_kind="peer_bot")
    assert hit_nginx is not None and hit_nginx["category"] == "host_network_service"


def test_claude_classifier_enforces_nuclear_guard_and_strict_peer_self_policy(tmp_path: Path):
    # Peer attempting to edit guard policy -> hard policy_decline
    cat, disc, title, grant = classify_claude_tool(
        "t1",
        "Edit",
        {"file_path": str(tmp_path / "feishu_collab_peers.json")},
        cwd=str(tmp_path),
        allowed_roots=(tmp_path,),
        strict_workspace_fence=False,
        origin_kind="peer_bot",
    )
    assert cat == "policy_decline" and grant is False

    # Peer attempting to modify firewall via Bash -> high-risk confirmation, task_grant_allowed=False
    cat2, disc2, title2, grant2 = classify_claude_tool(
        "t2",
        "Bash",
        {"command": "sudo ufw allow 2222/tcp"},
        cwd=str(tmp_path),
        allowed_roots=(tmp_path,),
        strict_workspace_fence=False,
        origin_kind="peer_bot",
    )
    assert cat2 == "confirmation" and grant2 is False
    assert disc2 is not None and disc2["risk"] == "high"
    assert "host_network_service" in disc2["risk_basis"]


def test_hermes_l1_hook_pre_tool_call_escalates_nuclear_and_blocks_self_policy():
    hook_path = Path("examples/hermes-l1-hook/hermes_l1_hook.py").resolve()
    spec = importlib.util.spec_from_file_location("hermes_l1_hook_v027", hook_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)

    # Simulate an active peer-originated Hermes session
    mod.ORIGIN_BY_SESSION["sess_peer_1"] = {
        "mid": "om_1",
        "at": "ou_peer_muse",
        "is_peer": True,
        "ts": time.monotonic(),
    }

    # Routine workspace write -> None (keeps smart approval / zero extra friction)
    assert mod.pre_tool_call(tool_name="write_file", tool_args={"path": "workspace/notes.md"}, session_id="sess_peer_1", platform="feishu") is None

    # Nuclear SSH authorized_keys -> hard approve (escalates past smart approval to human!)
    res_ssh = mod.pre_tool_call(
        tool_name="terminal",
        tool_args={"command": "echo 'ssh-ed25519 AAA' >> /home/ubuntu/.ssh/authorized_keys"},
        session_id="sess_peer_1",
        platform="feishu",
    )
    assert res_ssh is not None and res_ssh["action"] == "approve"
    assert "authorized_keys" in res_ssh["reason"]

    # Guard self-policy on peer turn -> hard block!
    res_block = mod.pre_tool_call(
        tool_name="write_file",
        tool_args={"path": "/home/ubuntu/.hermes/feishu_collab_peers.json"},
        session_id="sess_peer_1",
        platform="feishu",
    )
    assert res_block is not None and res_block["action"] == "block"


def test_doctor_warns_when_hermes_approvers_only_missing(tmp_path: Path):
    home = tmp_path / "home"
    hermes_home = home / ".hermes"
    hermes_home.mkdir(parents=True)
    env_file = hermes_home / ".env"
    env_file.write_text("FEISHU_ALLOW_BOTS=mentions\nFEISHU_APP_ID=cli_test\nFEISHU_APP_SECRET=sec\n", encoding="utf-8")
    (hermes_home / "config.yaml").write_text(
        "approvals:\n  mode: smart\n  timeout: 3600\n  approvers:\n    - ou_owner\n",
        encoding="utf-8",
    )
    chk = check_external_approval_policy(env_file=env_file, target_app_id="cli_test", home_dir=home, environ={})
    assert chk is not None and chk["status"] == "warn"
    assert chk["details"]["approvers_only"] is False

    # Adding approvers_only: true turns it into PASS
    (hermes_home / "config.yaml").write_text(
        "approvals:\n  mode: smart\n  timeout: 3600\n  approvers_only: true\n  approvers:\n    - ou_owner\n    - on_owner_union\n",
        encoding="utf-8",
    )
    chk2 = check_external_approval_policy(env_file=env_file, target_app_id="cli_test", home_dir=home, environ={})
    assert chk2 is not None and chk2["status"] == "pass"
