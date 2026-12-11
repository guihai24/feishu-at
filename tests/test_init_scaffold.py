"""Tests for `python -m collab_probe init` scaffolding and privacy/safety guards."""
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys

import pytest

from collab_probe.config import load_config
from collab_probe.init_scaffold import run_init_scaffold


def test_init_scaffold_creates_private_config_credentials_and_launchd_template(tmp_path):
    state_dir = tmp_path / "fac" / "agy"
    result = run_init_scaffold(
        agent="agy",
        display_name="Demo-AGY",
        app_id="cli_demo_agy_1234",
        chat_id="oc_demo_chat_1234",
        self_open_id="ou_self_agy_1234",
        owner_open_id="ou_owner_1234",
        state_dir=state_dir,
        service="launchd",
        platform="darwin",
        repo_root=tmp_path / "repo",
        python_exe=tmp_path / "repo" / ".venv" / "bin" / "python",
    )

    cfg_path = Path(result["config_path"])
    cred_path = Path(result["credential_file"])
    svc_path = Path(result["service_template"])

    assert cfg_path.exists() and cred_path.exists() and svc_path.exists()
    assert (os.stat(state_dir).st_mode & 0o777) == 0o700
    assert (os.stat(cfg_path).st_mode & 0o777) == 0o600
    assert (os.stat(cred_path).st_mode & 0o777) == 0o600
    assert result["credential_file_created"] is True
    assert "APP_SECRET" not in cfg_path.read_text(encoding="utf-8")

    # Generated runtime.toml loads cleanly via production load_config().
    loaded = load_config(cfg_path, "agy")
    assert loaded.engine == "agy"
    assert loaded.display_name == "Demo-AGY"
    assert loaded.endpoint.app_id == "cli_demo_agy_1234"
    assert loaded.endpoint.chat_id == "oc_demo_chat_1234"
    assert loaded.allowed_users == frozenset({"ou_owner_1234"})
    assert loaded.interactive_approvals is True
    assert loaded.dm_enabled is True
    app_id, secret = loaded.credentials()
    assert app_id == "cli_demo_agy_1234" and secret == "REPLACE_WITH_APP_SECRET"

    # Generated launchd plist is valid XML and wires --receiver-owner + --interactive-approvals.
    plist = plistlib.loads(svc_path.read_bytes())
    assert plist["Label"] == "com.fac.agy"
    assert "--receiver-owner" in plist["ProgramArguments"]
    assert "--interactive-approvals" in plist["ProgramArguments"]


def test_init_scaffold_preserves_existing_credentials_and_refuses_overwrite_without_force(tmp_path):
    state_dir = tmp_path / "codex"
    state_dir.mkdir(mode=0o700)
    cred_path = state_dir / "feishu.env"
    cred_path.write_text("FEISHU_APP_ID=cli_existing_999\nFEISHU_APP_SECRET=existing_secret_val\n", encoding="utf-8")
    os.chmod(cred_path, 0o600)

    res = run_init_scaffold(
        agent="codex",
        state_dir=state_dir,
        credential_file=cred_path,
        service="systemd",
        platform="linux",
    )
    assert res["credential_file_created"] is False
    assert "existing_secret_val" in cred_path.read_text(encoding="utf-8")
    loaded = load_config(res["config_path"], "codex")
    assert loaded.endpoint.app_id == "cli_existing_999"
    assert loaded.credentials() == ("cli_existing_999", "existing_secret_val")

    svc_text = Path(res["service_template"]).read_text(encoding="utf-8")
    assert "[Service]" in svc_text and "--receiver-owner" in svc_text
    assert "StartLimitIntervalSec=300" in svc_text
    assert "StartLimitBurst=5" in svc_text
    assert "Environment=TZ=Asia/Shanghai" in svc_text
    assert f"EnvironmentFile=-{state_dir / 'proxy.env'}" in svc_text

    # Without force=True, existing runtime.toml must NOT be overwritten.
    with pytest.raises(FileExistsError):
        run_init_scaffold(agent="codex", state_dir=state_dir, credential_file=cred_path)

    # Rejects unsafe owner_open_id or invalid agent name.
    with pytest.raises(ValueError):
        run_init_scaffold(agent="codex", state_dir=tmp_path / "x", owner_open_id="all")
    with pytest.raises(ValueError):
        run_init_scaffold(agent="../evil", state_dir=tmp_path / "y")


def test_cli_init_and_check_roundtrip(tmp_path):
    state_dir = tmp_path / "cli-agy"
    init_proc = subprocess.run(
        [
            sys.executable, "-m", "collab_probe", "init",
            "--agent", "agy",
            "--app-id", "cli_cli_test_1",
            "--chat-id", "oc_cli_chat_1",
            "--self-open-id", "ou_cli_self_1",
            "--owner-open-id", "ou_cli_owner_1",
            "--state-dir", str(state_dir),
            "--service", "none",
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert init_proc.returncode == 0, init_proc.stdout + init_proc.stderr
    payload = json.loads(init_proc.stdout)
    assert payload["service_template"] is None

    check_proc = subprocess.run(
        [sys.executable, "-m", "collab_probe", "check", "--config", payload["config_path"], "--agent", "agy"],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert check_proc.returncode == 0, check_proc.stdout + check_proc.stderr
    checked = json.loads(check_proc.stdout)
    assert checked["credential_reference_valid"] is True
    assert checked["allowed_user_count"] == 1


def test_init_scaffold_preserves_venv_python_symlink_in_service_template(tmp_path):
    real_py = tmp_path / "real_python3"
    real_py.write_text("#!/bin/sh\n", encoding="utf-8")
    venv_bin = tmp_path / ".venv" / "bin"
    venv_bin.mkdir(parents=True)
    venv_py = venv_bin / "python"
    venv_py.symlink_to(real_py)

    res = run_init_scaffold(
        agent="claude",
        state_dir=tmp_path / "state",
        workspace=tmp_path,
        service="launchd",
        python_exe=venv_py,
    )
    plist_text = Path(res["service_template"]).read_text(encoding="utf-8")
    assert str(venv_py) in plist_text
    assert str(real_py) not in plist_text

