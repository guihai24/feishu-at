from pathlib import Path
import subprocess
import sys

import pytest

from collab_probe.config import load_config


def write_config(path, extra=""):
    path.write_text('''[agents.codex]
app_id = "cli_c"
chat_id = "oc_test"
state = "/private/tmp/fac-test-c"
credential_file = "secrets.env"
credential_prefix = "CTI_FEISHU_"
mode = "gateway"
allowed_users = ["ou_user"]
[agents.codex.bindings]
codex = "ou_c_c"
hermes = "ou_h_c"
''' + extra)
    return path


def test_config_resolves_reference_without_loading_secrets(tmp_path):
    config = load_config(write_config(tmp_path / "c.toml"), "codex")
    assert config.endpoint.scope == "cli_c:oc_test"
    assert config.credential_file == tmp_path / "secrets.env"
    assert config.allowed_users == frozenset({"ou_user"})
    assert not hasattr(config, "app_secret")


def test_secret_app_mismatch_rejected_without_echoing_secret(tmp_path):
    config = load_config(write_config(tmp_path / "c.toml"), "codex")
    (tmp_path / "secrets.env").write_text("CTI_FEISHU_APP_ID=cli_foreign\nCTI_FEISHU_APP_SECRET=PRIVATE_SECRET\n")
    with pytest.raises(ValueError, match="application mismatch") as error:
        config.credentials()
    assert "PRIVATE_SECRET" not in str(error.value)


def test_serve_requires_explicit_single_receiver_ownership_before_network(tmp_path):
    config = write_config(tmp_path / "c.toml")
    run = subprocess.run([sys.executable, "-m", "collab_probe", "serve", "--config", str(config), "--agent", "codex"], capture_output=True, text=True, timeout=5)
    assert run.returncode == 2
    assert "receiver ownership" in run.stderr
    assert "secrets.env" not in run.stderr


@pytest.mark.parametrize('value', ['true', 'false', '1', '"true"'])
def test_feedback_configuration_is_explicit_bool(tmp_path, value):
    path = write_config(tmp_path / 'c.toml')
    path.write_text(path.read_text().replace('[agents.codex.bindings]', f'feedback_enabled = {value}\n[agents.codex.bindings]'))
    if value in {'true', 'false'}:
        assert load_config(path, 'codex').feedback_enabled == (value == 'true')
    else:
        with pytest.raises(ValueError, match='bool'):
            load_config(path, 'codex')


def test_feedback_client_has_independent_timeout(tmp_path):
    config = load_config(write_config(tmp_path / 'c.toml'), 'codex')
    (tmp_path / 'secrets.env').write_text('CTI_FEISHU_APP_ID=cli_c\nCTI_FEISHU_APP_SECRET=fake\n')
    assert config.feedback_enabled is False
    assert config.client()._config.timeout == 30
    assert config.client(timeout=5)._config.timeout == 5
