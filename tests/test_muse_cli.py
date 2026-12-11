import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile

import pytest

from test_muse_api import APPS, MUSE, response_for


ROOT = Path(__file__).resolve().parents[1]


def config_in(directory):
    config = directory / "muse.toml"
    config.write_text('''[agent]
name = "muse"
app_id = "cli_muse"
chat_id = "oc_team"
state_file = "state/muse.db"
app_id_env = "TEST_MUSE_APP_ID"
app_secret_env = "TEST_MUSE_APP_SECRET"
''' + "\n".join(f'[peers.{agent}]\napp_id = "{app}"\nopen_id = "{MUSE.bindings[agent]}"'
               for agent, app in APPS.items()))
    return config


def cli(config, command, *, payload=None, cwd=ROOT, python=sys.executable):
    env = {k: v for k, v in os.environ.items() if k not in {
        "PYTHONPATH", "TEST_MUSE_APP_ID", "TEST_MUSE_APP_SECRET"}}
    return subprocess.run([python, "-m", "collab_probe.muse_cli", "--config", str(config), *command],
                          input=json.dumps(payload) if payload is not None else "", text=True,
                          capture_output=True, cwd=cwd, env=env, timeout=15)


def test_cli_status_and_claim_do_not_need_credentials(tmp_path):
    config = config_in(tmp_path)
    status = cli(config, ["status"])
    assert status.returncode == 0, status.stderr
    assert json.loads(status.stdout)["tasks"] == []
    claim = cli(config, ["claim"])
    assert claim.returncode == 0, claim.stderr
    assert json.loads(claim.stdout) is None
    assert (tmp_path / "state").stat().st_mode & 0o077 == 0
    assert (tmp_path / "state/muse.db").stat().st_mode & 0o077 == 0


def test_cli_stdin_tools_do_not_allow_model_identity_override(tmp_path):
    from collab_probe.muse_adapter import MuseAdapter
    from test_muse_adapter import QueryAPI
    config = config_in(tmp_path)
    with MuseAdapter(MUSE, APPS, tmp_path / "state/muse.db") as a:
        a.ingest("om_assignment", QueryAPI(response_for()))
    claim = cli(config, ["claim"])
    assert claim.returncode == 0, claim.stderr
    token = json.loads(claim.stdout)["token"]
    wrong = cli(config, ["dispatch"], payload={"token": token, "target": "hermes", "body": "test", "task_id": "fake"})
    assert wrong.returncode != 0
    assert token not in wrong.stderr + wrong.stdout
    good = cli(config, ["dispatch"], payload={"token": token, "target": "hermes", "body": "test"})
    assert good.returncode == 0, good.stderr
    assert json.loads(good.stdout)["to_agent"] == "hermes"
    assert cli(config, ["recover"]).returncode != 0


def test_cli_missing_credentials_does_not_consume_listener_input(tmp_path):
    config = config_in(tmp_path)
    result = cli(config, ["ingest", "om_assignment"])
    assert result.returncode != 0
    assert "consumed" not in result.stdout
    assert json.loads(cli(config, ["status"]).stdout)["tasks"] == []


@pytest.mark.skipif(
    not (ROOT / "scripts/build_muse_bundle.py").exists(),
    reason="optional muse bundle builder not present",
)
def test_bundle_runs_without_runtime_dependencies_and_contains_only_whitelist(tmp_path):
    archive = tmp_path / "muse.zip"
    built = subprocess.run([sys.executable, str(ROOT / "scripts/build_muse_bundle.py"), "--output", str(archive)],
                           capture_output=True, text=True, timeout=15)
    assert built.returncode == 0, built.stderr
    extracted = tmp_path / "bundle"
    with zipfile.ZipFile(archive) as z:
        manifest = json.loads(z.read("manifest.json"))
        assert set(z.namelist()) == set(manifest["files"]) | {"manifest.json"}
        assert "collab_probe/muse_cli.py" in manifest["files"]
        assert "collab_probe/codex_engine.py" not in manifest["files"]
        assert not any("private" in n or n.endswith(".db") or ".env" in n for n in z.namelist())
        for name, digest in manifest["files"].items():
            assert hashlib.sha256(z.read(name)).hexdigest() == digest
        z.extractall(extracted)
    # No site-packages: the real subprocess can only load our bundled modules
    # and the standard library. It cannot silently borrow Codex or the SDK.
    config = config_in(extracted)
    result = subprocess.run([sys.executable, "-S", "-m", "collab_probe.muse_cli",
                             "--config", str(config), "status"], cwd=extracted,
                            capture_output=True, text=True, env={"PATH": os.environ["PATH"]}, timeout=15)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["tasks"] == []
    aborted = subprocess.run([sys.executable, '-S', '-m', 'collab_probe.muse_cli', '--config', str(config),
                              'abort-root', '--root', 'missing', '--reason', 'failed-test', '--hook-stopped'],
                             cwd=extracted, capture_output=True, text=True, env={'PATH': os.environ['PATH']}, timeout=15)
    assert aborted.returncode == 1 and json.loads(aborted.stderr) == {'error': 'LedgerError'}
    assert not (extracted / "collab_probe/runtime.py").exists()
    # Builder never silently overwrites a package already under review.
    again = subprocess.run([sys.executable, str(ROOT / "scripts/build_muse_bundle.py"), "--output", str(archive)],
                           capture_output=True, text=True, timeout=15)
    assert again.returncode != 0


def test_cli_receipt_metadata_is_local_and_bounded(tmp_path):
    from collab_probe.muse_adapter import MuseAdapter
    from test_muse_adapter import intake
    config = config_in(tmp_path)
    with MuseAdapter(MUSE, APPS, tmp_path / 'state/muse.db') as a:
        intake(a, body='PRIVATE_METADATA_SENTINEL')
    result = cli(config, ['receipt-metadata', 'om_assignment'])
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == dict(version=1, message_id='om_assignment', kind='dispatch',
        task_id='assignment', parent_task_id='parent', root_task_id='root', action='claim')
    missing = cli(config, ['receipt-metadata', 'SECRET_MISSING_MESSAGE'])
    assert missing.returncode == 1 and missing.stdout == ''
    assert json.loads(missing.stderr) == {'error': 'LedgerError'}


def test_cli_consumed_ingest_exposes_control(tmp_path, monkeypatch, capsys):
    from collab_probe import muse_cli
    from test_muse_adapter import QueryAPI
    config = config_in(tmp_path)
    monkeypatch.setattr(muse_cli, 'sdk_client', lambda *args: None)
    monkeypatch.setattr(muse_cli, 'FeishuMessageAPI', lambda *args: QueryAPI(response_for()))
    assert muse_cli.main(['--config', str(config), 'ingest', 'om_assignment']) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['route'] == 'consumed' and result['control']['action'] == 'claim'


def test_feedback_status_and_empty_flush_are_credential_free(tmp_path):
    config = config_in(tmp_path)
    config.write_text(config.read_text().replace('[peers.muse]', 'feedback_enabled = true\nallowed_users = ["ou_user_muse"]\n[peers.muse]'))
    from collab_probe.muse_cli import load_config, load_feedback_config
    assert len(load_config(config)) == 5
    assert load_feedback_config(config) == (True, frozenset({'ou_user_muse'}))
    result = cli(config, ['feedback-status'])
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {'scope': MUSE.scope, 'items': []}
    assert cli(config, ['feedback-flush']).returncode == 0


def test_feedback_config_rejects_nonbool_and_global_user(tmp_path):
    from collab_probe.muse_cli import load_feedback_config
    import pytest
    config = config_in(tmp_path)
    original = config.read_text()
    for fields in ['feedback_enabled = "true"', 'allowed_users = ["all"]', 'allowed_users = "ou_user"']:
        config.write_text(original.replace('[peers.muse]', fields + '\n[peers.muse]'))
        with pytest.raises(ValueError):
            load_feedback_config(config)


def test_feedback_status_is_readonly_for_attempting_and_expired_claim(tmp_path):
    from collab_probe.muse_adapter import MuseAdapter
    from test_muse_adapter import QueryAPI
    config = config_in(tmp_path)
    config.write_text(config.read_text().replace('[peers.muse]', 'feedback_enabled = true\n[peers.muse]'))
    with MuseAdapter(MUSE, APPS, tmp_path / 'state/muse.db', feedback_enabled=True, clock=lambda: 0) as a:
        a.ingest('om_assignment', QueryAPI(response_for()))
        a.claim()
        a.ledger.feedback.claim_one()
        before = list(a.ledger.db.iterdump())
        result = cli(config, ['feedback-status'])
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)['items'][0]['state'] == 'attempting'
        assert list(a.ledger.db.iterdump()) == before


def test_cli_status_does_not_create_db_so_chat_id_can_change_before_first_task(tmp_path):
    config = config_in(tmp_path)
    config.write_text(config.read_text().replace('chat_id = "oc_team"', 'chat_id = "oc_PENDING_1"'))
    first = cli(config, ["status"])
    assert first.returncode == 0, first.stderr
    assert json.loads(first.stdout)["tasks"] == []
    assert not (tmp_path / "state/muse.db").exists()
    # Updating chat_id before any real state is written succeeds without LedgerError.
    config.write_text(config.read_text().replace('chat_id = "oc_PENDING_1"', 'chat_id = "oc_real_group"'))
    second = cli(config, ["status"])
    assert second.returncode == 0, second.stderr
    assert json.loads(second.stdout)["scope"] == "cli_muse:oc_real_group"
