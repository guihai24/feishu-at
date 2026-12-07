from pathlib import Path

from collab_probe.codex_engine import CodexEngine


def test_engine_starts_real_sdk_transport_before_initialization(tmp_path):
    # Initialization launches the installed app-server but does not make a model request.
    home = tmp_path / "original"
    home.mkdir()
    (home / "config.toml").write_text('model = "gpt-6.1-sol"\n')
    (home / "auth.json").write_text('{}')
    class Broker:
        path = Path("/private/tmp/non-listening-collab.sock")
        def reserve(self):
            return "inactive_test_capability"
    engine = CodexEngine(tmp_path / "runtime", home)
    engine.rpc = Broker()
    try:
        client = engine._client("local-task", fresh=True)
        assert client._runtime_version is not None
        assert client.config.experimental_api is False
    finally:
        engine.close()
