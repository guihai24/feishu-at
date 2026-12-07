from pathlib import Path
import subprocess

import pytest


def test_real_hermes_0206_registry_and_native_tools_keep_task_authority(tmp_path):
    interpreter = Path.home() / ".hermes/hermes-agent/venv/bin/python"
    try:
        available = interpreter.exists()
    except OSError:
        available = False
    if not available:
        pytest.skip("local Hermes environment not installed")
    result = subprocess.run([str(interpreter), "scripts/check_hermes_native.py", "--home", str(tmp_path)],
                            text=True, capture_output=True, timeout=60)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "NATIVE_REGISTRY_OK" in result.stdout
