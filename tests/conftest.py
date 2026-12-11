"""Shared pytest fixtures for cross-platform (macOS + Linux) private temp-dir hygiene."""
import os

import pytest


@pytest.fixture(autouse=True)
def _ensure_private_tmp_path(request):
    """Ensure pytest's tmp_path is 0700 even on Linux hosts with permissive umask (e.g. 0022).

    Production security checks (such as RootControlJournal's 0700 control-directory check)
    remain strict; tests that explicitly assert rejection of non-private directories still
    chmod their target subdirectories to 0755 themselves.
    """
    if "tmp_path" in request.fixturenames:
        tp = request.getfixturevalue("tmp_path")
        try:
            os.chmod(tp, 0o700)
        except OSError:
            pass
