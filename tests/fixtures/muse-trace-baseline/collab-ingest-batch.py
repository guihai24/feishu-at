#!/usr/bin/env python3
"""Batch ingest for the Feishu hook: run the collab adapter's deterministic
protocol check on new message_ids before the model worker wakes.

Reads credentials from ~/.config/feishu/ (600-perm files, never logged).
Writes per-message route files to collab-v01/ingest-results/<message_id>.json
so the worker can tell ordinary chat from collab tasks.

Usage: collab-ingest-batch.py <message_id> [<message_id> ...]
Output (stdout): JSON {"ordinary": [...], "collab": [...], "quarantined": [...], "failed": [...]}
Exit 0 always (a failed ingest is reported, not fatal) — the caller decides.
"""
import json
import os
import subprocess
import sys
from pathlib import Path

COLLAB_DIR = Path(__file__).resolve().parent
VENV_PYTHON = Path.home() / "workspace/custom-connectors/custom.feishu/.venv/bin/python"
CONFIG = COLLAB_DIR / "muse.toml"
RESULTS_DIR = COLLAB_DIR / "ingest-results"


def main(message_ids):
    RESULTS_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Credentials: read from the 600-perm config files, passed via env only.
    app_id = (Path.home() / ".config/feishu/app_id").read_text().strip()
    app_secret = (Path.home() / ".config/feishu/app_secret").read_text().strip()
    env = dict(os.environ)
    env["FEISHU_APP_ID"] = app_id
    env["FEISHU_APP_SECRET"] = app_secret

    out = {"ordinary": [], "collab": [], "quarantined": [], "failed": []}
    for mid in message_ids:
        result_file = RESULTS_DIR / f"{mid}.json"
        try:
            r = subprocess.run(
                [str(VENV_PYTHON), "-m", "collab_probe.muse_cli",
                 "--config", str(CONFIG), "ingest", mid],
                cwd=str(COLLAB_DIR), env=env, capture_output=True,
                text=True, timeout=60,
            )
            if r.returncode != 0:
                out["failed"].append(mid)
                continue
            route = json.loads(r.stdout).get("route")
            result_file.write_text(json.dumps({"message_id": mid, "route": route}))
            os.chmod(result_file, 0o600)
            if route == "ordinary":
                out["ordinary"].append(mid)
            elif route == "consumed":
                out["collab"].append(mid)
            elif route == "quarantined":
                out["quarantined"].append(mid)
            else:
                out["failed"].append(mid)
        except Exception:
            out["failed"].append(mid)
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
