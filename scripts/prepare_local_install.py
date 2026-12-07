"""Prepare inspectable install/rollback files; never writes host files or restarts bots."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import plistlib
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from collab_probe.hermes_patch import patch_local_0206


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--release", required=True, type=Path)
    parser.add_argument("--adapter", required=True, type=Path)
    parser.add_argument("--hermes-home", required=True, type=Path)
    parser.add_argument("--hermes-launch-agent", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    import yaml
    release = args.release.resolve()
    home = args.hermes_home.resolve()
    output = args.output.resolve()
    source = args.adapter.read_text()
    patched_source = patch_local_0206(source)
    plugin_target = home / "plugins" / "hermes-collaboration"
    if plugin_target.exists() or plugin_target.is_symlink():
        raise ValueError("existing collaboration plugin needs explicit migration")
    config_file = home / "config.yaml"
    config_bytes = config_file.read_bytes()
    config = yaml.safe_load(config_bytes)
    plugins = config.setdefault("plugins", {})
    enabled = plugins.setdefault("enabled", [])
    if not isinstance(enabled, list):
        raise ValueError("native plugin enable list is malformed")
    if "hermes-collaboration" not in enabled:
        enabled.append("hermes-collaboration")
    entry = plugins.setdefault("entries", {}).setdefault("hermes-collaboration", {})
    entry.setdefault("settings", {})["runtime_config"] = str(output / "runtime.toml")
    plist_bytes = args.hermes_launch_agent.read_bytes()
    plist = plistlib.loads(plist_bytes)
    environment = plist.setdefault("EnvironmentVariables", {})
    previous = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = str(release) + (":" + previous if previous else "")
    output.mkdir(parents=True, exist_ok=False, mode=0o700)
    contents = {
        "adapter.py.original": source.encode(), "adapter.py.patched": patched_source.encode(),
        "config.yaml.original": config_bytes, "config.yaml.patched": yaml.safe_dump(config, allow_unicode=True, sort_keys=False).encode(),
        "hermes.plist.original": plist_bytes, "hermes.plist.patched": plistlib.dumps(plist),
        "runtime.toml": (release / "config.example.toml").read_bytes(),
    }
    for name, data in contents.items():
        path = output / name
        path.write_bytes(data); os.chmod(path, 0o600)
    manifest = {"installed": False, "release": str(release), "plugin_target": str(plugin_target),
                "plugin_source": str(release / "plugins/hermes_collaboration"),
                "files": [
                    {"target": str(args.adapter.resolve()), "original": "adapter.py.original", "patched": "adapter.py.patched"},
                    {"target": str(config_file), "original": "config.yaml.original", "patched": "config.yaml.patched"},
                    {"target": str(args.hermes_launch_agent.resolve()), "original": "hermes.plist.original", "patched": "hermes.plist.patched"}],
                "sha256": {name: sha256(data).hexdigest() for name, data in contents.items()}}
    (output / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"prepared": str(output), "installed": False}, ensure_ascii=False))


if __name__ == "__main__":
    main()
