"""Apply/restore only preflighted prepared files; receiver services must be stopped."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import tempfile


def atomic_write(target, data):
    mode = stat.S_IMODE(target.stat().st_mode) if target.exists() else 0o600
    fd, name = tempfile.mkstemp(prefix=".fac-", dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(data); out.flush(); os.fsync(out.fileno())
        os.chmod(name, mode)
        os.replace(name, target)
    finally:
        Path(name).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--prepared", required=True, type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--restore", action="store_true")
    args = parser.parse_args()
    directory = args.prepared.resolve()
    manifest_path = directory / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    expected = "original" if args.apply else "patched"
    replacement = "patched" if args.apply else "original"
    if bool(manifest["installed"]) != bool(args.restore):
        raise ValueError("installation is not in the expected state")
    prepared = []
    for row in manifest["files"]:
        for key in ("original", "patched"):
            data = (directory / row[key]).read_bytes()
            if sha256(data).hexdigest() != manifest["sha256"][row[key]]:
                raise ValueError("prepared artifact integrity mismatch")
        target = Path(row["target"])
        current = target.read_bytes()
        if sha256(current).hexdigest() != manifest["sha256"][row[expected]]:
            raise ValueError("host file changed; explicit reconciliation required")
        prepared.append((target, current, (directory / row[replacement]).read_bytes()))
    plugin, source = Path(manifest["plugin_target"]), Path(manifest["plugin_source"])
    if args.apply and (plugin.exists() or plugin.is_symlink()):
        raise ValueError("plugin target already exists")
    if args.restore and (not plugin.is_symlink() or plugin.resolve() != source.resolve()):
        raise ValueError("plugin ownership changed")
    if not source.is_dir():
        raise ValueError("release plugin source is missing")
    changed = []
    linked = False
    try:
        for target, current, data in prepared:
            atomic_write(target, data); changed.append((target, current))
        if args.apply:
            plugin.parent.mkdir(parents=True, exist_ok=True)
            plugin.symlink_to(source, target_is_directory=True)
        else:
            plugin.unlink()
        linked = True
        manifest["installed"] = bool(args.apply)
        atomic_write(manifest_path, (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode())
    except BaseException:
        if linked:
            if args.apply:
                plugin.unlink(missing_ok=True)
            else:
                plugin.symlink_to(source, target_is_directory=True)
        for target, current in reversed(changed):
            atomic_write(target, current)
        raise
    print(json.dumps({"installed": manifest["installed"], "prepared": str(directory), "services_restarted": False}))


if __name__ == "__main__":
    main()
