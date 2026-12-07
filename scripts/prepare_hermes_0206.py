"""Generate an exact-version patch and rollback source without touching the host."""
import argparse
import difflib
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from collab_probe.hermes_patch import patch_local_0206


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    source = args.source.read_text()
    patched = patch_local_0206(source)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "adapter.py.original").write_text(source)
    (args.output / "adapter.py.patched").write_text(patched)
    diff = difflib.unified_diff(source.splitlines(True), patched.splitlines(True), fromfile="a/plugins/platforms/feishu/adapter.py", tofile="b/plugins/platforms/feishu/adapter.py")
    (args.output / "hermes-0206.patch").write_text("".join(diff))
    print(str(args.output))


if __name__ == "__main__":
    main()
