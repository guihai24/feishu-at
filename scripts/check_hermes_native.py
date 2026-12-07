"""Genuine Hermes imports/registry in a temporary profile, without model/network calls."""
import argparse
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
SOURCE = Path.home() / ".hermes/hermes-agent"
sys.path.insert(0, str(SOURCE))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--home", required=True)
    args = parser.parse_args()
    os.environ["HERMES_HOME"] = args.home
    home = Path(args.home)
    home.mkdir(parents=True, exist_ok=True)
    (home / "config.yaml").write_text('plugins:\n  enabled: []\n')
    from hermes_cli.plugins import PluginContext, PluginManager, PluginManifest, _plugin_home_scope
    from tools.registry import registry
    import model_tools
    from collab_probe.coordinator import Coordinator
    from collab_probe.ledger import Ledger, LedgerError
    from collab_probe.roster import Endpoint
    from collab_probe.protocol import Envelope
    from collab_probe.task_tools import TaskContext, TaskTools
    from collab_probe.hermes_native import native_binding, register_native_tools
    with _plugin_home_scope(home), Ledger(home / "ledger") as ledger:
        ep = Endpoint("hermes", "cli_h", "oc_local", {"codex": "ou_c_h", "hermes": "ou_h_h"})
        service = Coordinator(ep, ledger)
        tools = TaskTools(service)
        manager = PluginManager()
        manifest = PluginManifest(name="hermes-collaboration", key="hermes-collaboration", path=str(ROOT / "plugins/hermes_collaboration"))
        ctx = PluginContext(manifest, manager)
        handles = register_native_tools(ctx, tools)
        names = {"collab_dispatch", "collab_results", "collab_report"}
        assert registry.get_definitions(names, quiet=True) == []
        assignment = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "任务")
        ledger.intake_dispatch(ep.scope, "om_1", assignment)
        ledger.claim_job("child", "a1"); ledger.record_job_started("child", "a1", "actual_native_session")
        context = TaskContext("child", "actual_native_session", "hermes", "root")
        with native_binding(tools, context):
            definitions = model_tools.get_tool_definitions(enabled_toolsets=["collaboration"], quiet_mode=False, skip_tool_search_assembly=True)
            assert names <= {t["function"]["name"] for t in definitions}
            output = registry.dispatch("collab_dispatch", {"tasks": [{"agent": "codex", "body": "研究"}]})
            assert json.loads(output)["generation"] == 1
            assert len(ledger.outgoing()) == 1
        assert registry.get_definitions(names, quiet=True) == []
        normal = model_tools.get_tool_definitions(enabled_toolsets=["collaboration"], quiet_mode=True, skip_tool_search_assembly=True)
        assert not names.intersection(t["function"]["name"] for t in normal)
        rejected = registry.dispatch("collab_report", {"body": "unbound"})
        assert "error" in json.loads(rejected) if isinstance(rejected, str) else "error" in rejected
        assert len(ledger.outgoing()) == 1
        for handle in reversed(handles):
            handle.release()
        print("NATIVE_REGISTRY_OK", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
