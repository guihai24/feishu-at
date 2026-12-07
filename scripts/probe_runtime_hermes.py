"""Real native Hermes model/tools in an isolated profile; no Feishu message is sent."""
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path.home() / ".hermes/hermes-agent"))


def main():
    marker = "HERMES_NATIVE_OK_" + uuid4().hex[:10]
    report = {"feishu_roundtrip": False, "transport": "local capture only", "marker": marker}
    with tempfile.TemporaryDirectory(prefix="fac-hermes-", dir="/private/tmp") as path:
        home = Path(path)
        original = Path.home() / ".hermes"
        for name in (".env", "auth.json", "auth.yaml", "credentials.json"):
            if (original / name).exists():
                shutil.copy2(original / name, home / name)
                os.chmod(home / name, 0o600)
        import yaml
        config = yaml.safe_load((original / "config.yaml").read_text())
        config["plugins"] = {"enabled": []}
        (home / "config.yaml").write_text(yaml.safe_dump(config, allow_unicode=True))
        os.chmod(home / "config.yaml", 0o600)
        os.environ["HERMES_HOME"] = str(home)
        from hermes_cli.plugins import PluginContext, PluginManager, PluginManifest, _plugin_home_scope
        from collab_probe.hermes_native import HermesNativeEngine, register_native_tools
        from collab_probe.roster import Endpoint
        from collab_probe.protocol import Envelope
        from collab_probe.runtime import Runtime
        endpoint = Endpoint("hermes", "cli_local_h", "oc_local", {"codex": "ou_c_h", "hermes": "ou_h_h"})
        class CaptureSender:
            def send(self, request):
                return "om_local_capture"
        with _plugin_home_scope(home), Runtime(endpoint, home / "state", HermesNativeEngine(home), CaptureSender()) as runtime:
            manager = PluginManager()
            ctx = PluginContext(PluginManifest(name="hermes-collaboration", key="hermes-collaboration"), manager)
            handles = register_native_tools(ctx, runtime.tools)
            task = "native_" + uuid4().hex
            assignment = Envelope("dispatch_" + task, task, "p", "root", "dispatch", "codex", "hermes", "codex",
                                  "这是隔离协作工具测试。不要读取文件或使用其他工具，只调用 collab_report，body 原样填写 " + marker + "，然后结束。")
            runtime.ledger.intake_dispatch(endpoint.scope, "om_local_assignment", assignment)
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                runtime.tick()
                job = runtime.ledger.job(task)
                if job["state"] in {"report_queued", "unknown"} and runtime.ledger.execution(task)["state"] in {"completed", "unknown"}:
                    output = runtime.ledger.execution(task)
                    reports = runtime.ledger.outgoing()
                    report.update({"task": task, "session": job["session"], "state": job["state"],
                                   "execution_state": output["state"], "final_response": output["final_response"],
                                   "reports": [{"event_id": o["event_id"], "body": o["envelope"].body} for o in reports]})
                    break
                time.sleep(.1)
            report["passed"] = report.get("execution_state") == "completed" and len(report.get("reports", [])) == 1 and report["reports"][0]["body"] == marker
            for handle in reversed(handles):
                handle.release()
    (ROOT / "reports" / "runtime-hermes-probe.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
