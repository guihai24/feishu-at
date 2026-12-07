"""Real Codex MCP execution, with explicitly synthetic local child transport."""
from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from collab_probe.codex_engine import CodexEngine
from collab_probe.roster import Endpoint
from collab_probe.runtime import Runtime


def main():
    marker = "MCP_CHILD_OK_" + uuid4().hex[:10]
    endpoint = Endpoint("codex", "cli_local", "oc_local", {"codex": "ou_c", "hermes": "ou_h"})
    report = {"feishu_roundtrip": False, "child_transport": "synthetic local ledger admission", "marker": marker}
    with tempfile.TemporaryDirectory(prefix="fac-codex-", dir="/private/tmp") as path:
        class LocalSender:
            def send(self, request):
                for item in runtime.ledger.outgoing():
                    env = item["envelope"]
                    if env.kind == "dispatch" and env.to_agent == "hermes":
                        reply = replace(env, event_id="reply_" + env.event_id, kind="result",
                                        from_agent="hermes", to_agent="codex", body=marker)
                        runtime.ledger.accept(endpoint.scope, "om_local_" + env.event_id, reply)
                        return "om_local_dispatch_" + env.event_id
                raise RuntimeError("unexpected local send")
        with Runtime(endpoint, path, CodexEngine(path, Path.home() / ".codex"), LocalSender()) as runtime:
            runtime.start_rpc()
            task = runtime.run_local("通过 collab_dispatch 向 hermes 派发一个返回测试标记的任务，然后通过 collab_results 读取结果。最终回答必须原样包含子任务的 body。不要调用其他工具。")
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                runtime.tick()
                job = runtime.ledger.job(task)
                if job["state"] in {"completed", "unknown"}:
                    saved = runtime.ledger.execution(task)
                    report.update({"task_id": task, "session": job["session"], "state": job["state"],
                                   "history": saved["history"], "final_response": saved["final_response"],
                                   "dispatches": len(runtime.ledger.outgoing()),
                                   "batches": [{"generation": b["generation"], "state": b["state"]} for b in runtime.ledger.task_batches(task)]})
                    break
                time.sleep(.1)
            report["passed"] = report.get("state") == "completed" and marker in (report.get("final_response") or "") and report.get("dispatches") == 1
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    (ROOT / "reports" / "runtime-codex-probe.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
