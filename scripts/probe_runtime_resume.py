"""Real stable Codex MCP + process restart + original-thread ExternalMessage recovery."""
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


def wait(runtime, task, states):
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        runtime.tick()
        if runtime.ledger.job(task)["state"] in states:
            return runtime.ledger.job(task)
        time.sleep(.1)
    raise TimeoutError("runtime did not settle")


def main():
    marker = "MCP_RESUME_OK_" + uuid4().hex[:10]
    endpoint = Endpoint("codex", "cli_local", "oc_local", {"codex": "ou_c", "hermes": "ou_h"})
    report = {"feishu_roundtrip": False, "child_transport": "synthetic local ledger admission after restart", "marker": marker}
    class Capture:
        def send(self, request):
            return "om_local_capture"
    with tempfile.TemporaryDirectory(prefix="fac-resume-", dir="/private/tmp") as path:
        with Runtime(endpoint, path, CodexEngine(path, Path.home() / ".codex"), Capture()) as runtime:
            runtime.start_rpc()
            task = runtime.run_local("现在必须调用 collab_dispatch，参数为 " + json.dumps({"tasks": [{"agent": "hermes", "body": "请只回报测试标记 " + marker}]}, ensure_ascii=False)
                                     + "。调用成功后立即结束本轮回答 WAITING。不轮询、不调用其他工具。这是测试阶段一，结果在服务重启后才返回，宿主将恢复本会话。")
            first = wait(runtime, task, {"waiting", "unknown", "completed"})
            if first["state"] != "waiting":
                print(json.dumps({"first_state": first["state"], "output": runtime.ledger.execution(task)["final_response"]}, ensure_ascii=False), flush=True)
                raise RuntimeError("first turn did not wait for real dispatch")
            session = first["session"]
            assignment = runtime.ledger.outgoing()[0]["envelope"]
        with Runtime(endpoint, path, CodexEngine(path, Path.home() / ".codex"), Capture()) as reopened:
            reopened.start_rpc()
            reply = replace(assignment, event_id="reply_" + assignment.event_id, kind="result", from_agent="hermes", to_agent="codex", body=marker)
            reopened.ledger.accept(endpoint.scope, "om_local_result", reply)
            final = wait(reopened, task, {"completed", "unknown"})
            output = reopened.ledger.execution(task)
            report.update({"task": task, "session_before": session, "session_after": final["session"], "state": final["state"],
                           "turns": output["history"], "final_response": output["final_response"], "batch_state": reopened.ledger.batch(task, 1)["state"]})
            report["passed"] = (final["state"] == "completed" and final["session"] == session and len(output["history"]) == 2
                                and marker in (output["final_response"] or "") and report["batch_state"] == "delivered")
    (ROOT / "reports/runtime-resume-probe.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
