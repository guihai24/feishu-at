"""Authorized real Codex → native Hermes → original Codex thread probe."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import signal
import sys
from threading import Event
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--receiver-owner", action="store_true")
    parser.add_argument("--report", required=True, type=Path)
    args = parser.parse_args()
    if not args.receiver_owner:
        parser.error("stop previous receiver and assert sole receiver ownership")
    from collab_probe.config import load_config
    from collab_probe.codex_engine import CodexEngine
    from collab_probe.receiver import FeishuReceiver
    from collab_probe.runtime import Runtime
    from collab_probe.root_ingress import RootIngress
    from collab_probe.transport import FeishuSender
    import lark_oapi as lark
    config = load_config(args.config, "codex")
    marker = "COLLAB_RUNTIME_OK_" + uuid4().hex[:12]
    report = {"marker": marker, "feishu_roundtrip": True, "passed": False,
              "app": config.endpoint.app_id, "chat": config.endpoint.chat_id}
    original = {name: sha256((config.codex_home / name).read_bytes()).hexdigest() for name in ("config.toml", "auth.json")}
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        with Runtime(config.endpoint, config.state, CodexEngine(config.state, config.codex_home),
                     FeishuSender(config.endpoint.app_id, config.client())) as runtime:
            runtime.start_rpc()
            ingress = RootIngress(runtime, config.allowed_users)
            def receive(data):
                ingress.ingest(json.loads(lark.JSON.marshal(data)))
            app, secret = config.credentials()
            with FeishuReceiver(app, secret, receive) as receiver:
                ready_deadline = time.monotonic() + 30
                while not receiver.ready():
                    if receiver.failed.is_set() or stop.is_set() or time.monotonic() >= ready_deadline:
                        raise RuntimeError("receiver startup failed")
                    stop.wait(.1)
                prompt = "请用 collab_dispatch 向 hermes 派发恰好一个测试任务：只用 collab_report 回报 body 原样为 " + marker + "，然后结束，不读取文件或执行其他操作。你必须通过 collab_results 读取子任务结果，最终答案原样包含子任务 body。若结果 pending 可结束当前回合，宿主会在原线程唤醒。"
                task = runtime.run_local(prompt)
                print(json.dumps({"stage": "real_group_task_started", "task": task, "marker": marker}), flush=True)
                deadline = time.monotonic() + 240
                while not stop.is_set() and time.monotonic() < deadline:
                    runtime.tick()
                    if receiver.failed.is_set():
                        raise RuntimeError("receiver failed")
                    job = runtime.ledger.job(task)
                    if job["state"] in {"completed", "unknown"}:
                        output = runtime.ledger.execution(task)
                        batches = runtime.ledger.task_batches(task)
                        results = [child for batch in batches for child in json.loads(batch["body"])]
                        sends = [s for s in runtime.ledger.outgoing() if s["envelope"].parent_task_id == task]
                        receipts = runtime.ledger.db.execute("SELECT message,event FROM receipts WHERE scope=?", (config.endpoint.scope,)).fetchall()
                        report.update({"task": task, "session": job["session"], "job_state": job["state"],
                                       "turns": output["history"], "final_response": output["final_response"],
                                       "batches": [{"generation": b["generation"], "session": b["session"], "state": b["state"]} for b in batches],
                                       "results": results, "dispatches": [{"event": s["event_id"], "message": s["message_id"], "state": s["state"]} for s in sends],
                                       "result_receipts": [{"event": row["event"], "message": row["message"]} for row in receipts if any(row["event"] == child["event_id"] for child in results)]})
                        report["passed"] = (job["state"] == "completed" and len(results) == 1 and results[0]["kind"] == "result" and results[0]["body"] == marker
                                            and marker in (output["final_response"] or "") and len(sends) == 1 and sends[0]["state"] == "sent"
                                            and all(b["session"] == job["session"] and b["state"] == "delivered" for b in batches))
                        break
                    stop.wait(.1)
    except Exception as exc:
        report["error_type"] = type(exc).__name__
    finally:
        report["original_codex_config_and_auth_unchanged"] = all(sha256((config.codex_home / name).read_bytes()).hexdigest() == before for name, before in original.items())
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
