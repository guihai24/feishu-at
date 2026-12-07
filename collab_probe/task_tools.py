"""Cooperation tools whose authority comes from host-bound task context."""
from dataclasses import dataclass
import json
import time
from uuid import uuid4

from threading import Event, RLock
from .execution_wait import PeerWait
from .ledger import LedgerError
from .protocol import Envelope, ProtocolError
from .transport import prepare, prepare_natural


@dataclass(frozen=True)
class TaskContext:
    task: str
    session: str
    agent: str
    root: str


TOOL_SCHEMAS = [
    {"name": "collab_dispatch", "description": "向已授权 agent 派发子任务；每项独立原生 @，回报给当前任务。圆桌讨论时设 in_thread=true 将多轮过程折叠在飞书话题区避免刷屏。",
     "inputSchema": {"type": "object", "properties": {
         "tasks": {"type": "array", "minItems": 1, "maxItems": 16,
             "items": {"type": "object", "properties": {"agent": {"type": "string"}, "body": {"type": "string"}},
                       "required": ["agent", "body"], "additionalProperties": False}},
         "in_thread": {"type": "boolean", "description": "为 true 时在原消息下方以飞书话题(Thread)折叠派发，适合多轮圆桌讨论防刷屏。"}
     }, "required": ["tasks"], "additionalProperties": False}},
    {"name": "collab_results", "description": "读取本任务的一代子任务结果，保留来源和失败状态；有限等待。",
     "inputSchema": {"type": "object", "properties": {"generation": {"type": "integer", "minimum": 1},
         "wait_seconds": {"type": "number", "minimum": 0, "maximum": 30}}, "required": ["generation"], "additionalProperties": False}},
    {"name": "collab_report", "description": "向直接派发者回报最终结果或失败；未读完子任务结果不能提前回报。",
     "inputSchema": {"type": "object", "properties": {"body": {"type": "string"},
         "kind": {"type": "string", "enum": ["result", "failed"]}}, "required": ["body"], "additionalProperties": False}},
]


class TaskTools:
    def __init__(self, coordinator):
        self.coordinator = coordinator
        self.ledger = coordinator.ledger
        self._wait_lock = RLock()
        self._pending_waits = {}
        self.wait_changed = Event()

    def wait_candidate(self, context, generation):
        wait = PeerWait(context.task, self.ledger.execution(context.task)['attempt'], context.session, generation)
        return wait if self.ledger.valid_peer_wait(wait) else None

    def confirm_wait_flushed(self, wait):
        with self._wait_lock:
            if not self.ledger.valid_peer_wait(wait):
                raise LedgerError('stale pending transport binding')
            self._pending_waits[wait.task] = wait
            self.wait_changed.set()

    def pending_wait(self, context):
        with self._wait_lock:
            wait = self._pending_waits.get(context.task)
            if wait is None or wait.session != context.session or not self.ledger.valid_peer_wait(wait):
                return None
            return wait

    def _clear_wait(self, task):
        with self._wait_lock:
            self._pending_waits.pop(task, None)
            self.wait_changed.set()

    def _bound(self, context):
        if not isinstance(context, TaskContext) or context.agent != self.coordinator.endpoint.agent:
            raise LedgerError("invalid host task context")
        job = self.ledger.job(context.task, context.session)
        if self.ledger.is_task_stopped(context.task):
            raise LedgerError('task cancelled by owner')
        if not self.ledger.ensure_peer_attribution(context.task):
            raise LedgerError('peer attribution requires reconciliation')
        assignment = Envelope(**json.loads(job["payload"]))
        prefix = f"{self.coordinator.endpoint.app_id}:"
        scope = job["scope"]
        job_chat = scope[len(prefix):] if isinstance(scope, str) and scope.startswith(prefix) else ""
        if (
            not job_chat
            or not self.ledger.is_chat_authorized(job_chat, primary_chat_id=self.coordinator.endpoint.chat_id)
            or assignment.root_task_id != context.root
        ):
            raise LedgerError("host task scope or root mismatch")
        if job["state"] not in {"bound", "report_queued"}:
            raise LedgerError("host task is not active")
        return assignment

    def call(self, name, args, context):
        gate = getattr(self.coordinator, 'execution_gate', None)
        if gate is not None and isinstance(context, TaskContext) and name in {'collab_dispatch','collab_report'}:
            from .execution_gate import TaskNotExecutable
            try:
                with gate.write_guard(context.task, attempt=None, generation=None,
                        purpose='dispatch_send' if name=='collab_dispatch' else 'result_send'):
                    return self._call(name,args,context)
            except TaskNotExecutable as exc:
                if name == 'collab_dispatch' and self.ledger.peer_link(context.task) and str(exc) in {
                        'business_deadline', 'done', 'failed', 'cancelled', 'timed_out'}:
                    from .shared_ledger import SharedLedgerError
                    raise SharedLedgerError('peer parent business deadline reached' if str(exc)=='business_deadline'
                                            else 'peer parent is terminal') from exc
                raise
        return self._call(name,args,context)

    def _call(self, name, args, context):
        assignment = self._bound(context)
        job = self.ledger.job(context.task, context.session)
        job_scope = job["scope"]
        job_chat = job_scope.split(":", 1)[1]
        if not isinstance(args, dict):
            raise ValueError("tool arguments must be an object")
        if name != "collab_report" and job["state"] == "report_queued":
            raise LedgerError("reported task cannot perform more work")
        if name == "collab_dispatch":
            if not set(args).issubset({"tasks", "in_thread"}) or "tasks" not in args:
                raise ValueError("only task descriptions are accepted")
            in_thread = bool(args.get("in_thread", False))
            if "in_thread" in args and not isinstance(args["in_thread"], bool):
                raise ValueError("in_thread must be a boolean")
            if hasattr(self.ledger, "task_dispatch_restriction"):
                restricted = self.ledger.task_dispatch_restriction(context.task)
                if restricted:
                    raise ValueError(f"collab_dispatch disabled for this task ({restricted}); return your answer directly")
            tasks = args["tasks"]
            if not isinstance(tasks, list) or not 1 <= len(tasks) <= 16:
                raise ValueError("one to sixteen separate tasks required")
            if bool(getattr(self.coordinator,'natural_collab',False)):
                queue=getattr(self.coordinator,'target_queue',None)
                if queue is None:
                    raise LedgerError('natural dispatch requires host-owned target queue')
                result=queue.enroll(context,tasks,in_thread=in_thread)
                self._clear_wait(context.task)
                return result
            # Preflight the whole intent before enrolling anything.
            prepared = []
            created_shared_ids = []
            shared_ledger = getattr(self.coordinator, "shared_ledger", None)
            natural = bool(getattr(self.coordinator, "natural_collab", False))
            link = self.ledger.peer_link(context.task)
            parent_shared_meta = ((link['root_id'], link['shared_task_id'])
                                  if link and link['shared_task_id'] else None)
            shared_root_id = parent_shared_meta[0] if parent_shared_meta else context.root
            shared_parent_id = parent_shared_meta[1] if parent_shared_meta else None
            for item in tasks:
                if not isinstance(item, dict) or set(item) != {"agent", "body"}:
                    raise ValueError("each task needs one agent and text body")
                if natural and shared_ledger is not None and (
                    not isinstance(item["agent"], str)
                    or item["agent"] not in self.coordinator.endpoint.app_bindings
                ):
                    bound_peers = [a for a in self.coordinator.endpoint.app_bindings if a != context.agent]
                    bound_hint = f"当前已绑定成员：{', '.join(bound_peers)}。" if bound_peers else "当前尚未绑定任何其他协作成员。"
                    raise ProtocolError(
                        f"target agent '{item['agent']}' has no host-provisioned global app_id (binding_app_ids); "
                        f"{bound_hint}请提醒用户在私聊或群里发送 /agents 勾选绑定该协作成员后再试。"
                    )
            try:
                for item in tasks:
                    if natural:
                        if assignment.parent_task_id and item["agent"] == assignment.from_agent:
                            raise ValueError("cannot collab_dispatch back to direct requester; return your answer directly")
                        channel = self.ledger.root_channel(context.task) if hasattr(self.ledger, "root_channel") else None
                        tk = (channel or {}).get("thread_key") or ""
                        if tk.startswith("peer:") and tk.rsplit(":", 1)[-1] == item["agent"]:
                            raise ValueError("cannot collab_dispatch back to requesting peer; return your answer directly")
                    if not self.ledger.is_agent_in_chat(item["agent"], job_chat):
                        raise ProtocolError("target agent is not confirmed in this group")
                    envelope = Envelope(str(uuid4()), str(uuid4()), context.task, context.root, "dispatch",
                                        context.agent, item["agent"], context.agent, item["body"])
                    short_tid = None
                    if natural:
                        if shared_ledger is not None:
                            srow = shared_ledger.create_dispatch(
                                root_id=shared_root_id,
                                parent_task_id=shared_parent_id,
                                chat_id=job_chat,
                                from_bot=self.coordinator.endpoint.app_id,
                                to_bot=self.coordinator.endpoint.app_bindings[item["agent"]],
                                from_agent=self.coordinator.endpoint.agent,
                                to_agent=item["agent"],
                                local_child_id=envelope.task_id,
                                dispatch_event_id=envelope.event_id,
                                brief_ref=item["body"][:240],
                            )
                            short_tid = srow["task_id"]
                            created_shared_ids.append(short_tid)
                        req = prepare_natural(
                            self.coordinator.endpoint,
                            envelope,
                            chat_id=job_chat,
                            self_display_name=getattr(self.coordinator, "bot_name", None),
                            short_task_id=short_tid,
                            quiet_protocol=bool(getattr(self.coordinator, "quiet_protocol", False)),
                        )
                    else:
                        req = (
                            prepare(self.coordinator.endpoint, envelope)
                            if job_chat == self.coordinator.endpoint.chat_id
                            else prepare(self.coordinator.endpoint, envelope, chat_id=job_chat)
                        )
                    prepared.append((envelope, req, short_tid))
                with self.ledger.transaction():
                    self._bound(context)
                    if self.ledger.job(context.task)["state"] != "bound":
                        raise LedgerError("reported task cannot dispatch more work")
                    generation = self.coordinator.begin(context.task, context.session, context.root)
                    for envelope, request, shared_id in prepared:
                        self.ledger.add_child(context.task, generation, envelope, request)
                        if shared_id:
                            from .task_control import TaskLink
                            parent_link = self.ledger.task_link(context.task)
                            self.ledger.put_task_link(TaskLink(envelope.task_id,
                                self.coordinator.endpoint.app_id, job_chat, context.root, shared_root_id,
                                shared_id, shared_parent_id, self.coordinator.endpoint.app_id,
                                parent_link.source_message_id if parent_link else 'local:' + context.root))
                    self.coordinator.seal(context.task, generation)
            except BaseException:
                if shared_ledger is not None:
                    for stid in created_shared_ids:
                        try:
                            shared_ledger.cancel(stid)
                        except Exception:
                            pass
                raise
            self._clear_wait(context.task)
            return {"task_id": context.task, "generation": generation,
                    "children": [
                        {"task_id": env.task_id, "agent": env.to_agent, **({"short_task_id": stid} if stid else {})}
                        for env, _, stid in prepared
                    ],
                    "state": "waiting"}
        if name == "collab_results":
            if set(args) - {"generation", "wait_seconds"}:
                raise ValueError("task identity cannot be supplied by the model")
            generation = args.get("generation")
            duration = args.get("wait_seconds", 0)
            if type(generation) is not int or generation < 1 or type(duration) not in {int, float} or not 0 <= duration <= 30:
                raise ValueError("invalid result generation or wait")
            deadline = time.monotonic() + duration
            while True:
                batch = self.ledger.batch(context.task, generation)
                if batch["session"] != context.session or batch["scope"] != job_scope:
                    raise LedgerError("result task binding mismatch")
                if batch["state"] in {"ready", "delivered"}:
                    batch = self.ledger.read_results(context.task, generation)
                    self._clear_wait(context.task)
                    return {"task_id": context.task, "generation": generation, "state": "completed",
                            "results": json.loads(batch["body"])}
                if batch["state"] not in {"sealed", "collecting"}:
                    raise LedgerError("result recovery requires reconciliation")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {"task_id": context.task, "generation": generation, "state": "pending"}
                time.sleep(min(remaining, 0.1))
        if name == "collab_report":
            if set(args) - {"body", "kind"} or not isinstance(args.get("body"), str) or args.get("kind", "result") not in {"result", "failed"}:
                raise ValueError("invalid report arguments")
            with self.ledger.transaction():
                assignment = self._bound(context)
                if not assignment.parent_task_id:
                    raise LedgerError("root output is delivered by the root runtime")
                if any(batch["state"] != "delivered" for batch in self.ledger.task_batches(context.task)):
                    raise LedgerError("read all child results before reporting")
                event_id = "report_" + self.ledger.execution(context.task)["attempt"]
                envelope = self.coordinator.report(context.task, context.session, args["body"], kind=args.get("kind", "result"), event_id=event_id)
            return {"task_id": context.task, "event_id": envelope.event_id, "state": "queued", "to_agent": envelope.to_agent}
        raise ValueError("unknown collaboration tool")
