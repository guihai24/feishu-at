"""Host bridges: stable Codex external input and Hermes real tool output."""
import json

from .ledger import LedgerError


class CodexAdapter:
    def __init__(self, ledger, client, *, thread_factory=None):
        if thread_factory is None:
            from openai_codex.api import Thread
            thread_factory = Thread
        self.ledger, self.client, self.thread_factory = ledger, client, thread_factory

    def deliver(self, parent, generation):
        from openai_codex import ApprovalMode, ExternalMessage, Sandbox
        binding = self.ledger.claim_resume(parent, generation)
        try:
            self.client.thread_resume(binding["session"])
            thread = self.thread_factory(self.client, binding["session"])
            turn = thread.turn(ExternalMessage(tool_name="collab_results", content=binding["body"]),
                               approval_mode=ApprovalMode.deny_all, sandbox=Sandbox.read_only)
            self.ledger.record_turn(parent, generation, turn.id)
            result = turn.run()
            status = getattr(result.status, "value", result.status)
            if result.id != turn.id or status != "completed":
                raise RuntimeError("recovery turn did not complete")
            self.ledger.finish_resume(parent, generation, final_response=result.final_response)
            # Only the final assistant answer is a public response. Reasoning
            # and intermediate item streams are never passed to the transport.
            return result.final_response
        except BaseException:
            self.ledger.unknown_resume(parent, generation)
            raise


class HermesAdapter:
    def __init__(self, coordinator, context, *, session_resolver, task_resolver=None):
        self.coordinator, self.context = coordinator, context
        self.session_resolver = session_resolver
        self.task_resolver = task_resolver

    async def consume(self, data):
        import lark_oapi as lark
        # Marshal the actual SDK object without inventing header, mentions or
        # sender metadata. The seam runs only on the authenticated host path.
        raw = json.loads(lark.JSON.marshal(data))
        return self.coordinator.ingest(raw)

    def _bound(self, parent, generation, *, check_session):
        row = self.coordinator.ledger.batch(parent, generation)
        endpoint = self.coordinator.endpoint
        if row["scope"] != endpoint.scope or row["requester"] != endpoint.agent:
            raise LedgerError("results belong to another adapter")
        if check_session and self.session_resolver() != row["session"]:
            raise LedgerError("results belong to another host session")
        if check_session and (self.task_resolver is None or self.task_resolver() != (parent, generation)):
            raise LedgerError("results require matching trusted host task context")
        if row["state"] not in {"ready", "delivered"}:
            raise LedgerError("results are not ready for reading")
        return row

    def wake(self, parent, generation):
        binding = self._bound(parent, generation, check_session=False)
        ledger = self.coordinator.ledger
        if not ledger.claim_wake(parent, generation):
            return False
        notice = json.dumps({"collab_results_available": {"task_id": parent, "generation": generation}})
        try:
            accepted = self.context.inject_message(notice, role="user", session_key=binding["session"])
            ledger.finish_wake(parent, generation, "queued" if accepted else "refused")
            return accepted
        except BaseException:
            ledger.finish_wake(parent, generation, "unknown")
            raise

    def results(self, parent, generation):
        self._bound(parent, generation, check_session=True)
        binding = self.coordinator.ledger.read_results(parent, generation)
        return json.dumps({"task_id": parent, "generation": generation,
                           "results": json.loads(binding["body"])}, ensure_ascii=False)

    def register_results_tool(self):
        def handler(args, **_):
            return self.results(args["task_id"], args["generation"])
        schema = {"name": "collab_results", "description": "读取当前会话的子任务结果，保留来源和失败状态。",
                  "parameters": {"type": "object", "properties": {
                      "task_id": {"type": "string"}, "generation": {"type": "integer", "minimum": 1}},
                      "required": ["task_id", "generation"], "additionalProperties": False}}
        return self.context.register_tool("collab_results", "collaboration", schema, handler)
