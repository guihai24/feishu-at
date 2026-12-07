"""Trusted transport entry and task operations independent of the agent loop."""
from hashlib import sha256
from contextlib import contextmanager
import json
import logging
from uuid import uuid4

from .ledger import LedgerError
from .protocol import Envelope, ProtocolError, is_control_content, parse_event
from .transport import prepare, prepare_natural

logger = logging.getLogger(__name__)


def candidate(raw):
    """A reserved marker selects fail-closed handling, never grants authority."""
    try:
        content = raw["event"]["message"]["content"]
        return is_control_content(content)
    except (KeyError, TypeError):
        return False


class Coordinator:
    def __init__(
        self,
        endpoint,
        ledger,
        *,
        natural_collab: bool = False,
        quiet_protocol: bool = False,
        bot_name: str | None = None,
        shared_ledger=None,
    ):
        self.endpoint, self.ledger = endpoint, ledger
        self.natural_collab = bool(natural_collab)
        self.quiet_protocol = bool(quiet_protocol)
        self.bot_name = (bot_name or "").strip() or endpoint.agent
        self.shared_ledger = shared_ledger
        self.parent_shared_tasks: dict[str, tuple[str, str]] = {}

    def _prepare_outgoing(self, envelope, *, target_chat: str, short_task_id: str | None = None):
        if self.natural_collab:
            return prepare_natural(
                self.endpoint,
                envelope,
                chat_id=target_chat,
                self_display_name=self.bot_name,
                short_task_id=short_task_id,
                quiet_protocol=self.quiet_protocol,
            )
        return (
            prepare(self.endpoint, envelope)
            if target_chat == self.endpoint.chat_id
            else prepare(self.endpoint, envelope, chat_id=target_chat)
        )

    def _chat_from_scope(self, scope: str) -> str:
        prefix = f"{self.endpoint.app_id}:"
        if not isinstance(scope, str) or not scope.startswith(prefix):
            raise LedgerError("parent belongs to another endpoint")
        chat_id = scope[len(prefix):]
        if not self.ledger.is_chat_authorized(chat_id, primary_chat_id=self.endpoint.chat_id):
            raise LedgerError("parent belongs to another endpoint")
        return chat_id

    def begin(self, parent, session, root):
        try:
            job = self.ledger.job(parent)
            scope = job["scope"]
            self._chat_from_scope(scope)
        except LedgerError:
            scope = self.endpoint.scope
        return self.ledger.begin(parent, session, root, self.endpoint.agent, scope)

    def dispatch(self, parent, generation, target, body, *, task_id=None, event_id=None):
        binding = self.ledger.batch(parent, generation)
        if binding["requester"] != self.endpoint.agent:
            raise LedgerError("parent belongs to another endpoint")
        target_chat = self._chat_from_scope(binding["scope"])
        if not self.ledger.is_agent_in_chat(target, target_chat):
            raise ProtocolError("target agent is not confirmed in this group")
        envelope = Envelope(event_id or str(uuid4()), task_id or str(uuid4()), parent, binding["root"],
                            "dispatch", self.endpoint.agent, target, self.endpoint.agent, body)
        req = self._prepare_outgoing(envelope, target_chat=target_chat)
        self.ledger.add_child(parent, generation, envelope, req)
        return envelope

    def seal(self, parent, generation):
        self.ledger.seal(parent, generation)

    def report(self, task, session, body, *, kind="result", event_id=None):
        job = self.ledger.job(task, session)
        target_chat = self._chat_from_scope(job["scope"])
        assignment = Envelope(**json.loads(job["payload"]))
        envelope = Envelope(event_id or str(uuid4()), task, assignment.parent_task_id, assignment.root_task_id,
                            kind, self.endpoint.agent, assignment.from_agent, assignment.from_agent, body)
        req = self._prepare_outgoing(envelope, target_chat=target_chat)
        self.ledger.queue_report(task, session, envelope, req)
        return envelope

    def ingest(self, raw):
        """Call only from an authenticated SDK event path, not an HTTP body or model tool."""
        if not candidate(raw):
            return "ordinary"
        try:
            envelope = parse_event(raw, local_agent=self.endpoint.agent, app_id=self.endpoint.app_id,
                                   bindings=self.endpoint.bindings)
            message = raw["event"]["message"]
            msg_chat_id = message["chat_id"]
            if not self.ledger.is_chat_authorized(msg_chat_id, primary_chat_id=self.endpoint.chat_id):
                raise ProtocolError("group is not authorized")
            if raw["header"].get("event_type") != "im.message.receive_v1":
                raise ProtocolError("wrong event type")
            msg_scope = f"{self.endpoint.app_id}:{msg_chat_id}"
            if envelope.kind == "dispatch":
                self.ledger.intake_dispatch(msg_scope, message["message_id"], envelope)
            elif envelope.kind in {"result", "failed"}:
                self.ledger.accept(msg_scope, message["message_id"], envelope)
            else:
                raise ProtocolError("control kind not implemented in this adapter stage")
            return "consumed"
        except Exception as exc:
            # Never log external body or SDK credentials. Even a failed quarantine
            # write must not send a reserved control packet into an ordinary turn.
            try:
                digest = sha256(json.dumps(raw, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
                self.ledger.quarantine(digest, type(exc).__name__)
            except Exception:
                logger.error("collaboration quarantine unavailable")
            return "quarantined"

    def flush_one(self, sender):
        item = self.ledger.claim_outgoing()
        if item is None:
            return None
        try:
            gate = getattr(self,'execution_gate',None)
            if gate is None:
                message_id = sender.send(item['request'])
            else:
                from .transport import send_guarded
                envelope = item['envelope']
                task = envelope.task_id
                link=gate.link_for(task)
                @contextmanager
                def write_guard():
                    with gate.write_guard(task,attempt=None,generation=None,
                            purpose='dispatch_send' if envelope.kind=='dispatch' else 'result_send'):
                        if envelope.kind=='dispatch' and link.shared_task_id and self.shared_ledger is not None:
                            self.shared_ledger.authorize_dispatch_write(link,event_id=envelope.event_id)
                        yield
                with gate.root_guard(link):
                    message_id = send_guarded(sender,item['request'],write_guard=write_guard)
                    self.ledger.finish_send(item['event_id'],message_id)
            if gate is None:
                self.ledger.finish_send(item["event_id"], message_id)
            if self.shared_ledger is not None:
                try:
                    row = self.ledger.db.execute(
                        "SELECT envelope FROM sends WHERE event=?", (item["event_id"],)
                    ).fetchone()
                    if row is not None:
                        env_dict = json.loads(row["envelope"])
                        if env_dict.get("kind") == "dispatch" and env_dict.get("task_id"):
                            self.shared_ledger.bind_dispatch_message(
                                local_child_id=env_dict["task_id"], message_id=message_id
                            )
                except Exception:
                    pass
            return message_id
        except BaseException:
            self.ledger.unknown_send(item["event_id"])
            raise
