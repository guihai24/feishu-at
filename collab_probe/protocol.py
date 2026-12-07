"""Small, visible post-message protocol used only by the validation probe."""

from dataclasses import asdict, dataclass
import json


PREFIX = "⟦COLLAB/0.1⟧\n"
MAX_BYTES = 16 * 1024


class ProtocolError(ValueError):
    pass


def is_control_content(content):
    """Recognize the reserved marker after JSON decoding, including Unicode escapes."""
    if not isinstance(content, str):
        return False
    marker = PREFIX.rstrip("\n")
    if marker in content:
        return True
    try:
        pending = [json.loads(content)]
    except (ValueError, RecursionError):
        return "COLLAB/0.1" in content
    while pending:
        value = pending.pop()
        if isinstance(value, str) and marker in value:
            return True
        if isinstance(value, dict):
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    return False


@dataclass(frozen=True)
class Envelope:
    event_id: str
    task_id: str
    parent_task_id: str | None
    root_task_id: str
    kind: str
    from_agent: str
    to_agent: str
    reply_to_agent: str
    body: str

    def validate(self):
        if self.kind not in {"dispatch", "result", "failed", "accepted", "cancel"}:
            raise ProtocolError("unsupported kind")
        for field in (self.event_id, self.task_id, self.root_task_id, self.from_agent,
                      self.to_agent, self.reply_to_agent):
            if not isinstance(field, str) or not field.strip():
                raise ProtocolError("missing protocol identity")
        if not isinstance(self.body, str):
            raise ProtocolError("body must be text")
        if self.kind in {"result", "failed"} and not self.parent_task_id:
            raise ProtocolError("result needs parent relation")


def render_post(envelope: Envelope, target_mention_id: str) -> dict:
    envelope.validate()
    if not target_mention_id or target_mention_id == "all":
        raise ProtocolError("a single concrete target is required")
    # Literal text prevents user content from becoming a native Markdown at tag.
    post = {"zh_cn": {"title": f"协作验证 · {envelope.kind}", "content": [
        [{"tag": "at", "user_id": target_mention_id},
         {"tag": "text", "text": f" 回报对象：{envelope.reply_to_agent}"}],
        [{"tag": "text", "text": PREFIX + json.dumps(asdict(envelope), ensure_ascii=False)}],
    ]}}
    if len(json.dumps(post, ensure_ascii=False).encode()) > MAX_BYTES:
        raise ProtocolError("payload exceeds probe limit; never truncate")
    return post


def parse_event(raw: dict, *, local_agent: str, app_id: str, bindings: dict[str, str]) -> Envelope:
    try:
        if raw["header"]["app_id"] != app_id:
            raise ProtocolError("wrong receiving application")
        event = raw["event"]
        sender, message = event["sender"], event["message"]
        if sender["sender_type"] != "bot":
            raise ProtocolError("this probe accepts registered bot tasks only")
        mentions = message.get("mentions", [])
        if len(mentions) != 1 or mentions[0].get("mentioned_type") != "bot":
            raise ProtocolError("exactly one native bot mention required")
        if mentions[0]["id"]["open_id"] != bindings[local_agent]:
            raise ProtocolError("native target mismatch")
        if message["message_type"] != "post":
            raise ProtocolError("probe requires post message")
        text = message["content"]
        if len(text.encode()) > MAX_BYTES:
            raise ProtocolError("oversized incoming payload")
        post = json.loads(text)
        rows = post.get("zh_cn", post)["content"]
        blocks = [element["text"][len(PREFIX):] for row in rows for element in row
                  if element.get("tag") == "text" and element.get("text", "").startswith(PREFIX)]
        if len(blocks) != 1:
            raise ProtocolError("exactly one protocol block required")
        envelope = Envelope(**json.loads(blocks[0]))
        envelope.validate()
        if envelope.to_agent != local_agent:
            raise ProtocolError("protocol target mismatch")
        if sender["sender_id"]["open_id"] != bindings[envelope.from_agent]:
            raise ProtocolError("untrusted sender claim")
        if envelope.reply_to_agent not in bindings:
            raise ProtocolError("unknown reply target")
        return envelope
    except ProtocolError:
        raise
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise ProtocolError("malformed or unbound protocol") from exc
