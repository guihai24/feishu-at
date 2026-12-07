"""Deterministic structured transport. No plaintext or multi-target fallback."""
from dataclasses import dataclass
import json
import time
from uuid import NAMESPACE_URL, uuid5

from .protocol import ProtocolError, is_control_content, render_post


@dataclass(frozen=True)
class Outgoing:
    app_id: str
    chat_id: str
    mention_id: str
    uuid: str
    content: str
    reply_to_message_id: str | None = None
    reply_in_thread: bool = False


def prepare_natural(
    endpoint,
    envelope,
    *,
    chat_id=None,
    self_display_name: str | None = None,
    short_task_id: str | None = None,
    reply_to_message_id: str | None = None,
    reply_in_thread: bool = False,
    quiet_protocol: bool = False,
):
    """Build a clean, human-readable Feishu group @-message for natural multi-agent collaboration.

    When `quiet_protocol=True` (`collab_style = "clean"`), keeps chat text 100% pure natural
    human language without visible task IDs or protocol instruction footers, relying on invisible
    Feishu quote-reply `parent_id` + host SQLite ledger for exact correlation.
    """
    from .feishu_format import build_human_reply_post
    from .lifecycle_messages import format_peer_final

    envelope.validate()
    if envelope.from_agent != endpoint.agent:
        raise ProtocolError("sender must be bound to sending application")
    if envelope.to_agent not in endpoint.bindings:
        raise ProtocolError("unregistered target in application scope")
    if envelope.kind == "dispatch" and envelope.to_agent == endpoint.agent:
        raise ProtocolError("dispatch must target another agent")
    target = endpoint.bindings[envelope.to_agent]
    target_chat = chat_id or endpoint.chat_id
    target_scope = f"{endpoint.app_id}:{target_chat}"
    body = (envelope.body or "").strip()
    if envelope.kind == "dispatch":
        if quiet_protocol:
            if not body:
                body = "请协助处理这条任务。"
        else:
            reply_label = (self_display_name or "").strip() or endpoint.agent
            tag_hint = f"任务{short_task_id} · " if short_task_id else ""
            if short_task_id and f"任务{short_task_id}" not in body:
                body = f"{body}\n\n（{tag_hint}回复请引用本条或带上「任务{short_task_id}」并 @{reply_label}）" if body else f"（{tag_hint}请协助处理，回复请 @{reply_label}）"
            elif f"@{reply_label}" not in body and "回复请" not in body:
                body = f"{body}\n\n回复请 @{reply_label}。" if body else f"请协助处理，回复请 @{reply_label}。"
            body = f"{body}\n完成时以结果：开头，进展用状态说明。"
    elif envelope.kind in {"result", "failed"}:
        if quiet_protocol:
            if envelope.kind == "failed" and not body:
                body = "本轮任务未能完成。"
        else:
            body = format_peer_final(body, kind=envelope.kind, short_task_id=short_task_id)
    content = build_human_reply_post(body, mention_user_id=target)
    ident = str(uuid5(NAMESPACE_URL, f"collab/natural/1/{target_scope}/{envelope.event_id}"))
    return Outgoing(
        endpoint.app_id,
        target_chat,
        target,
        ident,
        content,
        reply_to_message_id=reply_to_message_id,
        reply_in_thread=bool(reply_in_thread and reply_to_message_id),
    )


def prepare(endpoint, envelope, *, chat_id=None):
    envelope.validate()
    if envelope.from_agent != endpoint.agent:
        raise ProtocolError("sender must be bound to sending application")
    if envelope.to_agent not in endpoint.bindings:
        raise ProtocolError("unregistered target in application scope")
    if envelope.kind == "dispatch" and envelope.to_agent == endpoint.agent:
        raise ProtocolError("dispatch must target another agent")
    if envelope.kind == "dispatch" and envelope.reply_to_agent != endpoint.agent:
        raise ProtocolError("dispatch reply must name direct requester")
    if envelope.kind in {"result", "failed"} and envelope.reply_to_agent != envelope.to_agent:
        raise ProtocolError("report must target direct requester")
    target = endpoint.bindings[envelope.to_agent]
    target_chat = chat_id or endpoint.chat_id
    target_scope = f"{endpoint.app_id}:{target_chat}"
    content = json.dumps(render_post(envelope, target), ensure_ascii=False)
    ident = str(uuid5(NAMESPACE_URL, f"collab/0.1/{target_scope}/{envelope.event_id}"))
    return Outgoing(endpoint.app_id, target_chat, target, ident, content)


class FeishuSender:
    def __init__(self, app_id, client):
        self.app_id, self.client = app_id, client

    def _create_with_retry(self, request):
        for attempt in range(1, 5):
            try:
                return self.client.im.v1.message.create(request)
            except (ConnectionError, TimeoutError, OSError):
                if attempt == 4:
                    raise
                time.sleep(min(attempt, 3))

    def _extract_human_post(self, content: str) -> tuple[str | None, str] | None:
        if is_control_content(content):
            return None
        try:
            payload = json.loads(content)
            zh = payload.get("zh_cn")
            rows = zh.get("content") if isinstance(zh, dict) else None
            if not isinstance(rows, list):
                return None
            mention_id = None
            text_parts = []
            for row in rows:
                if not isinstance(row, list):
                    continue
                for el in row:
                    if not isinstance(el, dict):
                        continue
                    if el.get("tag") == "at" and mention_id is None:
                        mention_id = el.get("user_id")
                    elif el.get("tag") in {"md", "text"} and isinstance(el.get("text"), str):
                        text_parts.append(el["text"])
            return mention_id, "\n".join(text_parts)
        except Exception:
            return None

    def send(self, outgoing, *, write_guard=None):
        from .feishu_format import MAX_FEISHU_POST_CHARS, build_human_reply_post, chunk_markdown_text
        if outgoing.app_id != self.app_id:
            raise ValueError("SDK client application mismatch")

        # Chunk long human-facing replies only; inter-agent protocol packets remain atomic.
        human_parsed = self._extract_human_post(outgoing.content)
        reply_to = getattr(outgoing, "reply_to_message_id", None)
        in_thread = bool(getattr(outgoing, "reply_in_thread", False))
        if human_parsed is not None and len(human_parsed[1]) > MAX_FEISHU_POST_CHARS:
            mention_id, full_text = human_parsed
            chunks = chunk_markdown_text(full_text, MAX_FEISHU_POST_CHARS)
            last_mid = None
            for idx, chunk in enumerate(chunks):
                chunk_uuid = outgoing.uuid if idx == 0 else str(uuid5(NAMESPACE_URL, f"{outgoing.uuid}:chunk:{idx}"))
                chunk_content = build_human_reply_post(chunk, mention_user_id=mention_id if idx == 0 else None)
                last_mid = self._send_single(
                    outgoing.chat_id, "post", chunk_content, chunk_uuid,
                    fallback_text=chunk,
                    reply_to_message_id=reply_to if (idx == 0 or in_thread) else None,
                    reply_in_thread=in_thread,
                    write_guard=write_guard,
                )
            return last_mid

        fallback_text = human_parsed[1] if human_parsed is not None else None
        return self._send_single(
            outgoing.chat_id, "post", outgoing.content, outgoing.uuid,
            fallback_text=fallback_text, reply_to_message_id=reply_to,
            reply_in_thread=in_thread,
            write_guard=write_guard,
        )

    def _reply_with_retry(self, request):
        for attempt in range(1, 5):
            try:
                return self.client.im.v1.message.reply(request)
            except (ConnectionError, TimeoutError, OSError):
                if attempt == 4:
                    raise
                time.sleep(min(attempt, 3))

    def _send_single(self, chat_id, msg_type, content, msg_uuid, *, fallback_text=None, reply_to_message_id=None, reply_in_thread=False, write_guard=None):
        from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody
        from .feishu_format import strip_markdown_plain

        if write_guard is not None:
            # One proven request start. Unknown network errors never retry or change route.
            # If Feishu synchronously rejects quote-reply (e.g. source message recalled),
            # fall back once to CreateMessageRequest still under write_guard.
            if reply_to_message_id and hasattr(self.client.im.v1.message, "reply"):
                from lark_oapi.api.im.v1 import ReplyMessageRequest, ReplyMessageRequestBody
                body_builder = ReplyMessageRequestBody.builder().msg_type(msg_type).content(content).uuid(msg_uuid)
                if reply_in_thread and hasattr(body_builder, "reply_in_thread"):
                    body_builder = body_builder.reply_in_thread(True)
                request = ReplyMessageRequest.builder().message_id(reply_to_message_id).request_body(body_builder.build()).build()
                with write_guard():
                    response = self.client.im.v1.message.reply(request)
                if not response.success():
                    fb_uuid = str(uuid5(NAMESPACE_URL, f"{msg_uuid}:reply-fallback"))
                    fallback_req = CreateMessageRequest.builder().receive_id_type('chat_id').request_body(
                        CreateMessageRequestBody.builder().receive_id(chat_id).msg_type(msg_type).content(content).uuid(fb_uuid).build()).build()
                    with write_guard():
                        response = self.client.im.v1.message.create(fallback_req)
            else:
                request = CreateMessageRequest.builder().receive_id_type('chat_id').request_body(
                    CreateMessageRequestBody.builder().receive_id(chat_id).msg_type(msg_type).content(content).uuid(msg_uuid).build()).build()
                with write_guard():
                    response = self.client.im.v1.message.create(request)
            if not response.success():
                raise RuntimeError('guarded Feishu request rejected')
            message_id = getattr(response.data,'message_id',None)
            if not message_id:
                raise RuntimeError('missing message receipt; delivery unknown')
            return message_id

        response = None
        if reply_to_message_id and hasattr(self.client.im.v1.message, "reply"):
            try:
                from lark_oapi.api.im.v1 import ReplyMessageRequest, ReplyMessageRequestBody
                rbody = ReplyMessageRequestBody.builder().msg_type(msg_type).content(content).uuid(msg_uuid)
                if reply_in_thread and hasattr(rbody, "reply_in_thread"):
                    rbody = rbody.reply_in_thread(True)
                rreq = (
                    ReplyMessageRequest.builder()
                    .message_id(reply_to_message_id)
                    .request_body(rbody.build())
                    .build()
                )
                rresp = self._reply_with_retry(rreq)
                if rresp.success():
                    response = rresp
            except Exception:
                response = None

        if response is None:
            request = CreateMessageRequest.builder().receive_id_type("chat_id").request_body(
                CreateMessageRequestBody.builder().receive_id(chat_id).msg_type(msg_type)
                .content(content).uuid(msg_uuid).build()).build()
            response = self._create_with_retry(request)
        if not response.success():
            msg_text = str(getattr(response, "msg", "") or "").lower()
            if fallback_text is not None and msg_type == "post" and "post type is incorrect" in msg_text:
                plain_content = json.dumps({"text": strip_markdown_plain(fallback_text)}, ensure_ascii=False)
                fb_uuid = str(uuid5(NAMESPACE_URL, f"{msg_uuid}:plain"))
                fb_req = CreateMessageRequest.builder().receive_id_type("chat_id").request_body(
                    CreateMessageRequestBody.builder().receive_id(chat_id).msg_type("text")
                    .content(plain_content).uuid(fb_uuid).build()).build()
                response = self._create_with_retry(fb_req)
            if not response.success():
                raise RuntimeError(f"Feishu create failed code={response.code}")
        message_id = getattr(response.data, "message_id", None)
        if not message_id:
            raise RuntimeError("missing message receipt; delivery unknown")
        return message_id


def send_guarded(sender, request, *, write_guard):
    """Older in-process adapters are enclosed, never retried after TypeError."""
    import inspect
    parameters = inspect.signature(sender.send).parameters
    if 'write_guard' in parameters or any(p.kind == p.VAR_KEYWORD for p in parameters.values()):
        return sender.send(request,write_guard=write_guard)
    with write_guard():
        return sender.send(request)
