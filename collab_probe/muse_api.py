"""Authenticated REST-query ingress; this is deliberately not an SDK event adapter."""
import json

from .protocol import Envelope, MAX_BYTES, PREFIX, ProtocolError, is_control_content


class APIReadError(ProtocolError):
    """No trustworthy item was read; retain the listener input for a later query."""


def _read_item(response, message_id):
    try:
        if type(response.get("code")) is not int or response["code"] != 0:
            raise APIReadError("message query failed")
        items = response["data"]["items"]
        if not isinstance(items, list) or len(items) != 1:
            raise APIReadError("message query is ambiguous")
        item = items[0]
        if item["message_id"] != message_id:
            raise APIReadError("queried message identity mismatch")
        fields = [item["chat_id"], item["msg_type"], item["sender"]["id"],
                  item["sender"]["id_type"], item["sender"]["sender_type"]]
        if any(not isinstance(v, str) or not v for v in fields) or not isinstance(item["body"]["content"], str):
            raise APIReadError("incomplete queried message")
        return item
    except APIReadError:
        raise
    except (KeyError, TypeError, AttributeError) as exc:
        raise APIReadError("incomplete authenticated response") from exc


def parse_api_message(response, *, message_id, endpoint, peer_apps):
    """Only call with an authenticated get-message response from endpoint.app_id.

    No model-supplied JSON endpoint is exposed. The SDK boundary below binds the
    application, and the caller checks it before making this provenance assertion.
    """
    item = _read_item(response, message_id)
    try:
        if item["chat_id"] != endpoint.chat_id:
            raise ProtocolError("group is not authorized")
        content = item["body"]["content"]
        if not isinstance(content, str):
            raise ProtocolError("missing message content")
        if not is_control_content(content):
            return None
        if item.get("deleted"):
            raise ProtocolError("deleted control message is not executable")
        # Feishu marks create-only bot posts updated=true too. Treat the
        # authenticated content as a snapshot; Ledger rejects any subsequent
        # canonical payload change under the same message/event identity.
        if item["msg_type"] != "post" or len(content.encode()) > MAX_BYTES:
            raise ProtocolError("bounded post required")
        post = json.loads(content)
        rows = post.get("zh_cn", post)["content"]
        elements = [element for row in rows for element in row]
        ats = [element for element in elements if element.get("tag") == "at"]
        mentions = item.get("mentions", [])
        if len(mentions) != 1 or len(ats) != 1:
            raise ProtocolError("exactly one native target required")
        mention = mentions[0]
        if (mention["id_type"], mention["id"]) != ("open_id", endpoint.bindings[endpoint.agent]):
            raise ProtocolError("native target mismatch")
        if not mention.get("key") or ats[0].get("user_id") not in {mention["key"], mention["id"]}:
            raise ProtocolError("post at does not match native mention")
        blocks = [e["text"][len(PREFIX):] for e in elements if e.get("tag") == "text"
                  and isinstance(e.get("text"), str) and e["text"].startswith(PREFIX)]
        if len(blocks) != 1:
            raise ProtocolError("exactly one protocol block required")
        envelope = Envelope(**json.loads(blocks[0]))
        envelope.validate()
        if envelope.to_agent != endpoint.agent or envelope.from_agent == endpoint.agent:
            raise ProtocolError("wrong protocol route")
        sender = item["sender"]
        if (sender["sender_type"], sender["id_type"], sender["id"]) != (
                "app", "app_id", peer_apps[envelope.from_agent]):
            raise ProtocolError("untrusted API sender claim or ID type")
        if envelope.kind not in {"dispatch", "result", "failed"}:
            raise ProtocolError("control kind not implemented")
        if not isinstance(envelope.parent_task_id, str) or not envelope.parent_task_id.strip():
            raise ProtocolError("peer subtask needs parent relation")
        if envelope.kind == "dispatch" and envelope.reply_to_agent != envelope.from_agent:
            raise ProtocolError("dispatch must report to direct requester")
        if envelope.kind != "dispatch" and envelope.reply_to_agent != endpoint.agent:
            raise ProtocolError("report must target direct requester")
        return envelope
    except ProtocolError:
        raise
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError) as exc:
        raise ProtocolError("malformed authenticated message") from exc


class FeishuMessageAPI:
    def __init__(self, app_id, client):
        if getattr(getattr(client, "_config", None), "app_id", None) != app_id:
            raise APIReadError("SDK query client application mismatch")
        self.app_id, self.client = app_id, client

    def get_message(self, message_id):
        from lark_oapi.api.im.v1 import GetMessageRequest
        response = self.client.im.v1.message.get(GetMessageRequest.builder().message_id(message_id).build())
        if not response.success():
            raise APIReadError("authenticated message query failed")
        try:
            return json.loads(response.raw.content)
        except (ValueError, TypeError, AttributeError) as exc:
            raise APIReadError("invalid authenticated query response") from exc


def _ordinary_self_mention(item, endpoint):
    if item.get('deleted') is not False or item['chat_id'] != endpoint.chat_id:
        return False
    mentions = item.get('mentions', [])
    if not isinstance(mentions, list) or len(mentions) != 1:
        return False
    mention = mentions[0]
    if (mention['id_type'] != 'open_id' or mention['id'] != endpoint.bindings[endpoint.agent]
            or not isinstance(mention.get('key'), str) or not mention['key']):
        return False
    content = item['body']['content']
    if len(content.encode()) > MAX_BYTES or is_control_content(content):
        return False
    parsed = json.loads(content)
    if item['msg_type'] == 'text':
        text = parsed['text']
        return isinstance(text, str) and text.count(mention['key']) == 1
    if item['msg_type'] == 'post':
        rows = parsed.get('zh_cn', parsed)['content']
        ats = [e for row in rows for e in row if e.get('tag') == 'at']
        return len(ats) == 1 and ats[0].get('user_id') in {mention['id'], mention['key']}
    return False


def verified_ordinary_user(response, *, message_id, endpoint, allowed_users):
    """Independently verify a human native self mention in this app's REST view."""
    try:
        item = _read_item(response, message_id)
        sender = item['sender']
        if (sender['sender_type'] == 'user' and sender['id_type'] == 'open_id'
                and sender['id'] in allowed_users and _ordinary_self_mention(item, endpoint)):
            return sender['id']
    except (APIReadError, KeyError, TypeError, ValueError, AttributeError, RecursionError):
        pass
    return None


def verified_ordinary_peer(response, *, message_id, endpoint, peer_apps):
    """Verify a roster peer's ordinary self mention; grants only a receipt."""
    try:
        item = _read_item(response, message_id)
        sender = item['sender']
        if sender['sender_type'] != 'app' or sender['id_type'] != 'app_id':
            return None
        peers = [agent for agent, app in peer_apps.items()
                 if app == sender['id'] and agent != endpoint.agent and app != endpoint.app_id]
        if len(peers) == 1 and _ordinary_self_mention(item, endpoint):
            return peers[0]
    except (APIReadError, KeyError, TypeError, ValueError, AttributeError, RecursionError):
        pass
    return None
