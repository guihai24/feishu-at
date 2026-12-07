from dataclasses import replace
import json
from types import SimpleNamespace as NS

import pytest

from collab_probe.protocol import Envelope, ProtocolError
from collab_probe import transport
from collab_probe import roster


def endpoint():
    return roster.Endpoint("codex", "cli_c", "oc_test", {
        "codex": "ou_c_seen_c", "hermes": "ou_h_seen_c"})


def dispatch():
    return Envelope("e1", "child", "parent", "root", "dispatch", "codex",
                    "hermes", "codex", '检查 "引号"\n<at user_id="ou_other">other</at>')


def test_request_uses_sending_application_mapping_and_one_native_at():
    req = transport.prepare(endpoint(), dispatch())
    assert (req.app_id, req.chat_id, req.mention_id) == ("cli_c", "oc_test", "ou_h_seen_c")
    elements = [e for row in json.loads(req.content)["zh_cn"]["content"] for e in row]
    assert [e["user_id"] for e in elements if e["tag"] == "at"] == ["ou_h_seen_c"]
    assert req.uuid == transport.prepare(endpoint(), dispatch()).uuid
    assert req.uuid != transport.prepare(endpoint(), replace(dispatch(), event_id="e2")).uuid


@pytest.mark.parametrize("change", ["sender", "unknown_target", "oversize", "reply", "self_target"])
def test_invalid_outgoing_is_rejected_before_sdk(change):
    value = dispatch()
    if change == "sender": value = replace(value, from_agent="hermes")
    if change == "unknown_target": value = replace(value, to_agent="muse")
    if change == "oversize": value = replace(value, body="测" * 8000)
    if change == "reply": value = replace(value, reply_to_agent="hermes")
    if change == "self_target": value = replace(value, to_agent="codex")
    with pytest.raises((ProtocolError, ValueError)):
        transport.prepare(endpoint(), value)


def test_roster_rejects_ambiguous_native_identity():
    with pytest.raises(ValueError):
        roster.Endpoint("codex", "cli_c", "oc_test", {"codex": "ou_1", "hermes": "ou_1"})


def test_sdk_boundary_keeps_uuid_and_post_without_fallback():
    requests = []
    def create(req):
        requests.append(req)
        return NS(success=lambda: True, data=NS(message_id="om_sent"))
    client = NS(im=NS(v1=NS(message=NS(create=create))))
    sender = transport.FeishuSender("cli_c", client)
    assert sender.send(transport.prepare(endpoint(), dispatch())) == "om_sent"
    request = requests[0]
    assert request.request_body.receive_id == "oc_test"
    assert request.request_body.msg_type == "post"
    assert request.request_body.uuid == transport.prepare(endpoint(), dispatch()).uuid
    client.im.v1.message.create = lambda _: NS(success=lambda: False, code=999)
    with pytest.raises(RuntimeError): sender.send(transport.prepare(endpoint(), dispatch()))
    with pytest.raises(ValueError):
        transport.FeishuSender("cli_other", client).send(transport.prepare(endpoint(), dispatch()))
