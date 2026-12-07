import copy
import json

import pytest

from collab_probe.protocol import Envelope, ProtocolError, parse_event, render_post


def task(**overrides):
    return Envelope(**{
        "event_id": "e1", "task_id": "t2", "parent_task_id": "t1",
        "root_task_id": "t1", "kind": "dispatch", "from_agent": "codex",
        "to_agent": "hermes", "reply_to_agent": "codex",
        "body": '检索 "引号"\n完成后回报 Codex；<at user_id="ou_other">name</at>',
        **overrides,
    })


def inbound(envelope=None):
    value=envelope or task()
    return {
        "header": {"app_id": "cli_hermes"},
        "event": {
            "sender": {"sender_type": "bot", "sender_id": {"open_id": "ou_codex"}},
            "message": {
                "message_id": "om_1", "chat_id": "oc_test", "message_type": "post",
                "content": json.dumps(render_post(value, "ou_hermes"), ensure_ascii=False),
                "mentions": [{"id": {"open_id": "ou_hermes"}, "mentioned_type": "bot"}],
            },
        },
    }


def parse(raw):
    return parse_event(raw, local_agent="hermes", app_id="cli_hermes",
                       bindings={"codex": "ou_codex", "hermes": "ou_hermes"})


def test_only_target_is_native_at_and_body_cannot_create_extra_at():
    post=render_post(task(), "ou_hermes")
    elements=[e for row in post["zh_cn"]["content"] for e in row]
    assert [e["user_id"] for e in elements if e["tag"] == "at"] == ["ou_hermes"]
    assert all(e["tag"] != "md" for e in elements)
    assert parse(inbound()) == task()


def test_accepts_normalized_post_without_locale_wrapper():
    raw=inbound()
    raw["event"]["message"]["content"]=json.dumps(
        json.loads(raw["event"]["message"]["content"])["zh_cn"])
    assert parse(raw) == task()


@pytest.mark.parametrize("change", ["sender", "app", "recipient", "multiple_at", "missing_at", "not_bot"])
def test_rejects_misdirected_or_untrusted_input(change):
    raw=copy.deepcopy(inbound())
    message=raw["event"]["message"]
    if change == "sender": raw["event"]["sender"]["sender_id"]["open_id"]="ou_attacker"
    if change == "app": raw["header"]["app_id"]="cli_other"
    if change == "recipient":
        raw=inbound(task(to_agent="other"))
    if change == "multiple_at": message["mentions"].append({"id":{"open_id":"ou_other"},"mentioned_type":"bot"})
    if change == "missing_at": message["mentions"]=[]
    if change == "not_bot": raw["event"]["sender"]["sender_type"]="user"
    with pytest.raises(ProtocolError): parse(raw)


def test_rejects_oversized_payload_instead_of_truncating():
    with pytest.raises(ProtocolError): render_post(task(body="测"*8000), "ou_hermes")


def test_rejects_result_without_parent_relation():
    with pytest.raises(ProtocolError): render_post(task(kind="result",parent_task_id=None),"ou_hermes")


def test_rejects_duplicate_protocol_blocks():
    raw=inbound()
    post=json.loads(raw["event"]["message"]["content"])
    post["zh_cn"]["content"].append(copy.deepcopy(post["zh_cn"]["content"][-1]))
    raw["event"]["message"]["content"]=json.dumps(post)
    with pytest.raises(ProtocolError): parse(raw)
