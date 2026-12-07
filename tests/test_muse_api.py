import copy
import json

import pytest

from collab_probe.protocol import PREFIX, ProtocolError
from collab_probe.roster import Endpoint


MUSE = Endpoint("muse", "cli_muse", "oc_team", {
    "muse": "ou_muse_in_muse", "codex": "ou_codex_in_muse", "hermes": "ou_hermes_in_muse"})
APPS = {"muse": "cli_muse", "codex": "cli_codex", "hermes": "cli_hermes"}


def response_for(*, event="e_assignment", task="assignment", parent="parent", root="root",
                 kind="dispatch", sender="codex", target="muse", body="做一个测试",
                 message="om_assignment"):
    # The REST query shape differs from both the send post and the SDK event.
    envelope = dict(event_id=event, task_id=task, parent_task_id=parent, root_task_id=root,
                    kind=kind, from_agent=sender, to_agent=target,
                    reply_to_agent=sender if kind == "dispatch" else target, body=body)
    return {"code": 0, "msg": "success", "data": {"items": [{
        "message_id": message, "chat_id": "oc_team", "msg_type": "post",
        "deleted": False, "updated": False,
        "sender": {"id": APPS[sender], "id_type": "app_id", "sender_type": "app"},
        "mentions": [{"id": MUSE.bindings[target], "id_type": "open_id", "key": "@_user_1"}],
        "body": {"content": json.dumps({"title": "协作验证", "content": [
            [{"tag": "at", "user_id": "@_user_1"}],
            [{"tag": "text", "text": PREFIX + json.dumps(envelope, ensure_ascii=False)}]
        ]}, ensure_ascii=False)}
    }]}}


def parse(response):
    from collab_probe.muse_api import parse_api_message
    return parse_api_message(response, message_id="om_assignment", endpoint=MUSE, peer_apps=APPS)


def test_authenticated_rest_post_parses_without_sdk_header():
    parsed = parse(response_for())
    assert (parsed.from_agent, parsed.to_agent, parsed.parent_task_id, parsed.body) == (
        "codex", "muse", "parent", "做一个测试")


@pytest.mark.parametrize("field,value", [
    ("chat_id", "oc_other"), ("message_id", "om_other"), ("deleted", True),
    ("msg_type", "text"),
    ("sender", {"id": "cli_hermes", "id_type": "app_id", "sender_type": "app"}),
    ("sender", {"id": "cli_codex", "id_type": "open_id", "sender_type": "app"}),
    ("sender", {"id": "cli_codex", "id_type": "app_id", "sender_type": "user"}),
    ("mentions", [{"id": "ou_codex_in_another_app", "id_type": "open_id", "key": "@_user_1"}]),
    ("mentions", [{"id": "ou_muse_in_muse", "id_type": "app_id", "key": "@_user_1"}]),
    ("mentions", [{"id": "ou_muse_in_muse", "id_type": "open_id", "key": "@_user_1"}] * 2),
])
def test_rest_identity_confusion_or_changed_message_is_rejected(field, value):
    response = response_for()
    response["data"]["items"][0][field] = value
    with pytest.raises(ProtocolError):
        parse(response)


def test_unmatched_post_at_cannot_borrow_valid_mentions():
    response = response_for()
    response["data"]["items"][0]["body"]["content"] = response["data"]["items"][0]["body"]["content"].replace(
        '"user_id": "@_user_1"', '"user_id": "@_user_2"')
    with pytest.raises(ProtocolError):
        parse(response)


def test_updated_metadata_on_unedited_bot_post_does_not_reject_authenticated_snapshot():
    # Live get-message returns updated=true for our create-only protocol sends.
    # This field cannot prove a content edit. Canonical payload conflicts are
    # rejected by the durable inbox rather than by a timestamp heuristic.
    response = response_for()
    response["data"]["items"][0]["updated"] = True
    assert parse(response).from_agent == "codex"


@pytest.mark.parametrize("changes", [{"parent": None}, {"kind": "accepted"}, {"body": {"x": 1}},
                                     {"sender": "muse"}])
def test_unsupported_or_unbound_assignments_fail_closed(changes):
    with pytest.raises(ProtocolError):
        parse(response_for(**changes))


def test_ordinary_message_has_no_task_authority():
    response = response_for()
    item = response["data"]["items"][0]
    item["msg_type"] = "text"
    item["body"]["content"] = json.dumps({"text": "你好"})
    assert parse(response) is None


def test_failed_or_ambiguous_api_response_is_never_ordinary():
    for response in ({"code": 99991672}, {"code": 0, "data": {"items": []}}):
        with pytest.raises(ProtocolError):
            parse(response)
    response = response_for()
    response["data"]["items"].append(copy.deepcopy(response["data"]["items"][0]))
    with pytest.raises(ProtocolError):
        parse(response)


def test_sdk_query_client_must_match_claimed_receiving_application():
    import lark_oapi as lark
    from collab_probe.muse_api import APIReadError, FeishuMessageAPI
    client = lark.Client.builder().app_id("cli_other").app_secret("test_only").build()
    with pytest.raises(APIReadError):
        FeishuMessageAPI("cli_muse", client)


def test_sdk_query_uses_real_request_and_treats_malformed_response_as_read_failure():
    import lark_oapi as lark
    from types import SimpleNamespace as NS
    from collab_probe.muse_api import APIReadError, FeishuMessageAPI
    client = lark.Client.builder().app_id("cli_muse").app_secret("test_only").build()
    requests = []
    def get(request):
        requests.append(request)
        return NS(success=lambda: True, raw=NS(content=b"malformed"))
    client.im.v1.message.get = get
    api = FeishuMessageAPI("cli_muse", client)
    with pytest.raises(APIReadError):
        api.get_message("om_assignment")
    assert requests[0].message_id == "om_assignment"
    client.im.v1.message.get = lambda _: NS(success=lambda: True, raw=NS(content=json.dumps(response_for()).encode()))
    assert parse(api.get_message("om_assignment")).from_agent == "codex"


@pytest.mark.parametrize('mutation', ['none', 'deleted', 'foreign_user', 'foreign_group', 'wrong_type', 'two', 'wrong_at', 'wrong_target', 'wrong_app_sender'])
def test_ordinary_feedback_independently_verifies_native_identity(mutation):
    from collab_probe.muse_api import verified_ordinary_user
    response = response_for()
    item = response['data']['items'][0]
    item['sender'] = {'id': 'ou_user_muse', 'id_type': 'open_id', 'sender_type': 'user'}
    item['body']['content'] = json.dumps({'content': [[{'tag': 'at', 'user_id': '@_user_1'}, {'tag': 'text', 'text': 'hello'}]]})
    if mutation == 'deleted': item['deleted'] = True
    if mutation == 'foreign_user': item['sender']['id'] = 'ou_user_codex'
    if mutation == 'foreign_group': item['chat_id'] = 'oc_other'
    if mutation == 'wrong_type': item['sender']['id_type'] = 'app_id'
    if mutation == 'two': item['mentions'] *= 2
    if mutation == 'wrong_at': item['body']['content'] = item['body']['content'].replace('@_user_1', '@_user_2')
    if mutation == 'wrong_target': item['mentions'][0]['id'] = 'ou_codex_in_muse'
    if mutation == 'wrong_app_sender': item['sender']['sender_type'] = 'app'
    if mutation == 'foreign_group':
        with pytest.raises(ProtocolError):
            parse(response)
    else:
        assert parse(response) is None
    assert verified_ordinary_user(response, message_id='om_assignment', endpoint=MUSE,
                                  allowed_users={'ou_user_muse'}) == ('ou_user_muse' if mutation == 'none' else None)
