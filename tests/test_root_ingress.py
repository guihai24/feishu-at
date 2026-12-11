from copy import deepcopy
import json

import pytest

from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime
from test_coordinator import C, raw
from test_runtime import Engine, Sender
from collab_probe.protocol import Envelope


def human():
    return {"header": {"app_id": "cli_c", "event_type": "im.message.receive_v1"},
            "event": {"sender": {"sender_type": "user", "sender_id": {"open_id": "ou_user"}},
                      "message": {"chat_id": "oc_test", "message_id": "om_root", "message_type": "text",
                                  "content": json.dumps({"text": "@_user_1 请与 Hermes 协作"}),
                                  "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_c_c"}, "mentioned_type": "bot"}]}}}


@pytest.mark.parametrize("mutation", ["app", "group", "user", "two_mentions", "no_mentions", "bot_sender", "wrong_target"])
def test_root_admission_rejects_wrong_authentication_or_multiple_targets(tmp_path, mutation):
    event = human()
    if mutation == "app": event["header"]["app_id"] = "cli_foreign"
    if mutation == "group": event["event"]["message"]["chat_id"] = "oc_foreign"
    if mutation == "user": event["event"]["sender"]["sender_id"]["open_id"] = "ou_foreign"
    if mutation == "two_mentions": event["event"]["message"]["mentions"] *= 2
    if mutation == "no_mentions": event["event"]["message"]["mentions"] = []
    if mutation == "bot_sender": event["event"]["sender"]["sender_type"] = "bot"
    if mutation == "wrong_target": event["event"]["message"]["mentions"][0]["id"]["open_id"] = "ou_h_c"
    with Runtime(C, tmp_path, Engine(), Sender()) as runtime:
        assert RootIngress(runtime, {"ou_user"}).ingest(event) == "ignored"
        assert runtime.ledger.jobs() == []


def test_authorized_user_single_mention_creates_one_root_and_persists_requester(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender()) as runtime:
        ingress = RootIngress(runtime, {"ou_user"})
        assert ingress.ingest(human()) == "root"
        assert ingress.ingest(human()) == "root"
        assert len(runtime.ledger.jobs()) == 1
        job = runtime.ledger.jobs()[0]
        assert json.loads(job["payload"])["body"] == "请与 Hermes 协作"
        assert runtime.ledger.root(job["task"])["requester"] == "ou_user"


def test_reserved_protocol_is_never_treated_as_human_root(tmp_path):
    with Runtime(C, tmp_path, Engine(), Sender()) as runtime:
        env = Envelope("r1", "child", "p", "root", "result", "hermes", "codex", "codex", "结果")
        assert RootIngress(runtime, {"ou_user"}).ingest(raw(C, env)) == "quarantined"
        assert runtime.ledger.jobs() == []


def test_real_feishu_post_with_mention_placeholder_key_and_inline_spans_is_admitted(tmp_path):
    event = {
        "header": {"app_id": "cli_c", "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_user"}},
            "message": {
                "chat_id": "oc_test",
                "message_id": "om_post_real",
                "message_type": "post",
                "content": json.dumps({
                    "title": "",
                    "content": [[
                        {"tag": "at", "user_id": "@_user_1", "user_name": "Mini-AGY", "style": []},
                        {"tag": "text", "text": " 创建 ", "style": []},
                        {"tag": "text", "text": "hello.txt", "style": []},
                        {"tag": "text", "text": " 写入 ", "style": []},
                        {"tag": "text", "text": "hello", "style": []},
                    ]],
                }),
                "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_c_c"}, "mentioned_type": "bot"}],
            },
        },
    }
    with Runtime(C, tmp_path, Engine(), Sender()) as runtime:
        ingress = RootIngress(runtime, {"ou_user"})
        assert ingress.ingest(event) == "root"
        job = runtime.ledger.jobs()[0]
        assert json.loads(job["payload"])["body"] == "创建 hello.txt 写入 hello"


def test_post_with_unmatched_at_placeholder_is_rejected(tmp_path):
    event = {
        "header": {"app_id": "cli_c", "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_user"}},
            "message": {
                "chat_id": "oc_test",
                "message_id": "om_post_bad",
                "message_type": "post",
                "content": json.dumps({
                    "title": "",
                    "content": [[
                        {"tag": "at", "user_id": "@_user_2", "user_name": "Other"},
                        {"tag": "text", "text": " hi"},
                    ]],
                }),
                "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_c_c"}, "mentioned_type": "bot"}],
            },
        },
    }
    with Runtime(C, tmp_path, Engine(), Sender()) as runtime:
        assert RootIngress(runtime, {"ou_user"}).ingest(event) == "ignored"
        assert runtime.ledger.jobs() == []


def test_stale_redelivered_event_is_dropped_while_recent_event_is_admitted(tmp_path):
    now = 1_765_000_000.0
    stale_ms = str(int((now - 3600) * 1000))  # 1 hour old (> 1800s default)
    fresh_ms = str(int((now - 120) * 1000))   # 2 minutes old (within 1800s)

    def make_event(mid, create_time):
        return {
            "header": {"app_id": "cli_c", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_user"}},
                "message": {
                    "chat_id": "oc_test",
                    "chat_type": "group",
                    "message_id": mid,
                    "message_type": "text",
                    "create_time": create_time,
                    "content": json.dumps({"text": "@_user_1 核查状态"}),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_c_c"}, "mentioned_type": "bot"}],
                },
            },
        }

    with Runtime(C, tmp_path, Engine(), Sender()) as runtime:
        ingress = RootIngress(runtime, {"ou_user"}, max_event_age_seconds=1800.0, clock=lambda: now)
        assert ingress.ingest(make_event("om_old", stale_ms)) == "ignored"
        assert ingress.last_drop_reason == "stale_event"
        assert runtime.ledger.jobs() == []
        assert ingress.ingest(make_event("om_fresh", fresh_ms)) == "root"
        assert len(runtime.ledger.jobs()) == 1
