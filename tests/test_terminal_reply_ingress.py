"""A result tied to a terminal task must never reopen as a natural peer request."""
import json

import pytest

from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import Runtime
from test_natural_collab import AGY_EP, CODEX_EP, DirectAnswerCodexStub, _bot_post_event
from test_runtime import Sender, settle


def archived_dispatch(runtime, *, status, chat_id="oc_team", from_bot="cli_agy", to_agent="RN-Hermes", to_bot="cli_rnh", from_agent="agy"):
    row = runtime.shared_ledger.create_dispatch(
        task_id="DEAD", root_id="archived-root", parent_task_id=None,
        chat_id=chat_id, from_bot=from_bot, to_bot=to_bot,
        from_agent=from_agent, to_agent=to_agent, local_child_id="archived-child",
    )
    runtime.shared_ledger.bind_dispatch_message(task_id=row["task_id"], message_id="om_archived_dispatch")
    # Fixture represents an already settled task, with no local waiting child.
    # failed has no public setter yet; all terminal rows share this ingress contract.
    runtime.shared_ledger.db.execute("UPDATE shared_tasks SET status=? WHERE task_id='DEAD'", (status,))


@pytest.mark.parametrize("status", ["done", "failed", "timed_out", "cancelled"])
@pytest.mark.parametrize("reference", ["parent", "short_tag"])
def test_terminal_reply_never_creates_a_new_root_or_reply(tmp_path, status, reference):
    sender = Sender()
    with Runtime(AGY_EP, tmp_path / "agy", DirectAnswerCodexStub(), sender,
                 natural_collab=True) as runtime:
        archived_dispatch(runtime, status=status)
        ingress = RootIngress(runtime, {"ou_marco_a"})
        text = "结果：P0_MATCHED_RESULT" if reference == "parent" else "结果：任务DEAD P0_MATCHED_RESULT"
        event = _bot_post_event(
            "cli_agy", "om_late_result", "ou_rnh_in_agy", "ou_agy_self",
            json.dumps({"text": "@_user_1 " + text}),
            parent_id="om_archived_dispatch" if reference == "parent" else None,
        )
        event["event"]["message"]["message_type"] = "text"
        assert ingress.ingest(event) == "ignored"
        assert ingress.ingest(event) == "ignored"
        runtime.tick()
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 0
        assert sender.sent == []
        assert runtime.shared_ledger.get("DEAD")["status"] == status
        assert runtime.shared_ledger.get("DEAD")["reply_message_id"] is None


@pytest.mark.parametrize("mismatch", ["chat", "owner", "peer", "incoming_peer"])
@pytest.mark.parametrize("reference", ["parent", "short_tag"])
def test_foreign_terminal_reference_does_not_block_a_new_authorized_peer_request(tmp_path, mismatch, reference):
    sender = Sender()
    with Runtime(AGY_EP, tmp_path / "agy", DirectAnswerCodexStub(), sender,
                 natural_collab=True) as runtime:
        archived_dispatch(
            runtime, status="timed_out",
            chat_id="oc_other" if mismatch == "chat" else "oc_team",
            to_agent="codex" if mismatch == "peer" else "RN-Hermes",
            to_bot="cli_agy" if mismatch == "incoming_peer" else "cli_rnh",
            from_agent="codex" if mismatch == "incoming_peer" else "agy",
            from_bot="cli_codex" if mismatch == "incoming_peer" else ("cli_other" if mismatch == "owner" else "cli_agy"),
        )
        ingress = RootIngress(runtime, {"ou_marco_a"})
        event = _bot_post_event(
            "cli_agy", "om_new_request", "ou_rnh_in_agy", "ou_agy_self",
            json.dumps({"text": "@_user_1 请用一句话解释任务标签" + ("任务DEAD。" if reference == "short_tag" else "。")}),
            parent_id="om_archived_dispatch" if reference == "parent" else None,
        )
        event["event"]["message"]["message_type"] = "text"
        assert ingress.ingest(event) == "peer_natural"
        settle(runtime, lambda: len(sender.sent) == 1)
        assert runtime.ledger.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 1


@pytest.mark.parametrize("reference", ["dispatch_id", "short_tag"])
def test_owned_incoming_dispatch_still_acknowledges_and_quotes_its_task(tmp_path, reference):
    sender = Sender()
    with Runtime(CODEX_EP, tmp_path / "codex", DirectAnswerCodexStub(), sender,
                 natural_collab=True) as runtime:
        row = runtime.shared_ledger.create_dispatch(
            task_id="ABCD", root_id="incoming-root", parent_task_id=None,
            chat_id="oc_team", from_bot="cli_agy", to_bot="cli_codex",
            from_agent="agy", to_agent="local-codex-alias",
        )
        runtime.shared_ledger.bind_dispatch_message(task_id=row["task_id"], message_id="om_incoming_dispatch")
        ingress = RootIngress(runtime, {"ou_marco_c"})
        mid = "om_incoming_dispatch" if reference == "dispatch_id" else "om_incoming_tag"
        event = _bot_post_event(
            "cli_codex", mid, "ou_agy_in_codex", "ou_codex_self",
            json.dumps({"text": "@_user_1 请介绍自己。" if reference == "dispatch_id" else "@_user_1 任务ABCD 请介绍自己。"}),
        )
        event["event"]["message"]["message_type"] = "text"
        assert ingress.ingest(event) == "peer_natural"
        assert runtime.shared_ledger.get("ABCD")["status"] == "running"
        settle(runtime, lambda: len(sender.sent) == 1)
        assert sender.sent[0].reply_to_message_id == mid
        assert "（任务ABCD · 结果）" in sender.sent[0].content
