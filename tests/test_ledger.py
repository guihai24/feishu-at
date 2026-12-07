from dataclasses import replace
import json

import pytest

from collab_probe.ledger import Ledger, LedgerError
from collab_probe.protocol import Envelope
from collab_probe.roster import Endpoint
from collab_probe.transport import prepare


EP = Endpoint("codex", "cli_c", "oc_test", {"codex": "ou_c", "hermes": "ou_h"})


def dispatch(child="c1", event="d1"):
    return Envelope(event, child, "p", "root", "dispatch", "codex", "hermes", "codex", "工作")


def result(child="c1", event="r1", **kwargs):
    return replace(dispatch(child), event_id=event, kind="result", from_agent="hermes",
                   to_agent="codex", body="已完成", **kwargs)


def batch(db, children=("c1",)):
    generation = db.begin("p", "thread_1", "root", "codex", EP.scope)
    for child in children:
        task = dispatch(child, "d_" + child)
        db.add_child("p", generation, task, prepare(EP, task))
    db.seal("p", generation)
    return generation


def test_wait_binding_and_terminal_result_survive_restart(tmp_path):
    path = tmp_path / "runtime.db"
    with Ledger(path) as db: batch(db)
    with Ledger(path) as db: assert db.accept(EP.scope, "om_r", result())
    with Ledger(path) as db:
        ready = db.ready()[0]
        assert (ready["session"], ready["root"], ready["generation"]) == ("thread_1", "root", 1)
        assert json.loads(ready["body"])[0]["body"] == "已完成"


@pytest.mark.parametrize("field,value", [
    ("from_agent", "muse"), ("to_agent", "muse"), ("root_task_id", "foreign"),
    ("parent_task_id", "foreign"), ("reply_to_agent", "muse")])
def test_terminal_cannot_change_bound_relationship(tmp_path, field, value):
    with Ledger(tmp_path / "db") as db:
        batch(db)
        with pytest.raises(LedgerError):
            db.accept(EP.scope, "om_r", replace(result(), **{field: value}))
        assert db.ready() == []


def test_wrong_group_cannot_resume_parent(tmp_path):
    with Ledger(tmp_path / "db") as db:
        batch(db)
        with pytest.raises(LedgerError): db.accept("cli_c:oc_other", "om_r", result())


@pytest.mark.parametrize("identity", ["message", "event"])
def test_changed_payload_of_duplicate_identity_is_rejected(tmp_path, identity):
    with Ledger(tmp_path / "db") as db:
        batch(db)
        db.accept(EP.scope, "om_r", result())
        msg = "om_r" if identity == "message" else "om_new"
        value = replace(result(event="r2" if identity == "message" else "r1"), body="篡改")
        with pytest.raises(LedgerError): db.accept(EP.scope, msg, value)
        assert json.loads(db.ready()[0]["body"])[0]["body"] == "已完成"


def test_multiple_children_wait_for_failure_or_success_then_resume_once(tmp_path):
    with Ledger(tmp_path / "db") as db:
        batch(db, ("c1", "c2"))
        db.accept(EP.scope, "om_r1", result())
        assert db.ready() == []
        failure = replace(result("c2", "r2"), kind="failed", body="没有资料")
        assert db.accept(EP.scope, "om_r2", failure)
        assert not db.accept(EP.scope, "om_r2", failure)
        assert [v["kind"] for v in json.loads(db.ready()[0]["body"])] == ["result", "failed"]
        assert len(db.ready()) == 1


def test_result_before_seal_does_not_resume_and_late_child_is_rejected(tmp_path):
    with Ledger(tmp_path / "db") as db:
        gen = db.begin("p", "thread_1", "root", "codex", EP.scope)
        db.add_child("p", gen, dispatch(), prepare(EP, dispatch()))
        db.accept(EP.scope, "om_r", result())
        assert db.ready() == []
        db.seal("p", gen)
        assert len(db.ready()) == 1
        with pytest.raises(LedgerError):
            db.add_child("p", gen, dispatch("c2", "d2"), prepare(EP, dispatch("c2", "d2")))


def test_new_generation_requires_finished_previous_and_never_reuses_child(tmp_path):
    with Ledger(tmp_path / "db") as db:
        gen = batch(db)
        with pytest.raises(LedgerError): db.begin("p", "thread_1", "root", "codex", EP.scope)
        db.accept(EP.scope, "om_r", result())
        db.claim_resume("p", gen)
        db.record_turn("p", gen, "turn_1")
        db.finish_resume("p", gen)
        assert db.begin("p", "thread_1", "root", "codex", EP.scope) == 2
        with pytest.raises(LedgerError):
            db.add_child("p", 2, dispatch(), prepare(EP, dispatch()))


def test_crash_marks_inflight_unknown_and_never_reclaims_automatically(tmp_path):
    path = tmp_path / "db"
    with Ledger(path) as db:
        gen = batch(db)
        db.accept(EP.scope, "om_r", result())
        db.claim_resume("p", gen)
        db.record_turn("p", gen, "turn_1")
        pending = db.claim_outgoing()
        assert pending["request"].mention_id == "ou_h"
    with Ledger(path) as db:
        db.recover_interrupted()
        assert db.ready() == []
        assert db.claim_outgoing() is None
        assert db.batch("p", 1)["state"] == "unknown"
        assert db.batch("p", 1)["turn"] == "turn_1"
        assert db.outgoing()[0]["state"] == "unknown"


def test_wait_and_outbox_are_atomic_when_request_is_invalid(tmp_path):
    with Ledger(tmp_path / "db") as db:
        gen = db.begin("p", "thread_1", "root", "codex", EP.scope)
        wrong = replace(prepare(EP, dispatch()), chat_id="oc_wrong")
        with pytest.raises(LedgerError): db.add_child("p", gen, dispatch(), wrong)
        assert db.outgoing() == []
        with pytest.raises(LedgerError): db.accept(EP.scope, "om_r", result())


def test_public_final_output_is_persisted_with_completion(tmp_path):
    path = tmp_path / "db"
    with Ledger(path) as db:
        gen = batch(db)
        db.accept(EP.scope, "om_r", result())
        db.claim_resume("p", gen)
        db.record_turn("p", gen, "turn_1")
        db.finish_resume("p", gen, final_response="可交付答案")
    with Ledger(path) as db:
        assert db.batch("p", 1)["final_response"] == "可交付答案"


def test_terminal_event_duplicate_records_message_alias(tmp_path):
    with Ledger(tmp_path / "db") as db:
        batch(db, ("c1", "c2"))
        db.accept(EP.scope, "om_1", result())
        assert db.accept(EP.scope, "om_alias", result()) is False
        with pytest.raises(LedgerError):
            db.accept(EP.scope, "om_alias", result("c2", "r2"))
