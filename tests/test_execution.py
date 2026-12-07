import pytest

from collab_probe.ledger import Ledger, LedgerError
from test_coordinator import H, raw
from collab_probe.coordinator import Coordinator
from collab_probe.protocol import Envelope


def assigned(db):
    value = Envelope("d1", "child", "p", "root", "dispatch", "codex", "hermes", "codex", "工作")
    assert Coordinator(H, db).ingest(raw(H, value)) == "consumed"


def test_execution_is_claimed_once_and_actual_session_is_bound(tmp_path):
    with Ledger(tmp_path / "db") as db:
        assigned(db)
        assert db.claim_job("child", "attempt_1")
        assert not db.claim_job("child", "attempt_2")
        db.record_job_started("child", "attempt_1", "actual_session")
        assert db.job("child")["session"] == "actual_session"
        with pytest.raises(LedgerError): db.record_job_started("child", "attempt_2", "foreign")


def test_execution_output_survives_reopen_and_cannot_be_overwritten(tmp_path):
    path = tmp_path / "db"
    with Ledger(path) as db:
        assigned(db); db.claim_job("child", "a1"); db.record_job_started("child", "a1", "s1")
        db.save_job_output("child", "a1", "最终结果", [{"role": "assistant", "content": "最终结果"}], "completed")
    with Ledger(path) as db:
        assert db.execution("child")["final_response"] == "最终结果"
        with pytest.raises(LedgerError): db.save_job_output("child", "a1", "篡改", [], "completed")


def test_service_restart_keeps_legacy_wait_without_checkpoint_and_refuses_resume(tmp_path):
    with Ledger(tmp_path / "db") as db:
        assigned(db); db.claim_job("child", "a1"); db.record_job_started("child", "a1", "s1")
        db.save_job_output("child", "a1", "等待", [], "waiting")
        db.recover_interrupted()
        assert db.execution("child")["state"] == "waiting"
        assert db.peer_wait("child") is None
        assert not db.claim_job_resume("child")
        db.recover_interrupted()
        assert db.execution("child")["state"] == "waiting"
        assert not db.claim_job_resume("child")
        assert not db.claim_job("child", "replay-attempt")


@pytest.mark.parametrize('legacy_unknown',[False,True])
def test_service_restart_blocks_real_unfinished_attempt_without_replaying(tmp_path,legacy_unknown):
    with Ledger(tmp_path / "db") as db:
        assigned(db); db.claim_job("child", "a1"); db.record_job_started("child", "a1", "s1")
        if legacy_unknown: db.unknown_job("child")
        db.recover_interrupted()
        assert db.execution("child")["state"] == ("unknown" if legacy_unknown else "blocked")
        assert db.execution("child")["attempt"] == "a1"
        assert db.job("child")["session"] == "s1"
        assert not db.claim_job_resume("child")
        assert not db.claim_job("child", "replay-attempt")


def test_nested_enrollment_rolls_back_all_children_and_outbox(tmp_path):
    from test_ledger import EP, dispatch
    from collab_probe.transport import prepare
    with Ledger(tmp_path / "db") as db:
        with pytest.raises(RuntimeError):
            with db.transaction():
                gen = db.begin("p", "s1", "root", "codex", EP.scope)
                db.add_child("p", gen, dispatch(), prepare(EP, dispatch()))
                raise RuntimeError("simulated enrollment failure")
        assert db.outgoing() == []
        with pytest.raises(LedgerError): db.batch("p", 1)
