import pytest

from collab_probe.journal import Journal, JournalError
from collab_probe.protocol import Envelope


def result(event_id="r1", body="参考完成"):
    return Envelope(event_id=event_id, task_id="child", parent_task_id="parent",
                    root_task_id="parent", kind="result", from_agent="hermes",
                    to_agent="codex", reply_to_agent="codex", body=body)


def test_waiting_and_result_survive_reopen(tmp_path):
    path=tmp_path/"tasks.db"
    with Journal(path) as j:
        j.wait_for("parent","child","thread_1")
    with Journal(path) as j:
        assert j.accept_result("app:chat","om_1",result()) is True
    with Journal(path) as j:
        assert j.pending_resumes() == [{"parent_id":"parent","session_id":"thread_1","body":"参考完成"}]
        j.mark_resumed("parent")
    with Journal(path) as j:
        assert j.pending_resumes() == []


@pytest.mark.parametrize("duplicate", ["message", "event", "child"])
def test_duplicate_result_only_schedules_one_resume(tmp_path,duplicate):
    with Journal(tmp_path/"tasks.db") as j:
        j.wait_for("parent","child","thread_1")
        assert j.accept_result("app:chat","om_1",result())
        second=result("r2") if duplicate in {"message","child"} else result()
        msg="om_1" if duplicate == "message" else "om_2"
        assert j.accept_result("app:chat",msg,second) is False
        assert len(j.pending_resumes()) == 1


def test_conflicting_second_result_is_rejected(tmp_path):
    with Journal(tmp_path/"tasks.db") as j:
        j.wait_for("parent","child","thread_1")
        j.accept_result("app:chat","om_1",result())
        with pytest.raises(JournalError): j.accept_result("app:chat","om_2",result("r2","不同结果"))
        assert j.pending_resumes()[0]["body"] == "参考完成"


def test_result_cannot_resume_unrelated_parent(tmp_path):
    with Journal(tmp_path/"tasks.db") as j:
        j.wait_for("other","child","thread_1")
        with pytest.raises(JournalError):j.accept_result("app:chat","om_1",result())
        assert j.pending_resumes() == []


def test_outbox_keeps_exact_target_and_content_after_reopen(tmp_path):
    path=tmp_path/"tasks.db"
    with Journal(path) as j:
        j.queue_outgoing(result(),"ou_codex")
    with Journal(path) as j:
        pending=j.pending_outgoing()
        assert len(pending) == 1
        assert pending[0]["target"] == "ou_codex"
        assert pending[0]["envelope"] == result()
        j.mark_sent("r1","om_sent")
    with Journal(path) as j:
        assert j.pending_outgoing() == []


def test_outbox_rejects_changed_payload_for_same_event(tmp_path):
    with Journal(tmp_path/"tasks.db") as j:
        j.queue_outgoing(result(),"ou_codex")
        with pytest.raises(JournalError):j.queue_outgoing(result(body="changed"),"ou_codex")


def test_duplicate_wait_binding_cannot_change_session(tmp_path):
    with Journal(tmp_path/"tasks.db") as j:
        j.wait_for("parent","child","thread_1")
        with pytest.raises(JournalError):j.wait_for("parent","child","thread_2")


def test_parent_waits_until_all_children_complete(tmp_path):
    from dataclasses import replace
    with Journal(tmp_path/"tasks.db") as j:
        j.wait_for("parent","child","thread_1")
        j.wait_for("parent","child2","thread_1")
        j.accept_result("app:chat","om_1",result())
        assert j.pending_resumes() == []
        j.accept_result("app:chat","om_2",replace(result("r2"),task_id="child2",body="第二结果"))
        assert len(j.pending_resumes()) == 1
        assert "参考完成" in j.pending_resumes()[0]["body"]
        assert "第二结果" in j.pending_resumes()[0]["body"]
