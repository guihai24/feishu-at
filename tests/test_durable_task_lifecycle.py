"""Durable task policy through real SQLite rows and the Runtime dispatch producer."""
from dataclasses import FrozenInstanceError
import sqlite3

import pytest

from collab_probe.shared_ledger import CycleDetectedError, SharedTaskLedger, SingleFlightBusyError


def dispatch(ledger, **overrides):
    args = dict(root_id="r", parent_task_id=None, chat_id="oc_team", from_bot="cli_a",
                to_bot="cli_b", from_agent="a", to_agent="b", task_id="ABCD", now=1000.0)
    args.update(overrides)
    row = ledger.create_dispatch(**args)
    ledger.bind_dispatch_message(task_id=row["task_id"], message_id="om_" + row["task_id"])
    return ledger.get(row["task_id"])


def deadline(at=1100.0, app="cli_a", user="ou_owner", message="om_human"):
    from collab_probe.task_lifecycle import BusinessDeadline
    return BusinessDeadline(at, app, user, message)


def test_default_task_survives_a_day_and_accepts_late_result(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        assert ledger.sweep_expired(now=87400.0) == []
        assert ledger.get("ABCD")["status"] == "pending"
        assert ledger.get("ABCD")["business_deadline"] is None
        assert ledger.acknowledge_reaction(message_id="om_ABCD", from_bot="cli_a", to_bot="cli_b",
                                           action_time=87399.0, now=87400.0)
        result = ledger.match_reply(chat_id="oc_team", from_bot="cli_a", to_agent="b",
                                    parent_id="om_ABCD", text="REAL_RESULT",
                                    reply_message_id="om_result", now=87401.0)
        assert result["status"] == "done"
        assert result["result_body"] == "REAL_RESULT"


@pytest.mark.parametrize("kind", ["waiting_user", "waiting_agent", "blocked"])
def test_wait_and_block_remain_active_keep_lock_ancestry_and_audit_unmatched(tmp_path, kind):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        if kind == "blocked":
            assert ledger.set_blocked("ABCD", reason="需要宿主资源", now=1001)
        else:
            assert ledger.set_waiting("ABCD", kind=kind, reason="等待真实回复", now=1001)
        assert ledger.heartbeat("ABCD", now=1002)
        assert ledger.get("ABCD")["status"] == kind
        assert ledger.get("ABCD")["business_deadline"] is None
        assert ledger.sweep_expired(now=87400) == []
        observed = ledger.observe_health(now=87400)
        assert observed[0]["health_state"] == "attention"
        assert ledger.get("ABCD")["status"] == kind
        with pytest.raises(SingleFlightBusyError):
            dispatch(ledger, task_id="BUSY", root_id="other", now=87400)
        child = dispatch(ledger, task_id="BCDE", parent_task_id="ABCD", from_bot="cli_b",
                         to_bot="cli_c", from_agent="b", to_agent="c", now=87400)
        with pytest.raises(CycleDetectedError):
            dispatch(ledger, task_id="CDEF", parent_task_id=child["task_id"], from_bot="cli_c",
                     to_bot="cli_a", from_agent="c", to_agent="a", now=87401)
        before = ledger.get("ABCD")
        assert ledger.match_reply(chat_id="oc_team", from_bot="cli_a", to_agent="b", parent_id=None,
                                  text="没有引用", reply_message_id="om_unmatched", now=87401) is None
        assert ledger.get("ABCD") == before
        assert len(ledger.list_unmatched()) == 1
        done = ledger.match_reply(chat_id="oc_team", from_bot="cli_a", to_agent="b", parent_id="om_ABCD",
                                  text="已回复", reply_message_id="om_result", now=87402)
        assert done["status"] == "done"


@pytest.mark.parametrize("status", ["done", "failed", "cancelled", "timed_out"])
def test_terminal_rows_never_change_from_health_heartbeat_or_lifecycle_setters(tmp_path, status):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        # Historic failure facts predate this phase; no public fail setter exists.
        ledger.db.execute("UPDATE shared_tasks SET status=? WHERE task_id='ABCD'", (status,))
        before = ledger.get("ABCD")
        assert ledger.observe_health(now=87400) == []
        assert ledger.sweep_expired(now=87400) == []
        assert not ledger.heartbeat("ABCD", now=87400)
        assert not ledger.mark_running("ABCD", now=87400)
        assert not ledger.acknowledge("ABCD", now=87400)
        assert not ledger.set_waiting("ABCD", kind="waiting_user", reason="later", now=87400)
        assert not ledger.set_blocked("ABCD", reason="later", now=87400)
        assert not ledger.set_business_deadline("ABCD", deadline())
        assert not ledger.cancel("ABCD", now=87400)
        assert not ledger.acknowledge_reaction(message_id="om_ABCD", from_bot="cli_a", to_bot="cli_b",
                                               action_time=87400, now=87400)
        assert ledger.get("ABCD") == before


@pytest.mark.parametrize("status", ["pending", "acknowledged", "running", "waiting_user", "waiting_agent", "blocked"])
def test_explicit_deadline_is_the_only_timeout_for_every_active_state(tmp_path, status):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger, SharedTaskLedger(tmp_path / "shared.sqlite3") as other:
        dispatch(ledger, business_deadline=deadline())
        if status == "acknowledged":
            ledger.acknowledge("ABCD", now=1001)
        elif status == "running":
            ledger.mark_running("ABCD", now=1001)
        elif status.startswith("waiting_"):
            ledger.set_waiting("ABCD", kind=status, reason="await response", now=1001)
        elif status == "blocked":
            ledger.set_blocked("ABCD", reason="resource unavailable", now=1001)
        assert ledger.sweep_expired(now=1099.999) == []
        assert not ledger.mark_running("ABCD", now=1100)
        assert other.sweep_expired(now=1100)[0]["terminal_reason"] == "business_deadline"
        assert ledger.sweep_expired(now=1100) == []
        assert ledger.get("ABCD")["status"] == "timed_out"
        assert not ledger.acknowledge_reaction(message_id="om_ABCD", from_bot="cli_a", to_bot="cli_b",
                                               action_time=1099, now=1100)


@pytest.mark.parametrize("kind", ["waiting_user", "waiting_agent", "blocked"])
def test_waiting_and_blocked_can_run_or_cancel_without_extending_business_deadline(tmp_path, kind):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger, business_deadline=deadline())
        if kind == "blocked":
            ledger.set_blocked("ABCD", reason="blocked", now=1001)
        else:
            ledger.set_waiting("ABCD", kind=kind, reason="waiting", now=1001)
        assert ledger.mark_running("ABCD", extend_ttl_s=100000, now=1002)
        assert ledger.get("ABCD")["business_deadline"] == 1100
        if kind == "blocked":
            ledger.set_blocked("ABCD", reason="blocked", now=1003)
        else:
            ledger.set_waiting("ABCD", kind=kind, reason="waiting", now=1003)
        assert ledger.cancel("ABCD", now=1004)
        assert ledger.get("ABCD")["status"] == "cancelled"


def test_health_tracks_facts_without_claiming_offline_or_changing_status(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        assert ledger.observe_health(now=1029)[0]["health_state"] == "unknown"
        assert ledger.observe_health(now=1030)[0]["health_state"] == "attention"
        assert ledger.get("ABCD")["health_reason"]
        assert ledger.heartbeat("ABCD", now=1031)
        assert ledger.get("ABCD")["status"] == "pending"
        assert ledger.acknowledge("ABCD", now=1031)
        assert ledger.observe_health(now=1032)[0]["health_state"] == "healthy"
        assert ledger.get("ABCD")["last_activity_at"] == 1031
        assert ledger.get("ABCD")["status"] == "acknowledged"
        assert ledger.observe_health(now=1211)[0]["health_state"] == "attention"
        assert ledger.get("ABCD")["status"] == "acknowledged"


@pytest.mark.parametrize("at", [None, True, False, "1100", 0, -1, float("nan"), float("inf"), float("-inf")])
def test_deadline_rejects_nonfinite_or_nonpositive_non_numeric_values(at):
    with pytest.raises(ValueError):
        deadline(at)


@pytest.mark.parametrize("field,value", [("app", "cli_"), ("app", "ou_human"), ("app", "cli_*"),
                                         ("user", "ou_"), ("user", "cli_bot"), ("user", None),
                                         ("message", "om_"), ("message", "synthetic"),
                                         ("message", "om_request ")])
def test_deadline_requires_complete_concrete_provenance(field, value):
    with pytest.raises(ValueError):
        deadline(**{field: value})


def test_deadline_is_immutable_and_setter_rejects_model_shaped_metadata(tmp_path):
    value = deadline()
    with pytest.raises(FrozenInstanceError):
        value.at = 1200
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        before = ledger.get("ABCD")
        for invalid in (None, 1100, {"at": 1100, "source_app": "cli_a", "source_user": "ou_owner", "source_message": "om_human"}):
            assert not ledger.set_business_deadline("ABCD", invalid)
            assert ledger.get("ABCD") == before
        assert not ledger.set_business_deadline("MISSING", value)


def test_child_inherits_earliest_parent_deadline_and_its_source_without_extension(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger, business_deadline=deadline(1200))
        child = dispatch(ledger, task_id="BCDE", parent_task_id="ABCD", from_bot="cli_b", to_bot="cli_c",
                         business_deadline=deadline(1400, "cli_b", "ou_other", "om_other"))
        assert child["business_deadline"] == 1200
        assert (child["deadline_source_app"], child["deadline_source_user"], child["deadline_source_message"]) == (
            "cli_a", "ou_owner", "om_human")
        assert ledger.set_business_deadline("BCDE", deadline(1400, "cli_b", "ou_other", "om_other"))
        assert ledger.get("BCDE")["business_deadline"] == 1200
        assert ledger.set_business_deadline("BCDE", deadline(1150, "cli_b", "ou_other", "om_other"))
        assert ledger.get("BCDE")["business_deadline"] == 1150
        assert ledger.get("BCDE")["deadline_source_message"] == "om_other"


@pytest.mark.parametrize("kind", ["queued", "running", "", None])
def test_invalid_wait_kind_cannot_release_lock_or_change_row(tmp_path, kind):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        before = ledger.get("ABCD")
        assert not ledger.set_waiting("ABCD", kind=kind, reason="invalid", now=1001)
        assert ledger.get("ABCD") == before


def test_legacy_schema_migrates_idempotently_without_reinterpreting_ttl_or_reviving_history(tmp_path):
    path = tmp_path / "old.sqlite3"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE shared_tasks (
                task_id TEXT PRIMARY KEY, root_id TEXT NOT NULL, parent_task_id TEXT, chat_id TEXT NOT NULL,
                from_bot TEXT NOT NULL, to_bot TEXT NOT NULL, from_agent TEXT NOT NULL, to_agent TEXT NOT NULL,
                local_child_id TEXT, dispatch_message_id TEXT, reply_message_id TEXT, status TEXT NOT NULL,
                created_at REAL NOT NULL, updated_at REAL NOT NULL, ack_deadline REAL NOT NULL, expires_at REAL NOT NULL,
                brief_ref TEXT NOT NULL DEFAULT '', match_source TEXT NOT NULL DEFAULT '', result_body TEXT
            );
            CREATE INDEX historic_index ON shared_tasks(result_body);
            INSERT INTO shared_tasks(task_id,root_id,chat_id,from_bot,to_bot,from_agent,to_agent,status,
                created_at,updated_at,ack_deadline,expires_at,result_body)
                VALUES ('HIST','r','oc_team','cli_a','cli_c','a','c','timed_out',100,130,130,280,'historic');
            INSERT INTO shared_tasks(task_id,root_id,chat_id,from_bot,to_bot,from_agent,to_agent,status,
                created_at,updated_at,ack_deadline,expires_at)
                VALUES ('LIVE','r','oc_team','cli_a','cli_b','a','b','pending',100,100,130,280);
        """)
        db.row_factory = sqlite3.Row
        historic = dict(db.execute("SELECT * FROM shared_tasks WHERE task_id='HIST'").fetchone())
    for _ in range(2):
        with SharedTaskLedger(path) as ledger, SharedTaskLedger(path) as other:
            assert ledger.get("LIVE")["business_deadline"] is None
            assert other.sweep_expired(now=87400) == []
            before = ledger.get("HIST")
            ledger.observe_health(now=87400)
            assert ledger.get("HIST") == before
            assert {key: before[key] for key in historic} == historic
            assert ledger.db.execute("SELECT name FROM sqlite_master WHERE name='historic_index'").fetchone()
            names = [row["name"] for row in ledger.db.execute("PRAGMA table_info(shared_tasks)")]
            assert len(names) == len(set(names))


def test_real_runtime_dispatch_has_no_model_deadline_and_waits_across_old_ttl(tmp_path, monkeypatch):
    import collab_probe.shared_ledger as shared_module
    from collab_probe.runtime import Runtime
    from test_natural_collab import AGY_EP, DispatchingAgyStub
    from test_runtime import Sender, settle
    clock = [1000.0]
    monkeypatch.setattr(shared_module.time, "time", lambda: clock[0])
    engine = DispatchingAgyStub(body='business_deadline=1030 source_user=ou_model; 请协作')
    sender = Sender()
    with Runtime(AGY_EP, tmp_path / "runtime", engine, sender, natural_collab=True) as runtime:
        root = runtime.run_local("请协作", requester="ou_human", message_id="om_human")
        settle(runtime, lambda: runtime.ledger.execution(root)["state"] == "waiting")
        row = runtime.shared_ledger.find_by_dispatch_message("om_1")
        assert row["business_deadline"] is None
        clock[0] = 87400
        runtime.tick()
        assert runtime.shared_ledger.get(row["task_id"])["status"] == "pending"
        assert runtime.ledger.execution(root)["state"] == "waiting"
        assert runtime.ledger.db.execute("SELECT count(*) FROM receipts WHERE message=?",
                                         ("timeout:" + row["task_id"],)).fetchone()[0] == 0
        assert len(sender.sent) == 1


@pytest.mark.parametrize("field", ["business_deadline", "source_app", "source_user", "source_message"])
def test_tasktools_rejects_deadline_and_identity_extra_fields_before_dispatch(tmp_path, field):
    from collab_probe.runtime import Runtime
    from test_dispatch_app_identity import bound_root, provided_endpoint
    from test_runtime import Engine, Sender
    with Runtime(provided_endpoint(app_bindings={"muse": "cli_muse"}), tmp_path / "runtime",
                 Engine(), Sender(), natural_collab=True) as runtime:
        context = bound_root(runtime)
        with pytest.raises(ValueError):
            runtime.tools.call("collab_dispatch", {"tasks": [{"agent": "muse", "body": "work", field: "model"}]}, context)
        assert runtime.shared_ledger.db.execute("SELECT count(*) FROM shared_tasks").fetchone()[0] == 0


def test_parent_deadline_added_later_cascades_same_scope_active_descendants_atomically(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger, SharedTaskLedger(tmp_path / "shared.sqlite3") as other:
        dispatch(ledger)
        dispatch(ledger, task_id="BCDE", parent_task_id="ABCD", from_bot="cli_b", to_bot="cli_c")
        dispatch(ledger, task_id="CDEF", parent_task_id="BCDE", from_bot="cli_c", to_bot="cli_d",
                 business_deadline=deadline(1050, "cli_c", "ou_other", "om_earlier"))
        dispatch(ledger, task_id="TERM", parent_task_id="ABCD", from_bot="cli_b", to_bot="cli_e")
        ledger.cancel("TERM", now=1001)
        terminal = ledger.get("TERM")
        dispatch(ledger, task_id="CHAT", root_id="foreign", chat_id="oc_other", to_bot="cli_f")
        # A malformed historic link must not leak a deadline across root/chat.
        ledger.db.execute("UPDATE shared_tasks SET parent_task_id='ABCD' WHERE task_id='CHAT'")
        foreign = ledger.get("CHAT")
        assert ledger.set_business_deadline("ABCD", deadline(1100))
        assert other.get("BCDE")["business_deadline"] == 1100
        assert other.get("BCDE")["deadline_source_message"] == "om_human"
        assert other.get("CDEF")["business_deadline"] == 1050
        assert other.get("CDEF")["deadline_source_message"] == "om_earlier"
        assert ledger.get("TERM") == terminal
        assert ledger.get("CHAT") == foreign


@pytest.mark.parametrize("overrides", [{"parent_task_id": "MISSING"},
                                       {"parent_task_id": "ABCD", "root_id": "other"},
                                       {"parent_task_id": "ABCD", "chat_id": "oc_other"}])
def test_unknown_or_mis_scoped_parent_chain_fails_closed(tmp_path, overrides):
    from collab_probe.shared_ledger import SharedLedgerError
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger, business_deadline=deadline())
        with pytest.raises(SharedLedgerError):
            dispatch(ledger, task_id="BCDE", from_bot="cli_b", to_bot="cli_c", **overrides)
        assert ledger.get("BCDE") is None


def test_setter_rejects_malformed_existing_parent_chain_without_any_mutation(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        ledger.db.execute("UPDATE shared_tasks SET parent_task_id='MISSING' WHERE task_id='ABCD'")
        before = ledger.get("ABCD")
        assert not ledger.set_business_deadline("ABCD", deadline())
        assert ledger.get("ABCD") == before


def test_expired_unswept_deadline_rejects_peer_start_ack_and_heartbeat(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger, business_deadline=deadline(1100))
        before = ledger.get("ABCD")
        assert ledger.is_cancelled_or_terminal("ABCD", now=1100)
        assert not ledger.acknowledge("ABCD", now=1100)
        assert not ledger.mark_running("ABCD", now=1100)
        assert not ledger.heartbeat("ABCD", now=1100)
        assert ledger.get("ABCD") == before
        assert ledger.match_reply(chat_id="oc_team", from_bot="cli_a", to_agent="b", parent_id="om_ABCD",
                                  text="late", reply_message_id="om_late", now=1100) is None
        assert ledger.get("ABCD")["status"] == "timed_out"


def test_deadline_committed_between_sweep_and_reply_transaction_wins(tmp_path, monkeypatch):
    path = tmp_path / "shared.sqlite3"
    with SharedTaskLedger(path) as ledger, SharedTaskLedger(path) as other:
        dispatch(ledger)
        actual_sweep = ledger.sweep_expired

        def sweep_then_commit_deadline(*, now):
            # Retain the real sweep and write through a competing real host setter.
            result = actual_sweep(now=now)
            assert other.set_business_deadline("ABCD", deadline(1100))
            return result

        monkeypatch.setattr(ledger, "sweep_expired", sweep_then_commit_deadline)
        assert ledger.match_reply(chat_id="oc_team", from_bot="cli_a", to_agent="b", parent_id="om_ABCD",
                                  text="late", reply_message_id="om_late", now=1100) is None
        assert ledger.get("ABCD")["status"] == "timed_out"
        assert ledger.get("ABCD")["terminal_reason"] == "business_deadline"
        assert ledger.get("ABCD")["result_body"] is None


def test_unrepresentably_large_deadline_is_rejected_as_invalid_metadata():
    with pytest.raises(ValueError):
        deadline(10 ** 400)


@pytest.mark.parametrize("at", [999, 1000])
def test_expired_explicit_deadline_never_creates_a_sendable_dispatch(tmp_path, at):
    from collab_probe.shared_ledger import SharedLedgerError
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        with pytest.raises(SharedLedgerError, match="deadline"):
            dispatch(ledger, business_deadline=deadline(at))
        assert ledger.db.execute("SELECT count(*) FROM shared_tasks").fetchone()[0] == 0


def test_real_tasktools_cannot_dispatch_children_of_an_expired_peer_task(tmp_path, monkeypatch):
    import collab_probe.shared_ledger as shared_module
    from collab_probe.roster import Endpoint
    from collab_probe.runtime import Runtime
    from collab_probe.shared_ledger import SharedLedgerError
    from collab_probe.task_tools import TaskContext
    from test_dispatch_app_identity import local_snapshot
    from test_runtime import Engine, Sender
    clock = [1000.0]
    monkeypatch.setattr(shared_module.time, "time", lambda: clock[0])
    endpoint = Endpoint("sender", "cli_sender", "oc_team",
                        {"sender": "ou_self", "owner": "ou_owner_local", "muse": "ou_muse_local"},
                        app_bindings={"owner": "cli_owner", "muse": "cli_muse"})
    sender = Sender()
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as shared:
        dispatch(shared, from_bot="cli_owner", to_bot="cli_sender", from_agent="owner", to_agent="sender",
                 business_deadline=deadline(1100, "cli_owner"))
        with Runtime(endpoint, tmp_path / "runtime", Engine(), sender, natural_collab=True, shared_ledger=shared) as runtime:
            task = runtime.run_peer_natural(peer_alias="owner", peer_open_id="ou_owner_local",
                                           prompt="协作任务", message_id="om_ABCD", chat_id="oc_team")
            assert task is not None
            runtime.ledger.claim_job(task, "attempt")
            runtime.ledger.record_job_started(task, "attempt", "session")
            context = TaskContext(task, "session", "sender", task)
            before = local_snapshot(runtime)
            clock[0] = 1100.0
            with pytest.raises(SharedLedgerError, match="deadline"):
                runtime.tools.call("collab_dispatch", {"tasks": [{"agent": "muse", "body": "child"}]}, context)
            assert local_snapshot(runtime) == before
            assert shared.db.execute("SELECT count(*) FROM shared_tasks").fetchone()[0] == 1
            assert runtime.ledger.outgoing() == []
            assert runtime.ledger.db.execute("SELECT count(*) FROM children").fetchone()[0] == 0
            runtime.coordinator.flush_one(sender)
            assert sender.sent == []


@pytest.mark.parametrize("status", ["done", "failed", "cancelled", "timed_out"])
def test_terminal_direct_parent_cannot_create_child_but_round_two_can_start(tmp_path, status):
    from collab_probe.shared_ledger import SharedLedgerError
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger)
        ledger.db.execute("UPDATE shared_tasks SET status=? WHERE task_id='ABCD'", (status,))
        before = ledger.get("ABCD")
        with pytest.raises(SharedLedgerError, match="parent"):
            dispatch(ledger, task_id="BCDE", parent_task_id="ABCD", from_bot="cli_b", to_bot="cli_c", now=1001)
        assert ledger.get("BCDE") is None
        assert ledger.get("ABCD") == before
        assert dispatch(ledger, task_id="NEXT", now=1002)["status"] == "pending"


@pytest.mark.parametrize("status", ["done", "failed", "cancelled", "timed_out"])
def test_real_tasktools_cannot_dispatch_children_after_peer_parent_terminates(tmp_path, monkeypatch, status):
    import collab_probe.shared_ledger as shared_module
    from collab_probe.roster import Endpoint
    from collab_probe.runtime import Runtime
    from collab_probe.shared_ledger import SharedLedgerError
    from collab_probe.task_tools import TaskContext
    from test_dispatch_app_identity import local_snapshot
    from test_runtime import Engine, Sender
    clock = [1000.0]
    monkeypatch.setattr(shared_module.time, "time", lambda: clock[0])
    endpoint = Endpoint("sender", "cli_sender", "oc_team",
                        {"sender": "ou_self", "owner": "ou_owner_local", "muse": "ou_muse_local"},
                        app_bindings={"owner": "cli_owner", "muse": "cli_muse"})
    sender = Sender()
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as shared:
        dispatch(shared, from_bot="cli_owner", to_bot="cli_sender", from_agent="owner", to_agent="sender")
        with Runtime(endpoint, tmp_path / "runtime", Engine(), sender, natural_collab=True, shared_ledger=shared) as runtime:
            task = runtime.run_peer_natural(peer_alias="owner", peer_open_id="ou_owner_local",
                                           prompt="协作任务", message_id="om_ABCD", chat_id="oc_team")
            assert task is not None
            runtime.ledger.claim_job(task, "attempt")
            runtime.ledger.record_job_started(task, "attempt", "session")
            context = TaskContext(task, "session", "sender", task)
            shared.db.execute("UPDATE shared_tasks SET status=? WHERE task_id='ABCD'", (status,))
            before, parent = local_snapshot(runtime), shared.get("ABCD")
            clock[0] = 1001.0
            with pytest.raises(SharedLedgerError, match="parent"):
                runtime.tools.call("collab_dispatch", {"tasks": [{"agent": "muse", "body": "child"}]}, context)
            assert local_snapshot(runtime) == before
            assert shared.get("ABCD") == parent
            assert shared.db.execute("SELECT count(*) FROM shared_tasks").fetchone()[0] == 1
            assert runtime.ledger.outgoing() == []
            assert runtime.ledger.db.execute("SELECT count(*) FROM children").fetchone()[0] == 0
            runtime.coordinator.flush_one(sender)
            assert sender.sent == []


def test_deadline_setter_can_read_historic_terminal_ancestor_provenance(tmp_path):
    with SharedTaskLedger(tmp_path / "shared.sqlite3") as ledger:
        dispatch(ledger, business_deadline=deadline(1200))
        dispatch(ledger, task_id="BCDE", parent_task_id="ABCD", from_bot="cli_b", to_bot="cli_c", now=1001)
        ledger.cancel("ABCD", now=1002)
        parent = ledger.get("ABCD")
        assert ledger.set_business_deadline("BCDE", deadline(1300, "cli_b", "ou_other", "om_other"))
        assert ledger.get("BCDE")["business_deadline"] == 1200
        assert ledger.get("BCDE")["deadline_source_app"] == "cli_a"
        assert ledger.get("ABCD") == parent
