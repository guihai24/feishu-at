"""Tests for first-boot DM onboarding welcome, stale-pending deadlock sweep, and unbound dispatch guidance."""
import json
from types import SimpleNamespace

from collab_probe.ledger import Ledger
from collab_probe.onboarding_welcome import (
    build_welcome_intro_text,
    build_welcome_quickstart_card,
    send_first_boot_welcome,
)
from collab_probe.shared_ledger import SharedTaskLedger


def _make_fake_runtime(tmp_path, *, discovered=None, bound_peers=None, existing_job=False):
    ledger = Ledger(tmp_path / "ledger.sqlite3")
    endpoint = SimpleNamespace(
        app_id="cli_testapp",
        chat_id="oc_group1",
        agent="claude-test",
        bindings={"claude-test": "ou_self"},
        app_bindings={"claude-test": "cli_testapp"},
    )
    ledger.seed_team_bindings(
        endpoint.bindings,
        self_agent="claude-test",
        default_chat_id="oc_group1",
        self_display_name="mini-claude code",
    )
    for alias, oid, disp in bound_peers or []:
        ledger.bind_team_member(alias, oid, display_name=disp, chat_id="oc_group1", source="dynamic")
    if existing_job:
        with ledger.transaction():
            ledger.db.execute(
                "INSERT INTO jobs(task, scope, payload, session, state, report) VALUES (?, ?, ?, ?, ?, ?)",
                ("t1", "cli_testapp:oc_group1", "{}", None, "completed", "ok"),
            )

    def scanner(cid):
        return list(discovered or [])

    runtime = SimpleNamespace(
        ledger=ledger,
        endpoint=endpoint,
        group_history_scanner=scanner,
        _bot_display_name=lambda: "mini-claude code",
    )
    return runtime


def test_welcome_intro_and_quickstart_card_content():
    intro = build_welcome_intro_text(
        bot_name="mini-claude code",
        engine="claude",
        host_label="MacBook-Pro",
        workspace="/Users/demo/project",
        chat_name="Agent Team",
        bound_peer_names=[],
        unbound_peer_names=["Muse", "Mini-Codex"],
    )
    assert "mini-claude code" in intro
    assert "Claude Code" in intro
    assert "MacBook-Pro" in intro
    assert "/Users/demo/project" in intro
    assert "Agent Team" in intro
    assert "Muse" in intro and "Mini-Codex" in intro

    card = build_welcome_quickstart_card(
        bot_name="mini-claude code",
        engine="claude",
        chat_name="Agent Team",
        chat_id="oc_group1",
        bound_peer_names=[],
        unbound_peer_count=2,
    )
    assert card["schema"] == "2.0"
    rendered = json.dumps(card, ensure_ascii=False)
    for cmd in ("/agents", "/model", "/new", "/stop", "/help"):
        assert cmd in rendered
    assert "3 步快速验收" in rendered


def test_first_boot_welcome_sends_intro_card_and_team_card_once(tmp_path):
    runtime = _make_fake_runtime(
        tmp_path,
        discovered=[
            {"open_id": "ou_muse", "display_name": "Muse", "chat_id": "oc_group1"},
            {"open_id": "ou_codex", "display_name": "Mini-Codex", "chat_id": "oc_group1"},
        ],
    )
    sent = []

    def fake_dm_sender(owner, mtype, content, uid):
        sent.append((owner, mtype, json.loads(content), uid))
        return f"om_{len(sent)}"

    res1 = send_first_boot_welcome(
        runtime,
        client=None,
        engine="claude",
        allowed_users=["ou_owner1"],
        dm_enabled=True,
        workspace="/tmp/demo",
        dm_sender=fake_dm_sender,
    )
    assert res1["status"] == "sent"
    assert res1["sent_owners"] == ["ou_owner1"]
    assert res1["discovered_count"] == 2
    assert len(sent) == 3
    # 1) Warm natural self-intro text
    assert sent[0][1] == "text"
    assert "mini-claude code" in sent[0][2]["text"]
    assert "Muse" in sent[0][2]["text"]
    # 2) Quickstart card
    assert sent[1][1] == "interactive"
    assert "快速上手与验收指引" in sent[1][2]["header"]["title"]["content"]
    # 3) Interactive team binding card with discovered peers
    assert sent[2][1] == "interactive"
    team_dump = json.dumps(sent[2][2], ensure_ascii=False)
    assert "team_manager" in team_dump
    assert "Muse" in team_dump and "Mini-Codex" in team_dump

    # Restart must be strictly idempotent (zero duplicate DMs)
    res2 = send_first_boot_welcome(
        runtime,
        client=None,
        engine="claude",
        allowed_users=["ou_owner1"],
        dm_enabled=True,
        workspace="/tmp/demo",
        dm_sender=fake_dm_sender,
    )
    assert res2["status"] == "skipped"
    assert len(sent) == 3


def test_first_boot_welcome_skips_upgraded_node_with_existing_history(tmp_path):
    runtime = _make_fake_runtime(tmp_path, existing_job=True)
    sent = []
    res = send_first_boot_welcome(
        runtime,
        client=None,
        engine="codex",
        allowed_users=["ou_owner1"],
        dm_enabled=True,
        dm_sender=lambda *a: sent.append(a) or "om_1",
    )
    assert res["status"] == "skipped"
    assert sent == []


def test_sweep_stale_inactive_releases_attention_zombie_and_unblocks_fifo(tmp_path):
    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")
    # Reproduce exact 82E4 zombie scenario: pending + attention + last_activity_at set + no business_deadline
    sl.create_dispatch(
        task_id="82E4",
        root_id="root-old",
        parent_task_id=None,
        chat_id="oc_group1",
        from_bot="cli_agy",
        to_bot="cli_muse",
        from_agent="agy",
        to_agent="muse",
        local_child_id="child-old",
        brief_ref="old task",
        now=1000.0,
    )
    sl.bind_dispatch_message(local_child_id="child-old", message_id="om_old_dispatch")
    with sl._lock:
        sl._begin()
        sl.db.execute(
            """UPDATE shared_tasks
               SET health_state='attention', health_reason='peer_message_unclassified',
                   last_activity_at=1100.0, updated_at=1100.0, expires_at=1180.0
               WHERE task_id='82E4'"""
        )
        sl.db.execute("COMMIT")

    # Freshly running / waiting tasks must NEVER be swept
    sl.create_dispatch(
        task_id="RUN1",
        root_id="root-run",
        parent_task_id=None,
        chat_id="oc_group1",
        from_bot="cli_agy",
        to_bot="cli_codex",
        from_agent="agy",
        to_agent="codex",
        local_child_id="child-run",
        brief_ref="running task",
        now=1000.0,
    )
    sl.bind_dispatch_message(local_child_id="child-run", message_id="om_run")
    with sl._lock:
        sl._begin()
        sl.db.execute(
            "UPDATE shared_tasks SET status='waiting_for_approval', last_activity_at=1050.0, updated_at=1050.0 WHERE task_id='RUN1'"
        )
        sl.db.execute("COMMIT")

    # Still within attention grace (1180 + 180 = 1360): must NOT sweep at t=1300
    assert sl.sweep_stale_inactive(now=1300.0) == []
    assert sl.get("82E4")["status"] == "pending"

    # Past attention grace at t=1400: 82E4 is swept, RUN1 is untouched
    released = sl.sweep_stale_inactive(now=1400.0)
    assert [r["task_id"] for r in released] == ["82E4"]
    assert sl.get("82E4")["status"] == "timed_out"
    assert sl.get("82E4")["terminal_reason"] == "stale_attention_inactive"
    assert sl.get("RUN1")["status"] == "waiting_for_approval"


def test_sweep_stale_inactive_releases_abandoned_pending_after_ttl_grace(tmp_path):
    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")
    sl.create_dispatch(
        task_id="AB01",
        root_id="root-ab",
        parent_task_id=None,
        chat_id="oc_group1",
        from_bot="cli_claude",
        to_bot="cli_muse",
        from_agent="claude",
        to_agent="muse",
        local_child_id="child-ab",
        brief_ref="abandoned",
        now=2000.0,
    )
    sl.bind_dispatch_message(local_child_id="child-ab", message_id="om_ab")
    with sl._lock:
        sl._begin()
        sl.db.execute(
            "UPDATE shared_tasks SET last_activity_at=2010.0, updated_at=2010.0, expires_at=2180.0 WHERE task_id='AB01'"
        )
        sl.db.execute("COMMIT")

    # At 2500 (< 2180 + 900 = 3080): still preserved
    assert sl.sweep_stale_inactive(now=2500.0) == []
    assert sl.get("AB01")["status"] == "pending"

    # At 3100 (>= 2180 + 900): released cleanly
    released = sl.sweep_stale_inactive(now=3100.0)
    assert [r["task_id"] for r in released] == ["AB01"]
    assert sl.get("AB01")["status"] == "timed_out"
    assert sl.get("AB01")["terminal_reason"] == "stale_pending_inactive"


def test_prepare_natural_quiet_protocol_omits_visible_task_tags_and_instructions():
    from collab_probe.protocol import Envelope
    from collab_probe.roster import Endpoint
    from collab_probe.transport import prepare_natural

    ep = Endpoint(
        app_id="cli_a",
        chat_id="oc_1",
        agent="claude-test",
        bindings={"claude-test": "ou_self", "muse": "ou_muse"},
        app_bindings={"claude-test": "cli_a", "muse": "cli_muse"},
    )
    disp = Envelope(
        event_id="ev1",
        task_id="t1",
        parent_task_id="p1",
        root_task_id="r1",
        kind="dispatch",
        from_agent="claude-test",
        to_agent="muse",
        reply_to_agent="claude-test",
        body="请汇报你当前还有哪些待办事项。",
    )
    quiet = prepare_natural(ep, disp, self_display_name="mini-claude code", short_task_id="E255", quiet_protocol=True)
    assert "任务E255" not in quiet.content
    assert "完成时以结果：开头" not in quiet.content
    assert "回复请引用本条" not in quiet.content
    assert "请汇报你当前还有哪些待办事项。" in quiet.content

    tagged = prepare_natural(ep, disp, self_display_name="mini-claude code", short_task_id="E255", quiet_protocol=False)
    assert "任务E255" in tagged.content
    assert "完成时以结果：开头" in tagged.content

    res = Envelope(
        event_id="ev2",
        task_id="t1",
        parent_task_id="p1",
        root_task_id="r1",
        kind="result",
        from_agent="claude-test",
        to_agent="muse",
        reply_to_agent="claude-test",
        body="当前没有待办事项。",
    )
    quiet_res = prepare_natural(ep, res, short_task_id="E255", quiet_protocol=True)
    assert "任务E255" not in quiet_res.content
    assert "结果：" not in quiet_res.content
    assert "当前没有待办事项。" in quiet_res.content


def test_quiet_protocol_parent_id_matches_clean_reply_and_keeps_interim_progress(tmp_path):
    from collab_probe.lifecycle_messages import is_interim_peer_progress
    from collab_probe.roster import Endpoint
    from collab_probe.root_ingress import RootIngress
    from collab_probe.runtime import Runtime

    assert is_interim_peer_progress("收到") is True
    assert is_interim_peer_progress("正在查日志，请稍等") is True
    assert is_interim_peer_progress("当前没有待我执行的待办事项。") is False
    assert is_interim_peer_progress("已完成排查，结果如下：服务正常。") is False

    class DummyEngine:
        def prepare(self, task, attempt): return "s1"
        def bind(self, ctx): pass
        def run(self, ctx, body): raise AssertionError("should not run")
        def resume(self, ctx, generation, results): raise AssertionError("should not resume")
        def close(self): pass

    class DummySender:
        def send(self, req): return "om_sent"

    ep = Endpoint(
        app_id="cli_claude",
        chat_id="oc_group1",
        agent="claude-test",
        bindings={"claude-test": "ou_self", "muse": "ou_muse"},
        app_bindings={"claude-test": "cli_claude", "muse": "cli_muse"},
    )
    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")
    with Runtime(
        ep,
        tmp_path / "state",
        DummyEngine(),
        DummySender(),
        bot_name="mini-claude code",
        natural_collab=True,
        quiet_protocol=True,
        shared_ledger=sl,
    ) as rt:
        # Seed a waiting parent + child dispatch in local ledger & shared ledger
        with rt.ledger.transaction():
            rt.ledger.db.execute(
                "INSERT INTO jobs(task, scope, payload, session, state, report) VALUES ('root1', 'cli_claude:oc_group1', '{}', 's1', 'waiting', NULL)"
            )
            rt.ledger.db.execute(
                "INSERT INTO roots(task, requester, request, state) VALUES ('root1', 'ou_owner', NULL, 'waiting')"
            )
            rt.ledger.db.execute(
                "INSERT INTO batches(parent, generation, session, root, requester, scope, state) VALUES ('root1', 1, 's1', 'root1', 'claude-test', 'cli_claude:oc_group1', 'sealed')"
            )
            rt.ledger.db.execute(
                "INSERT INTO children(child, parent, generation, worker, terminal) VALUES ('child1', 'root1', 1, 'muse', NULL)"
            )
        sl.create_dispatch(
            task_id="C999",
            root_id="root1",
            parent_task_id=None,
            chat_id="oc_group1",
            from_bot="cli_claude",
            to_bot="cli_muse",
            from_agent="claude-test",
            to_agent="muse",
            local_child_id="child1",
            brief_ref="检查待办",
        )
        sl.bind_dispatch_message(local_child_id="child1", message_id="om_dispatch_1")

        ingress = RootIngress(rt, allowed_users=("ou_owner",), allow_dm=True)

        # 1) Interim quote-reply ("正在查询，请稍等") -> recorded as progress, task stays pending
        interim_event = {
            "header": {"event_type": "im.message.receive_v1", "app_id": "cli_claude"},
            "event": {
                "sender": {"sender_type": "app", "sender_id": {"open_id": "ou_muse"}},
                "message": {
                    "message_id": "om_reply_progress",
                    "parent_id": "om_dispatch_1",
                    "chat_id": "oc_group1",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": "@_user_1 正在查询，请稍等"}),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_self"}, "name": "mini-claude code"}],
                },
            },
        }
        assert ingress.ingest(interim_event) == "progress"
        assert sl.get("C999")["status"] != "done"

        # 2) Clean natural final quote-reply (NO "结果：", NO "任务C999") -> consumed & matched via parent_id!
        final_event = {
            "header": {"event_type": "im.message.receive_v1", "app_id": "cli_claude"},
            "event": {
                "sender": {"sender_type": "app", "sender_id": {"open_id": "ou_muse"}},
                "message": {
                    "message_id": "om_reply_final",
                    "parent_id": "om_dispatch_1",
                    "chat_id": "oc_group1",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": json.dumps({"text": "@_user_1 当前没有待我执行的待办事项。"}),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_self"}, "name": "mini-claude code"}],
                },
            },
        }
        assert ingress.ingest(final_event) == "consumed"
        assert sl.get("C999")["status"] == "done"
        assert sl.get("C999")["match_source"] == "parent_id"


def test_safe_node_profile_extracts_model_without_leaking_secrets(tmp_path):
    from collab_probe.node_profile import (
        collect_safe_node_profile,
        format_node_profile_prompt_block,
        resolve_claude_active_model,
    )

    settings = tmp_path / "settings.provider.json"
    settings.write_text(
        json.dumps(
            {
                "env": {
                    "ANTHROPIC_AUTH_TOKEN": "sk-super-secret-token-12345",
                    "ANTHROPIC_BASE_URL": "https://secret.internal.example",
                    "ANTHROPIC_MODEL": "deepseek-v4.1-flash-1017[1m]",
                }
            }
        ),
        encoding="utf-8",
    )
    assert resolve_claude_active_model(settings) == "deepseek-v4.1-flash-1017[1m]"

    fake_engine = SimpleNamespace(_resolve_settings_file=lambda: settings)
    prof = collect_safe_node_profile(
        bot_name="mini-claude code",
        engine="claude",
        workspace=tmp_path,
        engine_obj=fake_engine,
        host_name="Test-Mac",
    )
    assert prof.active_model == "deepseek-v4.1-flash-1017[1m]"
    assert prof.cpu_cores and prof.cpu_cores >= 1
    assert prof.disk_free_gb is not None

    block = format_node_profile_prompt_block(prof)
    assert "deepseek-v4.1-flash-1017[1m]" in block
    assert "可用存储" in block
    assert "sk-super-secret-token-12345" not in block
    assert "secret.internal.example" not in block


def test_three_lock_roster_sanitizer_blocks_secrets_and_personal_paths():
    from collab_probe.node_profile import SafeNodeProfile, sanitize_public_profile_for_roster

    prof = SafeNodeProfile(
        bot_name="mini-claude code",
        engine="claude",
        engine_label="Claude Code",
        capabilities="读改代码、任务拆解",
        active_model="deepseek-v4.1-flash-1017",
        host_name="SecretHost",
        os_label="macOS 27.2.1 (arm64)",
        cpu_cores=10,
        memory_gb=16,
        disk_free_gb=20,
        disk_total_gb=228,
        workspace="/Users/privateuser/secret-org/my-repo",
    )
    safe = sanitize_public_profile_for_roster(prof)
    dumped = json.dumps(safe, ensure_ascii=False)
    assert safe["active_model"] == "deepseek-v4.1-flash-1017"
    assert safe["workspace_scope"] == "目录 my-repo"
    assert "privateuser" not in dumped
    assert "SecretHost" not in dumped

    poisoned = SafeNodeProfile(
        bot_name="bad",
        engine="claude",
        engine_label="https://internal.corp.example/api",
        capabilities="Bearer super-secret-token",
        active_model="sk-ant-api03-1234567890abcdef",
        host_name="h",
        os_label="password=12345",
        cpu_cores=4,
        memory_gb=8,
        disk_free_gb=50,
        disk_total_gb=100,
        workspace=None,
    )
    cleaned = sanitize_public_profile_for_roster(poisoned)
    cleaned_dump = json.dumps(cleaned, ensure_ascii=False)
    assert "sk-ant-" not in cleaned_dump
    assert "Bearer" not in cleaned_dump
    assert "https://" not in cleaned_dump
    assert "password=" not in cleaned_dump
    assert "active_model" not in cleaned
    assert "capabilities" not in cleaned


def test_team_prompt_context_hides_protocol_alias_and_includes_roundtable_and_roster(tmp_path):
    from collab_probe.node_profile import build_team_prompt_context, sanitize_public_profile_for_roster, SafeNodeProfile
    from collab_probe.roster import Endpoint

    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")
    codex_prof = SafeNodeProfile(
        bot_name="Mini-Codex", engine="codex", engine_label="Codex",
        capabilities="代码实现与单测验证", active_model="gpt-5.4",
        host_name="Mac", os_label="macOS", cpu_cores=10, memory_gb=16,
        disk_free_gb=40, disk_total_gb=228, workspace=None,
    )
    sl.upsert_roster_entry(
        "cli_codex",
        display_name="Mini-Codex",
        default_alias="codex",
        chat_ids=["oc_group1"],
        profile_json=json.dumps(sanitize_public_profile_for_roster(codex_prof), ensure_ascii=False),
        is_local_gateway=True,
    )

    ledger = Ledger(tmp_path / "ledger.sqlite3")
    ep = Endpoint(
        app_id="cli_claude", chat_id="oc_group1", agent="claude-test",
        bindings={"claude-test": "ou_self", "codex": "ou_codex"},
        app_bindings={"claude-test": "cli_claude", "codex": "cli_codex"},
    )
    ledger.seed_team_bindings(ep.bindings, self_agent="claude-test", default_chat_id="oc_group1", self_display_name="mini-claude code")
    ledger.bind_team_member("codex", "ou_codex", display_name="Mini-Codex", chat_id="oc_group1", source="dynamic")
    ledger.record_discovered_bot("ou_agy", display_name="Mini-AGY", chat_id="oc_group1", self_open_id="ou_self")

    tools = SimpleNamespace(
        ledger=ledger,
        coordinator=SimpleNamespace(endpoint=ep, bot_name="mini-claude code", shared_ledger=sl),
    )
    prompt = build_team_prompt_context(tools=tools, engine="claude")
    assert "协议别名" not in prompt
    assert "mini-claude code" in prompt
    assert "Codex/gpt-5.4" in prompt
    assert "代码实现与单测验证" in prompt
    assert "Mini-AGY" in prompt
    assert "in_thread=true" in prompt
    assert "会前确认" in prompt
    assert "严禁调用 Bash" in prompt


def test_reply_in_thread_flag_propagates_to_outgoing_and_feishu_sender():
    from collab_probe.protocol import Envelope
    from collab_probe.roster import Endpoint
    from collab_probe.transport import FeishuSender, prepare_natural

    ep = Endpoint(
        app_id="cli_a", chat_id="oc_1", agent="claude",
        bindings={"claude": "ou_self", "codex": "ou_codex"},
        app_bindings={"claude": "cli_a", "codex": "cli_b"},
    )
    disp = Envelope(
        event_id="ev1", task_id="t1", parent_task_id="p1", root_task_id="r1",
        kind="dispatch", from_agent="claude", to_agent="codex",
        reply_to_agent="claude", body="请从工程角度评审这份架构方案。",
    )
    out = prepare_natural(
        ep, disp, reply_to_message_id="om_human_root", reply_in_thread=True, quiet_protocol=True
    )
    assert out.reply_to_message_id == "om_human_root"
    assert out.reply_in_thread is True

    captured = []

    class FakeResp:
        def success(self): return True
        data = SimpleNamespace(message_id="om_thread_msg")

    class FakeMsgApi:
        def reply(self, req):
            captured.append(req)
            return FakeResp()

    fake_client = SimpleNamespace(im=SimpleNamespace(v1=SimpleNamespace(message=FakeMsgApi())))
    sender = FeishuSender("cli_a", fake_client)
    mid = sender.send(out)
    assert mid == "om_thread_msg"
    assert len(captured) == 1
    assert captured[0].message_id == "om_human_root"
    assert captured[0].request_body.reply_in_thread is True


def test_colocated_bidirectional_trust_sync_and_ack_timeout_wakeup(tmp_path):
    from collab_probe.roster import Endpoint
    from collab_probe.runtime import Runtime

    class DummyEngine:
        def prepare(self, task, attempt): return "s1"
        def bind(self, ctx): pass
        def run(self, ctx, body): raise AssertionError("not called")
        def resume(self, ctx, generation, results): raise AssertionError("not called")
        def close(self): pass

    class DummySender:
        def send(self, req): return "om_sent"

    sl = SharedTaskLedger(tmp_path / "shared.sqlite3")
    ep_a = Endpoint(
        app_id="cli_node_a", chat_id="oc_group1", agent="node_a",
        bindings={"node_a": "ou_a_self"}, app_bindings={"node_a": "cli_node_a"},
    )
    ep_b = Endpoint(
        app_id="cli_node_b", chat_id="oc_group1", agent="node_b",
        bindings={"node_b": "ou_b_self"}, app_bindings={"node_b": "cli_node_b"},
    )
    with Runtime(
        ep_a, tmp_path / "state_a", DummyEngine(), DummySender(),
        bot_name="Node-A", natural_collab=True, quiet_protocol=True, shared_ledger=sl,
    ) as rt_a, Runtime(
        ep_b, tmp_path / "state_b", DummyEngine(), DummySender(),
        bot_name="Node-B", natural_collab=True, quiet_protocol=True, shared_ledger=sl,
    ) as rt_b:
        # Both publish is_local_gateway=True into shared_bot_roster
        assert sl.is_local_gateway_app("cli_node_a") is True
        assert sl.is_local_gateway_app("cli_node_b") is True

        # Node B discovers Node A in Node B's OWN app-scoped open_id
        rt_b.ledger.record_discovered_bot("ou_a_in_b_scope", display_name="Node-A", chat_id="oc_group1", self_open_id="ou_b_self")

        # Owner binds Node B on Node A -> propagates co-located trust link to Node B
        rt_a.bind_team_member("node_b", "ou_b_in_a_scope", display_name="Node-B", chat_id="oc_group1")
        assert rt_a.is_colocated_peer("node_b") is True

        # Node B runs sync_colocated_trust_links() -> automatically binds Node A with B's own open_id!
        synced = rt_b.sync_colocated_trust_links()
        assert synced == 1
        assert rt_b.endpoint.bindings["node_a"] == "ou_a_in_b_scope"
        assert rt_b.endpoint.app_bindings["node_a"] == "cli_node_a"

        # Now verify ACK timeout wakes up waiting child on Node A
        with rt_a.ledger.transaction():
            rt_a.ledger.db.execute(
                "INSERT INTO jobs(task, scope, payload, session, state, report) VALUES ('r1', 'cli_node_a:oc_group1', '{}', 's1', 'waiting', NULL)"
            )
            rt_a.ledger.db.execute(
                "INSERT INTO roots(task, requester, request, state) VALUES ('r1', 'ou_owner', NULL, 'waiting')"
            )
            rt_a.ledger.db.execute(
                "INSERT INTO batches(parent, generation, session, root, requester, scope, state) VALUES ('r1', 1, 's1', 'r1', 'node_a', 'cli_node_a:oc_group1', 'sealed')"
            )
            rt_a.ledger.db.execute(
                "INSERT INTO children(child, parent, generation, worker, terminal) VALUES ('c1', 'r1', 1, 'muse', NULL)"
            )
        sl.create_dispatch(
            task_id="T404", root_id="r1", parent_task_id=None, chat_id="oc_group1",
            from_bot="cli_node_a", to_bot="cli_muse", from_agent="node_a", to_agent="muse",
            local_child_id="c1", brief_ref="问待办", now=100.0,
        )
        sl.bind_dispatch_message(local_child_id="c1", message_id="om_d404")
        sl.sweep_unacknowledged(grace_s=10.0, now=1000.0)
        assert sl.get("T404")["terminal_reason"] == "ack_not_observed"

        rt_a._sweep_shared_timeouts()
        child = rt_a.ledger.db.execute("SELECT terminal FROM children WHERE child='c1'").fetchone()
        term = json.loads(child["terminal"])
        assert term["kind"] == "failed"
        assert "信任协作白名单" in term["body"]
