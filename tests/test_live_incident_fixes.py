"""Regression tests for the 4 live multi-agent group incident fixes:
1. Quoted parent_id message fetch & prompt injection (human & peer).
2. Stale/expired orphan local waiting child must not permanently mute a peer.
3. Cross-host external peer (shared_task_id=None) can perform secondary collab_dispatch.
4. Longer polite closing ACKs stay silent, while follow-up requests are still admitted.
"""

from __future__ import annotations

import json
import time
from types import SimpleNamespace

import pytest

from collab_probe.config import Endpoint
from collab_probe.feishu_format import build_human_reply_post
from collab_probe.ledger import Ledger, LedgerError
from collab_probe.media import _extract_feishu_item_text, fetch_feishu_quoted_message
from collab_probe.root_ingress import RootIngress, _is_closing_ack
from collab_probe.shared_ledger import SharedTaskLedger as SharedLedger
from collab_probe.target_queue import TargetQueue


def _endpoint(tmp_path, *, agent="agy", app_id="cli_agy_test"):
    return Endpoint(
        agent=agent,
        app_id=app_id,
        chat_id="oc_group_1",
        bindings={"agy": "ou_agy_self", "codex": "ou_codex_peer", "muse": "ou_muse_peer"},
        app_bindings={"codex": "cli_codex_test", "muse": "cli_muse_ext"},
    )


def _human_group_event(*, app_id: str, chat_id: str, msg_id: str, user_oid: str,
                       self_oid: str, text: str, parent_id: str | None = None):
    msg = {
        "message_id": msg_id,
        "chat_id": chat_id,
        "chat_type": "group",
        "message_type": "text",
        "content": json.dumps({"text": f"@_user_1 {text}"}, ensure_ascii=False),
        "mentions": [{"key": "@_user_1", "id": {"open_id": self_oid}, "name": "Mini-AGY"}],
    }
    if parent_id:
        msg["parent_id"] = parent_id
    return {
        "header": {"app_id": app_id, "event_type": "im.message.receive_v1", "event_id": f"ev_{msg_id}"},
        "event": {
            "sender": {"sender_type": "user", "sender_id": {"open_id": user_oid}},
            "message": msg,
        },
    }


def _peer_group_event(*, app_id: str, chat_id: str, msg_id: str, peer_oid: str,
                      self_oid: str, text: str, parent_id: str | None = None):
    msg = {
        "message_id": msg_id,
        "chat_id": chat_id,
        "chat_type": "group",
        "message_type": "text",
        "content": json.dumps({"text": f"@_user_1 {text}"}, ensure_ascii=False),
        "mentions": [{"key": "@_user_1", "id": {"open_id": self_oid}, "name": "Mini-AGY"}],
    }
    if parent_id:
        msg["parent_id"] = parent_id
    return {
        "header": {"app_id": app_id, "event_type": "im.message.receive_v1", "event_id": f"ev_{msg_id}"},
        "event": {
            "sender": {"sender_type": "app", "sender_id": {"open_id": peer_oid}},
            "message": msg,
        },
    }


class TestQuotedMessageInjection:
    def test_extract_text_post_and_mention_replacement(self):
        mentions = [SimpleNamespace(key="@_user_1", name="Mini-AGY")]
        txt = _extract_feishu_item_text(
            "text",
            json.dumps({"text": "@_user_1 请出 2-3 条 slogan"}, ensure_ascii=False),
            mentions,
        )
        assert txt == "@Mini-AGY 请出 2-3 条 slogan"

        post = _extract_feishu_item_text(
            "post",
            json.dumps({
                "zh_cn": {
                    "title": "",
                    "content": [[{"tag": "at", "user_name": "Muse"}], [{"tag": "md", "text": "结果：3 条提案"}]],
                }
            }, ensure_ascii=False),
        )
        assert post == "@Muse\n结果：3 条提案"

    def test_fetch_quoted_message_truncates_and_fails_safe(self):
        long_text = "x" * 2000
        item = SimpleNamespace(
            msg_type="text",
            body=SimpleNamespace(content=json.dumps({"text": long_text})),
            mentions=[],
        )
        client = SimpleNamespace(
            im=SimpleNamespace(
                v1=SimpleNamespace(
                    message=SimpleNamespace(
                        get=lambda req: SimpleNamespace(
                            success=lambda: True,
                            data=SimpleNamespace(items=[item]),
                        )
                    )
                )
            )
        )
        out = fetch_feishu_quoted_message(client, message_id="om_parent_1", max_chars=50)
        assert out is not None and len(out) == 50 and out.endswith("…")

        failing_client = SimpleNamespace(
            im=SimpleNamespace(
                v1=SimpleNamespace(
                    message=SimpleNamespace(
                        get=lambda req: (_ for _ in ()).throw(RuntimeError("network down"))
                    )
                )
            )
        )
        assert fetch_feishu_quoted_message(failing_client, message_id="om_parent_1") is None

    def test_human_quote_injects_parent_text_into_prompt(self, tmp_path):
        ep = _endpoint(tmp_path)
        admitted: list[str] = []

        class _FakeRuntime:
            endpoint = ep
            coordinator = SimpleNamespace(natural_collab=True)
            shared_ledger = None

            def ingest(self, raw):
                return "ordinary"

            def is_chat_authorized(self, cid):
                return cid == "oc_group_1"

            def run_local(self, prompt, **kwargs):
                admitted.append(prompt)
                return "task_1"

        ingress = RootIngress(
            _FakeRuntime(),
            allowed_users=["ou_owner"],
            message_fetcher=lambda mid: "@Mini-AGY 请出 2-3 条 feishu-at 宣传片结尾 slogan。" if mid == "om_muse_1" else None,
        )
        verdict = ingress.ingest(
            _human_group_event(
                app_id=ep.app_id,
                chat_id="oc_group_1",
                msg_id="om_human_quote",
                user_oid="ou_owner",
                self_oid="ou_agy_self",
                text="看一下",
                parent_id="om_muse_1",
            )
        )
        assert verdict == "root"
        assert len(admitted) == 1
        assert "[用户引用的原消息]" in admitted[0]
        assert "请出 2-3 条 feishu-at 宣传片结尾 slogan" in admitted[0]
        assert "[当前消息]\n看一下" in admitted[0]


class TestStaleWaitingChildDoesNotMutePeer:
    def test_stale_orphan_waiting_child_does_not_block_new_peer_task(self, tmp_path):
        ep = _endpoint(tmp_path)
        ledger = Ledger(tmp_path / "ledger.sqlite3")
        shared = SharedLedger(tmp_path / "shared.sqlite3")
        # Insert an orphan local waiting child for 'muse' with NO live shared_tasks entry
        with ledger.transaction():
            ledger.db.execute(
                "INSERT INTO batches(parent, generation, session, scope, root, requester, state) VALUES (?,?,?,?,?,?,?)",
                ("parent_old", 1, "sess_old", f"{ep.app_id}:oc_group_1", "parent_old", "ou_owner", "sealed"),
            )
            ledger.db.execute(
                "INSERT INTO children(child, parent, generation, worker, terminal) VALUES (?,?,?,?,NULL)",
                ("orphan_child_1", "parent_old", 1, "muse"),
            )

        peer_calls: list[dict] = []

        class _FakeRuntime:
            endpoint = ep
            coordinator = SimpleNamespace(natural_collab=True)
            shared_ledger = shared

            def __init__(self):
                self.ledger = ledger

            def ingest(self, raw):
                return "ordinary"

            def is_chat_authorized(self, cid):
                return cid == "oc_group_1"

            def run_peer_natural(self, **kwargs):
                peer_calls.append(kwargs)
                return "peer_task_new"

        ingress = RootIngress(_FakeRuntime(), allowed_users=["ou_owner"])
        verdict = ingress.ingest(
            _peer_group_event(
                app_id=ep.app_id,
                chat_id="oc_group_1",
                msg_id="om_muse_new",
                peer_oid="ou_muse_peer",
                self_oid="ou_agy_self",
                text="请出 2-3 条 feishu-at 宣传片结尾 slogan。",
            )
        )
        assert verdict == "peer_natural"
        assert len(peer_calls) == 1
        assert peer_calls[0]["peer_alias"] == "muse"
        ledger.db.close()
        shared.db.close()

    def test_live_shared_waiting_child_still_suppresses_unattributed_reply(self, tmp_path):
        ep = _endpoint(tmp_path)
        ledger = Ledger(tmp_path / "ledger.sqlite3")
        shared = SharedLedger(tmp_path / "shared.sqlite3")
        shared.create_dispatch(
            root_id="root_live",
            parent_task_id=None,
            chat_id="oc_group_1",
            from_bot=ep.app_id,
            to_bot="cli_muse_ext",
            from_agent="agy",
            to_agent="muse",
            local_child_id="live_child_1",
            dispatch_event_id="ev_live_1",
            brief_ref="test live",
            exec_ttl_s=600.0,
        )
        with ledger.transaction():
            ledger.db.execute(
                "INSERT INTO batches(parent, generation, session, scope, root, requester, state) VALUES (?,?,?,?,?,?,?)",
                ("root_live", 1, "sess_live", f"{ep.app_id}:oc_group_1", "root_live", "ou_owner", "sealed"),
            )
            ledger.db.execute(
                "INSERT INTO children(child, parent, generation, worker, terminal) VALUES (?,?,?,?,NULL)",
                ("live_child_1", "root_live", 1, "muse"),
            )

        peer_calls: list[dict] = []

        class _FakeRuntime:
            endpoint = ep
            coordinator = SimpleNamespace(natural_collab=True)
            shared_ledger = shared

            def __init__(self):
                self.ledger = ledger

            def ingest(self, raw):
                return "ordinary"

            def is_chat_authorized(self, cid):
                return cid == "oc_group_1"

            def run_peer_natural(self, **kwargs):
                peer_calls.append(kwargs)
                return "should_not_admit"

        ingress = RootIngress(_FakeRuntime(), allowed_users=["ou_owner"])
        verdict = ingress.ingest(
            _peer_group_event(
                app_id=ep.app_id,
                chat_id="oc_group_1",
                msg_id="om_muse_unattr",
                peer_oid="ou_muse_peer",
                self_oid="ou_agy_self",
                text="这是没有引用也没带短号的回复",
            )
        )
        assert verdict == "ignored"
        assert peer_calls == []
        ledger.db.close()
        shared.db.close()


class TestExternalCrossHostPeerDispatch:
    def test_parent_link_allows_cross_host_peer_without_shared_task_id(self, tmp_path):
        ep = _endpoint(tmp_path, agent="codex", app_id="cli_codex_test")
        ledger = Ledger(tmp_path / "ledger.sqlite3")
        shared = SharedLedger(tmp_path / "shared.sqlite3")
        task_id = "peer_task_from_muse"
        with ledger.transaction():
            ledger.db.execute(
                "INSERT INTO jobs(task, scope, payload, session, state, report) VALUES (?,?,?,?,?,NULL)",
                (task_id, f"{ep.app_id}:oc_group_1", json.dumps({"root_task_id": task_id}), "sess_1", "bound"),
            )
            ledger.db.execute(
                "INSERT INTO roots(task, requester, request, state, message) VALUES (?,?,NULL,'pending',NULL)",
                (task_id, "ou_muse_peer"),
            )
        ledger.set_root_channel(
            task_id,
            chat_id="oc_group_1",
            chat_type="group",
            source_message_id="om_muse_req_1",
            thread_key="peer:oc_group_1:muse",
            reset_session=True,
        )
        ledger.record_peer_link(
            task_id,
            root_id=None,
            shared_task_id=None,
            short_tag=None,
            source_message_id="om_muse_req_1",
            peer_alias="muse",
            source_app_id="cli_muse_ext",
            chat_id="oc_group_1",
        )
        rt = SimpleNamespace(endpoint=ep, ledger=ledger, shared_ledger=shared)
        tq = TargetQueue(rt)
        ctx = SimpleNamespace(task=task_id, root=task_id, agent="codex", session="sess_1")
        link = tq._parent_link(ctx, "oc_group_1")
        assert link.local_task_id == task_id
        assert link.shared_task_id is None
        assert link.source_message_id == "om_muse_req_1"

        # Meanwhile, a same-host peer with shared_task_id set but missing TaskLink MUST still fail closed!
        task_bad = "same_host_missing_link"
        with ledger.transaction():
            ledger.db.execute(
                "INSERT INTO jobs(task, scope, payload, session, state, report) VALUES (?,?,?,?,?,NULL)",
                (task_bad, f"{ep.app_id}:oc_group_1", json.dumps({"root_task_id": task_bad}), "sess_2", "bound"),
            )
        ledger.record_peer_link(
            task_bad,
            root_id="shared_root_x",
            shared_task_id="ABCD",
            short_tag="ABCD",
            source_message_id="om_same_host_1",
            peer_alias="agy",
            source_app_id="cli_agy_test",
            chat_id="oc_group_1",
        )
        ctx_bad = SimpleNamespace(task=task_bad, root=task_bad, agent="codex", session="sess_2")
        with pytest.raises(LedgerError, match="verified peer TaskLink required"):
            tq._parent_link(ctx_bad, "oc_group_1")

        ledger.db.close()
        shared.db.close()


class TestClosingAckAndMentionSpacing:
    def test_only_explicit_wrapups_stay_silent_while_action_requests_admit(self):
        long_ack = (
            "收到，评审和排序记下了，首推 One ask. A whole agent team. "
            "Mini-AGY 和 Hermes 的意见因派发两次 RuntimeError 没拿到，圆桌共识还不完整，"
            "我先把这份排序和缺失情况报给 Owner，由他定命名三选一，缺的两家意见后续再补。"
        )
        # c86805e requires closed-set ACKs or explicit wrapups, not just an ACK prefix.
        assert _is_closing_ack(long_ack) is False
        assert _is_closing_ack("好的，我已经同步给 Owner 了，后续有进展我再拉你。") is False
        assert _is_closing_ack(long_ack + " [NO_REPLY]") is True
        assert _is_closing_ack("好的，我已经同步给 Owner 了，先不用继续这轮。") is True
        assert _is_closing_ack("收到，请帮我再核查一下今天的日志") is False
        assert _is_closing_ack("好的，你来整理一下这三条方案并回复给我") is False
        assert _is_closing_ack("收到，这个命名方案你觉得可以吗？") is False

    def test_build_human_reply_post_keeps_clean_mention_row(self):
        raw = build_human_reply_post("结果：已完成", mention_user_id="ou_muse")
        payload = json.loads(raw)
        first_row = payload["zh_cn"]["content"][0]
        assert first_row == [{"tag": "at", "user_id": "ou_muse"}]
