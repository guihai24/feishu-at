import base64
import json
import os
from pathlib import Path
from threading import Event
from unittest.mock import MagicMock

from collab_probe.codex_card_runner import _command_is_safe_readonly
from collab_probe.media import (
    build_acp_prompt_blocks,
    build_codex_turn_input,
    detect_image_mime,
    format_image_attachments,
    save_image_bytes,
)
from collab_probe.root_ingress import RootIngress
from collab_probe.runtime import EngineOutput, Runtime
from test_coordinator import C
from test_runtime import Engine, Sender


_PNG_1X1 = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc```\x00\x00"
    b"\x00\x04\x00\x01\xf6\x178U\x00\x00\x00\x00IEND\xaeB`\x82"
)


def test_media_save_and_multimodal_builders_enforce_private_fence(tmp_path):
    media_dir = tmp_path / "media"
    saved = save_image_bytes(_PNG_1X1, message_id="om_1", image_key="img_k1", media_dir=media_dir)
    assert saved is not None
    assert saved.exists()
    assert saved.suffix == ".png"
    assert (os.stat(media_dir).st_mode & 0o777) == 0o700
    assert (os.stat(saved).st_mode & 0o777) == 0o600
    assert detect_image_mime(_PNG_1X1) == ("image/png", ".png")
    assert detect_image_mime(b"\xff\xd8\xff\xe0jpg") == ("image/jpeg", ".jpg")

    outside = tmp_path / "secret.png"
    outside.write_bytes(_PNG_1X1)
    symlink = media_dir / "link.png"
    symlink.symlink_to(outside)

    prompt = (
        "帮我看图\n"
        + format_image_attachments([saved])
        + f"\n[feishu_image:{outside}]\n[feishu_image:{symlink}]\n[feishu_image:/etc/passwd]"
    )
    acp_blocks = build_acp_prompt_blocks(prompt, allowed_media_dir=media_dir)
    assert len(acp_blocks) == 2
    assert acp_blocks[0] == {"type": "text", "text": "帮我看图"}
    assert acp_blocks[1]["type"] == "image"
    assert acp_blocks[1]["mimeType"] == "image/png"
    assert base64.b64decode(acp_blocks[1]["data"]) == _PNG_1X1

    codex_items = build_codex_turn_input(prompt, allowed_media_dir=media_dir)
    assert codex_items == [
        {"type": "text", "text": "帮我看图"},
        {"type": "localImage", "path": str(saved.resolve())},
    ]

    # Plain prompts without markers stay untouched.
    assert build_acp_prompt_blocks("hello", allowed_media_dir=media_dir) == [{"type": "text", "text": "hello"}]
    assert build_codex_turn_input("hello", allowed_media_dir=media_dir) == [{"type": "text", "text": "hello"}]


def test_root_ingress_dm_image_and_mixed_post_with_link_and_image(tmp_path):
    downloaded_calls = []

    with Runtime(C, tmp_path / "state", Engine(), Sender()) as rt:
        def fake_downloader(mid: str, ik: str):
            downloaded_calls.append((mid, ik))
            if ik == "img_fail":
                return None
            return save_image_bytes(_PNG_1X1, message_id=mid, image_key=ik, media_dir=rt.media_dir)

        ingress = RootIngress(rt, {"ou_human"}, allow_dm=True, media_downloader=fake_downloader)

        # 1) Pure image message in DM is accepted and saved.
        dm_img_ev = {
            "header": {"event_id": "ev_img_1", "app_id": "cli_c", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "chat_id": "oc_dm_1",
                    "chat_type": "p2p",
                    "message_id": "om_dm_img_1",
                    "message_type": "image",
                    "content": json.dumps({"image_key": "img_ok_1"}),
                },
            },
        }
        assert ingress.ingest(dm_img_ev) == "root"
        job1 = json.loads(rt.ledger.jobs()[-1]["payload"])["body"]
        assert "[feishu_image:" in job1
        assert len(build_acp_prompt_blocks(job1, allowed_media_dir=rt.media_dir)) == 2

        # 2) Pure image in DM when download fails still produces an explicit feedback turn.
        dm_fail_ev = {
            "header": {"event_id": "ev_img_2", "app_id": "cli_c", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "chat_id": "oc_dm_1",
                    "chat_type": "p2p",
                    "message_id": "om_dm_img_2",
                    "message_type": "image",
                    "content": json.dumps({"image_key": "img_fail"}),
                },
            },
        }
        assert ingress.ingest(dm_fail_ev) == "root"
        job2 = json.loads(rt.ledger.jobs()[-1]["payload"])["body"]
        assert "下载图片资源失败" in job2

        # 3) Pure un-mentioned image in group stays ignored (does not spam all bots).
        grp_img_ev = {
            "header": {"event_id": "ev_img_3", "app_id": "cli_c", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "chat_id": "oc_test",
                    "chat_type": "group",
                    "message_id": "om_grp_img_1",
                    "message_type": "image",
                    "content": json.dumps({"image_key": "img_ok_2"}),
                },
            },
        }
        assert ingress.ingest(grp_img_ev) == "ignored"

        # 4) Mixed post in group with @Bot + text + link (tag="a") + img works cleanly!
        grp_post_ev = {
            "header": {"event_id": "ev_post_1", "app_id": "cli_c", "event_type": "im.message.receive_v1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_human"}},
                "message": {
                    "chat_id": "oc_test",
                    "chat_type": "group",
                    "message_id": "om_grp_post_1",
                    "message_type": "post",
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_c_c"}, "mentioned_type": "bot"}],
                    "content": json.dumps({
                        "title": "排查截图",
                        "content": [[
                            {"tag": "at", "user_id": "@_user_1", "user_name": "Codex"},
                            {"tag": "text", "text": " 请看 "},
                            {"tag": "a", "text": "https://example.com/health", "href": "https://example.com/health"},
                            {"tag": "img", "image_key": "img_post_1"},
                        ]],
                    }, ensure_ascii=False),
                },
            },
        }
        assert ingress.ingest(grp_post_ev) == "root"
        job3 = json.loads(rt.ledger.jobs()[-1]["payload"])["body"]
        assert "排查截图" in job3
        assert "https://example.com/health" in job3
        assert "[feishu_image:" in job3
        assert len(build_codex_turn_input(job3, allowed_media_dir=rt.media_dir)) == 2
        assert ("om_grp_post_1", "img_post_1") in downloaded_calls


def test_readonly_classifier_allows_safe_diagnostics_and_rejects_mutations(tmp_path):
    cwd = str(tmp_path)
    assert _command_is_safe_readonly("ps aux | grep cloudflared", cwd, None) is True
    assert _command_is_safe_readonly("pgrep -fl cf-clearance-scraper", cwd, None) is True
    assert _command_is_safe_readonly("lsof -i :3000", cwd, None) is True
    assert _command_is_safe_readonly("launchctl list | grep fac", cwd, None) is True
    assert _command_is_safe_readonly("uptime && df -h", cwd, None) is True

    assert _command_is_safe_readonly("launchctl kickstart -k gui/501/com.fac.mini-agy", cwd, None) is False
    assert _command_is_safe_readonly("launchctl print gui/501/com.fac.mini-agy", cwd, None) is False
    assert _command_is_safe_readonly("ps aux > /tmp/p.txt", cwd, None) is False
    assert _command_is_safe_readonly("rm -rf /tmp/foo", cwd, None) is False


def test_agy_peer_approval_owner_unresolved_declines_cleanly_when_opted_in(tmp_path):
    from collab_probe.agy_engine import AgyEngine
    from collab_probe.approval_recovery import ApprovalOwnerUnresolved

    engine = AgyEngine(tmp_path / "agy", workspace=tmp_path)
    engine.decline_unverified_peer_approvals = True

    responded = []
    proto = MagicMock()
    proto._stopped = Event()
    proto.respond.side_effect = lambda req_id, result, write_guard=None: (
        write_guard().__enter__() if write_guard else None,
        responded.append((req_id, result)),
    )

    recovery = MagicMock()
    recovery._original_request.return_value = {"id": "req-1"}
    recovery.binding_for.side_effect = ApprovalOwnerUnresolved("human_approval_owner_unverified")
    recovery.ledger.is_task_stopped.return_value = False
    engine.approval_recovery = recovery
    engine._permission_request_probe = lambda *a, **kw: {"id": "req-1"}
    engine._refresh_pause = lambda sid: None

    classifier = MagicMock()
    classifier._classify_acp.return_value = ("confirmation", {}, "Run shell command", False)
    card_bridge = MagicMock()
    card_bridge.card_sender = object()
    card_bridge.card_handler = object()

    origin = {
        "task": "task-peer-1",
        "attempt": "att-1",
        "cwd": tmp_path,
        "cancel": Event(),
        "protocol": proto,
        "process_key": "acp:1:k",
        "child": MagicMock(),
        "session": "sid-1",
        "generation": 0,
        "boundary_json": "{}",
        "approval_classifier": classifier,
        "card_bridge": card_bridge,
    }
    req = {
        "id": "req-1",
        "params": {
            "toolCall": {"title": "Restart cloudflared"},
            "options": [
                {"optionId": "allow_1", "kind": "allow_once"},
                {"optionId": "deny_1", "kind": "reject_once"},
            ],
        },
    }

    engine._permission_resident(origin, req)

    assert responded == [("req-1", {"outcome": {"outcome": "selected", "optionId": "deny_1"}})]
    assert "sid-1" not in engine._session_errors
    assert any("Restart cloudflared" in d for d in engine._session_denials.get("sid-1", []))
    recovery.record_owner_obstacle.assert_not_called()


def test_url_not_misparsed_as_outside_path_and_unrestricted_task_grant_matches(tmp_path):
    from collab_probe.approval_state import ApprovalStore
    from collab_probe.codex_card_runner import (
        CardApprovalBridge,
        _command_targets_outside,
        _native_boundary_json,
    )

    ws = tmp_path / "ws"
    ws.mkdir()
    assert _command_targets_outside("curl -s http://127.0.0.1:3000/health", str(ws), (ws,)) is None
    assert _command_targets_outside("curl -s https://api.example.com/health", str(ws), (ws,)) is None
    assert _command_targets_outside("curl file:///etc/passwd", str(ws), (ws,)) is not None
    assert _command_targets_outside("cat /etc/passwd", str(ws), (ws,)) == "/etc/passwd"

    # Unrestricted bridge (allowed_roots=None) must produce identical classification on task_grant re-check.
    bridge = CardApprovalBridge(None, None, None, allowed_roots=None, strict_workspace_fence=False)
    bjson = _native_boundary_json(ws, bridge, "acp")
    assert json.loads(bjson)["unrestricted_allowed_roots"] is True

    frame = {
        "method": "session/request_permission",
        "params": {
            "sessionId": "sid-1",
            "toolCall": {
                "toolCallId": "call_1",
                "name": "run_command",
                "kind": "execute",
                "title": "curl -s http://127.0.0.1:3000/health && cat /tmp/cf.log",
                "rawInput": {"CommandLine": "curl -s http://127.0.0.1:3000/health && cat /tmp/cf.log"},
            },
            "options": [
                {"optionId": "allow", "kind": "allow_once", "name": "Allow"},
                {"optionId": "deny", "kind": "reject_once", "name": "Deny"},
            ],
        },
    }
    cat, disc, title, grant = bridge._classify_acp("task-1", frame, cwd=str(ws))
    assert cat == "confirmation" and grant is True and disc["risk"] == "medium"

    with Runtime(C, tmp_path / "state", Engine(), Sender()) as rt:
        store = ApprovalStore(rt.ledger)
        fake_intent = {
            "task_id": "task-1",
            "engine_kind": "acp",
            "cwd": str(ws),
            "boundary_json": bjson,
            "position_json": json.dumps(frame, sort_keys=True),
            "canonical_json": json.dumps({"item_context": None}),
            "disclosure": json.dumps(disc, sort_keys=True),
            "task_grant_allowed": 1,
        }
        assert store._grant_operation_allowed(fake_intent) is True


def test_unauthorized_group_first_mention_prompts_enable_card_for_owner_only(tmp_path):
    from types import SimpleNamespace
    from collab_probe.team_card import TeamCardHandler

    sent_cards = []
    with Runtime(C, tmp_path / "state", Engine(), Sender(), bot_name="Mini-AGY") as rt:
        rt.team_card_sender = lambda cid, card, uid: (sent_cards.append((cid, card, uid)), f"om_card_{len(sent_cards)}")[1]
        ingress = RootIngress(rt, {"ou_owner"}, allow_dm=True, prompt_unauthorized_group=True)
        handler = TeamCardHandler(rt, C.app_id, bot_name="Mini-AGY")

        def _ev(mid: str, sender_oid: str, text: str):
            return {
                "header": {"event_id": f"ev_{mid}", "app_id": C.app_id, "event_type": "im.message.receive_v1"},
                "event": {
                    "sender": {"sender_type": "user", "sender_id": {"open_id": sender_oid}},
                    "message": {
                        "chat_id": "oc_new_group",
                        "chat_type": "group",
                        "message_id": mid,
                        "message_type": "text",
                        "content": json.dumps({"text": f"@_user_1 {text}"}, ensure_ascii=False),
                        "mentions": [{"key": "@_user_1", "name": "Mini-AGY", "id": {"open_id": C.bindings["codex"]}}],
                    },
                },
            }

        # 1) Stranger in unauthorized group stays strictly silent.
        assert ingress.ingest(_ev("om_stranger_1", "ou_stranger", "hello")) == "ignored"
        assert sent_cards == []

        # 2) Owner @-mentioning bot in unauthorized group receives enablement card without admitting a task.
        assert ingress.ingest(_ev("om_owner_1", "ou_owner", "能不能收到我的信息")) == "group_prompt"
        assert len(sent_cards) == 1
        assert sent_cards[0][0] == "oc_new_group"
        card = sent_cards[0][1]
        card_text = json.dumps(card, ensure_ascii=False)
        assert "本群尚未启用协作" in card_text and "启用本群协作" in card_text
        assert rt.ledger.jobs() == []
        assert rt.ledger.db.execute("SELECT COUNT(*) FROM approval_human_sources").fetchone()[0] == 0

        # 3) Duplicate Feishu webhook retry for same message_id does not send a second card.
        assert ingress.ingest(_ev("om_owner_1", "ou_owner", "能不能收到我的信息")) == "group_prompt"
        assert len(sent_cards) == 1

        # 4) Clicking "启用本群协作" enables the group, and the next @-mention runs normally!
        enable_btn = next(
            btn
            for el in card["elements"]
            if el.get("tag") == "action"
            for btn in el["actions"]
            if btn["value"].get("action") == "enable_chat"
        )
        trigger = SimpleNamespace(
            header=SimpleNamespace(app_id=C.app_id),
            event=SimpleNamespace(
                operator=SimpleNamespace(open_id="ou_owner"),
                action=SimpleNamespace(value=enable_btn["value"]),
            ),
        )
        resp = handler.handle_trigger(trigger)
        assert resp.toast.type == "success"
        assert rt.is_chat_authorized("oc_new_group")
        assert ingress.ingest(_ev("om_owner_2", "ou_owner", "现在可以了吗")) == "root"

