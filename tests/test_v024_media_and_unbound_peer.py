"""Offline unit tests for feishu-at v0.2.4:
1. setup_feishu DEFAULT_SCOPES includes im:resource.
2. Bridge media outbound exit (validation, security denylist/allowlist, size caps, image/media/file/audio,
   group native @ packaging, uuid5 dedup, 409 claim_cancelled gate, react_done, and SQLite audit).
3. Unbound peer bot active owner DM notification (cooldown dedup, one-step DM trust hot-binding,
   BridgeHostRuntime, and RootIngress L2 bind confirmation card).
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
import pytest

from collab_probe.bridge import BridgeService, BridgeStore, BridgeTokenAuth, FeishuBridgeApi
from collab_probe.bridge_host import BridgeHostRuntime
from collab_probe.bridge_media import (
    MediaValidationError,
    build_image_post_content,
    build_native_media_content,
    validate_media_file,
)
from collab_probe.root_ingress import RootIngress
from collab_probe.setup_feishu import DEFAULT_SCOPES
from collab_probe.team_card import TeamCardHandler
from collab_probe.unbound_peer import (
    UnboundPeerCooldown,
    format_unbound_peer_notice,
    parse_direct_peer_trust_command,
)


def test_setup_feishu_includes_im_resource_scope():
    assert "im:resource" in DEFAULT_SCOPES


def test_media_validation_security_and_limits(tmp_path: Path, monkeypatch):
    # Valid PNG
    img = tmp_path / "avatar.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n" + b"0" * 32)
    meta = validate_media_file(img, msg_type="image", allowed_roots=[tmp_path])
    assert meta["file_name"] == "avatar.png"
    assert meta["file_size"] == len(img.read_bytes())
    assert len(meta["file_sha256"]) == 64
    assert meta["feishu_file_type"] == "image"

    # Sensitive directories & filenames blocked with 403
    ssh_dir = tmp_path / ".ssh"
    ssh_dir.mkdir()
    ssh_key = ssh_dir / "id_rsa"
    ssh_key.write_text("SECRET", encoding="utf-8")
    with pytest.raises(MediaValidationError) as exc_ssh:
        validate_media_file(ssh_key, msg_type="file", allowed_roots=[tmp_path])
    assert exc_ssh.value.status_code == 403

    for bad_name in (".env", ".env.prod", "secret.cookie", "bridge.token", "priv.pem"):
        f = tmp_path / bad_name
        f.write_text("x", encoding="utf-8")
        with pytest.raises(MediaValidationError) as exc_bad:
            validate_media_file(f, msg_type="file", allowed_roots=[tmp_path])
        assert exc_bad.value.status_code == 403

    # Outside allowed_roots blocked with 403
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    outside = tmp_path / "outside.png"
    outside.write_bytes(b"\x89PNG\r\n\x1a\n1234")
    with pytest.raises(MediaValidationError) as exc_out:
        validate_media_file(outside, msg_type="image", allowed_roots=[allowed])
    assert exc_out.value.status_code == 403

    # Oversized image -> 413
    monkeypatch.setattr("collab_probe.bridge_media.MAX_IMAGE_BYTES", 16)
    with pytest.raises(MediaValidationError) as exc_big:
        validate_media_file(img, msg_type="image", allowed_roots=[tmp_path])
    assert exc_big.value.status_code == 413

    # Wrong extension for image -> 400
    txt = tmp_path / "note.txt"
    txt.write_text("hi", encoding="utf-8")
    with pytest.raises(MediaValidationError) as exc_ext:
        validate_media_file(txt, msg_type="image", allowed_roots=[tmp_path])
    assert exc_ext.value.status_code == 400

    # Content builders
    post_obj = json.loads(build_image_post_content("img_001", text="看图", mention_user_id="ou_owner"))
    rows = post_obj["zh_cn"]["content"]
    assert rows[0][0] == {"tag": "at", "user_id": "ou_owner"}
    assert rows[1][0] == {"tag": "img", "image_key": "img_001"}

    vid_obj = json.loads(build_native_media_content("media", file_key="file_v1", image_key="img_cov"))
    assert vid_obj == {"file_key": "file_v1", "image_key": "img_cov"}
    aud_obj = json.loads(build_native_media_content("audio", file_key="file_a1", duration_ms=3500))
    assert aud_obj == {"file_key": "file_a1", "duration": 3500}


class _FakeMediaBridgeApi(FeishuBridgeApi):
    def __init__(self) -> None:
        super().__init__("cli_test", "sec_test")
        self.uploads: list[tuple[str, str]] = []
        self.sent_chunks: list[dict] = []
        self.reactions: list[tuple[str, str]] = []

    def upload_image(self, file_path: Path, *, file_name: str | None = None) -> str:
        self.uploads.append(("image", file_name or file_path.name))
        return f"img_key_{len(self.uploads)}"

    def upload_file(
        self,
        file_path: Path,
        *,
        file_type: str,
        file_name: str | None = None,
        duration_ms: int | None = None,
    ) -> str:
        self.uploads.append((file_type, file_name or file_path.name))
        return f"file_key_{len(self.uploads)}"

    def _send_single_chunk(
        self,
        *,
        chat_id: str,
        msg_type: str,
        content_json: str,
        chunk_uuid: str,
        receive_id_type: str = "chat_id",
        reply_to_message_id: str | None = None,
        reply_in_thread: bool = False,
        fallback_plain_text: str | None = None,
    ) -> str:
        self.sent_chunks.append(
            {
                "chat_id": chat_id,
                "msg_type": msg_type,
                "content": json.loads(content_json),
                "uuid": chunk_uuid,
                "receive_id_type": receive_id_type,
                "reply_to": reply_to_message_id,
            }
        )
        return f"om_sent_{len(self.sent_chunks)}"

    def add_reaction(self, message_id: str, emoji_type: str) -> dict:
        self.reactions.append((message_id, emoji_type))
        return {"ok": True, "reaction_id": "rx_1"}


def _make_bridge_service(tmp_path: Path) -> tuple[BridgeService, _FakeMediaBridgeApi]:
    store = BridgeStore(tmp_path / "bridge.db")
    auth = BridgeTokenAuth(tmp_path / "bridge.token")
    api = _FakeMediaBridgeApi()
    svc = BridgeService(
        app_id="cli_test",
        store=store,
        api=api,
        auth=auth,
        allowed_media_roots=[tmp_path],
        blocked_media_paths=[tmp_path / "bridge.token"],
    )
    return svc, api


def test_bridge_media_send_dm_group_dedup_cancel_and_audit(tmp_path: Path):
    svc, api = _make_bridge_service(tmp_path)
    img = tmp_path / "pic.png"
    img.write_bytes(b"\x89PNG\r\n\x1a\n" + b"A" * 24)
    vid = tmp_path / "demo.mp4"
    vid.write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"B" * 32)
    cov = tmp_path / "cover.png"
    cov.write_bytes(b"\x89PNG\r\n\x1a\n" + b"C" * 16)

    # A) DM image send with origin_message_id + react_done
    svc.store.claim(message_id="om_dm_1", decision="escalated", owner="muse")
    st, res = svc.handle_send(
        {
            "chat_id": "oc_dm1",
            "file_path": str(img),
            "msg_type": "image",
            "origin_message_id": "om_dm_1",
            "owner": "muse",
            "react_done": True,
        }
    )
    assert st == 200 and res["ok"] is True
    assert res["claim_completed"] is True and res["done_reacted"] is True
    assert api.sent_chunks[-1]["msg_type"] == "image"
    assert api.sent_chunks[-1]["content"]["image_key"] == "img_key_1"
    assert ("om_dm_1", "DONE") in api.reactions

    # Duplicate call with same origin_message_id -> deduped, no second upload/send
    n_before = len(api.sent_chunks)
    st_dup, res_dup = svc.handle_send(
        {
            "chat_id": "oc_dm1",
            "file_path": str(img),
            "msg_type": "image",
            "origin_message_id": "om_dm_1",
        }
    )
    assert st_dup == 200 and res_dup["deduped"] is True
    assert len(api.sent_chunks) == n_before

    # B) Group image with native @ -> single post carrying <at> + <img>
    svc.store.claim(message_id="om_grp_img", decision="escalated", owner="muse")
    st2, res2 = svc.handle_send(
        {
            "chat_id": "oc_group1",
            "file_path": str(img),
            "msg_type": "image",
            "text": "新头像好了",
            "mention_user_id": "ou_owner",
            "origin_message_id": "om_grp_img",
            "reply_to_message_id": "om_grp_img",
        }
    )
    assert st2 == 200 and res2["chunks"] == 1
    last_chunk = api.sent_chunks[-1]
    assert last_chunk["msg_type"] == "post"
    rows = last_chunk["content"]["zh_cn"]["content"]
    assert rows[0][0] == {"tag": "at", "user_id": "ou_owner"}
    assert rows[1][0]["tag"] == "img"

    # C) Group video with cover + native @ -> 2 deterministic chunks (media + companion @ post)
    svc.store.claim(message_id="om_grp_vid", decision="escalated", owner="muse")
    st3, res3 = svc.handle_send(
        {
            "chat_id": "oc_group1",
            "file_path": str(vid),
            "cover_path": str(cov),
            "duration_ms": 5000,
            "msg_type": "media",
            "mention_user_id": "ou_owner",
            "origin_message_id": "om_grp_vid",
        }
    )
    assert st3 == 200 and res3["chunks"] == 2
    assert api.sent_chunks[-2]["msg_type"] == "media"
    assert api.sent_chunks[-2]["content"]["image_key"].startswith("img_key_")
    assert api.sent_chunks[-2]["content"]["file_key"].startswith("file_key_")
    assert api.sent_chunks[-1]["msg_type"] == "post"

    # D) Human /stop cancels claim -> 409 claim_cancelled, zero upload/send
    svc.store.claim(message_id="om_stop_1", decision="escalated", owner="muse")
    svc.store.cancel_claims(message_id="om_stop_1", reason="human_stop")
    up_before = len(api.uploads)
    st4, res4 = svc.handle_send(
        {
            "chat_id": "oc_group1",
            "file_path": str(img),
            "msg_type": "image",
            "origin_message_id": "om_stop_1",
        }
    )
    assert st4 == 409 and res4["error"] == "claim_cancelled"
    assert len(api.uploads) == up_before

    # E) Audit summary records media sends with sha256 & keys
    audit = svc.store.audit_summary()
    assert audit["sends_count"] >= 3
    media_sends = [s for s in audit["recent_sends"] if s["file_name"] == "demo.mp4"]
    assert len(media_sends) == 1
    assert media_sends[0]["file_key"].startswith("file_key_")
    assert len(media_sends[0]["file_sha256"]) == 64

    svc.store.close()


def test_unbound_peer_cooldown_and_direct_trust_parser():
    assert parse_direct_peer_trust_command("信任 ou_stranger01") == ("bind", "ou_stranger01")
    assert parse_direct_peer_trust_command("绑定 ou_stranger01！") == ("bind", "ou_stranger01")
    assert parse_direct_peer_trust_command("解绑 ou_stranger01") == ("unbind", "ou_stranger01")
    assert parse_direct_peer_trust_command("今天天气怎么样") is None

    now = [100.0]
    cd = UnboundPeerCooldown(cooldown_seconds=1800.0, clock=lambda: now[0])
    assert cd.should_notify("oc_group1", "ou_stranger01") is True
    assert cd.should_notify("oc_group1", "ou_stranger01") is False
    assert cd.suppressed_count("oc_group1", "ou_stranger01") == 1
    now[0] += 1801.0
    assert cd.should_notify("oc_group1", "ou_stranger01") is True
    cd.clear(peer_open_id="ou_stranger01")
    assert cd.should_notify("oc_group1", "ou_stranger01") is True

    notice = format_unbound_peer_notice(
        peer_open_id="ou_stranger01",
        chat_id="oc_group1",
        peer_name="诗羽",
        message_excerpt="任务G04 请自我介绍",
        self_name="Hermes",
    )
    assert "信任 ou_stranger01" in notice
    assert "绑定 @诗羽" in notice


def test_bridge_host_unbound_peer_notifies_owner_dm_and_one_step_trust(tmp_path: Path):
    sent: list[dict] = []

    class _FakeClient:
        def health(self):
            return 200, {"ok": True, "app_id": "cli_test", "bot_open_id": "ou_self"}

        def send(self, **kwargs):
            sent.append(kwargs)
            return 200, {"ok": True, "message_ids": ["om_dm_notice"]}

        def list_claims(self, **kwargs):
            return 200, {"ok": True, "claims": []}

    called_turns: list[dict] = []
    rt = BridgeHostRuntime(
        name="MuseHost",
        client=_FakeClient(),
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        trusted_peer_open_ids=set(),
        owner_label="MuseHost",
        on_turn=lambda c, e, v, ctx: called_turns.append(e),
    )

    unbound_ev = {
        "seq": 1,
        "event_type": "im.message.receive_v1",
        "message_id": "om_peer_1",
        "chat_id": "oc_group1",
        "chat_type": "group",
        "sender_type": "app",
        "sender_open_id": "ou_stranger01",
        "sender_name": "诗羽",
        "mentions": [{"open_id": "ou_self", "name": "MuseHost", "is_self": True}],
        "event": {"message": {"message_type": "text", "content": json.dumps({"text": "@_user_1 帮我查一下进度"})}},
    }

    # First @ from unbound peer -> fail-closed ignore + 1 owner DM notice via open_id
    assert rt.process_event(unbound_ev) == "ignore"
    assert len(called_turns) == 0
    assert len(sent) == 1
    assert sent[0]["chat_id"] == "ou_owner"
    assert sent[0]["receive_id_type"] == "open_id"
    assert "信任 ou_stranger01" in sent[0]["text"]

    # Second @ within 30m cooldown -> suppressed, no duplicate DM
    unbound_ev2 = dict(unbound_ev, seq=2, message_id="om_peer_2")
    assert rt.process_event(unbound_ev2) == "ignore"
    assert len(sent) == 1

    # Owner replies "信任 ou_stranger01" in DM -> hot-binds & persists 0600 trusted_peers.json
    trust_ev = {
        "seq": 3,
        "event_type": "im.message.receive_v1",
        "message_id": "om_owner_trust",
        "chat_id": "oc_owner_dm",
        "chat_type": "p2p",
        "sender_type": "user",
        "sender_open_id": "ou_owner",
        "mentions": [],
        "event": {"message": {"message_type": "text", "content": json.dumps({"text": "信任 ou_stranger01"})}},
    }
    assert rt.process_event(trust_ev) == "peer_bind"
    assert "ou_stranger01" in rt.peers
    assert rt.peers_file.is_file()
    assert (rt.peers_file.stat().st_mode & 0o777) == 0o600


def test_root_ingress_unbound_peer_sends_bind_card_once_and_team_card_ignore():
    notified: list[tuple] = []
    endpoint = SimpleNamespace(
        agent="codex",
        app_id="cli_test",
        chat_id="oc_group1",
        bindings={"codex": "ou_self"},
        app_bindings={},
    )
    runtime = SimpleNamespace(
        endpoint=endpoint,
        coordinator=SimpleNamespace(natural_collab=True),
        is_chat_authorized=lambda cid: cid == "oc_group1",
        unbound_peer_notifier=lambda owner, card, cid, poid, excerpt: notified.append((owner, card, cid, poid, excerpt)),
        ledger=SimpleNamespace(),
    )
    now = [500.0]
    ingress = RootIngress(runtime, {"ou_owner"}, clock=lambda: now[0])

    raw_event = {
        "header": {"app_id": "cli_test", "event_type": "im.message.receive_v1"},
        "event": {
            "sender": {"sender_type": "app", "sender_id": {"open_id": "ou_stranger01"}},
            "message": {
                "message_id": "om_peer_l2_1",
                "chat_id": "oc_group1",
                "chat_type": "group",
                "message_type": "text",
                "content": json.dumps({"text": "@_user_1 请协助排查"}),
                "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_self"}, "name": "Codex"}],
            },
        },
    }

    assert ingress._handle_natural_bot_message(raw_event) == "ignored"
    assert ingress.last_drop_reason == "ignored:unbound_peer"
    assert len(notified) == 1
    owner_oid, card, cid, poid, excerpt = notified[0]
    assert owner_oid == "ou_owner" and cid == "oc_group1" and poid == "ou_stranger01"
    assert card["header"]["template"] == "orange"
    btn_val = card["elements"][1]["actions"][0]["value"]
    assert btn_val["kind"] == "team_manager" and btn_val["action"] == "bind_discovered"

    # Repeat within cooldown -> suppressed
    assert ingress._handle_natural_bot_message(raw_event) == "ignored"
    assert len(notified) == 1

    # Verify TeamCardHandler handles ignore_unbound action cleanly
    handler = TeamCardHandler(runtime, "cli_test", bot_name="Codex")
    trig = SimpleNamespace(
        header=SimpleNamespace(app_id="cli_test"),
        event=SimpleNamespace(
            operator=SimpleNamespace(open_id="ou_owner"),
            action=SimpleNamespace(
                value={
                    "kind": "team_manager",
                    "action": "ignore_unbound",
                    "expected_user": "ou_owner",
                    "open_id": "ou_stranger01",
                    "display_name": "诗羽",
                    "chat_id": "oc_group1",
                }
            ),
        ),
    )
    resp = handler.handle_trigger(trig)
    assert resp.toast.type == "info"
    assert "诗羽" in resp.toast.content
