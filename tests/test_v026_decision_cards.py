"""Offline unit tests for feishu-at v0.2.6 Bridge generic decision cards & card.action.trigger."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from collab_probe.bridge import BridgeService, BridgeStore, BridgeTokenAuth, FeishuBridgeApi
from collab_probe.bridge_cards import build_decision_card, normalize_options
from collab_probe.bridge_host import BridgeHostRuntime


class _FakeCardApi(FeishuBridgeApi):
    def __init__(self) -> None:
        super().__init__("cli_test", "sec_test")
        self.sent: list[dict] = []

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        params=None,
        json_body=None,
        timeout: float = 15.0,
        allow_error_codes=frozenset(),
    ) -> dict:
        self.sent.append({"method": method, "path": path, "params": params, "body": json_body})
        return {"code": 0, "data": {"message_id": f"om_card_{len(self.sent)}"}}


def test_decision_card_builder_and_option_parsing():
    opts = normalize_options(["确认运行:primary", "先停:danger"])
    assert opts[0] == {"label": "确认运行", "value": "确认运行", "style": "primary"}
    assert opts[1] == {"label": "先停", "value": "先停", "style": "danger"}

    card = build_decision_card(
        card_id="bc_test1",
        title="是否启动云端隔离试跑？",
        body="仅绑 127.0.0.1，不开放公网。",
        options=opts,
    )
    assert card["config"]["wide_screen_mode"] is True
    assert card["header"]["title"]["content"] == "是否启动云端隔离试跑？"
    actions = card["elements"][1]["actions"]
    assert len(actions) == 2
    assert actions[0]["value"]["kind"] == "bridge_decision"
    assert actions[0]["value"]["card_id"] == "bc_test1"
    # Fallback text hint present in note element
    assert card["elements"][2]["tag"] == "note"


def test_bridge_send_card_callback_auth_single_use_and_host_consumption(tmp_path: Path):
    now = [1000.0]
    store = BridgeStore(tmp_path / "bridge.db", clock=lambda: now[0])
    auth = BridgeTokenAuth(tmp_path / "bridge.token")
    api = _FakeCardApi()
    svc = BridgeService(app_id="cli_test", store=store, api=api, auth=auth, bot_open_id="ou_self")

    # 1. Send decision card
    st, res = svc.handle_send_card(
        {
            "chat_id": "oc_owner_dm",
            "title": "是否运行 GOD",
            "body": "只绑 127.0.0.1，不开放公网。",
            "options": ["仍然运行 GOD:primary", "先停:danger"],
            "allowed_users": ["ou_owner"],
            "origin_message_id": "om_orig_1",
            "idempotency_key": "run-god-1",
            "ttl_seconds": 3600,
        }
    )
    assert st == 200 and res["ok"] is True and res["deduped"] is False
    card_id = res["card_id"]
    assert api.sent[-1]["body"]["msg_type"] == "interactive"

    # Duplicate send_card with same idempotency_key -> deduped
    st_dup, res_dup = svc.handle_send_card(
        {
            "chat_id": "oc_owner_dm",
            "title": "是否运行 GOD",
            "body": "只绑 127.0.0.1，不开放公网。",
            "options": ["仍然运行 GOD:primary", "先停:danger"],
            "allowed_users": ["ou_owner"],
            "origin_message_id": "om_orig_1",
            "idempotency_key": "run-god-1",
        }
    )
    assert st_dup == 200 and res_dup["deduped"] is True and len(api.sent) == 1

    # 2. Unauthorized user clicking button -> rejected with warning, card stays pending, 0 events emitted
    bad_click = SimpleNamespace(
        event=SimpleNamespace(
            operator=SimpleNamespace(open_id="ou_intruder"),
            action=SimpleNamespace(
                value={
                    "kind": "bridge_decision",
                    "card_id": card_id,
                    "option_value": "仍然运行 GOD",
                    "option_label": "仍然运行 GOD",
                }
            ),
        )
    )
    bad_resp = svc.handle_card_action(bad_click)
    assert bad_resp.toast.type == "warning"
    assert store.get_card(card_id)["state"] == "pending"
    assert store.list_events(since_id=0, limit=10)["events"] == []

    # 3. Authorized owner clicking button -> collapsed card returned immediately + event emitted to bridge_events
    good_click = SimpleNamespace(
        event=SimpleNamespace(
            operator=SimpleNamespace(open_id="ou_owner"),
            action=SimpleNamespace(
                value={
                    "kind": "bridge_decision",
                    "card_id": card_id,
                    "option_value": "仍然运行 GOD",
                    "option_label": "仍然运行 GOD",
                }
            ),
        )
    )
    good_resp = svc.handle_card_action(good_click)
    assert good_resp.toast.type == "success"
    assert "仍然运行 GOD" in good_resp.toast.content
    assert good_resp.card.data["header"]["template"] == "green"
    # Collapsed card has NO action buttons
    assert all(el.get("tag") != "action" for el in good_resp.card.data["elements"])
    assert store.get_card(card_id)["state"] == "resolved"

    # 4. Second click on same card -> info toast, no duplicate event emitted!
    dup_resp = svc.handle_card_action(good_click)
    assert dup_resp.toast.type == "info"
    evs = store.list_events(since_id=0, limit=10)["events"]
    assert len(evs) == 1
    assert evs[0]["event_type"] == "card.action.trigger"

    # 5. BridgeHostRuntime consumes the card.action.trigger event cleanly into on_turn
    turns: list[tuple] = []

    class _FakeHostClient:
        def health(self):
            return 200, {"ok": True, "app_id": "cli_test", "bot_open_id": "ou_self"}

        def list_messages(self, *args, **kwargs):
            return 200, {"ok": True, "items": []}

    rt = BridgeHostRuntime(
        name="Shiyu",
        client=_FakeHostClient(),
        host_state_dir=tmp_path / "host",
        owner_open_ids={"ou_owner"},
        trusted_peer_open_ids=set(),
        on_turn=lambda c, ev, v, ctx: turns.append((ev, v, ctx)),
    )
    assert rt.process_event(evs[0]) == "card_decision"
    assert len(turns) == 1
    assert turns[0][1]["text"] == "仍然运行 GOD"
    assert turns[0][2]["card_decision"]["card_id"] == card_id

    # 6. Programmatic text-fallback resolution via handle_resolve_card
    _, res2 = svc.handle_send_card(
        {
            "chat_id": "oc_owner_dm",
            "title": "第二张卡",
            "body": "文字兜底测试",
            "options": ["继续", "取消"],
            "allowed_users": ["ou_owner"],
            "idempotency_key": "card-text-fallback",
        }
    )
    st_r, r_data = svc.handle_resolve_card(res2["card_id"], {"chosen_label": "继续", "resolved_by": "ou_owner"})
    assert st_r == 200 and r_data["status"] == "resolved"
    assert store.get_card(res2["card_id"])["resolution"] == "text_fallback"

    store.close()
