#!/usr/bin/env python3
"""Minimal runnable L1 host daemon skeleton for `feishu-at bridge` (e.g. Meta Muse).

Pure Python stdlib (imports only `collab_probe.bridge_client` and `collab_probe.l1_rules`).
Demonstrates the canonical v0.2.1 contract out of the box:
  1. Long-Poll `GET /events?since_id=&wait_seconds=25` with persisted `last_seq`
  2. Strict 4-step inbound order (`stale`/auth -> silence/stop/budget -> atomic claim -> OK)
  3. 4-element `im.chat.member.bot.added_v1` group welcome with 30-min chat-scoped dedupe
  4. Short-utterance human stop -> `cancel-claims` + single non-@ group confirmation
  5. Group relay budget tracking (only counting Bot messages with native `@`)
  6. 180s stale `open/escalated` watchdog (skipping `waiting`) + expired `waiting` check
"""
from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
import signal
import sys
import time
from typing import Any

# Allow running directly from a cloned checkout without editable install.
REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from collections import deque
import platform as _platform
from collab_probe.bridge_client import BridgeClient
from collab_probe.l1_rules import (
    DEFAULT_RELAY_LIMIT,
    DEFAULT_ROLE_AUTONOMOUS_HOST,
    bot_welcome_idempotency_key,
    build_group_welcome_text,
    build_help_text,
    evaluate_inbound_event,
    extract_event_text,
    format_human_status_reply,
    truncate_head_tail,
)

# Verdicts that never create a claim (so `/audit` cannot show them) but explain "why no reply".
_REMEMBERED_IGNORE_REASONS = {"untrusted_peer_bot", "untrusted_human", "stale_event"}
_DEFAULT_CONTEXT_TIMEOUT = 2.0


def _default_runtime_env() -> str:
    sys_name = _platform.system()
    if sys_name == "Darwin":
        return "自主宿主 · macOS 本地"
    if sys_name == "Linux":
        return "自主宿主 · Linux 环境"
    return f"自主宿主 · {sys_name or '本机'}"


def _extract_rest_message_text(item: dict[str, Any]) -> str:
    """Extract clean readable text from a Feishu REST `/im/v1/messages` item."""
    msg_type = str(item.get("msg_type") or item.get("message_type") or "").strip()
    body = item.get("body") if isinstance(item.get("body"), dict) else {}
    raw_content = body.get("content") if isinstance(body, dict) else item.get("content")
    if not isinstance(raw_content, str) or not raw_content.strip():
        return ""
    fake_ev = {"event": {"message": {"message_type": msg_type, "content": raw_content}}}
    return extract_event_text(fake_ev)


def _sender_role_tag(
    sender_type: str,
    sender_id: str,
    *,
    owners: set[str],
    bot_app_id: str | None = None,
    bot_open_id: str | None = None,
) -> str:
    stype = (sender_type or "").strip().lower()
    sid = (sender_id or "").strip()
    if stype in {"app", "bot"}:
        if (bot_app_id and sid == bot_app_id) or (bot_open_id and sid == bot_open_id):
            return "[自己]"
        return "[同伴]"
    if stype == "user":
        return "[主人]" if sid in owners else "[用户]"
    return "[消息]"


def _read_recent_work(context_file: str | Path | None, *, max_items: int = 10) -> list[dict[str, Any]]:
    """Read tail lines of optional cross-channel `recent_work.jsonl` (fail-open, <5ms)."""
    if not context_file:
        return []
    path = Path(context_file).expanduser()
    if not path.is_file():
        return []
    items: list[dict[str, Any]] = []
    try:
        for line in path.read_text(encoding="utf-8").splitlines()[-max_items:]:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                if isinstance(obj, dict):
                    items.append(obj)
            except Exception:
                continue
    except Exception as exc:
        logger.debug("recent_work read skipped: %s", exc)
    return items


def collect_turn_context(
    client: BridgeClient,
    event: dict[str, Any],
    *,
    owners: set[str],
    bot_app_id: str | None = None,
    bot_open_id: str | None = None,
    fallback_buffer: list[dict[str, Any]] | None = None,
    context_file: str | Path | None = None,
    page_size: int = 10,
    timeout: float = _DEFAULT_CONTEXT_TIMEOUT,
) -> dict[str, Any]:
    """Deterministically assemble same-channel + quoted-parent + cross-channel context BEFORE waking a worker.

    Design invariants (v0.2.2):
      1. Runs AFTER `OK` reaction so history fetching never delays the early ACK signal.
      2. Prefers Bridge `GET /messages?page_size=10` (sees full group context), falling back to
         in-memory buffer only if the live fetch fails or times out.
      3. Tags every message with sender role (`[主人]`/`[自己]`/`[同伴]`/`[用户]`), filters empty
         noise, and uses `truncate_head_tail()` so closing questions are NEVER sliced off.
      4. Strictly fail-open under `timeout` seconds: on any error, sets `context_incomplete=True`
         and still wakes the worker so it can ask cautiously rather than hang or guess.
    """
    chat_id = str(event.get("chat_id") or "")
    raw_msg = ((event.get("raw") or {}).get("event") or {}).get("message") or {}
    parent_id = str(raw_msg.get("parent_id") or "").strip() if isinstance(raw_msg, dict) else ""

    recent_messages: list[dict[str, Any]] = []
    seen_mids: set[str] = set()
    context_incomplete = False
    source = "empty"

    try:
        status, data = client.list_messages(chat_id=chat_id, page_size=page_size, timeout=timeout)
        if status == 200 and data.get("ok"):
            items = list(data.get("items") or [])
            # Feishu ByCreateTimeDesc returns newest-first -> reverse to chronological order.
            for item in reversed(items):
                if not isinstance(item, dict):
                    continue
                mid = str(item.get("message_id") or "").strip()
                text = _extract_rest_message_text(item)
                if not text:
                    continue
                sender = item.get("sender") if isinstance(item.get("sender"), dict) else {}
                role_tag = _sender_role_tag(
                    str(sender.get("sender_type") or ""),
                    str(sender.get("id") or ""),
                    owners=owners,
                    bot_app_id=bot_app_id,
                    bot_open_id=bot_open_id,
                )
                recent_messages.append({
                    "role": role_tag,
                    "message_id": mid,
                    "text": truncate_head_tail(text),
                })
                if mid:
                    seen_mids.add(mid)
            source = "bridge_api"
        else:
            context_incomplete = True
    except Exception as exc:
        logger.warning("context list_messages failed (fail-open): %s", exc)
        context_incomplete = True

    if context_incomplete and fallback_buffer:
        for item in fallback_buffer[-page_size:]:
            recent_messages.append(dict(item))
            if item.get("message_id"):
                seen_mids.add(str(item["message_id"]))
        source = "fallback_buffer"

    quoted_parent: dict[str, Any] | None = None
    if parent_id and parent_id not in seen_mids:
        try:
            ps, pdata = client.get_message(parent_id, timeout=timeout)
            if ps == 200 and pdata.get("ok"):
                pmsg = pdata.get("message") if isinstance(pdata.get("message"), dict) else {}
                ptext = _extract_rest_message_text(pmsg)
                if ptext:
                    quoted_parent = {"message_id": parent_id, "text": truncate_head_tail(ptext)}
            else:
                context_incomplete = True
        except Exception as exc:
            logger.warning("context get_message(parent_id) failed (fail-open): %s", exc)
            context_incomplete = True

    return {
        "recent_messages": recent_messages,
        "quoted_parent": quoted_parent,
        "recent_work": _read_recent_work(context_file),
        "context_incomplete": context_incomplete,
        "source": source,
    }

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("bridge_host")


def _load_last_seq(path: Path) -> int:
    if not path.is_file():
        return 0
    try:
        return int(json.loads(path.read_text(encoding="utf-8")).get("last_seq", 0))
    except Exception:
        return 0


def _save_last_seq(path: Path, seq: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"last_seq": int(seq)}), encoding="utf-8")
    os.replace(tmp, path)


def handle_accepted_task(
    client: BridgeClient,
    event: dict[str, Any],
    verdict: dict[str, Any],
    *,
    inflight_dir: Path,
    turn_context: dict[str, Any] | None = None,
) -> None:
    """Replace this function with your host's LLM turn / worker wakeup logic.

    `turn_context` is pre-assembled deterministically by `collect_turn_context()` BEFORE waking
    your worker (`recent_messages`, `quoted_parent`, `recent_work`, `context_incomplete`).
    Inject it directly into your worker's initial prompt/payload so short follow-ups (e.g.
    "再加上 X 和 Y") never suffer turn amnesia.

    Tips for real autonomous hosts (e.g. Meta Muse):
      - Write `inflight_dir / f"{message_id}.json"` before waking your worker and remove it on exit,
        so the 180s watchdog will never double-wake an active worker.
      - When delegating to a peer Bot, pass `--claim-id <human_origin_mid>` on `POST /send` and then
        call `client.wait_claim(human_origin_mid, waiting_for="peer:<ou>", extra={"dispatched_chat_id": group_id})`.
      - When delivering the final answer, pass `origin_message_id=human_origin_mid` on `POST /send`
        (auto-completes the claim and deduplicates via deterministic `uuid5`).
    """
    _ = turn_context  # Pass into your real worker prompt/payload
    mid = str(event["message_id"])
    chat_id = str(event["chat_id"])
    mention = verdict["extra"].get("reply_mention_user_id")
    # Plain-language placeholder: replace this whole function with your real host turn.
    reply_text = "收到了，我在。飞书通道已经连通，接上主模型后就能直接帮你处理任务。"
    client.send(
        chat_id=chat_id,
        text=reply_text,
        reply_to_message_id=mid,
        origin_message_id=mid,
        mention_user_id=mention,
        owner="bridge-host-example",
    )
    try:
        client.react(message_id=mid, emoji_type="DONE")  # OK -> DONE closes the visible progress trail
    except Exception as exc:  # reactions never block the task
        logger.debug("DONE reaction skipped: %s", exc)


def run_host_loop(args: argparse.Namespace) -> int:
    host_state = Path(args.host_state_dir).expanduser().resolve()
    host_state.mkdir(parents=True, exist_ok=True, mode=0o700)
    inflight_dir = host_state / "inflight"
    inflight_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    seq_file = host_state / "last_seq.json"

    owners = {x.strip() for x in (args.owner_open_id or []) if x.strip()}
    peers = {x.strip() for x in (args.peer_open_id or []) if x.strip()}
    if not owners:
        raise ValueError("at least one --owner-open-id (ou_...) is required")

    client = BridgeClient(state_dir=args.bridge_state_dir)
    last_seq = _load_last_seq(seq_file)
    # Per-group in-memory relay counter (authoritatively synced with human anchors)
    relay_used: dict[str, int] = {}
    relay_notified: dict[str, bool] = {}
    recent_decisions: deque[dict[str, Any]] = deque(maxlen=20)
    fallback_buffers: dict[str, deque[dict[str, Any]]] = {}
    h_status, h_payload = client.health()
    bot_app_id = str(h_payload.get("app_id") or "") if h_status == 200 else None
    bot_open_id = str(h_payload.get("bot_open_id") or "") if h_status == 200 else None
    last_watchdog_at = 0.0
    stopping = False

    def _stop(*_: Any) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    logger.info("bridge-host started name=%s last_seq=%s bridge=%s", args.name, last_seq, client.base_url)

    try:
        while not stopping:
            try:
                status, page = client.events(since_id=last_seq, limit=50, wait_seconds=25.0)
            except Exception as exc:
                logger.warning("long-poll error: %s (retrying in 3s)", exc)
                time.sleep(3.0)
                continue

            if status != 200:
                logger.warning("bridge /events returned HTTP %s: %s", status, page)
                time.sleep(3.0)
                continue

            if page.get("truncated"):
                logger.warning("event log truncated (oldest_seq=%s > since_id=%s); inspect GET /messages if catch-up needed", page.get("oldest_seq"), last_seq)

            for ev in page.get("events") or []:
                seq = int(ev["seq"])
                ev_type = str(ev.get("event_type") or "")
                chat_id = str(ev.get("chat_id") or "")

                # 1. Group join 4-element welcome (30-min chat-scoped dedupe)
                if ev_type == "im.chat.member.bot.added_v1" and chat_id:
                    h_names: list[str] = []
                    pc, pd = client.list_chat_peers(chat_id=chat_id, page_size=50, max_pages=1)
                    if pc == 200 and pd.get("ok"):
                        h_names = [
                            str(b.get("display_name") or "")
                            for b in (pd.get("discovered_bots") or [])
                            if isinstance(b, dict)
                        ]
                    welcome = build_group_welcome_text(
                        args.name,
                        discovered_bot_names=h_names,
                        runtime_env=args.runtime_env,
                        responsibilities=args.role,
                    )
                    client.send(
                        chat_id=chat_id,
                        text=welcome,
                        idempotency_key=bot_welcome_idempotency_key(chat_id),
                        owner="bridge-host-example",
                    )
                    last_seq = seq
                    _save_last_seq(seq_file, last_seq)
                    continue

                # 2. Maintain per-group human-anchored relay budget (only Bot messages with native `@`)
                if ev_type == "im.message.receive_v1" and ev.get("chat_type") == "group" and chat_id:
                    stype = str(ev.get("sender_type") or "").lower()
                    if stype == "user" and str(ev.get("sender_open_id") or "") in owners:
                        relay_used[chat_id] = 0
                        relay_notified[chat_id] = False
                    elif stype in {"app", "bot"} and (ev.get("mentions") or []):
                        relay_used[chat_id] = relay_used.get(chat_id, 0) + 1

                # 3. Run canonical 4-step L1 evaluation BEFORE any OK reaction
                verdict = evaluate_inbound_event(
                    ev,
                    owner_open_ids=owners,
                    trusted_peer_open_ids=peers,
                    relay_used=relay_used.get(chat_id, 0),
                    relay_limit=args.relay_limit,
                )
                mid = str(ev.get("message_id") or "")
                act = verdict["action"]

                if act == "ignore" and verdict["reason"] in _REMEMBERED_IGNORE_REASONS:
                    recent_decisions.append({"reason": verdict["reason"], "at": time.time()})
                elif act == "status" and mid and chat_id:
                    client.claim(message_id=mid, decision="fast", owner="bridge-host", reason="human_status", extra=verdict["extra"])
                    _, health = client.health()
                    _, audit = client.audit(minutes=60.0, relay_limit=args.relay_limit)
                    client.send(
                        chat_id=chat_id,
                        text=format_human_status_reply(health, audit, recent_decisions=list(recent_decisions)),
                        reply_to_message_id=mid,
                        origin_message_id=mid,
                        mention_user_id=verdict["extra"].get("reply_mention_user_id"),
                        owner="bridge-host",
                    )
                elif act == "stop" and chat_id:
                    _, cancel_res = client.cancel_claims(chat_id=chat_id, owner="bridge-host", reason="human_stop")
                    cnt = cancel_res.get("cancelled_count", 0)
                    done = f"好的，已停下手头的任务（取消了 {cnt} 项未完成的工作）。需要继续时重新 @我 即可。" if cnt else "好的，我这边目前没有在跑的任务。"
                    client.send(
                        chat_id=chat_id,
                        text=done,
                        reply_to_message_id=mid or None,
                        idempotency_key=f"stop-ack:{mid or seq}",
                        owner="bridge-host",
                    )
                elif act == "help" and mid and chat_id:
                    client.claim(message_id=mid, decision="fast", owner="bridge-host", reason="human_help", extra=verdict["extra"])
                    client.send(
                        chat_id=chat_id,
                        text=build_help_text(args.name, relay_limit=args.relay_limit),
                        reply_to_message_id=mid,
                        origin_message_id=mid,
                        mention_user_id=verdict["extra"].get("reply_mention_user_id"),
                        owner="bridge-host",
                    )
                elif act in {"silent", "blocked"} and mid:
                    # Strictly NO OK / Typing reaction on silent or blocked!
                    client.claim(
                        message_id=mid,
                        decision=verdict["claim_decision"],
                        owner="bridge-host",
                        reason=verdict["reason"],
                        extra=verdict["extra"],
                    )
                    if act == "blocked" and chat_id and not relay_notified.get(chat_id):
                        relay_notified[chat_id] = True
                        client.send(
                            chat_id=chat_id,
                            text=f"这一轮机器人之间的自动接力已达 {args.relay_limit} 次上限，为防止刷屏先暂停了。想继续的话，直接回复一句话或重新 @我 即可。（无需回复）",
                            idempotency_key=f"relay-cap:{chat_id}:{mid}",
                            owner="bridge-host",
                        )
                elif act == "accept" and mid:
                    c_code, _ = client.claim(
                        message_id=mid,
                        decision=verdict["claim_decision"],
                        owner="bridge-host",
                        reason=verdict["reason"],
                        extra=verdict["extra"],
                    )
                    if c_code == 201:
                        # Strictly post OK BEFORE fetching context so early ACK is never delayed.
                        if verdict["should_react_ok"]:
                            client.react(message_id=mid, emoji_type="OK")
                        buf = fallback_buffers.setdefault(chat_id, deque(maxlen=20))
                        turn_ctx = collect_turn_context(
                            client,
                            ev,
                            owners=owners,
                            bot_app_id=bot_app_id,
                            bot_open_id=bot_open_id,
                            fallback_buffer=list(buf),
                            context_file=args.context_file,
                            timeout=args.context_timeout,
                        )
                        buf.append({
                            "role": _sender_role_tag(
                                str(ev.get("sender_type") or ""),
                                str(ev.get("sender_open_id") or ""),
                                owners=owners,
                                bot_app_id=bot_app_id,
                                bot_open_id=bot_open_id,
                            ),
                            "message_id": mid,
                            "text": truncate_head_tail(verdict["text"]),
                        })
                        handle_accepted_task(client, ev, verdict, inflight_dir=inflight_dir, turn_context=turn_ctx)

                last_seq = seq
                _save_last_seq(seq_file, last_seq)

            # 4. Periodic watchdog every 60s (180s open/escalated + expired waiting)
            now = time.monotonic()
            if now - last_watchdog_at >= 60.0:
                last_watchdog_at = now
                sc, sd = client.list_claims(state="open", decision="escalated", stale_seconds=180)
                if sc == 200:
                    for cl in sd.get("claims") or []:
                        cmid = cl["message_id"]
                        if not (inflight_dir / f"{cmid}.json").exists():
                            logger.warning("stale escalated claim detected (no inflight worker): %s", cmid)
                wc, wd = client.list_claims(state="waiting", expired=True)
                if wc == 200:
                    for cl in wd.get("claims") or []:
                        logger.warning("expired waiting claim detected (check GET /messages before retry): %s", cl["message_id"])
    finally:
        client.close()
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description="Minimal L1 bridge host skeleton")
    p.add_argument("--name", default="Muse", help="display name for group welcomes & help")
    p.add_argument("--runtime-env", default=_default_runtime_env(), help="coarse runtime & host summary shown in group welcome (e.g. 'Muse · 云端沙盒', never include secrets/paths/IPs)")
    p.add_argument("--role", "--responsibilities", dest="role", default=DEFAULT_ROLE_AUTONOMOUS_HOST, help="one plain-language sentence: concrete business/domain responsibilities (shown in group welcome)")
    p.add_argument("--context-file", default=None, help="optional path to cross-channel recent_work.jsonl injected into accepted turns")
    p.add_argument("--context-timeout", type=float, default=_DEFAULT_CONTEXT_TIMEOUT, help="max seconds for fail-open GET /messages context pre-fetch (default 2.0)")
    p.add_argument("--bridge-state-dir", required=True, help="bridge state dir with bridge.addr & bridge.token")
    p.add_argument("--host-state-dir", required=True, help="host state dir for last_seq.json & inflight/")
    p.add_argument("--owner-open-id", action="append", required=True, help="authorized human open_id (ou_..., repeatable)")
    p.add_argument("--peer-open-id", action="append", default=[], help="trusted peer bot open_id (ou_..., repeatable)")
    p.add_argument("--relay-limit", type=int, default=DEFAULT_RELAY_LIMIT)
    return run_host_loop(p.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
