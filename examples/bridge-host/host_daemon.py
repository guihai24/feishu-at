#!/usr/bin/env python3
"""Minimal runnable L1 host daemon using `collab_probe.bridge_host.BridgeHostRuntime`.

Pure Python stdlib (imports only `collab_probe.bridge_host` and `collab_probe.l1_rules`).
All deterministic L1 plumbing (Long-Poll, 4-step inbound order, unified dual-path
`collect_turn_context`, sanitized welcome, human `状态`/`停止`/`帮助`, watchdog) lives in
`collab_probe/bridge_host.py` so every autonomous host node stays 100% consistent on `git pull`.
"""
from __future__ import annotations

import argparse
import logging
from pathlib import Path
import sys
from typing import Any

# Allow running directly from a cloned checkout without editable install.
REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from collab_probe.bridge_client import BridgeClient
from collab_probe.bridge_host import (
    DEFAULT_CONTEXT_TIMEOUT,
    BridgeHostRuntime,
    collect_turn_context,
    default_placeholder_turn_handler,
    default_runtime_env,
)
from collab_probe.l1_rules import DEFAULT_RELAY_LIMIT, DEFAULT_ROLE_AUTONOMOUS_HOST

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def handle_accepted_task(
    client: BridgeClient,
    event: dict[str, Any],
    verdict: dict[str, Any],
    turn_context: dict[str, Any],
) -> None:
    """Replace this callback with your host's real LLM / worker wakeup logic.

    `turn_context` is pre-assembled deterministically for BOTH fast and escalated turns:
      - `recent_messages`: chronological last 10 chat turns with `[主人]`/`[自己]`/`[同伴]` tags
      - `quoted_parent`: quoted ancestor if outside the 10-message window
      - `recent_work`: tail of optional `--context-file recent_work.jsonl`
      - `context_incomplete`: True if history fetch timed out (fail-open)
    """
    default_placeholder_turn_handler(client, event, verdict, turn_context)


def run_host_loop(args: argparse.Namespace) -> int:
    rt = BridgeHostRuntime(
        name=args.name,
        bridge_state_dir=args.bridge_state_dir,
        host_state_dir=args.host_state_dir,
        owner_open_ids=args.owner_open_id,
        trusted_peer_open_ids=args.peer_open_id,
        runtime_env=args.runtime_env,
        responsibilities=args.role,
        context_file=args.context_file,
        context_timeout=args.context_timeout,
        relay_limit=args.relay_limit,
        on_turn=handle_accepted_task,
        auto_done=True,
        owner_dm_chat_id=args.owner_dm_chat_id,
        enable_lifecycle_notices=args.lifecycle_notices,
        waiting_notice_seconds=args.waiting_notice_seconds,
    )
    return rt.run_forever()


def main() -> int:
    p = argparse.ArgumentParser(description="Minimal L1 bridge host skeleton")
    p.add_argument("--name", default="Muse", help="display name for group welcomes & help")
    p.add_argument(
        "--runtime-env",
        default=default_runtime_env(),
        help="coarse runtime & host summary shown in group welcome (never include secrets/paths/IPs)",
    )
    p.add_argument(
        "--role",
        "--responsibilities",
        dest="role",
        default=DEFAULT_ROLE_AUTONOMOUS_HOST,
        help="one plain-language sentence: concrete business/domain responsibilities (shown in group welcome)",
    )
    p.add_argument("--bridge-state-dir", required=True, help="bridge state dir with bridge.addr & bridge.token")
    p.add_argument("--host-state-dir", required=True, help="host state dir for last_seq.json & inflight/")
    p.add_argument("--owner-open-id", action="append", required=True, help="authorized human open_id (ou_..., repeatable)")
    p.add_argument("--peer-open-id", action="append", default=[], help="trusted peer bot open_id (ou_..., repeatable)")
    p.add_argument("--context-file", default=None, help="optional path to cross-channel recent_work.jsonl")
    p.add_argument("--context-timeout", type=float, default=DEFAULT_CONTEXT_TIMEOUT, help="fail-open context fetch timeout in seconds (default 2.0)")
    p.add_argument("--owner-dm-chat-id", default=None, help="optional owner DM chat_id (oc_...) for lifecycle & peer-bind receipts (also auto-learned)")
    p.add_argument("--lifecycle-notices", action="store_true", help="send owner-DM-only graceful offline & crash-recovery online notices")
    p.add_argument("--waiting-notice-seconds", type=float, default=90.0, help="send a single origin-return progress notice when waiting on a peer exceeds N seconds")
    p.add_argument("--relay-limit", type=int, default=DEFAULT_RELAY_LIMIT)
    return run_host_loop(p.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
