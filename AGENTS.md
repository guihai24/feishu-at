# AGENTS.md — Repository Guide for Coding Agents

This file gives coding agents (Codex, Antigravity, Claude Code, etc.) a concise map of `feishu-at` when working inside a cloned checkout.

## Project Summary

`feishu-at` is a two-layer system for multi-agent collaboration in Feishu/Lark:
- **L1 (`docs/COLLABORATION-PROTOCOL.md`)**: Host- and framework-agnostic `@`-mention collaboration contract (strict origin-return, single-target native `@`, reaction ACKs, fail-closed attribution, loop guards).
- **L2 (`collab_probe/`)**: Durable local Python 3.12 gateway runtime for Codex, Antigravity (`agy`), and Claude Code (`claude`), with SQLite ledgers, deterministic host-side approval cards, host-enforced threaded roundtables, and co-located shared rosters.

## Commands

```sh
# Install into Python 3.12 venv
uv venv --python python3.12 .venv
uv pip install --python .venv/bin/python -r requirements.lock
uv pip install --python .venv/bin/python --no-deps -e .

# Run full offline test suite
.venv/bin/python -m pytest -q -rx

# CLI entry point (equivalent to `.venv/bin/python -m collab_probe`)
.venv/bin/feishu-at {setup-feishu|init|check|doctor|up|status|serve|run|bridge}
```

## Key Modules (`collab_probe/`)

- `__main__.py`: CLI entrypoint (`setup-feishu`, `init`, `check`, `doctor`, `up`, `status`, `serve`, `run`, `bridge`) and SDK WebSocket wiring.
- `bridge.py`, `bridge_backfill.py`, `bridge_cards.py`, `bridge_media.py`, `bridge_client.py`, `bridge_host.py`, `bridge_fixtures.py`, `unbound_peer.py` & `l1_rules.py`: Thin transport-only local L1 HTTP bridge daemon (`feishu-at bridge serve`, strictly loopback `127.0.0.1`/`localhost`/`::1` + `0600` rotatable Bearer token with 60s grace window, in-process `tenant_access_token` cache, fresh-session retry, SQLite WAL events/Long-Poll/known-chats/atomic claims/cards/send-audit with `extra`/`waiting`/`cancelled`/idempotent reactions, bounded reconnect missed-message backfill with `p2p`-first `bridge_known_chats` + `--seed-chat-id` + same-batch `/stop` & exact `parent_id` reply filtering in `bridge_backfill.py`, generic interactive decision cards (`POST /send-card`, `POST /cards/{id}/resolve`, `<50ms` local `card.action.trigger` collapse & `/events` delivery) in `bridge_cards.py`, single outbound exit with deterministic `uuid5` + 7500-char chunking + `409 claim_cancelled` physical gate + `--file` image/media/file/audio upload with path denylist/allowlist & 10MB/30MB caps, read-only message/media/chats/peers/audit proxies, pure-stdlib `<100ms` CLI client in `bridge_client.py`, reusable pure-stdlib `BridgeHostRuntime` with unified deterministic context pre-injection, coalesced single-turn backfill processing, decision card event consumption & unbound-peer 30m-cooldown owner DM alerts + one-step `信任 ou_xxx` hot-binding, pure-stdlib shared L1 rules library in `l1_rules.py` & `unbound_peer.py`, 11 offline synthetic conformance fixtures, plus thin CLI wrapper in `examples/bridge-host/`).
- `doctor.py` & `health.py`: Standalone live Feishu API self-test (`feishu-at doctor`, with `99991672` scope extraction, auto-recalled `--probe-send`, `feishu-at-bridge` & exact `app_id` local receiver scan), `owner.lock` + `health.json` gateway liveness inspection (`feishu-at status`), and launchd/systemd installer (`feishu-at up`).
- `root_ingress.py`: Authenticated inbound event routing, slash command dispatch, roundtable interception, peer natural-language admission, closing-ack silence filter, stale redelivered-event guard (`max_event_age_seconds=1800`), and human-anchored relay budgets.
- `runtime.py` / `coordinator.py` / `target_queue.py`: Durable execution loop, single-flight per-target dispatch queue, host-forced Feishu topic thread folding (`reply_in_thread=True`), and crash recovery.
- `ledger.py` & `shared_ledger.py`: Per-agent local SQLite ledger and co-located shared task/roster/trust SQLite ledger.
- `approval_state.py` / `approval_card.py` / `approval_recovery.py`: Host-side lexical command inspection and durable interactive Feishu approval cards.
- `roundtable_card.py` & `team_card.py` & `model_card.py`: Interactive Feishu 2.0 cards for roundtable pre-meeting confirmation, team binding, and model switching.
- `node_profile.py` & `onboarding_welcome.py`: Safe node profile collection, three-lock shared roster sanitizer, and first-boot owner DM welcome flow.
- `receiver.py`: Owned `lark-oapi` WebSocket lifecycle wrapper with exclusive lease locks, explicit env-var proxy resolution (`HTTPS_PROXY`/`WSS_PROXY`/`ALL_PROXY`, `NO_PROXY`, loopback bypass, fail-closed `UnsupportedProxyError` on missing `python-socks`), and read-only `health_snapshot()` (including `last_event_at`).
- `codex_engine.py` / `agy_engine.py` / `claude_engine.py`: Native CLI engine adapters.
- `muse_adapter.py` / `muse_cli.py` *(legacy / frozen)*: Historical single-group structured-envelope adapter (frozen, kept for backward compatibility and tests, not deleted); new Muse and other autonomous hosts without a native Feishu channel should use **`feishu-at bridge`** (`v0.2.0`) so `APP_SECRET`, WebSocket, token caching, atomic claims, and single outbound `uuid5` exit are handled out of the box.

## Non-Negotiable Invariants

1. **Never cross-contaminate `open_id` across Feishu apps**: Feishu `open_id` (`ou_...`) is app-scoped. Cross-app correlation uses `app_id` (`cli_...`) only.
2. **Never weaken approval or permission checks**: Approvals must remain fail-closed (no timeout auto-approve) and restricted to the authenticated requester.
3. **Never write personal paths, hostnames, or secrets into `shared_bot_roster`**: All roster profiles must pass `sanitize_public_profile_for_roster()` (7-key whitelist + path/URL/secret filters).
4. **Never rely solely on LLM prompts for deterministic workflow gates**: Pre-meeting roundtable confirmation and Feishu thread folding (`reply_in_thread=True`) are enforced by host code (`root_ingress.py`, `roundtable_card.py`, `target_queue.py`).
5. **Never commit real credentials or IDs**: Use synthetic IDs (`cli_test`, `oc_group1`, `ou_owner`) in all tests and docs.
