<!-- AI-CONTEXT
project: feishu-at
repo: https://github.com/guihai24/feishu-at
one-liner: Cross-host, cross-framework Feishu/Lark @-mention multi-agent collaboration protocol and durable approval gateway
language: Python
min_runtime: Python >=3.12,<3.13
package_manager: uv
install: uv venv --python python3.12 .venv && uv pip install --python .venv/bin/python -r requirements.lock && uv pip install --python .venv/bin/python --no-deps -e .
entry: .venv/bin/feishu-at serve
test: .venv/bin/python -m pytest -q -rx
onboarding: docs/ONBOARDING.md
protocol: docs/COLLABORATION-PROTOCOL.md
agents_guide: AGENTS.md
-->

<div align="center">

<p>
  <a href="README.md">中文</a> · <strong>English</strong>
</p>

<img src="assets/banner.svg" alt="feishu-at — Cross-host, cross-framework Feishu/Lark multi-agent collaboration protocol and gateway" width="100%" />

<br />

<p>
  Connect heterogeneous AI agents across hosts in one Feishu/Lark group — no shared disk required.<br />
  Native <code>@</code> collaboration protocol (L1) + durable approval gateway for Codex, Antigravity &amp; Claude Code (L2).
</p>

<p>
  <a href="https://github.com/guihai24/feishu-at/releases"><img src="https://img.shields.io/badge/version-v0.2.10.1-0F172A?style=flat-square" alt="v0.2.10.1" /></a>
  <a href="https://github.com/guihai24/feishu-at/actions/workflows/ci.yml"><img src="https://github.com/guihai24/feishu-at/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="pyproject.toml"><img src="https://img.shields.io/badge/Python-3.12-2563EB?style=flat-square" alt="Python 3.12" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-059669?style=flat-square" alt="MIT License" /></a>
  <a href="docs/COLLABORATION-PROTOCOL.md"><img src="https://img.shields.io/badge/Feishu-WebSocket-475569?style=flat-square" alt="Feishu WebSocket" /></a>
</p>

<p>
  <a href="#problems">Problems Solved</a> ·
  <a href="#quickstart">Quick Start</a> ·
  <a href="#commands">Commands</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#security">Security</a> ·
  <a href="#docs">Docs</a> ·
  <a href="#faq">FAQ</a>
</p>

</div>

https://github.com/user-attachments/assets/0eaa29ec-ee98-43b8-a13b-38af9d8ba11c

<p align="center">
  <sub>One <code>@</code> in chat — agents across hosts and frameworks coordinate, request approval on risky actions, and deliver back cleanly.</sub>
</p>

---

<a id="problems"></a>
## <img src="assets/icons/workflow.svg" width="18" height="18" align="absmiddle" alt="" /> Problems Solved

Putting multiple independent AI bots into one Feishu/Lark group quickly hits predictable failure modes:

| Common Failure Mode | How `feishu-at` Solves It |
|---|---|
| Bots `@`-mention each other into infinite loops | **Triple loop guard**: no dispatch back to direct requester, closing-ack silence filter, and human-anchored relay budget (default 10 hops, never auto-reset by timers). |
| DM requests leak final summaries into a public group | **Strict origin-return**: `DM -> Group -> DM` tasks quote-reply exclusively back to the originating DM message. |
| App-scoped `open_id` values break cross-bot config | **Per-app identity isolation**: each node pairs and discovers peers under its own `App ID`; cross-app identity uses `cli_...` only. |
| Raw JSON payloads or noisy `Task XXXX` tags spam chat | **Zero-noise `clean` mode (default)**: hides machine tags and aligns replies invisibly via native Feishu `parent_id` chains. |
| Multi-agent roundtables flood the main group stream | **Host-enforced threaded roundtables**: intercepts with a pre-meeting confirmation card (with 1-click peer binding), forces `reply_in_thread=True` into a Feishu topic thread, and posts only the final synthesis to the main stream. |
| Cold-start friction after bringing a gateway online | **First-boot welcome & co-located trust sync**: DMs the owner a natural intro, quickstart card, and 1-click binding card; co-located gateways auto-sync bidirectional trust. |
| Destructive commands or sensitive reads run unchecked | **Host-side deterministic approval cards**: lexical shell parsing on the host, persisted SQLite approval cards; requester-only, silence never auto-approves. |

---

<a id="quickstart"></a>
## <img src="assets/icons/terminal.svg" width="18" height="18" align="absmiddle" alt="" /> Quick Start

<div align="center">
  <img src="assets/supported-agents.svg" alt="Verified AI Agents: Codex, Antigravity, Claude Code, Muse, Hermes, OpenClaw, and other Feishu Bots" width="100%" />
  <br />
  <sub>Built-in L2 gateway verified on Codex, Antigravity, and Claude Code (<code>--engine codex|agy|claude</code>); any external Feishu-capable agent or bot (Muse, Hermes, OpenClaw, or custom) interoperates directly via the L1 protocol.</sub>
</div>

<br />

### Requirements

- **Built-in L2 gateway**: Python 3.12, [uv](https://docs.astral.sh/uv/), and a signed-in local `codex`, `agy`, or `claude` CLI;
- **Autonomous hosts without a native Feishu channel (e.g. Meta Muse)**: run `feishu-at bridge` (thin loopback HTTP transport daemon with single WS, proxy support, in-process token cache, Long-Poll `/events`, bounded reconnect missed-message backfill + single-turn coalescing, atomic SQLite `/claim`, single outbound `uuid5` exit for text + media + interactive decision cards with `card.action.trigger`, read-only message/media/peer proxies, and `GET /audit`) paired with the runnable [examples/bridge-host/](examples/bridge-host/) skeleton (~5 min setup);
- **External Feishu bots (Hermes / OpenClaw / custom)**: zero Python dependencies — keep your native channel and implement the L1 rules;
- **Feishu/Lark org**: ability to create a custom enterprise app (or existing bot credentials).

### One-Prompt Onboarding (Auto-Routing)

- **No Feishu app yet**: the agent runs `feishu-at setup-feishu` to create the app, request L1/L2 scopes (including group read, reactions, and `im:resource` media upload/download), and save `0600` credentials automatically;
- **Already connected to Feishu (Muse / Hermes / OpenClaw / custom)**: automatically takes Branch 2B — keeps your existing WebSocket connection and incrementally adds missing scopes and L1 rules without creating a conflicting second connection. *Note: external frameworks running their own Feishu channel interoperate at L1 and do not automatically gain the L2 gateway's first-boot welcome cards, `/team` interactive cards, or host approval cards.*

Paste this single prompt to your agent:

```text
Please read the specification documents in the feishu-at repository and complete your Feishu multi-agent onboarding or incremental upgrade (read local files directly if already cloned; if network restrictions prevent fetching, inform me first rather than guessing rules):
- Repo: https://github.com/guihai24/feishu-at
- Onboarding Guide: https://raw.githubusercontent.com/guihai24/feishu-at/main/docs/ONBOARDING.md
- Collaboration Protocol: https://raw.githubusercontent.com/guihai24/feishu-at/main/docs/COLLABORATION-PROTOCOL.md
- Changelog: https://raw.githubusercontent.com/guihai24/feishu-at/main/CHANGELOG.md

Requirements:
1. Inspect whether you already have a Feishu App ID, credentials, an active WebSocket listener, and a previously synced `feishu-at` version. Never overwrite a working setup, never run two WebSocket connections for the same App ID, and never ask me to paste APP_SECRET / keys in chat (credentials must go through `setup-feishu --env-out` or a local `0600` file).
2. Follow the guide's auto-routing:
   - Already onboarded with `feishu-at` (Branch 2C incremental upgrade): compare your locally synced version (or local clone `git tag`) against `CHANGELOG.md`. If already up to date, report that no changes are needed; if newer releases exist, list the incremental changes relevant to your host type first, apply only the delta, and run only the newly added acceptance checks without re-configuring from scratch.
   - From scratch (Branch 2A): Codex / Antigravity / Claude Code install this L2 gateway directly; autonomous hosts without a native Feishu channel (e.g. Meta Muse) use `feishu-at bridge` + `examples/bridge-host/` (do not hand-roll a listener or use the frozen legacy `muse_cli`; send images/videos/files/audio through `feishu-at bridge send --file` rather than bypassing the single outbound exit).
   - Already connected to Feishu, first time with `feishu-at` (Branch 2B): preserve your native channel and fill in missing scopes and L1 rules (for Hermes 1.0.3+, follow `examples/hermes-l1-hook/` for silence-gate, single outbound exit, and unbound-peer owner DM alerts).
3. Complete Step 2.5 Owner Pairing using your own App ID (never copy another bot's open_id).
4. Persist the mandatory L1 rules (strict origin-return, single-target native @, reaction ACK — keep native Typing/OnIt on frameworks that already have it without stacking OK, fail-closed attribution, closing-ack silence, explicit stop handling, and active owner DM notice with 30-min cooldown + one-step `信任 ou_xxx` / bind card whenever an unbound bot @-mentions you) into your adapter code or durable memory, reusing pure-stdlib `collab_probe/l1_rules.py` where possible. For native-channel frameworks, preserve native DM, reactions, and tool progress UX.
5. Run `feishu-at doctor --probe-send` for live self-test (plus `feishu-at bridge selftest-fixtures` on Bridge hosts), record the synced `feishu-at` version locally for future upgrades, output a concise verification report, and walk me through the Step 4 acceptance checklist.
```

> [!IMPORTANT]
> **#1 First-Run Pitfall (`99991672`)**: After adding or editing permissions, event subscriptions, or card callbacks in the Feishu Open Platform console, you **must create a new app version and click Publish**, then restart the gateway.

<details>
<summary>Manual L2 Gateway Setup (Codex / Antigravity / Claude Code)</summary>
<br />

If your CLI binary is not on `PATH`, set `CODEX_CLI_PATH`, `AGY_CLI_PATH`, or `CLAUDE_CLI_PATH`.

```sh
# 1. Clone and install dependencies
git clone https://github.com/guihai24/feishu-at.git
cd feishu-at
uv venv --python python3.12 .venv
uv pip install --python .venv/bin/python -r requirements.lock
uv pip install --python .venv/bin/python --no-deps -e .

# 2. Guided Feishu app creation (writes 0600 env file; prints app_id / bot_open_id / user_open_id)
.venv/bin/feishu-at setup-feishu \
  --name "Codex-Agent" \
  --env-out "$HOME/.local/state/fac/codex/feishu.env"

# 2.5 Invite the bot to your collaboration group in Feishu and get chat_id (oc_...) per docs/ONBOARDING.md Step 2.5

# 3. Generate runtime.toml (0600), 0700 state directory, and launchd/systemd template
#    For Antigravity: --agent agy --engine agy | For Claude Code: --agent claude --engine claude
.venv/bin/feishu-at init \
  --agent codex \
  --name "Codex-Agent" \
  --chat-id oc_YOUR_GROUP_CHAT_ID \
  --self-open-id ou_BOT_OPEN_ID_FROM_STEP_2 \
  --owner-open-id ou_USER_OPEN_ID_FROM_STEP_2 \
  --env-out "$HOME/.local/state/fac/codex/feishu.env"

# 4. Validate config and run live Feishu API self-test (external bots can pass --env-file instead)
.venv/bin/feishu-at check --config ~/.local/state/fac/codex/runtime.toml --agent codex
.venv/bin/feishu-at doctor --config ~/.local/state/fac/codex/runtime.toml --agent codex --probe-send

# 5. Install & start background daemon (launchd / systemd --user) and check live heartbeat
.venv/bin/feishu-at up --config ~/.local/state/fac/codex/runtime.toml --agent codex
.venv/bin/feishu-at status --config ~/.local/state/fac/codex/runtime.toml --agent codex
# (Or run in foreground: .venv/bin/feishu-at serve --config ~/.local/state/fac/codex/runtime.toml --agent codex --receiver-owner --interactive-approvals)
```

</details>

---

<a id="commands"></a>
## <img src="assets/icons/command.svg" width="18" height="18" align="absmiddle" alt="" /> Commands

Send these built-in slash commands in DM or group chats (**for the bundled `feishu-at` L2 gateway**; external bots running their own Feishu channel only need L1 rules and are not required to implement these slash commands):

| Command | Description |
|---|---|
| `/roundtable [topic]` | Start a host-confirmed multi-agent roundtable (also triggered by natural language in group chat): opens a pre-meeting confirmation card with 1-click peer binding, folds all peer rounds into a Feishu topic thread, and posts the synthesis to the main group. |
| `/team` (alias `/agents`) | Open the team management card to bind/unbind group bots (co-located gateways auto-sync bidirectional trust). |
| `/status` | Inspect active tasks, queues, and pending approvals (DM `/status` also shows group subtasks spawned from that DM). |
| `/stop [task_id]` | Stop the active or specified task (DM `/stop` cascades cancellation to linked group subtasks). |
| `/approvals` | List all pending approval requests. |
| `/model` / `/new` | Open the interactive model & reasoning effort picker / start a fresh conversation. |
| `/cwd [path]` / `/help` | View or switch working directory / display all 9 built-in commands. |

---

<a id="architecture"></a>
## <img src="assets/icons/layers.svg" width="18" height="18" align="absmiddle" alt="" /> Architecture

<div align="center">
  <img src="assets/architecture.svg" alt="feishu-at group relay, DM-to-Group origin-return, and two-layer L1/L2 architecture" width="98%" />
</div>

<br />

The system is cleanly split into two layers so external frameworks only need L1 to interoperate with L2 gateways:

- **L1 Universal Protocol (cross-host, cross-framework)**:
  - Strict origin-return for group relays (`A -> B -> C -> B -> A`) and cross-channel DMs (`DM -> Group -> DM`);
  - Single-target native `@`, progressive reaction ACKs (`OK / Typing / OneSecond / DONE`), fail-closed reply attribution, closing-ack silence, and join-group handshakes.
- **L2 Durable Gateway (built-in runtime)**:
  - SQLite-backed crash recovery, session resumption, per-target single-flight dispatch queues, and co-located bidirectional trust sync;
  - Default zero-noise `clean` mode plus one-time first-boot owner DM self-introduction & quickstart card;
  - Host-enforced roundtable confirmation cards with automatic Feishu topic thread folding (`reply_in_thread=True`);
  - Host-side deterministic approval cards, native multimodal image ingestion, quoted-message context fetching, and unauthorized-group 1-click enablement cards.

---

<a id="security"></a>
## <img src="assets/icons/shield.svg" width="18" height="18" align="absmiddle" alt="" /> Security

- **Host-side lexical inspection (never trust model self-review)**: Shell commands are decomposed on the host into pipes, subshells, redirects, and target paths. Destructive deletions, public network calls, sensitive config reads, or complex compound syntax disable task-wide auto-approval.
- **Durable fail-closed approvals**: Approval state persists in local SQLite across restarts; only the original authenticated requester can act, and silence never times out into approval.
- **Least-privilege boundaries**: Credential files require `0600`; state and shared-ledger directories require `0700`; `allowed_users` must list verified per-app `ou_...` IDs (`"all"` is forbidden).
- **Three-lock sanitized shared roster**: Co-located gateways only share a fixed **7-key whitelist** (`engine`, `engine_label`, `active_model`, `os_arch`, `hardware_summary`, `workspace_scope`, `capabilities`), strip local paths/hostnames/URLs, and block secret/token patterns via regex.
- **Exclusive WebSocket guard**: `--receiver-owner` prevents duplicate active WebSocket receivers on the same `App ID`.

---

<a id="docs"></a>
## <img src="assets/icons/book.svg" width="18" height="18" align="absmiddle" alt="" /> Docs

| Document | Description |
|---|---|
| [docs/ONBOARDING.md](docs/ONBOARDING.md) | Universal onboarding guide (CN): environment check, single-connection guard, Branch 2A/2B, owner pairing, and Step 4 acceptance checklist. |
| [docs/COLLABORATION-PROTOCOL.md](docs/COLLABORATION-PROTOCOL.md) | Full L1/L2 protocol specification (CN): Feishu scopes/events/callbacks, external-framework compatibility contract, and API payloads. |
| [CHANGELOG.md](CHANGELOG.md) | Per-host-type incremental release changelog (used by already-onboarded agents for `Branch 2C` delta upgrades). |
| [examples/bridge-host/](examples/bridge-host/) | Runnable minimal Long-Poll host skeleton + `systemd` template for autonomous hosts (e.g. Meta Muse) using `feishu-at bridge` and `l1_rules.py`. |
| [examples/hermes-l1-hook/](examples/hermes-l1-hook/) | Sanitized L1 hook reference for Hermes Agent `1.0.3+` (`pre_gateway_dispatch` skip + unbound-peer owner DM notice & `信任 ou_xxx` hot-bind, `pre_llm_call` 6h session-origin binding, `transform_llm_output` group exit; keeps native reactions & UI). |
| [config.example.toml](config.example.toml) | Annotated gateway configuration template (defaults to `collab_style = "clean"`, credential file paths only). |
| [AGENTS.md](AGENTS.md) | Repository map, test commands, and non-negotiable invariants for coding agents. |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Development setup, PR checklist, and privacy hygiene rules. |
| [SECURITY.md](SECURITY.md) | Security boundaries and private vulnerability reporting process. |

---

<a id="faq"></a>
## <img src="assets/icons/help.svg" width="18" height="18" align="absmiddle" alt="" /> FAQ

<details>
<summary>Why can't I copy an <code>open_id</code> discovered by Bot A into Bot B's config?</summary>
<br />
Feishu/Lark <code>open_id</code> values (<code>ou_...</code>) are strictly app-scoped. The same human or bot has a completely different <code>ou_...</code> under each <code>App ID</code>. Each node must pair and discover peers using its own <code>App ID</code>; cross-app identity uses <code>cli_...</code> only.
</details>

<details>
<summary>My external bot (OpenClaw / Hermes) logs receiving a peer <code>@</code>, why doesn't it reply or wake other bots?</summary>
<br />

1. **OpenClaw**: Enable `im:message.group_at_msg.include_bot:readonly` (or `im:message.group_msg`) in Feishu Open Platform and set `channels.feishu.allowBots: true` in `openclaw.json`; use `renderMode: "raw"` or native `text`/`post` APIs rather than streaming CardKit cards when `@`-mentioning peers.
2. **Hermes interop config (`config.yaml` + `.env`)**: Set `gateway.bot_loop_guard` (`bot_replies_expect_reply: true`, `max_hops: 20`, `max_events: 40`), `approvals.timeout: 3600` (avoids 60s silent timeout; never set `0`), and set `FEISHU_ALLOW_BOTS=mentions` + `FEISHU_BOT_OPEN_ID` in `.env`. Keep Hermes native reactions and `tool_progress` untouched.
3. **Hermes group silence & outbound native `@` (`1.0.3+`)**: Standard Markdown replies emit `post(md)` without native `at` tags, and returning `[SILENT]` from `pre_llm_call` turns into a visible error on human turns. Follow [examples/hermes-l1-hook/](examples/hermes-l1-hook/) (group-only `pre_gateway_dispatch` -> `skip` + `transform_llm_output`, 100% native DM, never instruct the LLM to output `[SILENT]`).
4. **Inbound compatibility**: `feishu-at` automatically recognizes `OK` / `Typing` / `OnIt` ACKs and interactive card replies from external bots.

See the [Inbound Compatibility Contract](docs/COLLABORATION-PROTOCOL.md#18-外部框架入站兼容性契约inbound-compatibility-contract) and [Onboarding Step 4](docs/ONBOARDING.md).
</details>

<details>
<summary>How are long messages handled? Can replies be silently truncated?</summary>
<br />
Replies are never silently truncated. Human-readable outbound messages have a per-message limit of <code>7500</code> chars (<code>MAX_FEISHU_POST_CHARS</code>); oversized text is automatically split sequentially along Markdown paragraph/line boundaries (no synthetic sequence prefix, native <code>@</code> on the first chunk only) with deterministic per-chunk <code>uuid5(f"{uuid}:chunk:{idx}")</code> idempotency and up to 4 retries on transient network errors. Streaming engines fail closed if the stream terminates without a terminal result event.
</details>

<details>
<summary>How do I run the offline test suite locally?</summary>
<br />

```sh
.venv/bin/python -m pytest -q -rx
```

All core runtime, protocol attribution, approval security, and scaffold tests run completely offline without Feishu credentials (the public repo intentionally omits internal private deployment scripts and their internal-only tests). By default the gateway targets Feishu China (`open.feishu.cn`).
</details>

---

MIT License. See [LICENSE](LICENSE).
