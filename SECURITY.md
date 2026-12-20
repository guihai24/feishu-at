# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `0.2.x` | Yes |
| `0.1.x` | Legacy |

## Security Architecture & Boundaries

`feishu-at` is designed to connect AI agents capable of running local host commands to Feishu/Lark groups and DMs. The following invariants are treated as security boundaries:

1. **Host-side deterministic command inspection**: Shell commands are lexically parsed on the host (splitting pipes, subshells, redirects, and target paths) without trusting model self-assessment. Destructive deletions, outbound network access, sensitive file reads, or complex compound syntax disable one-click task-wide auto-approval (`本任务免再问`).
2. **Durable fail-closed approvals**: Pending approval state is persisted in SQLite (`0700` state directory). Silence or process restart **never** auto-approves an action; only the authenticated original requester (`expected_user`) may act on an approval or roundtable card.
3. **Strict credential & permission isolation**:
   - Credential files must use `0600` permissions; never store `app_secret` inside `runtime.toml`.
   - `allowed_users` must contain explicitly verified per-app `open_id` values (`ou_...`); wildcard `"all"` is forbidden.
   - Cross-app global identity uses `app_id` (`cli_...`) only; `open_id` values are strictly scoped to their own app.
4. **Three-lock sanitized shared roster**: Co-located gateways sharing `shared_tasks.sqlite3` (`0700`) only exchange a fixed 7-key whitelist (`engine`, `engine_label`, `active_model`, `os_arch`, `hardware_summary`, `workspace_scope`, `capabilities`), reject personal paths/hostnames/URLs, and block secret/token patterns via regex before persisting.
5. **Peer-delegation privilege boundary ("95% routine auto + 4 nuclear-button classes locked + guard self-policy strict block", `v0.2.7`)**:
   - Being in a trusted peer allowlist grants **communication & routine workspace collaboration**, NEVER blanket host-privilege escalation.
   - Four nuclear-button target-resource classes (`collab_probe/nuclear_guard.py`, matched across BOTH shell commands and non-terminal file tools such as `write_file`/`patch`/`edit_file`):
     1. **SSH authorization surface**: `authorized_keys`, `sshd_config`, `~/.ssh/id_*`, `known_hosts`, `~/.ssh/config`;
     2. **Privilege & account surface**: `/etc/sudoers*`, `/etc/passwd`/`shadow`, `useradd`/`usermod`/`passwd`/`visudo`/`chmod +s`, cloud IAM/SG CLIs;
     3. **Credentials & secret files**: `.env*`, `*.pem`, `*.key`, `*.cookie`, `credentials.json`, `auth.json` — with a **strict subclass `guard_self_policy`** (`feishu_collab_peers.json`, `trusted_peers.json`, `allowed_users`, `bridge.token`, `runtime.toml`, `tower.toml`, `~/.hermes/config.yaml`, `FEISHU_COLLAB_PEERS`) that is **hard-blocked on peer-originated turns** (a governed channel may never modify the guard governing it);
     4. **Host network & service control plane**: `ufw`/`iptables`/`nft`, `/etc/nginx/*`, `/etc/systemd/system/*`, `/etc/cron*`/`crontab`, TLS private dirs.
   - Any nuclear-button hit disables **all three** auto-allow layers (`task_grant`, session/permanent allowlist, and `smart approval`) and surfaces full host + tool + target + action preview on the approval card (no blind clicking).
   - **Explicit non-goal of `v0.2.7`**: cryptographic verification of cross-DM peer relays (Feishu APIs isolate private chats across bots). Mandatory human confirmation on nuclear-button resources is the enforced boundary.

## Reporting a Vulnerability

**Please do not report security vulnerabilities, leaked credentials, or approval bypasses in public GitHub Issues.**

Instead, please use **GitHub Private Vulnerability Reporting** (Security Advisories) on this repository:

- Navigate to the repository's **Security** tab -> **Advisories** -> **Report a vulnerability**.

Please include:
- A clear description of the vulnerability and affected file/component;
- Minimal reproduction steps or proof-of-concept (with all real IDs/secrets redacted);
- Impact assessment (e.g., approval bypass, cross-user impersonation, credential disclosure, or loop-guard bypass).

We aim to acknowledge reports within 72 hours and coordinate a fix before public disclosure.
