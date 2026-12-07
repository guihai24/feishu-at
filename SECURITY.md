# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `0.1.x` | Yes |

## Security Architecture & Boundaries

`feishu-at` is designed to connect AI agents capable of running local host commands to Feishu/Lark groups and DMs. The following invariants are treated as security boundaries:

1. **Host-side deterministic command inspection**: Shell commands are lexically parsed on the host (splitting pipes, subshells, redirects, and target paths) without trusting model self-assessment. Destructive deletions, outbound network access, sensitive file reads, or complex compound syntax disable one-click task-wide auto-approval (`本任务免再问`).
2. **Durable fail-closed approvals**: Pending approval state is persisted in SQLite (`0700` state directory). Silence or process restart **never** auto-approves an action; only the authenticated original requester (`expected_user`) may act on an approval or roundtable card.
3. **Strict credential & permission isolation**:
   - Credential files must use `0600` permissions; never store `app_secret` inside `runtime.toml`.
   - `allowed_users` must contain explicitly verified per-app `open_id` values (`ou_...`); wildcard `"all"` is forbidden.
   - Cross-app global identity uses `app_id` (`cli_...`) only; `open_id` values are strictly scoped to their own app.
4. **Three-lock sanitized shared roster**: Co-located gateways sharing `shared_tasks.sqlite3` (`0700`) only exchange a fixed 7-key whitelist (`engine`, `engine_label`, `active_model`, `os_arch`, `hardware_summary`, `workspace_scope`, `capabilities`), reject personal paths/hostnames/URLs, and block secret/token patterns via regex before persisting.

## Reporting a Vulnerability

**Please do not report security vulnerabilities, leaked credentials, or approval bypasses in public GitHub Issues.**

Instead, please use **GitHub Private Vulnerability Reporting** (Security Advisories) on this repository:

- Navigate to the repository's **Security** tab -> **Advisories** -> **Report a vulnerability**.

Please include:
- A clear description of the vulnerability and affected file/component;
- Minimal reproduction steps or proof-of-concept (with all real IDs/secrets redacted);
- Impact assessment (e.g., approval bypass, cross-user impersonation, credential disclosure, or loop-guard bypass).

We aim to acknowledge reports within 72 hours and coordinate a fix before public disclosure.
