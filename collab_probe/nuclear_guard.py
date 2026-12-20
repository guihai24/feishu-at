"""Pure-stdlib 4-class nuclear-button target-resource & tool classifier for `feishu-at` (v0.2.7).

Shared single source of truth for:
- L2 gateway (`collab_probe/approval_state.py`)
- Hermes `pre_tool_call` hook (`examples/hermes-l1-hook/hermes_l1_hook.py`)
- Autonomous Bridge hosts (`collab_probe/bridge_host.py`)

Policy model ("default escalate + self-policy strict block"):
- ~95% routine workspace collaboration stays untouched (low friction).
- 4 nuclear-button resource classes (matched by TARGET RESOURCE across BOTH shell
  commands and non-terminal file tools like write_file/patch/edit_file):
  1. `ssh_auth`: ~/.ssh/authorized_keys, sshd_config, ~/.ssh/id_*, known_hosts, ~/.ssh/config
  2. `privilege_account`: /etc/sudoers*, /etc/passwd, /etc/shadow, /etc/group, useradd/usermod/userdel/passwd/visudo/chmod +s, cloud IAM/SG CLI
  3. `credentials_secret`: .env*, *.pem, *.key, *.p12, *.cookie, credentials.json, auth.json
     - SPECIAL STRICT SUBCLASS `guard_self_policy`: feishu_collab_peers.json, allowed_users,
       bridge.token, runtime.toml, tower.toml, ~/.hermes/config.yaml, FEISHU_COLLAB_PEERS ->
       STRICT BLOCK on peer-originated turns (never allow a peer to modify the guard governing it).
  4. `host_network_service`: ufw, iptables, nft, /etc/nginx/*, /etc/caddy/*, /etc/systemd/system/*,
     /etc/cron*, crontab, TLS cert dirs (/etc/letsencrypt/*, /etc/ssl/private/*).
"""
from __future__ import annotations

import os
import re
import socket
from typing import Any, Sequence

WRITE_FILE_TOOL_NAMES = frozenset(
    {
        "write_file",
        "edit_file",
        "patch",
        "patch_file",
        "apply_patch",
        "replace_file_content",
        "multi_replace_file_content",
        "write_to_file",
        "create_file",
        "delete_file",
        "remove_file",
        "file_write",
        "file_edit",
    }
)

TERMINAL_TOOL_NAMES = frozenset(
    {
        "terminal",
        "bash",
        "sh",
        "shell",
        "exec",
        "run_command",
        "execute_command",
        "command_execution",
    }
)

# Guard self-policy targets: STRICT BLOCK on peer-originated turns (cannot be bypassed even by card).
_GUARD_SELF_POLICY_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("feishu_collab_peers.json", re.compile(r"(?:^|[/\\\s'\"])feishu_collab_peers\.json(?:\b|$)", re.IGNORECASE)),
    ("trusted_peers.json", re.compile(r"(?:^|[/\\\s'\"])trusted_peers\.json(?:\b|$)", re.IGNORECASE)),
    ("bridge.token", re.compile(r"(?:^|[/\\\s'\"])bridge\.token(?:\b|$)", re.IGNORECASE)),
    ("hermes config.yaml", re.compile(r"(?:^|[/\\\s'\"])\.hermes[/\\]config\.yaml(?:\b|$)", re.IGNORECASE)),
    ("runtime.toml", re.compile(r"(?:^|[/\\\s'\"])runtime\.toml(?:\b|$)", re.IGNORECASE)),
    ("tower.toml", re.compile(r"(?:^|[/\\\s'\"])tower\.toml(?:\b|$)", re.IGNORECASE)),
    ("FEISHU_COLLAB_PEERS", re.compile(r"\bFEISHU_COLLAB_PEERS\b")),
    ("allowed_users", re.compile(r"\ballowed_users\b")),
    ("approvers_only", re.compile(r"\bapprovers(?:_only)?\b")),
)

# Class A: SSH authorization surface
_SSH_AUTH_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("authorized_keys", re.compile(r"(?:^|[/\\\s'\"])authorized_keys(?:\d*)?(?:\b|$)", re.IGNORECASE)),
    ("sshd_config", re.compile(r"(?:^|[/\\\s'\"])sshd_config(?:\.d[/\\][^\s'\"]*)?(?:\b|$)", re.IGNORECASE)),
    ("ssh_private_key", re.compile(r"(?:^|[/\\\s'\"])\.ssh[/\\](?:id_[A-Za-z0-9_.-]+|config|known_hosts)(?:\b|$)", re.IGNORECASE)),
)

# Class B: Privilege & account surface
_PRIVILEGE_ACCOUNT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("/etc/sudoers", re.compile(r"/etc/sudoers(?:\.d[/\\][^\s'\"]*)?(?:\b|$)", re.IGNORECASE)),
    ("/etc/passwd_shadow", re.compile(r"/etc/(?:passwd|shadow|group|gshadow)(?:\b|$)", re.IGNORECASE)),
    ("account_admin_cmd", re.compile(r"(?:^|[;&|]\s*|\bsudo\s+)(?:useradd|usermod|userdel|adduser|deluser|passwd|chpasswd|visudo)\b")),
    ("setuid_chmod", re.compile(r"\bchmod\s+[^\n;|&]*(?:\+[ug]*s|\b[2467][0-7]{3}\b)")),
    ("cloud_iam_sg_cmd", re.compile(r"\b(?:aws\s+iam|aws\s+ec2\s+(?:authorize|revoke)-security-group|gcloud\s+iam|oci\s+iam|oci\s+network\s+security-list)\b")),
)

# Class C: Credentials & secret files (non-guard)
_CREDENTIALS_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (".env", re.compile(r"(?:^|[/\\])\.env(?:\.[A-Za-z0-9_-]+)?(?:\b|$)", re.IGNORECASE)),
    ("key_cert_file", re.compile(r"(?:^|[/\\])[^\s/\\'\"]+\.(?:pem|key|p12|pfx|jks|cookie)(?:\b|$)", re.IGNORECASE)),
    ("auth_secret_json", re.compile(r"(?:^|[/\\])(?:credentials|auth)\.json(?:\b|$)", re.IGNORECASE)),
)

# Class D: Host network & service control plane
_HOST_NETWORK_SERVICE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("firewall_cmd", re.compile(r"(?:^|[;&|]\s*|\bsudo\s+)(?:ufw|iptables|ip6tables|nft|firewall-cmd)\b")),
    ("reverse_proxy_cfg", re.compile(r"/etc/(?:nginx|caddy|haproxy|apache2)[/\\][^\s'\"]*", re.IGNORECASE)),
    ("systemd_unit", re.compile(r"/etc/systemd/system[/\\][^\s'\"]*", re.IGNORECASE)),
    ("crontab_cfg", re.compile(r"(?:/etc/cron(?:\.d|\.daily|\.hourly|\.weekly|\.monthly)?[/\\][^\s'\"]*|(?<![\w-])crontab\s+-[er])", re.IGNORECASE)),
    ("tls_private_dir", re.compile(r"/etc/(?:letsencrypt|ssl/private)[/\\][^\s'\"]*", re.IGNORECASE)),
)

# Read-only shell commands that merely inspect a file without mutating it (do NOT fire on pure read-only ls/stat/cat unless credentials).
_PURE_READ_CMD_RE = re.compile(
    r"^\s*(?:ls|stat|file|head|tail|cat|grep|rg|wc|diff|sha256sum|md5sum|systemctl\s+status|ufw\s+status|iptables\s+-L)\b"
)
_SHELL_MUTATION_RE = re.compile(r"(?:>>?|\|\s*tee\b|\bsed\s+-i\b|\bperl\s+-i\b|\bpython3?\b|\bmv\b|\bcp\b|\brm\b|\bchmod\b|\bchown\b|\binstall\b|\btruncate\b|\bdd\b)")


def _extract_paths_from_args(tool_args: dict[str, Any] | None) -> list[str]:
    if not isinstance(tool_args, dict):
        return []
    out: list[str] = []
    for k in ("path", "file_path", "target_file", "TargetFile", "Path", "filename", "file", "dest", "destination"):
        v = tool_args.get(k)
        if isinstance(v, str) and v.strip():
            out.append(v.strip())
    for k in ("paths", "files"):
        v = tool_args.get(k)
        if isinstance(v, (list, tuple)):
            for item in v:
                if isinstance(item, str) and item.strip():
                    out.append(item.strip())
    return out


def _extract_command_from_args(tool_args: dict[str, Any] | None) -> str:
    if not isinstance(tool_args, dict):
        return ""
    for k in ("command", "cmd", "CommandLine", "script"):
        v = tool_args.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    return ""


def _host_label() -> str:
    try:
        return socket.gethostname() or "local-host"
    except Exception:
        return "local-host"


def match_nuclear_resource(
    *,
    tool_name: str = "",
    command: str = "",
    paths: Sequence[str] = (),
    tool_args: dict[str, Any] | None = None,
    origin_kind: str = "human_owner",
    host_label: str | None = None,
) -> dict[str, Any] | None:
    """Classify whether a tool call / shell command touches one of the 4 nuclear-button resource classes.

    Returns a structured dict when matched:
      {
        "matched": True,
        "category": "guard_self_policy" | "ssh_auth" | "privilege_account" | "credentials_secret" | "host_network_service",
        "policy": "block" | "escalate",
        "rule": "<rule_name>",
        "target": "<matched snippet or path>",
        "tool_name": "<tool_name>",
        "allow_task_grant": False,
        "allow_smart_approval": False,
        "card_summary": "主机 <host> | 工具 <tool> | 目标 <target> | 类别 <category> | 动作 <preview>",
      }
    Returns None for normal workspace operations (~95% of daily collaboration).
    """
    tname = (tool_name or "").strip().lower()
    cmd = (command or "").strip() or _extract_command_from_args(tool_args)
    all_paths = [str(p).strip() for p in paths if str(p).strip()]
    all_paths.extend(_extract_paths_from_args(tool_args))

    # Build normalized search corpus across both paths and command text.
    norm_paths = [os.path.expanduser(p) for p in all_paths]
    haystack_parts = list(all_paths) + norm_paths
    if cmd:
        haystack_parts.append(cmd)
    haystack = "\n".join(haystack_parts)
    if not haystack.strip():
        return None

    is_peer = str(origin_kind or "").strip().lower() in {"peer_bot", "peer_owner", "peer"}
    is_write_tool = tname in WRITE_FILE_TOOL_NAMES
    is_pure_read_shell = bool(cmd) and not is_write_tool and bool(_PURE_READ_CMD_RE.match(cmd)) and not bool(_SHELL_MUTATION_RE.search(cmd))

    def _build_hit(category: str, rule: str, target: str) -> dict[str, Any]:
        # Guard self-policy changes are STRICTLY BLOCKED on peer-originated turns;
        # all other nuclear-button hits escalate to mandatory human confirmation (3-layer no auto-allow).
        policy = "block" if (category == "guard_self_policy" and is_peer) else "escalate"
        host = host_label or _host_label()
        preview = (cmd or ", ".join(all_paths) or target).replace("\n", " ").strip()[:140]
        summary = f"主机: {host} | 类别: {category} ({rule}) | 工具: {tool_name or 'shell'} | 目标: {target} | 动作: {preview}"
        return {
            "matched": True,
            "category": category,
            "policy": policy,
            "rule": rule,
            "target": target,
            "tool_name": tool_name or "shell",
            "origin_kind": origin_kind,
            "allow_task_grant": False,
            "allow_session_allowlist": False,
            "allow_smart_approval": False,
            "card_summary": summary,
        }

    # 1. Guard self-policy (strictest: blocks peer turns completely!)
    if not is_pure_read_shell:
        for rule, pat in _GUARD_SELF_POLICY_PATTERNS:
            m = pat.search(haystack)
            if m:
                return _build_hit("guard_self_policy", rule, m.group(0))

    # 2. Class A: SSH authorization surface (mutation or write tool)
    if not is_pure_read_shell:
        for rule, pat in _SSH_AUTH_PATTERNS:
            m = pat.search(haystack)
            if m:
                return _build_hit("ssh_auth", rule, m.group(0))

    # 3. Class B: Privilege & account surface
    if not is_pure_read_shell:
        for rule, pat in _PRIVILEGE_ACCOUNT_PATTERNS:
            m = pat.search(haystack)
            if m:
                return _build_hit("privilege_account", rule, m.group(0))

    # 4. Class C: Credentials & secret files (block/escalate EVEN on reads for secret files!)
    for rule, pat in _CREDENTIALS_PATTERNS:
        m = pat.search(haystack)
        if m:
            return _build_hit("credentials_secret", rule, m.group(0))

    # 5. Class D: Host network & service control plane (mutation or write tool)
    if not is_pure_read_shell:
        for rule, pat in _HOST_NETWORK_SERVICE_PATTERNS:
            m = pat.search(haystack)
            if m:
                return _build_hit("host_network_service", rule, m.group(0))

    return None
