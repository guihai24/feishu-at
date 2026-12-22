"""Standalone Feishu L1/L2 self-diagnostic (`feishu-at doctor`).

Works for BOTH:
- Bundled L2 gateways (`--config runtime.toml --agent codex`), AND
- External frameworks with their own Feishu channel (`--env-file ~/.hermes/.env --chat-id oc_...`
  or `FEISHU_APP_ID` / `FEISHU_APP_SECRET` in environment variables).

Features:
- Live Feishu REST probes without needing a second bot (`--probe-send` auto-recalls)
- Context-aware error diagnostics (99991672 scope + auth?q=... deep-link, 230027, 230001)
- `--wait-scopes`: polls with fresh tenant_access_token until newly published scopes take effect
- Local process & daemon supervision scan (duplicate WebSocket risk + bare-foreground warning)
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys
import time
import tomllib
from typing import Any, Callable
from urllib.parse import quote
from uuid import uuid4

from .config import load_config
from .feishu_probe import read_env

FEISHU_OPEN_DOMAIN = "https://open.feishu.cn"
_SCOPE_TOKEN_RE = re.compile(r"\b[a-z][a-z0-9_]*:[a-z0-9_.:-]+\b")

ERROR_HINTS: dict[int, str] = {
    99991672: "权限不足：请在飞书开放平台开通缺失权限后，务必「创建版本并点击发布」，随后重启接收进程。",
    230027: "机器人未在目标群中或超出可用范围：请先在飞书客户端将机器人拉入目标协作群，并检查应用可见范围。",
    230001: "消息参数或 receive_id 无效：若给用户/同伴发送，请确认 open_id（ou_...）来自本 App ID 视角（严禁复制其他 Bot 的 open_id）；若对群操作请核对 chat_id（oc_...）。",
    99991663: "tenant_access_token 无效或过期：请检查 APP_ID / APP_SECRET 是否匹配且未被重置。",
    99991664: "app_access_token 校验失败：请检查 APP_ID / APP_SECRET 配置。",
    10003: "无效应用凭据（app_id / app_secret 不匹配）。",
}

_CHAT_CONTEXTS = {"chat", "chat_history", "chat_members", "probe_send"}


def _default_http_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    json_body: dict[str, Any] | None = None,
    params: dict[str, Any] | None = None,
    timeout: int = 10,
) -> dict[str, Any]:
    import requests

    req_headers = {"Connection": "close"}
    if headers:
        req_headers.update(headers)
    resp = requests.request(
        method,
        url,
        headers=req_headers,
        json=json_body,
        params=params,
        timeout=timeout,
    )
    try:
        data = resp.json()
    except ValueError:
        data = {"code": resp.status_code, "msg": resp.text[:300]}
    if isinstance(data, dict):
        data.setdefault("_http_status", resp.status_code)
    return data


def _default_process_lister() -> list[tuple[int, int, str]]:
    """Return [(pid, ppid, command), ...] for live non-zombie local processes via `ps -ww`."""
    try:
        res = subprocess.run(
            ["ps", "-ww", "-eo", "pid=,ppid=,stat=,command="],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except Exception:
        return []
    if res.returncode != 0:
        return []
    rows: list[tuple[int, int, str]] = []
    for raw_line in res.stdout.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        parts = line.split(None, 3)
        if len(parts) < 4:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
        except ValueError:
            continue
        stat_str = parts[2]
        if "Z" in stat_str:
            continue
        rows.append((pid, ppid, parts[3]))
    return rows


def extract_missing_scopes(payload: dict[str, Any]) -> list[str]:
    """Extract missing Feishu permission scope names from a 99991672 error payload."""
    scopes: list[str] = []
    seen: set[str] = set()

    def _add(scope: str) -> None:
        s = scope.strip().strip("[]'\",")
        if s and ":" in s and not s.startswith("http") and s not in seen:
            seen.add(s)
            scopes.append(s)

    err = payload.get("error")
    if isinstance(err, dict):
        violations = err.get("permission_violations") or []
        if isinstance(violations, list):
            for item in violations:
                if isinstance(item, dict) and isinstance(item.get("subject"), str):
                    _add(item["subject"])
    msg = str(payload.get("msg") or "")
    bracket_blocks = re.findall(r"\[([^\]]+)\]", msg)
    for block in bracket_blocks:
        for tok in _SCOPE_TOKEN_RE.findall(block):
            _add(tok)
    if not scopes:
        for tok in _SCOPE_TOKEN_RE.findall(msg):
            if tok.startswith(("im:", "contact:", "bitable:", "drive:", "docx:")):
                _add(tok)
    return scopes


def build_permission_auth_url(app_id: str, scopes: list[str]) -> str | None:
    if not app_id or not scopes:
        return None
    query = ",".join(scopes)
    return f"https://open.feishu.cn/app/{quote(app_id, safe='')}/auth?q={quote(query, safe=',:.')}&op_from=feishu-at&token_type=tenant"


def describe_feishu_error(
    app_id: str,
    payload: dict[str, Any],
    *,
    context: str | None = None,
) -> dict[str, Any]:
    code = payload.get("code")
    msg = str(payload.get("msg") or "unknown error")
    info: dict[str, Any] = {"code": code, "msg": msg}
    if code == 230001 and context in _CHAT_CONTEXTS:
        info["hint"] = (
            "群参数无效（chat_id 不存在、格式有误或机器人不在该群中）："
            "请核对 --chat-id（oc_...）并确认机器人已加入目标协作群。"
        )
    elif isinstance(code, int) and code in ERROR_HINTS:
        info["hint"] = ERROR_HINTS[code]
    if code == 99991672:
        missing = extract_missing_scopes(payload)
        if missing:
            info["missing_scopes"] = missing
            info["auth_url"] = build_permission_auth_url(app_id, missing)
        info["requires_republish"] = True
    return info


def _has_user_daemon_file(
    home: Path,
    plat: str,
    keywords: tuple[str, ...],
    *,
    content_needles: tuple[str, ...] = (),
) -> list[str]:
    dirs = (
        [home / "Library" / "LaunchAgents", Path("/Library/LaunchDaemons")]
        if plat == "darwin"
        else [home / ".config" / "systemd" / "user", Path("/etc/systemd/system")]
    )
    found: list[str] = []
    seen: set[str] = set()
    for d in dirs:
        if not d.is_dir():
            continue
        try:
            for child in sorted(d.iterdir()):
                low = child.name.lower()
                matched = any(kw in low for kw in keywords)
                if not matched and content_needles and child.is_file() and child.suffix in {".plist", ".service"}:
                    try:
                        body = child.read_text(encoding="utf-8", errors="ignore")
                        if any(needle and needle in body for needle in content_needles):
                            matched = True
                    except OSError:
                        pass
                if matched:
                    s = str(child)
                    if s not in seen:
                        seen.add(s)
                        found.append(s)
        except OSError:
            continue
    return found


def _default_cgroup_reader(pid: int) -> str | None:
    p = Path(f"/proc/{pid}/cgroup")
    if not p.is_file():
        return None
    try:
        return p.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return None


def _classify_cgroup(cgroup_text: str | None) -> str | None:
    """Return 'supervised', 'container', 'unsupervised', or None if unreadable."""
    if cgroup_text is None:
        return None
    stripped = cgroup_text.strip()
    if not stripped:
        return "container"
    low = stripped.lower()
    if any(tok in low for tok in ("docker", "kubepods", "containerd", "libpod", "podman", "/lxc/")):
        return "container"
    lines = [ln.strip() for ln in stripped.splitlines() if ln.strip()]
    if lines and all(ln.split(":", 2)[-1] == "/" for ln in lines):
        return "container"
    for raw_line in lines:
        path_part = raw_line.split(":", 2)[-1]
        for seg in path_part.split("/"):
            seg = seg.strip()
            if seg.endswith(".service") and not re.fullmatch(r"user@\d+\.service", seg):
                return "supervised"
    return "unsupervised"


def _parse_argv(cmd: str) -> list[str]:
    try:
        return shlex.split(cmd)
    except ValueError:
        return cmd.split()


_GATEWAY_CONTROL_SUBCMDS = {
    "status",
    "stop",
    "restart",
    "reload",
    "install",
    "uninstall",
    "remove",
    "logs",
    "log",
    "help",
    "-h",
    "--help",
    "doctor",
    "check",
    "config",
    "setup",
    "version",
}


def _has_live_gateway_subcmd(low_args: list[str]) -> bool:
    """Return True if `gateway` appears as an argv token and is NOT followed by a control subcommand."""
    for i, tok in enumerate(low_args):
        if tok != "gateway":
            continue
        # Peek at the first non-flag token right after `gateway`
        next_pos = None
        for nxt in low_args[i + 1 :]:
            if nxt.startswith("-"):
                if nxt in {"-h", "--help"}:
                    return False
                continue
            next_pos = nxt
            break
        if next_pos is None or next_pos not in _GATEWAY_CONTROL_SUBCMDS:
            return True
    return False


def _classify_process(cmd: str, *, _depth: int = 0) -> tuple[str | None, list[str]]:
    """Classify a process command line using strict argv-position rules (never substring skip)."""
    tokens = _parse_argv(cmd)
    if not tokens:
        return None, tokens
    idx = 0
    while idx < len(tokens):
        base = Path(tokens[idx]).name.lower()
        if base in {"env", "sudo", "npx", "bunx", "node", "bun", "deno"}:
            idx += 1
            while idx < len(tokens) and (
                (base in {"env", "sudo"} and "=" in tokens[idx])
                or tokens[idx].startswith("-")
            ):
                # Skip flag values like `npx -y` or `npx --package pkg`
                if base in {"npx", "bunx"} and tokens[idx] in {"-p", "--package"}:
                    idx += 2
                else:
                    idx += 1
            continue
        if base == "pnpm" and idx + 1 < len(tokens) and tokens[idx + 1].lower() in {"dlx", "exec"}:
            idx += 2
            while idx < len(tokens) and tokens[idx].startswith("-"):
                idx += 1
            continue
        if base == "uv" and idx + 1 < len(tokens) and tokens[idx + 1].lower() == "run":
            idx += 2
            while idx < len(tokens) and tokens[idx].startswith("-"):
                idx += 1
            continue
        break
    if idx >= len(tokens):
        return None, tokens

    exe = Path(tokens[idx]).name.lower()
    rest = tokens[idx + 1 :]

    # Exclude search/test utilities ONLY when they are the actual executable or `python -m pytest`.
    if exe in {"grep", "egrep", "fgrep", "rg", "pytest", "ps"}:
        return None, tokens
    if exe.startswith("python") and len(rest) >= 2 and rest[0] == "-m" and rest[1] == "pytest":
        return None, tokens

    # 0. Shell wrapper (`sh -c "hermes gateway run"`): inspect inner command one level deep.
    if exe in {"sh", "bash", "zsh", "dash"} and _depth < 1:
        for i, tok in enumerate(rest):
            if tok == "-c" and i + 1 < len(rest):
                inner_kind, _ = _classify_process(rest[i + 1], _depth=_depth + 1)
                if inner_kind is not None:
                    return inner_kind, tokens
                break
        # Also handle supervisor shell scripts like `sh /path/process_supervisor.sh ... hermes gateway run`
        low_tokens = [t.lower() for t in rest]
        if _has_live_gateway_subcmd(low_tokens):
            if any("hermes" in t for t in low_tokens):
                return "hermes", tokens
            if any("openclaw" in t for t in low_tokens):
                return "openclaw", tokens
        return None, tokens

    # 0b. macOS launchd osascript wrapper (`osascript -l JavaScript -e '...hermes gateway run...'`):
    #     require an explicit live gateway command (`gateway run|start`) so non-gateway scripts never match.
    if exe == "osascript":
        blob = " ".join(rest).lower()
        if re.search(r"(?:^|[\s/\"'])hermes\b[^\n]*?\bgateway\s+(?:run|start)\b", blob):
            return "hermes", tokens
        if re.search(r"(?:^|[\s/\"'])openclaw\b[^\n]*?\bgateway\s+(?:run|start)\b", blob):
            return "openclaw", tokens
        return None, tokens

    # 1. feishu-at / collab_probe: match ONLY when its subcommand token is `serve`.
    subcmd_pos: int | None = None
    if exe == "feishu-at":
        subcmd_pos = 0
    elif exe.startswith("python"):
        for i in range(min(4, len(rest))):
            if rest[i] == "-m" and i + 1 < len(rest) and rest[i + 1] == "collab_probe":
                subcmd_pos = i + 2
                break
            if Path(rest[i]).name.lower() == "feishu-at":
                subcmd_pos = i + 1
                break
    if subcmd_pos is not None:
        j = subcmd_pos
        while j < len(rest):
            tok = rest[j]
            if tok.startswith("-"):
                j += 2 if "=" not in tok and tok in {"--config", "--agent", "--env-file", "--env-out", "--env-prefix", "--chat-id", "--wait-timeout", "--timeout", "--engine", "--name", "--desc", "--app-id", "--self-open-id", "--owner-open-id", "--state-dir", "--workspace", "--service", "--prompt"} else 1
                continue
            if tok == "serve":
                return ("feishu-at", tokens)
            if tok == "bridge":
                k = j + 1
                while k < len(rest):
                    btok = rest[k]
                    if btok.startswith("-"):
                        k += 2 if "=" not in btok and btok in {"--env-file", "--env-prefix", "--state-dir", "--host", "--port", "--webhook-url", "--retention-hours", "--stale-seconds"} else 1
                        continue
                    return ("feishu-at-bridge", tokens) if btok == "serve" else (None, tokens)
                return (None, tokens)
            return (None, tokens)
        return None, tokens

    # 2. External frameworks (Hermes / OpenClaw): inspect argv tokens strictly, treating
    #    `python -c <code>` inline blocks as opaque so interactive CLI/cron/kanban sessions
    #    that merely embed `/root/.hermes/hermes-agent` paths are NEVER misclassified as gateways.
    if exe.startswith("python"):
        non_code_args: list[str] = []
        module_name: str | None = None
        inline_code: str = ""
        k = 0
        while k < len(rest):
            tok = rest[k]
            if tok == "-c" and k + 1 < len(rest):
                inline_code = rest[k + 1]
                k += 2
                non_code_args.extend(rest[k:])
                break
            if tok == "-m" and k + 1 < len(rest):
                module_name = rest[k + 1].lower()
                k += 2
                non_code_args.extend(rest[k:])
                break
            non_code_args.append(tok)
            k += 1

        low_args = [t.lower() for t in non_code_args]
        if module_name:
            if "hermes" in module_name and "gateway" in module_name:
                if not (low_args and low_args[0] in _GATEWAY_CONTROL_SUBCMDS):
                    return "hermes", tokens
            if "openclaw" in module_name and "gateway" in module_name:
                if not (low_args and low_args[0] in _GATEWAY_CONTROL_SUBCMDS):
                    return "openclaw", tokens

        if _has_live_gateway_subcmd(low_args):
            mentions_hermes = (
                (module_name is not None and "hermes" in module_name)
                or any("hermes" in t for t in low_args)
                or ("hermes" in inline_code.lower())
            )
            if mentions_hermes:
                return "hermes", tokens
            mentions_openclaw = (
                (module_name is not None and "openclaw" in module_name)
                or any("openclaw" in t for t in low_args)
                or ("openclaw" in inline_code.lower())
            )
            if mentions_openclaw:
                return "openclaw", tokens
        return None, tokens

    # Direct binaries (`hermes gateway run`, `openclaw gateway ...`, `hermes-gateway`)
    low_rest = [t.lower() for t in rest]
    if exe == "hermes-gateway" or ("hermes" in exe and _has_live_gateway_subcmd(low_rest)):
        return "hermes", tokens
    if exe == "openclaw-gateway" or ("openclaw" in exe and _has_live_gateway_subcmd(low_rest)):
        return "openclaw", tokens
    return None, tokens


def _collapse_process_trees(
    items: list[tuple[int, int, str]],
    all_ppids: dict[int, int],
) -> list[dict[str, Any]]:
    """Collapse parent/child wrapper chains into logical service instances."""
    matched_by_pid = {pid: (pid, ppid, cmd) for pid, ppid, cmd in items}

    def _find_root(pid: int) -> int:
        root = pid
        cur = all_ppids.get(pid)
        seen = {pid}
        for _ in range(16):
            if cur is None or cur <= 1 or cur in seen:
                break
            seen.add(cur)
            if cur in matched_by_pid:
                root = cur
            cur = all_ppids.get(cur)
        return root

    groups: dict[int, list[tuple[int, int, str]]] = {}
    for item in items:
        root = _find_root(item[0])
        groups.setdefault(root, []).append(item)

    trees: list[dict[str, Any]] = []
    for root_pid in sorted(groups):
        members = sorted(groups[root_pid], key=lambda x: x[0])
        trees.append({
            "root_pid": root_pid,
            "pids": [m[0] for m in members],
            "root_ppid": matched_by_pid[root_pid][1],
            "cmd": matched_by_pid[root_pid][2],
        })
    return trees


def _tree_supervision_state(
    tree: dict[str, Any],
    *,
    plat: str,
    daemon_files: list[str],
    cgroup_reader: Callable[[int], str | None],
) -> str:
    """Return 'supervised', 'container', or 'unsupervised' (never treats bare nohup ppid==1 as supervised)."""
    if plat == "darwin":
        return "supervised" if daemon_files else "unsupervised"
    saw_container = False
    saw_unsupervised = False
    for pid in tree["pids"]:
        state = _classify_cgroup(cgroup_reader(pid))
        if state == "supervised":
            return "supervised"
        if state == "container":
            saw_container = True
        elif state == "unsupervised":
            saw_unsupervised = True
    if saw_unsupervised:
        return "unsupervised"
    if saw_container:
        return "container"
    return "supervised" if daemon_files else "unsupervised"


def _read_public_app_id_from_env(env_path: Path, prefix: str = "FEISHU_") -> str | None:
    """Read ONLY the public `APP_ID` (`cli_...`) from an env file; never reads or returns `APP_SECRET`."""
    try:
        if not env_path.is_file():
            return None
        target_key = f"{prefix}APP_ID"
        for raw in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == target_key:
                val = v.strip().strip('"').strip("'")
                return val if val.startswith("cli_") else None
    except Exception:
        return None
    return None


def _read_raw_toml_agent_meta(cfg_resolved: Path, agent: str) -> tuple[str | None, str | None, str]:
    """Lightweight TOML reader fallback when full `load_config()` fails validation.

    Returns `(mode, public_app_id, credential_file)` without reading `APP_SECRET`.
    """
    try:
        if not cfg_resolved.is_file():
            return None, None, ""
        data = tomllib.loads(cfg_resolved.read_text(encoding="utf-8"))
        agents_tbl = data.get("agents")
        if not isinstance(agents_tbl, dict):
            return None, None, ""
        section = agents_tbl.get(agent)
        if not isinstance(section, dict):
            return None, None, ""
        mode = str(section.get("mode") or "").strip() or None
        cred_file = str(section.get("credential_file") or "").strip()
        cred_prefix = str(section.get("credential_prefix") or "FEISHU_").strip() or "FEISHU_"
        raw_app = str(section.get("app_id") or "").strip()
        app_id = raw_app if raw_app.startswith("cli_") else None
        if not app_id and cred_file:
            cp = Path(cred_file).expanduser()
            if not cp.is_absolute():
                cp = (cfg_resolved.parent / cp).resolve()
            app_id = _read_public_app_id_from_env(cp, cred_prefix)
        return mode, app_id, cred_file
    except Exception:
        return None, None, ""


def _read_feishu_at_proc_app_id(cmd: str) -> str | None:
    """Safely extract public `app_id` from a running `feishu-at serve` process's `--config`/`--agent`."""
    m_cfg = re.search(r"--config(?:\s+|=)(\S+)", cmd)
    m_agent = re.search(r"--agent(?:\s+|=)([A-Za-z0-9_-]+)", cmd)
    if not m_cfg or not m_agent:
        return None
    cfg_path = Path(m_cfg.group(1)).expanduser()
    try:
        cfg = load_config(cfg_path, m_agent.group(1))
        app_id = (cfg.endpoint.app_id or "").strip()
        if app_id.startswith("cli_"):
            return app_id
    except Exception:
        pass
    _, fallback_app_id, _ = _read_raw_toml_agent_meta(cfg_path.resolve(), m_agent.group(1))
    return fallback_app_id


def _read_bridge_proc_app_id(cmd: str) -> str | None:
    """Safely extract public `app_id` from a running `feishu-at bridge serve` process's `--env-file`."""
    m_env = re.search(r"--env-file(?:\s+|=)(\S+)", cmd)
    if not m_env:
        return None
    m_prefix = re.search(r"--env-prefix(?:\s+|=)([A-Za-z0-9_]+)", cmd)
    prefix = m_prefix.group(1) if m_prefix else "FEISHU_"
    return _read_public_app_id_from_env(Path(m_env.group(1)).expanduser(), prefix)


def _read_external_framework_app_id(
    fw: str,
    *,
    home: Path,
    environ: dict[str, str] | None = None,
) -> str | None:
    """Safely read ONLY the public `app_id` (`cli_...`) from an external framework's user config.

    Never reads, logs, or returns `APP_SECRET` and never inspects `/proc/<pid>/environ`.
    """
    env_map = os.environ if environ is None else environ
    try:
        if fw == "hermes":
            hermes_home = Path(env_map["HERMES_HOME"]).expanduser() if env_map.get("HERMES_HOME") else (home / ".hermes")
            env_path = hermes_home / ".env"
            if not env_path.is_file():
                return None
            for raw in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                if k.strip() == "FEISHU_APP_ID":
                    val = v.strip().strip('"').strip("'")
                    return val if val.startswith("cli_") else None
            return None
        if fw == "openclaw":
            cfg_path = home / ".openclaw" / "openclaw.json"
            if not cfg_path.is_file():
                return None
            data = json.loads(cfg_path.read_text(encoding="utf-8", errors="ignore"))
            feishu = (data.get("channels") or {}).get("feishu") or {}
            val = str(feishu.get("appId") or feishu.get("app_id") or "").strip()
            return val if val.startswith("cli_") else None
    except Exception:
        return None
    return None


def scan_local_receivers(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    target_app_id: str | None = None,
    environ: dict[str, str] | None = None,
    process_lister: Callable[[], list[tuple[int, int, str]]] | None = None,
    cgroup_reader: Callable[[int], str | None] | None = None,
    home_dir: Path | None = None,
    platform: str | None = None,
    current_pid: int | None = None,
) -> list[dict[str, Any]]:
    """Inspect local Feishu receiver processes for duplicate-WS risk and daemon supervision."""
    lister = process_lister or _default_process_lister
    cg_read = cgroup_reader or _default_cgroup_reader
    home = (home_dir or Path.home()).expanduser().resolve()
    plat = platform or sys.platform
    my_pid = os.getpid() if current_pid is None else current_pid

    procs = lister()
    all_ppids = {pid: ppid for pid, ppid, _ in procs}
    feishu_at_procs: list[tuple[int, int, str]] = []
    bridge_procs: list[tuple[int, int, str]] = []
    legacy_daemon_procs: list[tuple[int, int, str]] = []
    external_procs: dict[str, list[tuple[int, int, str]]] = {}

    for pid, ppid, cmd in procs:
        if pid == my_pid:
            continue
        if re.search(r"(?:^|/)(?:muse_host_daemon|[a-z0-9_-]+_host_daemon)\.py(?:\s|$)", cmd, flags=re.IGNORECASE):
            legacy_daemon_procs.append((pid, ppid, cmd))
        kind, _ = _classify_process(cmd)
        if kind == "feishu-at":
            feishu_at_procs.append((pid, ppid, cmd))
        elif kind == "feishu-at-bridge":
            bridge_procs.append((pid, ppid, cmd))
        elif kind is not None:
            external_procs.setdefault(kind, []).append((pid, ppid, cmd))

    results: list[dict[str, Any]] = []

    if config_path and agent:
        cfg_resolved = Path(config_path).expanduser().resolve()
        cfg_str = str(cfg_resolved)
        cfg_mode: str | None = None
        cfg_cred_file: str = ""
        config_parse_failed = False
        resolved_app_id = (target_app_id or "").strip() or None
        try:
            loaded_cfg = load_config(cfg_resolved, agent)
            cfg_mode = loaded_cfg.mode
            cfg_cred_file = str(loaded_cfg.credential_file or "")
            if not resolved_app_id:
                resolved_app_id = (loaded_cfg.endpoint.app_id or "").strip() or None
        except Exception:
            config_parse_failed = True
            raw_mode, raw_app_id, raw_cred = _read_raw_toml_agent_meta(cfg_resolved, agent)
            cfg_mode = raw_mode
            cfg_cred_file = raw_cred
            if not resolved_app_id and raw_app_id:
                resolved_app_id = raw_app_id

        matched: list[tuple[int, int, str]] = []
        for pid, ppid, cmd in feishu_at_procs:
            same_agent = bool(re.search(rf"--agent(?:\s+|=){re.escape(agent)}(?:\s|$)", cmd))
            same_cfg = cfg_str in cmd or str(config_path) in cmd
            proc_app_id = _read_feishu_at_proc_app_id(cmd) if resolved_app_id else None
            if resolved_app_id and proc_app_id == resolved_app_id:
                matched.append((pid, ppid, cmd))
            elif same_agent and same_cfg:
                matched.append((pid, ppid, cmd))
            elif same_agent and not any(tok in cmd for tok in ("--config ", "--config=")):
                matched.append((pid, ppid, cmd))

        trees = _collapse_process_trees(matched, all_ppids)

        # Match external framework receivers by exact App ID (never by blind cross-agent flag).
        # If config failed to parse and we still have no app_id, warn instead of fabricating a false FAIL.
        matching_ext: list[tuple[str, list[dict[str, Any]], str | None]] = []
        unverified_ext: list[tuple[str, list[dict[str, Any]], str | None]] = []
        for fw, items in sorted(external_procs.items()):
            ext_trees = _collapse_process_trees(items, all_ppids)
            ext_app_id = _read_external_framework_app_id(fw, home=home, environ=environ)
            if resolved_app_id and ext_app_id:
                is_same_app = ext_app_id == resolved_app_id
                if is_same_app:
                    matching_ext.append((fw, ext_trees, ext_app_id))
            elif config_parse_failed and not resolved_app_id:
                if fw in agent.lower() or (cfg_cred_file and f".{fw}" in cfg_cred_file.lower()):
                    unverified_ext.append((fw, ext_trees, ext_app_id))
            else:
                is_same_app = (
                    fw in agent.lower()
                    or (cfg_cred_file and f".{fw}" in cfg_cred_file.lower())
                )
                if is_same_app:
                    matching_ext.append((fw, ext_trees, ext_app_id))

        if bridge_procs and resolved_app_id:
            same_app_bridges = [
                p for p in bridge_procs if _read_bridge_proc_app_id(p[2]) == resolved_app_id
            ]
            if same_app_bridges:
                matching_ext.append(
                    ("feishu-at-bridge", _collapse_process_trees(same_app_bridges, all_ppids), resolved_app_id)
                )

        if cfg_mode == "native":
            ext_count = sum(len(et) for _, et, _ in matching_ext)
            if trees and ext_count > 0:
                fat_pids = [t["root_pid"] for t in trees]
                ext_pids = [t["root_pid"] for _, et, _ in matching_ext for t in et]
                results.append({
                    "name": "local_receivers",
                    "status": "fail",
                    "required": True,
                    "summary": (
                        f"检测到同一 App ID 同时运行了 feishu-at 网关（PID={fat_pids}）与外部框架接收器（PID={ext_pids}），"
                        "同一 App ID 双 WebSocket 会互相抢事件！请立即停掉 feishu-at 进程"
                    ),
                    "details": {
                        "mode": "native",
                        "feishu_at_pids": fat_pids,
                        "external_pids": ext_pids,
                        "fix_snippet": f"kill {' '.join(str(p) for p in fat_pids)}",
                    },
                })
                return results
            if ext_count > 1:
                ext_pids = [t["root_pid"] for _, et, _ in matching_ext for t in et]
                results.append({
                    "name": "local_receivers",
                    "status": "fail",
                    "required": True,
                    "summary": f"检测到同一 App ID 存在 {ext_count} 个独立外部框架接收实例（PID={ext_pids}），同一 App ID 双 WebSocket 会互相抢事件！",
                    "details": {"mode": "native", "pids": ext_pids},
                })
                return results
            if ext_count == 1:
                fw, ext_trees, ext_app_id = matching_ext[0]
                ext_tree = ext_trees[0]
                ext_daemons = _has_user_daemon_file(home, plat, (fw,))
                sup_state = _tree_supervision_state(ext_tree, plat=plat, daemon_files=ext_daemons, cgroup_reader=cg_read)
                native_install_cmd = f"{fw} gateway install" if fw in {"hermes", "openclaw"} else f"# 请为 {fw} 配置系统守护"
                if sup_state == "supervised":
                    results.append({
                        "name": "local_receivers",
                        "status": "pass",
                        "required": False,
                        "summary": (
                            f"原生框架 {fw} 单实例运行正常（根 PID={ext_tree['root_pid']}，进程树={ext_tree['pids']}，已由系统守护托管）；"
                            f"该 App ID 已由 {fw} 独占长连接，切勿再运行 feishu-at serve/up"
                        ),
                        "details": {
                            "mode": "native",
                            "framework": fw,
                            "app_id": ext_app_id or resolved_app_id,
                            "pid": ext_tree["root_pid"],
                            "pids": ext_tree["pids"],
                            "daemon_files": ext_daemons,
                        },
                    })
                elif sup_state == "container":
                    results.append({
                        "name": "local_receivers",
                        "status": "skip",
                        "required": False,
                        "summary": (
                            f"原生框架 {fw} 单实例运行在容器内（根 PID={ext_tree['root_pid']}，进程树={ext_tree['pids']}），"
                            "常驻守护由容器编排层负责，切勿再运行 feishu-at serve/up"
                        ),
                        "details": {"mode": "native", "framework": fw, "pid": ext_tree["root_pid"], "pids": ext_tree["pids"], "supervision": "container"},
                    })
                else:
                    results.append({
                        "name": "local_receivers",
                        "status": "warn",
                        "required": False,
                        "summary": f"原生框架 {fw} 正在运行但疑似未由系统守护托管（根 PID={ext_tree['root_pid']}，进程树={ext_tree['pids']}），机器重启后会失联；切勿运行 feishu-at up",
                        "details": {
                            "mode": "native",
                            "framework": fw,
                            "pid": ext_tree["root_pid"],
                            "pids": ext_tree["pids"],
                            "fix_snippet": native_install_cmd,
                        },
                    })
                return results
            # mode == "native" and no external framework running
            if len(trees) > 1:
                root_pids = [t["root_pid"] for t in trees]
                results.append({
                    "name": "local_receivers",
                    "status": "fail",
                    "required": True,
                    "summary": f"检测到同一节点 {agent} 存在 {len(trees)} 个运行中的网关实例（PID={root_pids}），同一 App ID 双 WebSocket 会互相抢事件！",
                    "details": {"mode": "native", "pids": root_pids},
                })
                return results
            hint_fw = "hermes" if "hermes" in agent.lower() else ("openclaw" if "openclaw" in agent.lower() else agent)
            native_cmd = f"{hint_fw} gateway install" if hint_fw in {"hermes", "openclaw"} else f"# 请启动 {agent} 对应的原生框架守护"
            results.append({
                "name": "local_receivers",
                "status": "warn",
                "required": False,
                "summary": f"本机未检测到运行中的原生框架（mode=native, agent={agent}）接收进程；请启动原生框架守护（不要对 native 节点运行 feishu-at up）",
                "details": {"mode": "native", "fix_snippet": native_cmd},
            })
            return results

        # Gateway mode (or fallback when config couldn't be parsed): block if an external framework owns the SAME App ID!
        if matching_ext:
            ext_desc = "、".join(
                f"{fw}(根 PID={[t['root_pid'] for t in et]}, 进程树={[p for t in et for p in t['pids']]})"
                for fw, et, _ in matching_ext
            )
            ext_root_pids = [t["root_pid"] for _, et, _ in matching_ext for t in et]
            results.append({
                "name": "local_receivers",
                "status": "fail",
                "required": True,
                "summary": (
                    f"检测到外部框架 {ext_desc} 已占用同一 App ID"
                    + (f"（{resolved_app_id}）" if resolved_app_id else "")
                    + "，同一 App ID 双 WebSocket 会互相抢事件！请先停止外部框架网关，或改走纯 L1 外部框架路径（切勿运行 feishu-at up/serve）"
                ),
                "details": {
                    "app_id": resolved_app_id,
                    "external_pids": ext_root_pids,
                    "feishu_at_pids": [t["root_pid"] for t in trees],
                },
            })
            return results

        if unverified_ext:
            ext_desc = "、".join(
                f"{fw}(根 PID={[t['root_pid'] for t in et]})" for fw, et, _ in unverified_ext
            )
            results.append({
                "name": "local_receivers",
                "status": "warn",
                "required": False,
                "summary": (
                    f"配置文件 {cfg_str} 无法解析且未能读取 App ID，无法确认是否与本机 {ext_desc} 冲突；"
                    "请先修复配置并人工核实两者未使用同一 App ID"
                ),
                "details": {
                    "config_parse_failed": True,
                    "external_pids": [t["root_pid"] for _, et, _ in unverified_ext for t in et],
                },
            })
            return results

        daemon_files = _has_user_daemon_file(
            home,
            plat,
            (f"com.fac.{agent.lower()}", f"fac-{agent.lower()}.service"),
            content_needles=(cfg_str, str(config_path)),
        )
        if len(trees) > 1:
            root_pids = [t["root_pid"] for t in trees]
            results.append({
                "name": "local_receivers",
                "status": "fail",
                "required": True,
                "summary": f"检测到同一节点 {agent} 存在 {len(trees)} 个独立运行中的网关实例（PID={root_pids}），同一 App ID 双 WebSocket 会互相抢事件！",
                "details": {
                    "pids": root_pids,
                    "fix_snippet": f"kill {' '.join(str(p) for p in root_pids[1:])}",
                },
            })
        elif len(trees) == 1:
            tree = trees[0]
            sup_state = _tree_supervision_state(tree, plat=plat, daemon_files=daemon_files, cgroup_reader=cg_read)
            if sup_state == "supervised":
                results.append({
                    "name": "local_receivers",
                    "status": "pass",
                    "required": False,
                    "summary": f"本机网关单实例运行正常（PID={tree['root_pid']}，已由系统守护托管）",
                    "details": {"pid": tree["root_pid"], "pids": tree["pids"], "daemon_files": daemon_files},
                })
            elif sup_state == "container":
                results.append({
                    "name": "local_receivers",
                    "status": "skip",
                    "required": False,
                    "summary": f"本机网关单实例运行在容器内（PID={tree['root_pid']}），常驻守护由容器编排层负责，请确认已配置 restart=always / K8s Deployment",
                    "details": {"pid": tree["root_pid"], "pids": tree["pids"], "supervision": "container"},
                })
            else:
                results.append({
                    "name": "local_receivers",
                    "status": "warn",
                    "required": False,
                    "summary": f"检测到网关未由系统守护托管（PID={tree['root_pid']}，如前台或 nohup 裸跑），机器重启后会失联",
                    "details": {
                        "pid": tree["root_pid"],
                        "pids": tree["pids"],
                        "fix_snippet": f".venv/bin/feishu-at up --config {cfg_str} --agent {agent}",
                    },
                })
        else:
            other_trees = _collapse_process_trees(feishu_at_procs, all_ppids)
            results.append({
                "name": "local_receivers",
                "status": "warn",
                "required": False,
                "summary": (
                    f"本机未检测到运行中的 {agent} 网关进程"
                    + (f"（检测到其他节点 {len(other_trees)} 个，多 App ID 共存属正常）；" if other_trees else "；")
                    + "若在其他主机/容器运行仍须避免同 App ID 双开"
                ),
                "details": {
                    "daemon_files": daemon_files,
                    "fix_snippet": f".venv/bin/feishu-at up --config {cfg_str} --agent {agent}",
                },
            })
        return results

    # Standalone / external framework / bridge mode
    total_ext = sum(len(v) for v in external_procs.values())
    if total_ext == 0 and not feishu_at_procs and not bridge_procs:
        results.append({
            "name": "local_receivers",
            "status": "warn",
            "required": False,
            "summary": (
                "本机进程表未匹配到已知飞书接收进程（当前扫描范围：feishu-at / feishu-at-bridge / hermes / openclaw；"
                "自定义脚本、容器外或远程主机进程无法扫描，仍须人工核实该 App ID 无其他活跃长连接，切勿盲目双开）"
            ),
        })
        return results

    dup_warnings: list[str] = []
    unsup_warnings: list[str] = []
    container_notes: list[str] = []
    detected_summary: dict[str, list[dict[str, Any]]] = {}
    same_app_fail_entries: list[str] = []
    target_aid = (target_app_id or "").strip() or None

    for fw, items in sorted(external_procs.items()):
        trees = _collapse_process_trees(items, all_ppids)
        daemon_files = _has_user_daemon_file(home, plat, (fw,))
        detected_summary[fw] = [{"root_pid": t["root_pid"], "pids": t["pids"]} for t in trees]
        if len(trees) > 1:
            root_pids = [t["root_pid"] for t in trees]
            dup_warnings.append(f"{fw} 检测到 {len(trees)} 个独立实例（PID={root_pids}），请核实它们未使用同一个 App ID")
        bare_roots: list[int] = []
        container_roots: list[int] = []
        for t in trees:
            st = _tree_supervision_state(t, plat=plat, daemon_files=daemon_files, cgroup_reader=cg_read)
            if st == "unsupervised":
                bare_roots.append(t["root_pid"])
            elif st == "container":
                container_roots.append(t["root_pid"])
        if bare_roots:
            unsup_warnings.append(f"{fw} 疑似未由系统守护托管（PID={bare_roots}，如前台或 nohup 裸跑），机器重启后会静默失联")
        if container_roots:
            container_notes.append(f"{fw}（PID={container_roots}）运行在容器内，守护由编排层负责，请确认已配置 restart=always")

    if bridge_procs:
        br_trees = _collapse_process_trees(bridge_procs, all_ppids)
        br_daemons = _has_user_daemon_file(home, plat, ("bridge", "fac-bridge", "feishu-bridge"))
        br_entries: list[dict[str, Any]] = []
        app_to_pids: dict[str, list[int]] = {}
        bare_roots = []
        container_roots = []
        for t in br_trees:
            aid = _read_bridge_proc_app_id(t["cmd"])
            br_entries.append({"root_pid": t["root_pid"], "pids": t["pids"], "app_id": aid})
            if aid:
                app_to_pids.setdefault(aid, []).append(t["root_pid"])
            st = _tree_supervision_state(t, plat=plat, daemon_files=br_daemons, cgroup_reader=cg_read)
            if st == "unsupervised":
                bare_roots.append(t["root_pid"])
            elif st == "container":
                container_roots.append(t["root_pid"])
        detected_summary["feishu-at-bridge"] = br_entries
        for aid, pids in app_to_pids.items():
            if len(pids) > 1:
                same_app_fail_entries.append(f"feishu-at-bridge 同一 App ID（{aid}）存在 {len(pids)} 个实例（PID={pids}）")
        if len(br_trees) > 1 and not app_to_pids:
            dup_warnings.append(
                f"feishu-at-bridge 检测到 {len(br_trees)} 个独立实例（PID={[t['root_pid'] for t in br_trees]}），请核实它们未使用同一个 App ID"
            )
        if bare_roots:
            unsup_warnings.append(
                f"feishu-at-bridge 疑似未由系统守护托管（PID={bare_roots}，如前台或 nohup 裸跑），机器重启后会静默失联"
            )
        if container_roots:
            container_notes.append(
                f"feishu-at-bridge（PID={container_roots}）运行在容器内，守护由编排层负责，请确认已配置 restart=always"
            )
        if target_aid and target_aid in app_to_pids:
            # Also verify no feishu-at gateway or external framework shares this exact target_aid
            for p_pid, _, p_cmd in feishu_at_procs:
                if _read_feishu_at_proc_app_id(p_cmd) == target_aid:
                    same_app_fail_entries.append(
                        f"feishu-at-bridge(PID={app_to_pids[target_aid]}) 与 feishu-at serve(PID={p_pid}) 占用了同一 App ID（{target_aid}）"
                    )
            for fw, items in external_procs.items():
                if _read_external_framework_app_id(fw, home=home, environ=environ) == target_aid:
                    same_app_fail_entries.append(
                        f"feishu-at-bridge(PID={app_to_pids[target_aid]}) 与 {fw} 占用了同一 App ID（{target_aid}）"
                    )

    if legacy_daemon_procs:
        legacy_pids = [p[0] for p in legacy_daemon_procs]
        detected_summary["legacy_custom_daemon"] = [{"pids": legacy_pids, "cmds": [p[2] for p in legacy_daemon_procs]}]
        unsup_warnings.append(
            f"检测到疑似旧版自定义宿主脚本（PID={legacy_pids}，如 muse_host_daemon.py），"
            "feishu-at 升级不会自动作用于手写宿主，建议迁至 collab_probe.bridge_host.BridgeHostRuntime 以避免假升级"
        )

    if feishu_at_procs:
        fat_trees = _collapse_process_trees(feishu_at_procs, all_ppids)
        fat_entries: list[dict[str, Any]] = []
        for t in fat_trees:
            m_agent = re.search(r"--agent(?:\s+|=)([A-Za-z0-9_-]+)", t["cmd"])
            fat_entries.append({
                "root_pid": t["root_pid"],
                "pids": t["pids"],
                "agent": m_agent.group(1) if m_agent else "unknown",
            })
        detected_summary["feishu-at"] = fat_entries

    if same_app_fail_entries:
        results.append({
            "name": "local_receivers",
            "status": "fail",
            "required": True,
            "summary": "；".join(same_app_fail_entries) + "，同一 App ID 双 WebSocket 会互相抢事件！",
            "details": {"detected": detected_summary},
        })
        return results

    if dup_warnings or unsup_warnings:
        notes = dup_warnings + unsup_warnings + container_notes
        snippet = (
            "# 核查本机飞书长连接进程（确保同 App ID 仅 1 条连接）\n"
            "ps -eo pid,ppid,command | grep -Ei 'hermes|openclaw|collab_probe|feishu-at'"
        )
        results.append({
            "name": "local_receivers",
            "status": "warn",
            "required": False,
            "summary": "；".join(notes),
            "details": {"detected": detected_summary, "fix_snippet": snippet},
        })
    elif container_notes:
        results.append({
            "name": "local_receivers",
            "status": "skip",
            "required": False,
            "summary": "；".join(container_notes),
            "details": {"detected": detected_summary, "supervision": "container"},
        })
    else:
        parts: list[str] = []
        for fw, tlist in detected_summary.items():
            if fw == "feishu-at":
                labels = [f"{t.get('agent', '?')}:PID={t['root_pid']}" for t in tlist]
                parts.append(f"同机共存 feishu-at 网关({', '.join(labels)})")
            else:
                parts.append(f"{fw}({len(tlist)} 实例, PID={[t['root_pid'] for t in tlist]})")
        results.append({
            "name": "local_receivers",
            "status": "pass",
            "required": False,
            "summary": (
                f"本机检测到飞书接收实例：{'；'.join(parts)}"
                "（已按父子进程树归并，外部框架未发现重复实例且已由系统守护托管；"
                "扫描范围限于本机 feishu-at / feishu-at-bridge / hermes / openclaw，自定义脚本与跨主机进程仍须人工核实不同 App ID）"
            ),
            "details": {"detected": detected_summary},
        })
    return results


def _resolve_credentials(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    env_file: str | Path | None = None,
    env_prefix: str = "FEISHU_",
    chat_id: str | None = None,
    environ: dict[str, str] | None = None,
) -> tuple[str, str, str | None, str, list[str], str | None]:
    """Return (app_id, app_secret, resolved_chat_id, source_label, warnings, fix_snippet)."""
    warnings: list[str] = []
    fix_snippet: str | None = None
    if config_path:
        if not agent:
            raise ValueError("--agent is required when --config is provided")
        cfg = load_config(config_path, agent)
        app_id, app_secret = cfg.credentials()
        resolved_chat = chat_id or cfg.endpoint.chat_id
        return app_id, app_secret, resolved_chat, f"config:{cfg.credential_file}", warnings, None

    if env_file:
        path = Path(env_file).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"credential env file not found: {path}")
        mode = stat.S_IMODE(path.stat().st_mode)
        if mode & 0o077:
            warnings.append(f"凭据文件权限过宽（当前 {oct(mode)}），建议收紧为 0600")
            fix_snippet = f"chmod 600 {path}"
        values = read_env(path)
        app_id = (values.get(env_prefix + "APP_ID") or "").strip()
        app_secret = (values.get(env_prefix + "APP_SECRET") or "").strip()
        if not app_id or not app_secret:
            raise ValueError(f"missing {env_prefix}APP_ID or {env_prefix}APP_SECRET in {path}")
        return app_id, app_secret, chat_id, f"env_file:{path}", warnings, fix_snippet

    env_map = environ if environ is not None else os.environ
    app_id = (env_map.get(env_prefix + "APP_ID") or "").strip()
    app_secret = (env_map.get(env_prefix + "APP_SECRET") or "").strip()
    if not app_id or not app_secret:
        raise ValueError(
            f"provide --config/--agent, --env-file, or set {env_prefix}APP_ID & {env_prefix}APP_SECRET"
        )
    return app_id, app_secret, chat_id, f"env:{env_prefix}*", warnings, None


def run_doctor(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    env_file: str | Path | None = None,
    env_prefix: str = "FEISHU_",
    chat_id: str | None = None,
    probe_send: bool = False,
    domain: str = FEISHU_OPEN_DOMAIN,
    http_request: Callable[..., dict[str, Any]] | None = None,
    environ: dict[str, str] | None = None,
    process_lister: Callable[[], list[tuple[int, int, str]]] | None = None,
    cgroup_reader: Callable[[int], str | None] | None = None,
    home_dir: Path | None = None,
    platform: str | None = None,
) -> dict[str, Any]:
    """Run live Feishu diagnostics and return a structured report (no secrets)."""
    req = http_request or _default_http_request
    checks: list[dict[str, Any]] = []
    warnings: list[str] = []

    def _add_check(
        name: str,
        status: str,
        summary: str,
        *,
        required: bool = True,
        details: dict[str, Any] | None = None,
    ) -> None:
        item: dict[str, Any] = {
            "name": name,
            "status": status,  # pass | warn | fail | skip
            "required": required,
            "summary": summary,
        }
        if details:
            item["details"] = details
        checks.append(item)

    try:
        app_id, app_secret, resolved_chat_id, source_label, cred_warnings, cred_fix = _resolve_credentials(
            config_path=config_path,
            agent=agent,
            env_file=env_file,
            env_prefix=env_prefix,
            chat_id=chat_id,
            environ=environ,
        )
        warnings.extend(cred_warnings)
        cred_details: dict[str, Any] = {"app_id": app_id, "source": source_label}
        if cred_warnings:
            cred_details["warnings"] = cred_warnings
        if cred_fix:
            cred_details["fix_snippet"] = cred_fix
        _add_check(
            "credentials",
            "warn" if cred_warnings else "pass",
            f"已加载凭据（app_id={app_id}，来源={source_label}）",
            details=cred_details,
        )
    except Exception as exc:
        _add_check("credentials", "fail", f"凭据加载失败：{exc}")
        return _finalize_report(None, None, None, chat_id, checks, warnings)

    # 1. Tenant access token
    try:
        tok_res = req(
            "POST",
            f"{domain}/open-apis/auth/v3/tenant_access_token/internal",
            json_body={"app_id": app_id, "app_secret": app_secret},
            timeout=10,
        )
    except Exception as exc:
        _add_check("tenant_token", "fail", f"请求 tenant_access_token 网络异常：{exc}")
        return _finalize_report(app_id, None, None, resolved_chat_id, checks, warnings)

    token = tok_res.get("tenant_access_token") if tok_res.get("code") == 0 else None
    if not token:
        err = describe_feishu_error(app_id, tok_res, context="token")
        _add_check("tenant_token", "fail", f"换取 tenant_access_token 失败（code={err.get('code')}）", details=err)
        return _finalize_report(app_id, None, None, resolved_chat_id, checks, warnings)
    _add_check("tenant_token", "pass", "成功换取 tenant_access_token")

    auth_headers = {"Authorization": f"Bearer {token}"}

    # 2. Bot self info
    bot_name: str | None = None
    bot_open_id: str | None = None
    try:
        bot_res = req("GET", f"{domain}/open-apis/bot/v3/info", headers=auth_headers, timeout=10)
        if bot_res.get("code") == 0:
            bot = bot_res.get("bot") or (bot_res.get("data") or {}).get("bot") or {}
            bot_name = bot.get("app_name") or bot.get("bot_name")
            bot_open_id = bot.get("open_id")
            _add_check(
                "bot_info",
                "pass",
                f"机器人身份正常（name={bot_name}，open_id={bot_open_id}）",
                details={"bot_name": bot_name, "bot_open_id": bot_open_id},
            )
        else:
            err = describe_feishu_error(app_id, bot_res, context="bot_info")
            _add_check("bot_info", "fail", f"查询 /bot/v3/info 失败（code={err.get('code')}）", details=err)
    except Exception as exc:
        _add_check("bot_info", "fail", f"查询 /bot/v3/info 网络异常：{exc}")

    # 3. Group list & membership check
    chats: list[dict[str, str]] = []
    chat_list_missing_target = False
    try:
        chats_res = req(
            "GET",
            f"{domain}/open-apis/im/v1/chats",
            headers=auth_headers,
            params={"page_size": 20},
            timeout=10,
        )
        if chats_res.get("code") == 0:
            raw_items = (chats_res.get("data") or {}).get("items") or []
            chats = [
                {"chat_id": item.get("chat_id", ""), "name": item.get("name", "")}
                for item in raw_items
                if isinstance(item, dict) and item.get("chat_id")
            ]
            chat_ids = {c["chat_id"] for c in chats}
            if resolved_chat_id and resolved_chat_id not in chat_ids:
                # Defer verdict until chat_history runs: Feishu /im/v1/chats only lists
                # group chats (never p2p DMs) and only page 1 (20 groups).
                chat_list_missing_target = True
            else:
                if not resolved_chat_id and len(chats) == 1:
                    resolved_chat_id = chats[0]["chat_id"]
                dm_hint = (
                    "；注意飞书 im/v1/chats 仅返回群聊、不返回私聊，若测私聊请从 WebSocket 入站事件获取 p2p chat_id 后传 --chat-id"
                    if not chats and not resolved_chat_id
                    else ""
                )
                _add_check(
                    "chat_list",
                    "pass",
                    f"可读群列表（已加入 {len(chats)} 个群"
                    + (f"，目标群 {resolved_chat_id} 已确认" if resolved_chat_id else "")
                    + f"{dm_hint}）",
                    details={"joined_chats": chats},
                )
        else:
            err = describe_feishu_error(app_id, chats_res, context="chat")
            _add_check("chat_list", "fail", f"读取群列表失败（code={err.get('code')}）", details=err)
    except Exception as exc:
        _add_check("chat_list", "fail", f"读取群列表网络异常：{exc}")

    # 4. Chat members & chat history (require chat_id)
    chat_history_ok = False
    if not resolved_chat_id:
        _add_check(
            "chat_members",
            "skip",
            "未指定 --chat-id（且机器人所在群不为 1 个），跳过群成员权限检测",
            required=False,
        )
        _add_check(
            "chat_history",
            "skip",
            "未指定 --chat-id，跳过群历史权限检测",
            required=False,
        )
    else:
        try:
            mem_res = req(
                "GET",
                f"{domain}/open-apis/im/v1/chats/{resolved_chat_id}/members",
                headers=auth_headers,
                params={"page_size": 5},
                timeout=10,
            )
            if mem_res.get("code") == 0:
                items = (mem_res.get("data") or {}).get("items") or []
                _add_check(
                    "chat_members",
                    "pass",
                    f"群成员读取正常（返回 {len(items)} 名人类成员；注意飞书此接口不返回机器人，同伴 open_id 请从 WebSocket 入站事件提取）",
                    required=False,
                )
            else:
                err = describe_feishu_error(app_id, mem_res, context="chat_members")
                _add_check(
                    "chat_members",
                    "warn",
                    f"群成员读取受限（code={err.get('code')}）",
                    required=False,
                    details=err,
                )
        except Exception as exc:
            _add_check("chat_members", "warn", f"群成员读取异常：{exc}", required=False)

        try:
            hist_res = req(
                "GET",
                f"{domain}/open-apis/im/v1/messages",
                headers=auth_headers,
                params={
                    "container_id_type": "chat",
                    "container_id": resolved_chat_id,
                    "sort_type": "ByCreateTimeDesc",
                    "page_size": 3,
                },
                timeout=10,
            )
            if hist_res.get("code") == 0:
                chat_history_ok = True
                _add_check("chat_history", "pass", "会话历史消息读取正常（im:message:readonly / im:message.group_msg 已就绪）")
            else:
                err = describe_feishu_error(app_id, hist_res, context="chat_history")
                _add_check("chat_history", "fail", f"群历史消息读取失败（code={err.get('code')}）", details=err)
        except Exception as exc:
            _add_check("chat_history", "fail", f"群历史消息读取异常：{exc}")

    if chat_list_missing_target:
        if chat_history_ok:
            _add_check(
                "chat_list",
                "pass",
                f"目标会话 {resolved_chat_id} 不在前 20 个群列表中，但历史消息可读（疑似私聊 p2p 或群数 >20；注意 im/v1/chats 不返回私聊）",
                required=False,
                details={"target_chat_id": resolved_chat_id, "joined_chats": chats},
            )
        else:
            _add_check(
                "chat_list",
                "fail",
                f"目标协作群 {resolved_chat_id} 不在机器人所在群列表中（当前共 {len(chats)} 个群；若为私聊 p2p 请确认历史消息权限与 chat_id 来源）",
                details={"target_chat_id": resolved_chat_id, "joined_chats": chats},
            )

    # 5. Optional self-contained live L1 probe (send -> OK reaction -> quote-reply -> auto-recall both)
    if probe_send:
        if not resolved_chat_id:
            _add_check("live_l1_probe", "fail", "--probe-send 需要提供 --chat-id（oc_...）")
        else:
            _run_live_probe(req, domain, auth_headers, app_id, resolved_chat_id, _add_check)
    else:
        _add_check(
            "live_l1_probe",
            "skip",
            "未开启实发探针；追加 --probe-send 可单机实测发消息 + OK 表情 + 引用回复（测完自动撤回）",
            required=False,
        )

    # 6. Local Feishu receiver process & daemon supervision scan
    local_receiver_checks = scan_local_receivers(
        config_path=config_path,
        agent=agent,
        target_app_id=app_id,
        environ=environ,
        process_lister=process_lister,
        cgroup_reader=cgroup_reader,
        home_dir=home_dir,
        platform=platform,
    )
    for proc_check in local_receiver_checks:
        checks.append(proc_check)

    # 7. External framework approval timeout policy (Hermes only; zero PII, never cross-app)
    approval_check = check_external_approval_policy(
        config_path=config_path,
        agent=agent,
        env_file=env_file,
        target_app_id=app_id,
        local_receiver_checks=local_receiver_checks,
        home_dir=home_dir,
        environ=environ,
    )
    if approval_check is not None:
        checks.append(approval_check)

    # 8. External framework (Hermes) collaboration config consistency check (read-only, zero PII)
    hermes_cfg_check = check_external_hermes_config(
        config_path=config_path,
        agent=agent,
        env_file=env_file,
        target_app_id=app_id,
        local_receiver_checks=local_receiver_checks,
        home_dir=home_dir,
        environ=environ,
    )
    if hermes_cfg_check is not None:
        checks.append(hermes_cfg_check)

    return _finalize_report(app_id, bot_name, bot_open_id, resolved_chat_id, checks, warnings)


def _resolve_hermes_config_path(
    *,
    env_file: str | Path | None = None,
    target_app_id: str | None = None,
    home: Path,
    environ: dict[str, str] | None = None,
) -> Path:
    """Resolve the exact Hermes `config.yaml` (multi-profile aware, zero `APP_SECRET` reads)."""
    env_map = os.environ if environ is None else environ
    hermes_home = (
        Path(env_map["HERMES_HOME"]).expanduser()
        if env_map.get("HERMES_HOME")
        else (home / ".hermes")
    )
    if env_file:
        ef = Path(env_file).expanduser().resolve()
        sibling = ef.parent / "config.yaml"
        if sibling.is_file() or ".hermes" in str(ef).lower():
            return sibling

    if target_app_id and (hermes_home / "profiles").is_dir():
        for prof_dir in sorted((hermes_home / "profiles").iterdir()):
            if not prof_dir.is_dir():
                continue
            prof_aid = _read_public_app_id_from_env(prof_dir / ".env")
            if prof_aid == target_app_id:
                return prof_dir / "config.yaml"

    if env_map.get("HERMES_PROFILE"):
        return hermes_home / "profiles" / env_map["HERMES_PROFILE"].strip() / "config.yaml"

    return hermes_home / "config.yaml"


def _is_hermes_target(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    env_file: str | Path | None = None,
    target_app_id: str | None = None,
    local_receiver_checks: list[dict[str, Any]] | None = None,
    home: Path,
    environ: dict[str, str] | None = None,
) -> tuple[bool, Path | None]:
    """Return `(should_check, env_file_hint)` strictly scoped to Hermes targets (never cross-app L2 gateways)."""
    env_map = os.environ if environ is None else environ
    hermes_home = (
        Path(env_map["HERMES_HOME"]).expanduser().resolve()
        if env_map.get("HERMES_HOME")
        else (home / ".hermes").resolve()
    )

    def _matches_any_hermes_env(aid: str | None) -> Path | None:
        if not aid:
            return None
        if _read_public_app_id_from_env(hermes_home / ".env") == aid:
            return hermes_home / ".env"
        prof_root = hermes_home / "profiles"
        if prof_root.is_dir():
            for pdir in sorted(prof_root.iterdir()):
                if pdir.is_dir() and _read_public_app_id_from_env(pdir / ".env") == aid:
                    return pdir / ".env"
        return None

    if config_path and agent:
        cfg_resolved = Path(config_path).expanduser().resolve()
        cfg_mode, raw_aid, cfg_cred = _read_raw_toml_agent_meta(cfg_resolved, agent)
        if cfg_mode != "native":
            return False, None
        eff_aid = target_app_id or raw_aid
        if cfg_cred:
            cef = Path(cfg_cred).expanduser().resolve()
            if _is_hermes_env_path(cef, hermes_home):
                return True, cef
        matched_env = _matches_any_hermes_env(eff_aid)
        if matched_env is not None:
            return True, matched_env
        if "hermes" in agent.lower():
            return True, Path(cfg_cred).expanduser() if cfg_cred else None
        return False, None

    if env_file:
        ef = Path(env_file).expanduser().resolve()
        if _is_hermes_env_path(ef, hermes_home):
            return True, ef

    matched_env = _matches_any_hermes_env(target_app_id)
    if matched_env is not None:
        return True, matched_env

    # Standalone with detected Hermes process ONLY when target_app_id is unknown (never cross-app!)
    if not target_app_id and local_receiver_checks:
        for chk in local_receiver_checks:
            detected = (chk.get("details") or {}).get("detected") or {}
            if "hermes" in detected:
                return True, None
    return False, None


def _is_hermes_env_path(path: Path, hermes_home: Path) -> bool:
    """True ONLY for real Hermes profile `.env` files (`$HERMES_HOME/.env` or
    `$HERMES_HOME/profiles/<name>/.env`), never matching arbitrary temp dirs under
    `~/.hermes/cache/scratch`."""
    try:
        resolved = path.expanduser().resolve()
        hh = hermes_home.expanduser().resolve()
    except OSError:
        return False
    if resolved == hh / ".env":
        return True
    if resolved.name == ".env" and resolved.parent.parent == hh / "profiles":
        return True
    return False


def _read_non_secret_env_keys(path: Path, allowed_keys: frozenset[str]) -> dict[str, str]:
    """Read ONLY explicitly whitelisted non-secret keys from a .env file (never reads secrets/tokens)."""
    out: dict[str, str] = {}
    if not path.is_file():
        return out
    try:
        for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            key = k.strip()
            if key in allowed_keys:
                out[key] = v.strip().strip('"').strip("'")
    except OSError:
        return {}
    return out


def check_external_hermes_config(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    env_file: str | Path | None = None,
    target_app_id: str | None = None,
    local_receiver_checks: list[dict[str, Any]] | None = None,
    home_dir: Path | None = None,
    environ: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """Read-only, zero-PII check of Hermes L1 minimum interoperability settings.

    Inspects ONLY the non-secret toggles strictly required for cross-bot interop
    (`FEISHU_ALLOW_BOTS`, `gateway.bot_loop_guard.bot_replies_expect_reply`) and reports
    informational `FEISHU_REACTIONS` status. Deliberately does NOT warn on or override
    Hermes native UX settings such as `tool_progress`.
    Returns SKIP (never FAIL) when local Hermes config files are absent.
    """
    home = (home_dir or Path.home()).expanduser().resolve()
    should_check, env_hint = _is_hermes_target(
        config_path=config_path,
        agent=agent,
        env_file=env_file,
        target_app_id=target_app_id,
        local_receiver_checks=local_receiver_checks,
        home=home,
        environ=environ,
    )
    if not should_check:
        return None

    cfg_yaml = _resolve_hermes_config_path(
        env_file=env_hint or env_file,
        target_app_id=target_app_id,
        home=home,
        environ=environ,
    )
    env_candidates: list[Path] = []
    if env_hint:
        env_candidates.append(Path(env_hint).expanduser())
    if env_file:
        env_candidates.append(Path(env_file).expanduser())
    env_candidates.append(cfg_yaml.parent / ".env")

    non_secret_keys = frozenset({"FEISHU_ALLOW_BOTS", "FEISHU_REACTIONS", "FEISHU_BOT_OPEN_ID"})
    env_vals: dict[str, str] = {}
    found_env_file = False
    for cand in env_candidates:
        if cand.is_file():
            found_env_file = True
            for k, v in _read_non_secret_env_keys(cand, non_secret_keys).items():
                env_vals.setdefault(k, v)
    env_src = environ if environ is not None else os.environ
    for k in non_secret_keys:
        if k not in env_vals and str(env_src.get(k) or "").strip():
            env_vals[k] = str(env_src[k]).strip()

    if not cfg_yaml.is_file() and not found_env_file:
        return {
            "name": "external_hermes_config",
            "status": "skip",
            "required": False,
            "summary": f"未找到 Hermes 本地配置文件（{cfg_yaml}），跳过 L1 配置一致性检查",
            "details": {"framework": "hermes", "config_path": str(cfg_yaml)},
        }

    yaml_data: dict[str, Any] = {}
    if cfg_yaml.is_file():
        try:
            import yaml  # type: ignore

            loaded = yaml.safe_load(cfg_yaml.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                yaml_data = loaded
        except Exception as exc:
            return {
                "name": "external_hermes_config",
                "status": "skip",
                "required": False,
                "summary": f"无法解析 Hermes 配置文件（{cfg_yaml}：{type(exc).__name__}），跳过检查",
                "details": {"framework": "hermes", "config_path": str(cfg_yaml)},
            }

    issues: list[str] = []
    snippets: list[str] = []

    allow_bots = env_vals.get("FEISHU_ALLOW_BOTS", "").strip().lower()
    if allow_bots not in {"mentions", "all"}:
        issues.append(f"FEISHU_ALLOW_BOTS={allow_bots or '未设置'}（默认会拒收同伴 Bot @）")
        snippets.append("FEISHU_ALLOW_BOTS=mentions")

    gw = yaml_data.get("gateway") if isinstance(yaml_data.get("gateway"), dict) else {}
    blg = gw.get("bot_loop_guard") if isinstance(gw.get("bot_loop_guard"), dict) else {}
    if blg.get("bot_replies_expect_reply") is not True:
        issues.append("gateway.bot_loop_guard.bot_replies_expect_reply 未设为 true（第 2 轮引用追问会被吞）")
        snippets.append("gateway:\n  bot_loop_guard:\n    bot_replies_expect_reply: true\n    max_hops: 20\n    max_events: 40")

    raw_rx = env_vals.get("FEISHU_REACTIONS", "").strip().lower()
    reaction_owner = (
        "custom (FEISHU_REACTIONS=false)"
        if raw_rx in {"false", "0", "no", "off"}
        else "hermes_native (保留原生 Typing+CrossMark，无需外挂 OK)"
    )
    has_bot_oid_fallback = bool(env_vals.get("FEISHU_BOT_OPEN_ID", "").strip())
    oid_note = "已配 FEISHU_BOT_OPEN_ID 兜底" if has_bot_oid_fallback else "可选：在 .env 补 FEISHU_BOT_OPEN_ID 作启动探测兜底"

    if issues:
        return {
            "name": "external_hermes_config",
            "status": "warn",
            "required": False,
            "summary": f"Hermes 跨 Bot 互通配置有 {len(issues)} 项待补齐：{'；'.join(issues)}（表情：{reaction_owner}；{oid_note}）",
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "issues": issues,
                "reaction_owner": reaction_owner,
                "has_bot_open_id_fallback": has_bot_oid_fallback,
                "fix_snippet": "\n".join(snippets),
            },
        }
    return {
        "name": "external_hermes_config",
        "status": "pass",
        "required": False,
        "summary": f"Hermes 跨 Bot 互通配置就绪（FEISHU_ALLOW_BOTS={allow_bots}、bot_replies_expect_reply=true；表情：{reaction_owner}；{oid_note}）",
        "details": {
            "framework": "hermes",
            "config_path": str(cfg_yaml),
            "reaction_owner": reaction_owner,
            "has_bot_open_id_fallback": has_bot_oid_fallback,
        },
    }


def check_external_approval_policy(
    *,
    config_path: str | Path | None = None,
    agent: str | None = None,
    env_file: str | Path | None = None,
    target_app_id: str | None = None,
    local_receiver_checks: list[dict[str, Any]] | None = None,
    home_dir: Path | None = None,
    environ: dict[str, str] | None = None,
) -> dict[str, Any] | None:
    """Read-only, zero-PII check of external framework (Hermes) execution approval timeout.

    Reads ONLY `approvals.mode` and `approvals.timeout` from the target profile's `config.yaml`;
    never reads, stores, or prints `approvals.approvers`.
    """
    home = (home_dir or Path.home()).expanduser().resolve()
    should_check, env_hint = _is_hermes_target(
        config_path=config_path,
        agent=agent,
        env_file=env_file,
        target_app_id=target_app_id,
        local_receiver_checks=local_receiver_checks,
        home=home,
        environ=environ,
    )
    if not should_check:
        return None

    cfg_yaml = _resolve_hermes_config_path(
        env_file=env_hint or env_file,
        target_app_id=target_app_id,
        home=home,
        environ=environ,
    )
    fix_cmd = "hermes config set approvals.timeout 3600"
    manual_hint = (
        f"若 agent 自身无法执行该命令（会被它自己的审批门禁拦住），"
        f"请人类在终端手动执行：{fix_cmd}"
    )

    if not cfg_yaml.is_file():
        return {
            "name": "external_approval_policy",
            "status": "skip",
            "required": False,
            "summary": f"未找到外部框架配置文件（{cfg_yaml}），跳过审批时效检查",
            "details": {"framework": "hermes", "config_path": str(cfg_yaml)},
        }

    try:
        import yaml

        parsed = yaml.safe_load(cfg_yaml.read_text(encoding="utf-8")) or {}
    except ImportError:
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": (
                f"缺少 PyYAML 依赖，无法读取 {cfg_yaml} 校验 approvals.timeout；"
                "请运行 `uv pip install -r requirements.lock` 或 `pip install pyyaml`"
            ),
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "fix_snippet": "uv pip install -r requirements.lock",
            },
        }
    except Exception as exc:
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": f"外部框架配置文件 {cfg_yaml} 解析失败（{type(exc).__name__}），无法校验 approvals.timeout",
            "details": {"framework": "hermes", "config_path": str(cfg_yaml)},
        }

    approvals = parsed.get("approvals") if isinstance(parsed, dict) else None
    mode_raw = approvals.get("mode") if isinstance(approvals, dict) else None
    # PyYAML 1.1 parses unquoted `mode: off` as boolean False.
    mode_str = "off" if mode_raw is False else (str(mode_raw).strip().lower() if mode_raw is not None else None)

    if mode_str == "off":
        return {
            "name": "external_approval_policy",
            "status": "skip",
            "required": False,
            "summary": (
                f"Hermes 执行审批门禁已关闭（{cfg_yaml} 中 approvals.mode=off）；"
                "任务不会被审批超时阻断，但高风险命令也无人把关，请人工确认是否符合预期"
            ),
            "details": {"framework": "hermes", "config_path": str(cfg_yaml), "mode": "off"},
        }

    has_timeout = isinstance(approvals, dict) and "timeout" in approvals and approvals["timeout"] is not None
    if not has_timeout:
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": (
                f"未在 {cfg_yaml} 中找到 approvals.timeout，将使用框架默认值（300s），"
                f"在同伴 Bot 异步派发场景下可能短于人工响应窗口导致静默 BLOCKED；建议设为 3600。{manual_hint}"
            ),
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "mode": mode_str,
                "timeout": None,
                "fix_snippet": fix_cmd,
            },
        }

    raw_timeout = approvals["timeout"]
    if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)):
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": (
                f"Hermes 执行审批配置 approvals.timeout={raw_timeout!r}（{cfg_yaml}）无效；"
                f"请改为 3600。{manual_hint}"
            ),
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "mode": mode_str,
                "timeout": raw_timeout,
                "fix_snippet": fix_cmd,
            },
        }

    timeout_val = float(raw_timeout)
    timeout_disp = int(timeout_val) if timeout_val.is_integer() else timeout_val
    if timeout_val <= 0:
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": (
                f"Hermes 执行审批配置 approvals.timeout={timeout_disp}（{cfg_yaml}）会导致立即超时"
                f"（注意 <=0 不是无上限，而是 0 秒窗口必挂 BLOCKED）；请立即改为 3600。{manual_hint}"
            ),
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "mode": mode_str,
                "timeout": timeout_disp,
                "fix_snippet": fix_cmd,
            },
        }

    if timeout_val < 600:
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": (
                f"Hermes 执行审批仅 {timeout_disp}s 自动过期（{cfg_yaml} 中 approvals.timeout={timeout_disp}），"
                f"同伴 Bot 异步任务在人类未及时点击时会静默 BLOCKED；建议设为 3600。{manual_hint}"
            ),
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "mode": mode_str,
                "timeout": timeout_disp,
                "fix_snippet": fix_cmd,
            },
        }

    # Zero-PII check: test whether `approvals.approvers` contains wildcard `*` or omits `approvers_only: true`
    # (never store or print any real open_id / union_id).
    raw_approvers = approvals.get("approvers") if isinstance(approvals, dict) else None
    approvers_only = bool(approvals.get("approvers_only", False)) if isinstance(approvals, dict) else False
    has_wildcard_approver = (
        (isinstance(raw_approvers, str) and raw_approvers.strip() == "*")
        or (isinstance(raw_approvers, list) and any(isinstance(x, str) and x.strip() == "*" for x in raw_approvers))
    )
    if has_wildcard_approver:
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": (
                f"Hermes 审批人配置 approvals.approvers 包含通配符 `*`（{cfg_yaml}），"
                "群内任意准入成员均可点击同意；建议收窄为主人 ID（同时列出 ou_... 与 on_.../租户 user_id）并开启 approvers_only: true"
            ),
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "mode": mode_str,
                "timeout": timeout_disp,
                "wildcard_approvers": True,
                "approvers_only": approvers_only,
                "fix_snippet": (
                    "approvals:\n"
                    "  approvers_only: true\n"
                    "  approvers:\n"
                    "    - ou_<本应用视角下的主人open_id>\n"
                    "    - on_<主人union_id或租户user_id(如有)>"
                ),
            },
        }

    if raw_approvers and not approvers_only:
        return {
            "name": "external_approval_policy",
            "status": "warn",
            "required": False,
            "summary": (
                f"Hermes 已配置 approvals.approvers 但未开启 approvals_only: true（{cfg_yaml}），"
                "同伴 Bot 发起的回合仍可能由发起方通过 may_answer；建议同时开启 approvers_only: true 并核对主人多形态 ID（ou_/on_）"
            ),
            "details": {
                "framework": "hermes",
                "config_path": str(cfg_yaml),
                "mode": mode_str,
                "timeout": timeout_disp,
                "wildcard_approvers": False,
                "approvers_only": False,
                "fix_snippet": "approvals:\n  approvers_only: true",
            },
        }

    return {
        "name": "external_approval_policy",
        "status": "pass",
        "required": False,
        "summary": (
            f"Hermes 审批时效已设为 {timeout_disp}s（{cfg_yaml} 中 approvals.timeout={timeout_disp}），"
            "同伴 Bot 异步任务不会因短时人工响应延迟被静默丢弃"
        ),
        "details": {
            "framework": "hermes",
            "config_path": str(cfg_yaml),
            "mode": mode_str,
            "timeout": timeout_disp,
            "wildcard_approvers": False,
            "approvers_only": approvers_only,
        },
    }


def _has_missing_scope_error(report: dict[str, Any]) -> list[str]:
    missing: list[str] = []
    seen: set[str] = set()
    for c in report.get("checks") or []:
        if c.get("status") not in {"fail", "warn"}:
            continue
        details = c.get("details") or {}
        if details.get("code") == 99991672:
            for s in details.get("missing_scopes") or [c.get("name", "unknown")]:
                if s not in seen:
                    seen.add(s)
                    missing.append(s)
    return missing


def run_doctor_wait_scopes(
    *,
    wait_timeout: int = 180,
    wait_interval: float = 5.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    **doctor_kwargs: Any,
) -> dict[str, Any]:
    """Poll `run_doctor` (refreshing tenant_access_token each round) until 99991672 clears or timeout."""
    deadline = monotonic_fn() + max(0, int(wait_timeout))
    attempts = 0
    while True:
        attempts += 1
        report = run_doctor(**doctor_kwargs)
        missing = _has_missing_scope_error(report)
        if not missing:
            report["wait_scopes"] = {"attempts": attempts, "timed_out": False}
            report["checks"].append({
                "name": "event_subscription_notice",
                "status": "warn",
                "required": False,
                "summary": (
                    f"已探测接口权限均已通过（共轮询 {attempts} 次，未再出现 99991672）；"
                    "注意未实测的接口权限（如未加 --probe-send 时的发消息/表情权限）以及飞书事件/回调订阅"
                    "（im.message.receive_v1、card.action.trigger）无法只读查询，仍需在开放平台人工确认并发布。"
                ),
            })
            return report
        remaining = deadline - monotonic_fn()
        if remaining <= 0:
            report["ok"] = False
            report["wait_scopes"] = {"attempts": attempts, "timed_out": True, "missing_scopes": missing}
            report["checks"].append({
                "name": "wait_scopes",
                "status": "fail",
                "required": True,
                "summary": (
                    f"等待权限生效超时（已等 {wait_timeout}s / {attempts} 次，仍缺 {', '.join(missing)}）；"
                    "请确认已在开放平台「创建版本并点击发布」（企业版应用可能需管理员审批）。"
                ),
            })
            return report
        sleep_fn(min(float(wait_interval), remaining))


def _run_live_probe(
    req: Callable[..., dict[str, Any]],
    domain: str,
    auth_headers: dict[str, str],
    app_id: str,
    chat_id: str,
    add_check: Callable[..., None],
) -> None:
    created_ids: list[str] = []
    try:
        send_res = req(
            "POST",
            f"{domain}/open-apis/im/v1/messages",
            headers=auth_headers,
            params={"receive_id_type": "chat_id"},
            json_body={
                "receive_id": chat_id,
                "msg_type": "text",
                "content": json.dumps({"text": "[feishu-at doctor] 探针测试消息（将自动撤回）"}, ensure_ascii=False),
                "uuid": f"fac-doc-{uuid4().hex[:24]}",
            },
            timeout=10,
        )
        if send_res.get("code") != 0:
            err = describe_feishu_error(app_id, send_res, context="probe_send")
            add_check("probe_send", "fail", f"探针发送消息失败（code={err.get('code')}）", details=err)
            return
        root_mid = (send_res.get("data") or {}).get("message_id")
        if not root_mid:
            add_check("probe_send", "fail", "探针发送成功但未返回 message_id")
            return
        created_ids.append(root_mid)
        add_check("probe_send", "pass", f"群内发消息正常（message_id={root_mid}）")

        react_res = req(
            "POST",
            f"{domain}/open-apis/im/v1/messages/{root_mid}/reactions",
            headers=auth_headers,
            json_body={"reaction_type": {"emoji_type": "OK"}},
            timeout=10,
        )
        if react_res.get("code") == 0:
            add_check("probe_reaction", "pass", "OK 表情回执正常（im:message.reactions:write_only 已就绪）")
        else:
            err = describe_feishu_error(app_id, react_res, context="probe_reaction")
            add_check("probe_reaction", "fail", f"OK 表情回执失败（code={err.get('code')}）", details=err)

        reply_res = req(
            "POST",
            f"{domain}/open-apis/im/v1/messages/{root_mid}/reply",
            headers=auth_headers,
            json_body={
                "msg_type": "text",
                "content": json.dumps({"text": "[feishu-at doctor] 引用回复探针（将自动撤回）"}, ensure_ascii=False),
                "uuid": f"fac-doc-r-{uuid4().hex[:22]}",
            },
            timeout=10,
        )
        if reply_res.get("code") == 0:
            reply_mid = (reply_res.get("data") or {}).get("message_id")
            if reply_mid:
                created_ids.append(reply_mid)
            add_check("probe_reply", "pass", "引用回复链路正常")
        else:
            err = describe_feishu_error(app_id, reply_res, context="probe_reply")
            add_check("probe_reply", "fail", f"引用回复失败（code={err.get('code')}）", details=err)
    finally:
        recalled = 0
        failed_ids: list[str] = []
        for mid in reversed(created_ids):
            ok = False
            for attempt in range(1, 4):
                try:
                    del_res = req("DELETE", f"{domain}/open-apis/im/v1/messages/{mid}", headers=auth_headers, timeout=10)
                    if del_res.get("code") == 0:
                        ok = True
                        break
                except Exception:
                    pass
                if attempt < 3:
                    time.sleep(0.5 * attempt)
            if ok:
                recalled += 1
            else:
                failed_ids.append(mid)
        if created_ids:
            if failed_ids:
                add_check(
                    "probe_cleanup",
                    "warn",
                    f"探针消息自动撤回 {recalled}/{len(created_ids)}（残留未撤回：{', '.join(failed_ids)}，请手工清理）",
                    required=False,
                    details={"recalled": recalled, "total": len(created_ids), "remaining_message_ids": failed_ids},
                )
            else:
                add_check(
                    "probe_cleanup",
                    "pass",
                    f"探针消息自动撤回 {recalled}/{len(created_ids)}",
                    required=False,
                )


def _finalize_report(
    app_id: str | None,
    bot_name: str | None,
    bot_open_id: str | None,
    chat_id: str | None,
    checks: list[dict[str, Any]],
    warnings: list[str],
) -> dict[str, Any]:
    failed_required = [c for c in checks if c["status"] == "fail" and c.get("required", True)]
    return {
        "ok": len(failed_required) == 0,
        "app_id": app_id,
        "bot_name": bot_name,
        "bot_open_id": bot_open_id,
        "chat_id": chat_id,
        "checks": checks,
        "warnings": warnings,
    }


def format_doctor_report(report: dict[str, Any]) -> str:
    icon = {"pass": "[PASS]", "warn": "[WARN]", "fail": "[FAIL]", "skip": "[SKIP]"}
    lines = ["feishu-at doctor 自检报告"]
    if report.get("app_id"):
        lines.append(
            f"App ID: {report['app_id']}"
            + (f" | Bot: {report.get('bot_name')} ({report.get('bot_open_id')})" if report.get("bot_open_id") else "")
        )
    if report.get("chat_id"):
        lines.append(f"Target Chat: {report['chat_id']}")
    lines.append("-" * 60)
    for c in report.get("checks") or []:
        lines.append(f"{icon.get(c['status'], '[INFO]')} {c['name']}: {c['summary']}")
        details = c.get("details") or {}
        if details.get("missing_scopes"):
            lines.append(f"       缺失权限: {', '.join(details['missing_scopes'])}")
        if details.get("auth_url"):
            lines.append(f"       一键开通链接: {details['auth_url']}")
        if details.get("hint"):
            lines.append(f"       建议操作: {details['hint']}")
        if details.get("fix_snippet"):
            lines.append("       可直接复制命令:")
            for snip_line in str(details["fix_snippet"]).splitlines():
                lines.append(f"         {snip_line}")
    lines.append("-" * 60)
    lines.append("结论: 全部必检项通过 ✅" if report.get("ok") else "结论: 存在必检失败项，请按上方提示修复后重跑 `feishu-at doctor` ❌")
    return "\n".join(lines)
