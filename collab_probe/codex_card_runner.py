"""General-purpose Codex stdio runner bridged to Feishu interactive approval cards.

Uses the nonblocking ApprovalProtocol so command approval callbacks never block
the protocol reader, and delegates each command approval independently to a
single-use approval-v10 interactive card sent to the bound human requester.
"""
import inspect
import json
import logging
import os
from pathlib import Path
import queue
import re
import shlex
import shutil
import signal
import subprocess
import threading
import time
import tomllib
from uuid import uuid4

from .approval_card import build_consumed_card
from .codex_approval_protocol import ApprovalProtocol, ProtocolClosedError, ProtocolError, typed_id
from .runtime import EngineOutput

logger = logging.getLogger(__name__)

APPROVAL_METHOD = "item/commandExecution/requestApproval"
FILE_CHANGE_APPROVAL_METHOD = "item/fileChange/requestApproval"
DEFAULT_CLI = os.environ.get("CODEX_CLI_PATH") or shutil.which("codex") or "/opt/homebrew/bin/codex"


def _copy_private_auth(codex_home: Path, original_home: Path) -> None:
    """Replace the shared auth symlink with a regular 0600 copy so writes never touch ~/.codex."""
    auth = codex_home / "auth.json"
    src = original_home / "auth.json"
    if not src.exists():
        return
    content = src.read_bytes()
    if auth.is_symlink() or auth.exists():
        auth.unlink()
    fd = os.open(auth, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        os.chmod(auth, 0o600)
        with os.fdopen(fd, "wb") as out:
            out.write(content)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise


def _build_child_env(codex_home: Path, original_home: Path) -> dict[str, str]:
    """Build isolated CODEX_HOME env and propagate provider API key from private auth.json."""
    env = {"CODEX_HOME": str(codex_home)}
    cfg_path = codex_home / "config.toml"
    if not cfg_path.exists():
        cfg_path = original_home / "config.toml"
    auth_path = codex_home / "auth.json"
    if not auth_path.exists():
        auth_path = original_home / "auth.json"
    if cfg_path.exists() and auth_path.exists():
        try:
            cfg = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
            provider_id = cfg.get("model_provider", "openai")
            provider = (cfg.get("model_providers") or {}).get(provider_id, {})
            env_key = provider.get("env_key")
            if isinstance(env_key, str) and env_key:
                auth_data = json.loads(auth_path.read_text(encoding="utf-8"))
                secret = auth_data.get(env_key) or auth_data.get("OPENAI_API_KEY")
                if isinstance(secret, str) and secret:
                    env[env_key] = secret
        except Exception:
            pass
    return env


def _stop_child_group(child) -> None:
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(child.pid, sig)
        except ProcessLookupError:
            pass
        except PermissionError:
            try:
                child.wait(timeout=0.25)
            except subprocess.TimeoutExpired:
                pass
            try:
                os.killpg(child.pid, sig)
            except ProcessLookupError:
                pass
        if sig == signal.SIGTERM:
            try:
                child.wait(timeout=0.2)
                return
            except subprocess.TimeoutExpired:
                pass
    try:
        child.wait(timeout=1.0)
    except subprocess.TimeoutExpired:
        pass


def _path_allowed(cwd: str, allowed_roots: tuple[Path, ...] | None) -> bool:
    if not allowed_roots:
        return True
    try:
        resolved = Path(cwd).resolve()
    except OSError:
        return False
    for root in allowed_roots:
        try:
            resolved.relative_to(root.resolve())
            return True
        except ValueError:
            continue
    return False


_SYSTEM_BIN_PREFIXES = ("/bin/", "/usr/bin/", "/usr/local/bin/", "/opt/homebrew/bin/")
_SHELL_WRAPPERS = {"/bin/zsh", "/bin/bash", "/bin/sh", "zsh", "bash", "sh"}
_ABS_PATH_RE = re.compile(r"(?<![A-Za-z0-9_.:])(/[A-Za-z0-9._~@%+\-/]+)")
_NET_URL_RE = re.compile(r"\b(?:https?|wss?|ftp)://[^\s'\"]+", re.IGNORECASE)
_DESTRUCTIVE_VERBS = {"rm", "rmdir", "unlink", "shred", "truncate", "dd", "mkfs"}


def _sensitive_credential_roots() -> tuple[Path, ...]:
    home = Path.home().resolve()
    return (
        home / ".ssh",
        home / ".gnupg",
        home / ".aws",
        home / ".codex" / "auth.json",
        Path("/etc/shadow"),
    )


def _is_sensitive_path(path_str: str, base: Path) -> bool:
    try:
        raw = path_str.replace("${HOME}", str(Path.home())).replace("$HOME", str(Path.home()))
        p = Path(raw).expanduser()
        resolved = (base / p).resolve() if not p.is_absolute() else p.resolve()
    except OSError:
        return False
    home = Path.home().resolve()
    if resolved.parent == home and resolved.name.startswith(".feishu-collab") and resolved.name.endswith(".env"):
        return True
    for root in _sensitive_credential_roots():
        try:
            resolved.relative_to(root)
            return True
        except ValueError:
            continue
    return False


def _command_hits_hard_redline(command: str, cwd: str, command_actions: list | None = None) -> str | None:
    """Tier-1 hard redlines that are never approved via card: credential stores and root wipes."""
    base = Path(cwd).resolve()
    if _is_sensitive_path(cwd, base):
        return f"敏感凭据路径：{cwd}"
    if isinstance(command_actions, list):
        for act in command_actions:
            if not isinstance(act, dict):
                continue
            for key in ("path", "target", "cwd"):
                val = act.get(key)
                if isinstance(val, str) and val.strip() and _is_sensitive_path(val, base):
                    return f"敏感凭据路径：{val}"
    inner = _unwrap_shell_command(command)
    try:
        tokens = shlex.split(inner)
    except ValueError:
        tokens = inner.split()
    # Block catastrophic root/home wipes (e.g. rm -rf / or rm -rf ~).
    if tokens and Path(tokens[0]).name == "rm":
        has_recursive = any(
            t.startswith("-") and not t.startswith("--") and ("r" in t or "R" in t)
            or t == "--recursive"
            for t in tokens[1:]
        )
        if has_recursive:
            home_str = str(Path.home().resolve())
            for t in tokens[1:]:
                if t.startswith("-"):
                    continue
                cleaned = t.strip().strip("'\"")
                if cleaned in {"/", "/*", "~", "~/", "$HOME", "${HOME}", home_str, home_str + "/"}:
                    return f"灾难性目录删除：{cleaned}"
    for tok in tokens:
        cleaned = tok.strip().strip("'\"")
        if not cleaned:
            continue
        if cleaned == "~" or cleaned.startswith("~/") or "$HOME" in cleaned or "${HOME}" in cleaned:
            if _is_sensitive_path(cleaned, base):
                return f"敏感凭据路径：{cleaned}"
        scan_target = _NET_URL_RE.sub("", cleaned)
        for match in _ABS_PATH_RE.finditer(scan_target):
            if _is_sensitive_path(match.group(1), base):
                return f"敏感凭据路径：{match.group(1)}"
    return None


def _split_shell_segments(inner: str) -> list[str] | None:
    """Split a shell command on unquoted `&&`, `||`, `;`, `|`, and newlines.

    Returns None if quotes are unbalanced (fail-closed).
    """
    segments: list[str] = []
    buf: list[str] = []
    quote: str | None = None
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if quote == "'":
            buf.append(ch)
            if ch == "'":
                quote = None
            i += 1
            continue
        if quote == '"':
            if ch == "\\" and i + 1 < n:
                buf.append(ch)
                buf.append(inner[i + 1])
                i += 2
                continue
            buf.append(ch)
            if ch == '"':
                quote = None
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            buf.append(ch)
            buf.append(inner[i + 1])
            i += 2
            continue
        if ch in {"'", '"'}:
            quote = ch
            buf.append(ch)
            i += 1
            continue
        if ch == "\n" or ch == ";":
            seg = "".join(buf).strip()
            if seg:
                segments.append(seg)
            buf = []
            i += 1
            continue
        if ch == "&" and i + 1 < n and inner[i + 1] == "&":
            seg = "".join(buf).strip()
            if seg:
                segments.append(seg)
            buf = []
            i += 2
            continue
        if ch == "|":
            seg = "".join(buf).strip()
            if seg:
                segments.append(seg)
            buf = []
            i += 2 if (i + 1 < n and inner[i + 1] == "|") else 1
            continue
        buf.append(ch)
        i += 1
    if quote is not None:
        return None
    tail = "".join(buf).strip()
    if tail:
        segments.append(tail)
    return segments


def _strip_unquoted_harmless_redirects(inner: str) -> str:
    """Strip unquoted `2>/dev/null` and `2>&1` without altering quoted strings."""
    out: list[str] = []
    quote: str | None = None
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if quote == "'":
            out.append(ch)
            if ch == "'":
                quote = None
            i += 1
            continue
        if quote == '"':
            if ch == "\\" and i + 1 < n:
                out.append(ch)
                out.append(inner[i + 1])
                i += 2
                continue
            out.append(ch)
            if ch == '"':
                quote = None
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            out.append(ch)
            out.append(inner[i + 1])
            i += 2
            continue
        if ch in {"'", '"'}:
            quote = ch
            out.append(ch)
            i += 1
            continue
        m = re.match(r"2>\s*/dev/null\b|2>&1\b", inner[i:])
        if m and (i == 0 or inner[i - 1].isspace() or inner[i - 1] in {";", "|", "&"}):
            i += m.end()
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _has_unquoted_shell_metachars(inner: str) -> bool:
    """Return True if unquoted command substitution (`$()` / backtick) or output redirection is present."""
    return _has_unquoted_cmd_subst(inner) or _has_unquoted_redirect(inner)


def _has_unquoted_cmd_subst(inner: str) -> bool:
    quote: str | None = None
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if quote == "'":
            if ch == "'":
                quote = None
            i += 1
            continue
        if quote == '"':
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == "`" or (ch == "$" and i + 1 < n and inner[i + 1] == "("):
                return True
            if ch == '"':
                quote = None
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            i += 2
            continue
        if ch in {"'", '"'}:
            quote = ch
            i += 1
            continue
        if ch == "`" or (ch == "$" and i + 1 < n and inner[i + 1] == "("):
            return True
        i += 1
    return False


def _has_unquoted_redirect(inner: str) -> bool:
    quote: str | None = None
    i = 0
    n = len(inner)
    while i < n:
        ch = inner[i]
        if quote == "'":
            if ch == "'":
                quote = None
            i += 1
            continue
        if quote == '"':
            if ch == "\\" and i + 1 < n:
                i += 2
                continue
            if ch == '"':
                quote = None
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            i += 2
            continue
        if ch in {"'", '"'}:
            quote = ch
            i += 1
            continue
        if ch == ">":
            return True
        i += 1
    return False


def _command_is_destructive(command: str) -> str | None:
    inner = _unwrap_shell_command(command)
    segments = _split_shell_segments(inner)
    if segments is None:
        segments = re.split(r"(?:&&|\|\||;|\||\n)", inner)
    for seg in segments:
        try:
            parts = shlex.split(seg)
        except ValueError:
            parts = seg.split()
        if not parts:
            continue
        # Skip leading env assignments (e.g. FOO=1 rm ...)
        idx = 0
        while idx < len(parts) and "=" in parts[idx] and not parts[idx].startswith("-"):
            idx += 1
        if idx >= len(parts):
            continue
        cmd_name = Path(parts[idx]).name
        if cmd_name in _DESTRUCTIVE_VERBS:
            return f"包含删除或破坏性命令 `{cmd_name}`"
        if cmd_name == "git" and idx + 1 < len(parts):
            sub = parts[idx + 1]
            rest = parts[idx + 2:]
            if sub == "reset" and "--hard" in rest:
                return "包含不可逆 `git reset --hard`"
            if sub == "clean" and any("f" in t for t in rest if t.startswith("-")):
                return "包含删除未跟踪文件的 `git clean`"
    return None


def _unwrap_shell_command(command: str) -> str:
    try:
        parts = shlex.split(command)
    except ValueError:
        return command
    if len(parts) >= 3 and parts[0] in _SHELL_WRAPPERS and parts[1] in {"-c", "-lc", "-cl"}:
        return parts[2]
    return command


def _command_targets_outside(
    command: str,
    cwd: str,
    allowed_roots: tuple[Path, ...] | None,
    command_actions: list | None = None,
) -> str | None:
    """Return an offending path string if command references a path outside allowed_roots."""
    if not allowed_roots:
        return None
    base = Path(cwd).resolve()

    if isinstance(command_actions, list):
        for act in command_actions:
            if not isinstance(act, dict):
                continue
            for key in ("path", "target", "cwd"):
                val = act.get(key)
                if isinstance(val, str) and val.strip():
                    candidate = Path(val).expanduser()
                    resolved = (base / candidate) if not candidate.is_absolute() else candidate
                    if not _path_allowed(str(resolved), allowed_roots):
                        return val

    inner = _unwrap_shell_command(command)
    try:
        tokens = shlex.split(inner)
    except ValueError:
        tokens = inner.split()

    def check_token(tok: str, *, is_redirect_target: bool) -> str | None:
        cleaned = tok.strip().strip("'\"")
        if not cleaned:
            return None
        if cleaned == "~" or cleaned.startswith("~/"):
            expanded = str(Path(cleaned).expanduser())
            if not _path_allowed(expanded, allowed_roots):
                return cleaned
            return None
        if "$HOME" in cleaned or "${HOME}" in cleaned:
            expanded = cleaned.replace("${HOME}", str(Path.home())).replace("$HOME", str(Path.home()))
            if not _path_allowed(expanded, allowed_roots):
                return cleaned
            return None
        if cleaned == ".." or cleaned.startswith("../") or "/../" in cleaned or cleaned.endswith("/.."):
            resolved = base / cleaned
            if not _path_allowed(str(resolved), allowed_roots):
                return cleaned
            return None
        scan_target = _NET_URL_RE.sub("", cleaned)
        for match in _ABS_PATH_RE.finditer(scan_target):
            path_str = match.group(1)
            if path_str == "/dev/null":
                continue
            if not is_redirect_target and any(path_str.startswith(pref) for pref in _SYSTEM_BIN_PREFIXES):
                continue
            if not _path_allowed(path_str, allowed_roots):
                return path_str
        return None

    redirect_next = False
    for tok in tokens:
        if tok in {">", ">>", "1>", "1>>", "2>", "2>>", "&>", "&>>", ">|"}:
            redirect_next = True
            continue
        is_redir = redirect_next
        redirect_next = False
        # Handle glued redirections like >/tmp/foo or 2>>/tmp/bar
        redir_match = re.match(r"^(?:\d|&)?>>?\|?(.+)$", tok)
        if redir_match:
            bad = check_token(redir_match.group(1), is_redirect_target=True)
            if bad:
                return bad
            continue
        bad = check_token(tok, is_redirect_target=is_redir)
        if bad:
            return bad
    return None


_SAFE_READONLY_BINS = frozenset({
    "ls", "pwd", "cat", "head", "tail", "wc", "grep", "egrep", "fgrep", "rg",
    "which", "whereis", "type", "stat", "file", "tree", "echo", "printf",
    "true", "false", "basename", "dirname", "realpath", "uname", "whoami",
    "id", "date", "uniq", "cut", "tr", "diff", "nl", "less", "more",
    "ps", "pgrep", "uptime", "df", "du", "hostname", "sw_vers", "lsof",
})
_SAFE_GIT_READONLY_SUBS = frozenset({
    "status", "log", "show", "diff", "rev-parse", "ls-files", "ls-tree",
    "describe", "shortlog", "blame", "grep",
})
_SAFE_GIT_BRANCH_READONLY_FLAGS = frozenset({
    "-a", "--all", "-r", "--remotes", "-v", "-vv", "--verbose",
    "--list", "--show-current", "--no-color", "--color",
})
_SAFE_ACP_READONLY_TOOLS = frozenset({
    "read_file", "grep_search", "find_by_name", "list_dir", "view_file",
    "view_file_outline", "view_code_item",
})
_SENSITIVE_CONFIG_READ_RE = re.compile(
    r"(?:\.cloudflared/|(?<![A-Za-z0-9_])\.env(?:\.[A-Za-z0-9._-]+)?\b|\.(?:pem|key|p12|netrc|npmrc)\b|kube/config|credentials?\.json)",
    re.IGNORECASE,
)
_SHELL_CONTROL_KEYWORDS = frozenset({"for", "while", "until", "if", "then", "else", "elif", "fi", "do", "done", "case", "esac"})
_MUTATING_VERBS = frozenset({
    "touch", "mkdir", "cp", "mv", "tee", "chmod", "chown", "ln", "install",
    "rm", "rmdir", "unlink", "shred", "truncate", "dd", "mkfs",
})
_SERVICE_CONTROL_VERBS = frozenset({"kill", "pkill", "killall", "systemctl", "brew"})
_NETWORK_VERBS = frozenset({"curl", "wget", "nc", "ncat", "ssh", "scp", "sftp", "rsync", "ping", "dig", "nslookup"})
_SCRIPT_RUNNER_VERBS = frozenset({"python", "python3", "node", "npm", "npx", "pnpm", "yarn", "uv", "pip", "pip3", "bash", "sh", "zsh", "ruby", "perl", "go", "cargo", "make"})
_MAX_DISCLOSURE_RAW_CMD = 2500
_LARK_MUTATING_TOKENS = frozenset({
    "create", "update", "delete", "remove", "del", "patch", "put", "post",
    "send", "reply", "forward", "draft", "upload", "move", "copy", "share",
    "grant", "revoke", "add", "edit", "write", "append", "overwrite", "replace",
    "complete", "close", "reopen", "assign", "cancel", "auth", "login", "logout",
    "config", "init",
    "+create", "+update", "+delete", "+remove", "+send", "+reply", "+forward",
    "+draft", "+upload", "+move", "+copy", "+share", "+add", "+edit", "+write",
    "+append", "+overwrite", "+replace", "+complete", "+cancel",
})


def _command_is_lark_mutating(command: str) -> str | None:
    """Flag lark-cli commands that write, delete, send, or change auth/permissions as high-risk."""
    inner = _unwrap_shell_command(command)
    segments = _split_shell_segments(inner)
    if not segments:
        return None
    for seg in segments:
        try:
            parts = shlex.split(seg)
        except ValueError:
            parts = seg.split()
        idx = 0
        while idx < len(parts) and "=" in parts[idx] and not parts[idx].startswith("-"):
            idx += 1
        if idx >= len(parts):
            continue
        cmd_name = Path(parts[idx]).name.lower()
        if cmd_name != "lark-cli":
            continue
        args = parts[idx + 1:]
        for i, arg in enumerate(args):
            low = arg.strip().lower()
            if low in _LARK_MUTATING_TOKENS:
                return f"涉及飞书个人数据的写入/删除/外发或鉴权变更（lark-cli {arg}）"
            if any(low.startswith(pref) for pref in ("+create", "+update", "+delete", "+remove", "+send", "+reply", "+forward", "+add", "+move", "+copy", "+upload", "+share", "+write", "+edit")):
                return f"涉及飞书个人数据的写入/删除/外发或鉴权变更（lark-cli {arg}）"
            if low in {"-x", "--method"} and i + 1 < len(args):
                if args[i + 1].strip().upper() in {"POST", "PUT", "PATCH", "DELETE"}:
                    return f"涉及飞书 API 写操作（lark-cli {args[i + 1].upper()}）"
    return None


def _is_trusted_readonly_bin(raw_cmd: str, *, allow_venv_python: bool = False) -> bool:
    if "/" not in raw_cmd:
        return True
    if any(raw_cmd.startswith(pref) for pref in _SYSTEM_BIN_PREFIXES):
        return True
    if allow_venv_python and (
        raw_cmd.startswith(".venv/bin/python")
        or "/.venv/bin/python" in raw_cmd
    ):
        return True
    return False


def _find_sensitive_config_reads(command: str) -> list[str]:
    inner = _unwrap_shell_command(command)
    try:
        tokens = shlex.split(inner)
    except ValueError:
        tokens = inner.split()
    hits: list[str] = []
    for tok in tokens:
        cleaned = tok.strip().strip("'\"")
        if cleaned and _SENSITIVE_CONFIG_READ_RE.search(cleaned):
            if cleaned not in hits:
                hits.append(cleaned)
    return hits


def _extract_url_hosts(command: str) -> tuple[list[str], list[str]]:
    from urllib.parse import urlparse

    local_hosts: list[str] = []
    public_hosts: list[str] = []
    for match in _NET_URL_RE.finditer(command):
        raw_url = match.group(0).rstrip(".,);:\"'")
        try:
            parsed = urlparse(raw_url)
        except ValueError:
            continue
        host = (parsed.hostname or "").strip().lower()
        if not host:
            continue
        netloc = f"{host}:{parsed.port}" if parsed.port else host
        if host in {"127.0.0.1", "localhost", "::1", "0.0.0.0"}:
            if netloc not in local_hosts:
                local_hosts.append(netloc)
        else:
            if netloc not in public_hosts:
                public_hosts.append(netloc)
    return local_hosts, public_hosts


def _sanitize_plain_note(text: str | None, *, max_len: int = 240) -> str:
    if not isinstance(text, str):
        return ""
    cleaned = re.sub(r"[\r\n\t]+", " ", text)
    cleaned = re.sub(r"[`*_~<>#\[\]]+", "", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    return cleaned[:max_len]


def _command_is_safe_readonly(
    command: str,
    cwd: str,
    allowed_roots: tuple[Path, ...] | None,
    command_actions: list | None = None,
) -> bool:
    """Return True only for provably read-only inspection/test commands with zero write redirects or redlines."""
    if not isinstance(command, str) or not command.strip():
        return False
    if _command_hits_hard_redline(command, cwd, command_actions) is not None:
        return False
    if _command_is_destructive(command) is not None:
        return False
    if allowed_roots and (
        not _path_allowed(cwd, allowed_roots)
        or _command_targets_outside(command, cwd, allowed_roots, command_actions) is not None
    ):
        return False
    inner = _unwrap_shell_command(command)
    if _find_sensitive_config_reads(inner):
        return False
    stripped = _strip_unquoted_harmless_redirects(inner)
    if _has_unquoted_shell_metachars(stripped):
        return False
    segments = _split_shell_segments(stripped)
    if not segments:
        return False
    for seg in segments:
        try:
            parts = shlex.split(seg)
        except ValueError:
            return False
        idx = 0
        while idx < len(parts) and "=" in parts[idx] and not parts[idx].startswith("-"):
            idx += 1
        if idx >= len(parts):
            return False
        raw_cmd = parts[idx]
        cmd_name = Path(raw_cmd).name
        args = parts[idx + 1:]
        if cmd_name in _SAFE_READONLY_BINS:
            if not _is_trusted_readonly_bin(raw_cmd):
                return False
            continue
        if cmd_name == "sort":
            if not _is_trusted_readonly_bin(raw_cmd):
                return False
            if any(a == "-o" or a.startswith("-o") or a == "--output" or a.startswith("--output=") for a in args):
                return False
            continue
        if cmd_name == "find":
            if not _is_trusted_readonly_bin(raw_cmd):
                return False
            if any(a in {"-delete", "-exec", "-execdir", "-ok", "-okdir", "-fprint", "-fprintf", "-fls"} for a in args):
                return False
            continue
        if cmd_name == "sed":
            if not _is_trusted_readonly_bin(raw_cmd):
                return False
            if "-n" not in args or any(a == "-i" or a.startswith("-i") or a in {"-f", "--file"} for a in args):
                return False
            non_flag_args = [a for a in args if not a.startswith("-")]
            if not non_flag_args or not re.fullmatch(r"\d+(?:,\d+|\$)?p", non_flag_args[0]):
                return False
            continue
        if cmd_name == "git":
            if not _is_trusted_readonly_bin(raw_cmd):
                return False
            gidx = 0
            while gidx < len(args) and args[gidx].startswith("-"):
                if args[gidx] == "-C" and gidx + 1 < len(args):
                    gidx += 2
                else:
                    gidx += 1
            if gidx >= len(args):
                return False
            sub = args[gidx]
            sub_args = args[gidx + 1:]
            if sub in _SAFE_GIT_READONLY_SUBS:
                continue
            if sub == "branch" and all(a in _SAFE_GIT_BRANCH_READONLY_FLAGS for a in sub_args):
                continue
            if sub == "remote" and (not sub_args or sub_args == ["-v"]):
                continue
            if sub == "config" and any(a in {"--get", "--list", "-l"} for a in sub_args) and not any(
                a in {"--unset", "--unset-all", "--add", "--replace-all"} for a in sub_args
            ):
                continue
            return False
        if cmd_name == "launchctl":
            if not _is_trusted_readonly_bin(raw_cmd):
                return False
            if args and args[0] == "list":
                continue
            return False
        if cmd_name in {"python", "python3"} or cmd_name.startswith("python3."):
            if not _is_trusted_readonly_bin(raw_cmd, allow_venv_python=True):
                return False
            if len(args) >= 2 and args[0] == "-m" and args[1] == "pytest":
                continue
            return False
        return False
    return True


def _analyze_shell_command(command: str, cwd: str, *, network_context: dict | None = None) -> dict:
    """Deterministically extract host-verified Chinese facts from a shell command."""
    inner = _unwrap_shell_command(command)
    stripped = _strip_unquoted_harmless_redirects(inner)
    has_cmd_subst = _has_unquoted_cmd_subst(stripped)
    has_redirect = _has_unquoted_redirect(stripped)
    segments = _split_shell_segments(stripped)
    unparsed = segments is None
    local_hosts, public_hosts = _extract_url_hosts(inner)
    if isinstance(network_context, dict):
        host = str(network_context.get("host") or "").strip().lower()
        if host and host not in {"127.0.0.1", "localhost", "::1", "0.0.0.0"} and host not in public_hosts:
            public_hosts.append(host)
    sensitive_reads = _find_sensitive_config_reads(inner)

    actions: list[str] = []
    def _add_action(label: str):
        if label not in actions:
            actions.append(label)

    has_writes = False
    has_complex_syntax = has_cmd_subst
    unverified_cmds: list[str] = []
    file_targets: list[str] = []

    if has_redirect:
        has_writes = True
        _add_action("写入或覆盖本机文件")

    for seg in (segments or []):
        try:
            parts = shlex.split(seg)
        except ValueError:
            unparsed = True
            continue
        if not parts:
            continue
        idx = 0
        while idx < len(parts) and "=" in parts[idx] and not parts[idx].startswith("-"):
            idx += 1
        if idx >= len(parts):
            continue
        raw_cmd = parts[idx]
        cmd_name = Path(raw_cmd).name
        args = parts[idx + 1:]
        if cmd_name in _SHELL_CONTROL_KEYWORDS:
            has_complex_syntax = True
            # Also inspect command right after `do` / `then` if glued on same segment.
            if cmd_name in {"do", "then", "else"} and args:
                raw_cmd = args[0]
                cmd_name = Path(raw_cmd).name
                args = args[1:]
            else:
                continue

        # Collect concise file path hints (non-URLs, non-flags).
        file_arg_verb = cmd_name in {
            "touch", "rm", "rmdir", "unlink", "cat", "head", "tail", "less", "more",
            "cp", "mv", "chmod", "chown", "mkdir", "tee", "stat", "file", "ln", "shred", "truncate",
        }
        for tok in args:
            cleaned = tok.strip().strip("'\"")
            if not cleaned or cleaned.startswith("-") or _NET_URL_RE.match(cleaned) or cleaned == "/dev/null":
                continue
            if "/" in cleaned or cleaned.startswith("~"):
                label = cleaned if cleaned.startswith("~") else (Path(cleaned).name or cleaned)
                if label not in file_targets and len(file_targets) < 3:
                    file_targets.append(label)
            elif file_arg_verb and len(cleaned) <= 80:
                if cleaned not in file_targets and len(file_targets) < 3:
                    file_targets.append(cleaned)

        if cmd_name in {"ps", "pgrep", "lsof", "uptime", "df", "du", "uname", "hostname", "sw_vers", "whoami", "id", "date"}:
            _add_action("查看本机进程或系统状态")
        elif cmd_name in {"cat", "head", "tail", "less", "more", "wc", "nl", "diff", "stat", "file"}:
            _add_action("读取本机文件或日志")
        elif cmd_name in {"ls", "find", "tree"}:
            _add_action("列出目录或文件")
            if cmd_name == "find" and any(a in {"-delete", "-exec", "-execdir", "-ok", "-okdir"} for a in args):
                has_writes = True
                _add_action("批量执行或删除匹配文件")
        elif cmd_name in {"grep", "egrep", "fgrep", "rg", "awk", "cut", "tr", "uniq", "sort"}:
            if cmd_name == "sort" and any(a == "-o" or a.startswith("-o") or a.startswith("--output") for a in args):
                has_writes = True
                _add_action("写入排序结果文件")
            elif not actions:
                _add_action("筛选检索文本")
        elif cmd_name == "sed":
            if any(a == "-i" or a.startswith("-i") for a in args):
                has_writes = True
                _add_action("原地修改文件内容")
            else:
                _add_action("读取或处理文本内容")
        elif cmd_name in {"echo", "printf", "true", "false", "which", "whereis", "type", "basename", "dirname", "realpath"}:
            pass
        elif cmd_name in _NETWORK_VERBS:
            if public_hosts:
                _add_action("访问公网网络")
            if local_hosts:
                _add_action("访问本机服务接口")
            if not public_hosts and not local_hosts:
                _add_action(f"执行网络命令（{cmd_name}）")
            if cmd_name in {"curl", "wget"} and any(a in {"-X", "--request", "-d", "--data", "--data-raw", "-F", "--form", "-T", "--upload-file", "-o", "-O"} for a in args):
                has_writes = True
        elif cmd_name == "launchctl":
            if args and args[0] == "list":
                _add_action("查看本机服务列表")
            else:
                has_writes = True
                _add_action("启停或变更本机服务")
        elif cmd_name in _SERVICE_CONTROL_VERBS:
            has_writes = True
            _add_action("启停或变更本机进程/服务")
        elif cmd_name in _MUTATING_VERBS:
            has_writes = True
            if cmd_name in _DESTRUCTIVE_VERBS:
                _add_action("删除文件或目录")
            else:
                _add_action("创建或修改本机文件")
        elif cmd_name == "git":
            sub = next((a for a in args if not a.startswith("-")), "")
            if sub in _SAFE_GIT_READONLY_SUBS:
                _add_action("查看 Git 仓库状态")
            else:
                has_writes = True
                _add_action(f"执行 Git 变更操作（git {sub}）" if sub else "执行 Git 操作")
        elif cmd_name in _SCRIPT_RUNNER_VERBS or cmd_name.startswith("python3."):
            has_writes = True
            _add_action(f"运行脚本或开发工具（{cmd_name}）")
        else:
            if cmd_name not in unverified_cmds:
                unverified_cmds.append(cmd_name)
            _add_action(f"执行本机命令（{cmd_name}）")

    if not actions:
        actions.append("执行本机 Shell 命令")

    return {
        "actions": actions,
        "local_hosts": local_hosts,
        "public_hosts": public_hosts,
        "sensitive_reads": sensitive_reads,
        "has_writes": has_writes,
        "has_complex_syntax": has_complex_syntax,
        "unparsed": unparsed,
        "unverified_cmds": unverified_cmds,
        "file_targets": file_targets,
        "total_chars": len(command),
        "truncated": len(command) > _MAX_DISCLOSURE_RAW_CMD,
    }


def _build_command_disclosure(
    command: str,
    cwd: str,
    *,
    high_risk_reasons: list[str],
    agent_note: str | None,
    card_title: str,
    network_context: dict | None = None,
) -> tuple[dict, str, bool]:
    """Build deterministic host-verified Chinese disclosure, title, and allow_task_grant."""
    facts = _analyze_shell_command(command, cwd, network_context=network_context)
    action_parts = list(facts["actions"])
    if facts["local_hosts"] and "访问本机服务接口" in action_parts:
        idx = action_parts.index("访问本机服务接口")
        action_parts[idx] = f"访问本机服务接口（{'、'.join(facts['local_hosts'][:2])}）"
    if facts["public_hosts"] and "访问公网网络" in action_parts:
        idx = action_parts.index("访问公网网络")
        action_parts[idx] = f"访问公网（{'、'.join(facts['public_hosts'][:2])}）"
    purpose = "、".join(action_parts[:4])

    scope_parts = [f"工作目录 `{cwd}`"]
    if facts["file_targets"]:
        scope_parts.append("涉及：" + "、".join(facts["file_targets"][:3]))
    if facts["public_hosts"]:
        scope_parts.append("公网目标：" + "、".join(facts["public_hosts"][:3]))
    impact = " · ".join(scope_parts)

    confirm_reasons: list[str] = []
    if facts["public_hosts"]:
        confirm_reasons.append(f"包含公网网络访问（{'、'.join(facts['public_hosts'][:3])}）")
    if facts["sensitive_reads"]:
        confirm_reasons.append(
            f"将读取配置文件（{'、'.join(facts['sensitive_reads'][:2])}），内容会进入模型上下文，请注意是否含密钥"
        )
    if facts["unparsed"]:
        confirm_reasons.append("包含无法完整解析的 Shell 语法，宿主无法自动确认无副作用")
    elif facts["has_complex_syntax"]:
        confirm_reasons.append("包含 Shell 循环或动态求值语法，宿主无法自动确认无副作用")
    if facts["unverified_cmds"]:
        confirm_reasons.append(f"包含未列入只读白名单的命令（{'、'.join(facts['unverified_cmds'][:3])}）")
    if facts["has_writes"] and not confirm_reasons:
        confirm_reasons.append("将写入文件、变更状态或执行本地脚本（非破坏性）")
    if not confirm_reasons:
        confirm_reasons.append("未能自动证明为纯只读操作，需人工确认后执行")

    if high_risk_reasons:
        risk_level = "high"
        merged_reasons = list(high_risk_reasons)
        for r in confirm_reasons:
            if "非破坏性" in r or "未能自动证明" in r:
                continue
            if r not in merged_reasons and len(merged_reasons) < 4:
                merged_reasons.append(r)
        risk_basis = "；".join(merged_reasons) + "。请核对完整命令后再决定"
        effective_title = f"⚠️ 高风险 · {card_title}"
    else:
        risk_level = "medium"
        risk_basis = "；".join(confirm_reasons[:3])
        effective_title = card_title

    allow_task_grant = (
        risk_level != "high"
        and not facts["public_hosts"]
        and not facts["sensitive_reads"]
        and not facts["has_complex_syntax"]
        and not facts["unparsed"]
    )
    expand_details = (
        risk_level == "high"
        or bool(facts["public_hosts"])
        or bool(facts["sensitive_reads"])
        or facts["has_complex_syntax"]
        or facts["unparsed"]
        or facts["truncated"]
    )
    clean_note = _sanitize_plain_note(agent_note)
    disclosure = {
        "category": "confirmation_required",
        "required_action": "confirm_current",
        "purpose": purpose,
        "impact": impact,
        "reason": clean_note or risk_basis[:240],
        "risk": risk_level,
        "risk_basis": risk_basis,
        "raw_command": command[:_MAX_DISCLOSURE_RAW_CMD],
        "raw_command_total_chars": facts["total_chars"],
        "agent_note": clean_note,
        "expand_details": expand_details,
    }
    return disclosure, effective_title, allow_task_grant


class TaskCancelledError(RuntimeError):
    """Raised when the human explicitly interrupts a running turn via /stop."""


class CardApprovalBridge:
    """Bridge host command approval requests to single-use or task-scoped Feishu interactive DM cards."""

    def __init__(
        self,
        card_sender,
        card_handler,
        approver_resolver,
        *,
        approval_timeout: float | None = None,
        allowed_roots: tuple[Path, ...] | None = None,
        strict_workspace_fence: bool = False,
        agent_name: str = "Agent",
        card_title: str | None = None,
        peer_owner_open_id: str | None = None,
    ):
        self.card_sender = card_sender
        self.card_handler = card_handler
        self.approver_resolver = approver_resolver
        self.approval_timeout = float(approval_timeout) if approval_timeout is not None else None
        self.allowed_roots = tuple(Path(r) for r in allowed_roots) if allowed_roots else None
        self.strict_workspace_fence = bool(strict_workspace_fence)
        self.agent_name = agent_name.strip() if isinstance(agent_name, str) and agent_name.strip() else "Agent"
        self.card_title = card_title if card_title else f"{self.agent_name} 操作审批"
        self.peer_owner_open_id = (
            peer_owner_open_id.strip()
            if isinstance(peer_owner_open_id, str) and peer_owner_open_id.strip().startswith("ou_")
            else None
        )
        self._op_prefix = re.sub(r"[^a-z0-9_-]+", "-", self.agent_name.lower()).strip("-") or "agent"
        self._grant_lock = threading.Lock()
        self._task_grants: set[str] = set()

    def _has_task_grant(self, task_id: str) -> bool:
        # A task-id lookup is only a hint to avoid sending a duplicate card.
        # The legacy string path cannot prove the current cwd/boundary binding.
        with self._grant_lock:
            hinted = task_id in self._task_grants
        store = getattr(self.card_handler, "store", None)
        if store is not None:
            with store.ledger.transaction():
                hinted = hinted or store.ledger.db.execute(
                    "SELECT 1 FROM approval_grants WHERE task_id=? AND revoked_at IS NULL", (task_id,)).fetchone() is not None
        if hinted:
            from .approval_state import ApprovalInterrupted
            raise ApprovalInterrupted("blocked_current_grant_boundary")
        return False

    def grant_task(self, task_id: str) -> None:
        with self._grant_lock:
            self._task_grants.add(task_id)

    def clear_task_grant(self, task_id: str) -> None:
        with self._grant_lock:
            self._task_grants.discard(task_id)

    def _send_card_once(self, operation_key, task_id, frame, *, cwd, item_context,
                        approver, disclosure, title, allow_task_grant):
        """Consume an existing host intent; full native binding remains adapter work."""
        from .approval_state import ApprovalInterrupted, canonical_operation
        store = getattr(self.card_handler, "store", None)
        intent = store.intent(operation_key) if store is not None and operation_key else None
        if not intent or intent["provenance"] != "host_v1":
            raise ApprovalInterrupted("blocked_missing_host_intent")
        cwd = intent["cwd"] if cwd is None else cwd
        if (intent["app_id"], intent["task_id"], intent["expected_user"], intent["cwd"]) != (
                self.card_handler.app_id, task_id, approver, str(Path(cwd).resolve())):
            raise ApprovalInterrupted("blocked_card_intent_identity")
        canonical, digest = canonical_operation(frame["method"], frame["params"], cwd=cwd,
            boundary_json=intent["boundary_json"], item_context=item_context)
        position = json.loads(intent["position_json"])
        # Admit only the complete original request envelope. The operation
        # digest excludes location metadata and cannot prove a missing field.
        # Flat/partial/unknown positions need a separately verified adapter.
        position_matches = (isinstance(position, dict) and set(position) == {"method", "params"}
            and position["method"] == frame["method"]
            and isinstance(position["params"], dict) and position["params"] == frame["params"])
        request_id = frame.get("id")
        typed_id = {"type": "int" if type(request_id) is int else "str", "value": request_id}
        if (canonical != intent["canonical_json"] or digest != intent["operation_digest"]
                or not position_matches or typed_id != json.loads(intent["request_id_json"])
                or disclosure != json.loads(intent["disclosure"]) or title != intent["title"]):
            raise ApprovalInterrupted("blocked_card_intent_operation")
        kwargs = dict(user_open_id=approver, disclosure=disclosure, title=title, allow_task_grant=allow_task_grant)
        # Determine compatibility before a possibly side-effecting call. A
        # TypeError after entry never licenses a second send.
        try:
            signature = inspect.signature(self.card_sender.send_dm)
            if "allow_task_grant" not in signature.parameters and not any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in signature.parameters.values()):
                kwargs.pop("allow_task_grant")
            signature.bind(operation_key, **kwargs)
        except (TypeError, ValueError):
            raise ApprovalInterrupted("blocked_card_sender_signature") from None
        try:
            return self.card_sender.send_dm(operation_key, **kwargs)
        except ApprovalInterrupted:
            raise
        except Exception:
            raise ApprovalInterrupted("blocked_card_send_exception") from None

    def _check_decision_eligibility(self, op_key, state, row, disclosure):
        """Read-only Task2 check; delivery claims and native binding belong to later tasks."""
        from .approval_state import ApprovalInterrupted
        if state is None:
            raise ApprovalInterrupted("approval remains pending after technical interruption")
        if state == "expired":
            if row and row.get("message_id"):
                self._patch_expired_card(row["message_id"], disclosure, op_key)
            raise ApprovalInterrupted("business_deadline")
        store = getattr(self.card_handler, "store", None)
        blocked = store._decision_block_reason(op_key) if store is not None else "blocked_unverified_task_owner"
        if blocked:
            raise ApprovalInterrupted(blocked)

    def _patch_expired_card(self, message_id: str, disclosure: dict, op_key: str) -> None:
        """Best-effort in-place collapse when an interactive card expires before any click."""
        try:
            client = getattr(self.card_sender, "client", None)
            im_v1 = getattr(getattr(client, "im", None), "v1", None)
            msg_api = getattr(im_v1, "message", None)
            patch_fn = getattr(msg_api, "patch", None)
            if patch_fn is None:
                return
            from lark_oapi.api.im.v1 import PatchMessageRequest, PatchMessageRequestBody

            expired_card = build_consumed_card(
                self.card_title, disclosure, "expired", operation_key=op_key
            )
            req = (
                PatchMessageRequest.builder()
                .message_id(message_id)
                .request_body(
                    PatchMessageRequestBody.builder()
                    .content(json.dumps(expired_card, ensure_ascii=False))
                    .build()
                )
                .build()
            )
            patch_fn(req)
        except Exception:
            pass

    def _classify_codex(self, task_id, request_frame, *, item_context=None, legacy_grant_hint=False):
        if not isinstance(request_frame, dict):
            return "policy_decline", None, None, False
        method = request_frame.get("method")
        params = request_frame.get("params")
        if not isinstance(params, dict):
            return "policy_decline", None, None, False

        if method == APPROVAL_METHOD:
            if params.get("kind", "command") != "command":
                return "policy_decline", None, None, False

            command = params.get("command")
            cwd = params.get("cwd")
            if not isinstance(command, str) or not command.strip() or not isinstance(cwd, str) or not cwd.strip():
                return "policy_decline", None, None, False

            # Tier 1: hard security redlines (credential stores / catastrophic wipes) never pop a card.
            redline = _command_hits_hard_redline(command, cwd, params.get("commandActions"))
            if redline is not None:
                logger.warning("Refusing command hitting hard redline (%s) for task %s", redline, task_id)
                return "policy_decline", None, None, False

            high_risk_reasons: list[str] = []
            net_ctx = params.get("networkApprovalContext")
            net_amend = params.get("proposedNetworkPolicyAmendments")
            if net_ctx is not None or net_amend not in (None, []):
                if self.strict_workspace_fence:
                    logger.warning("Refusing network approval under strict fence for task %s", task_id)
                    return "policy_decline", None, None, False
                host = net_ctx.get("host") if isinstance(net_ctx, dict) else None
                proto = net_ctx.get("protocol") if isinstance(net_ctx, dict) else None
                net_label = f"{proto}://{host}" if host and proto else (host or "外部网络")
                high_risk_reasons.append(f"请求外部网络访问（{net_label}）")

            if not _path_allowed(cwd, self.allowed_roots):
                if self.strict_workspace_fence:
                    logger.warning("Refusing command approval outside allowed roots for task %s", task_id)
                    return "policy_decline", None, None, False
                high_risk_reasons.append(f"工作目录位于工作区外（{cwd}）")
            else:
                outside_target = _command_targets_outside(
                    command, cwd, self.allowed_roots, params.get("commandActions")
                )
                if outside_target is not None:
                    if self.strict_workspace_fence:
                        logger.warning(
                            "Refusing command targeting path outside allowed roots for task %s", task_id
                        )
                        return "policy_decline", None, None, False
                    high_risk_reasons.append(f"涉及工作区外路径（{outside_target}）")

            destructive = _command_is_destructive(command)
            if destructive is not None:
                high_risk_reasons.append(destructive)
            lark_mut = _command_is_lark_mutating(command)
            if lark_mut is not None:
                high_risk_reasons.append(lark_mut)

            # Auto-approve provably read-only inspection/test commands (zero approval fatigue!).
            if not high_risk_reasons and _command_is_safe_readonly(
                command, cwd, self.allowed_roots, params.get("commandActions")
            ):
                logger.info("Auto-approved safe read-only command for task %s", task_id)
                return "policy_accept", None, None, False
            reason = params.get("reason")
            net_ctx = params.get("networkApprovalContext")
            disclosure, effective_title, allow_task_grant = _build_command_disclosure(
                command,
                cwd,
                high_risk_reasons=high_risk_reasons,
                agent_note=reason if isinstance(reason, str) else None,
                card_title=self.card_title,
                network_context=net_ctx if isinstance(net_ctx, dict) else None,
            )
            if allow_task_grant and legacy_grant_hint and self._has_task_grant(task_id):
                logger.info("Auto-approved normal command via task grant for task %s", task_id)
                return "policy_accept", None, None, False
            return "confirmation", disclosure, effective_title, allow_task_grant
        elif method == FILE_CHANGE_APPROVAL_METHOD:
            cwd = params.get("cwd")
            if not isinstance(item_context, dict) or item_context.get("type") != "fileChange":
                logger.warning("Refusing fileChange approval without host item context for task %s", task_id)
                return "policy_decline", None, None, False
            changes = item_context.get("changes")
            if not isinstance(changes, list) or not changes:
                logger.warning("Refusing fileChange approval without concrete file list for task %s", task_id)
                return "policy_decline", None, None, False
            high_risk_reasons = []
            grant_root = params.get("grantRoot")
            if isinstance(grant_root, str) and grant_root.strip():
                if _is_sensitive_path(grant_root, Path.cwd()):
                    logger.warning("Refusing fileChange targeting sensitive grantRoot for task %s", task_id)
                    return "policy_decline", None, None, False
                if not _path_allowed(grant_root, self.allowed_roots):
                    if self.strict_workspace_fence:
                        logger.warning("Refusing fileChange approval with grantRoot outside allowed roots for task %s", task_id)
                        return "policy_decline", None, None, False
                    high_risk_reasons.append(f"涉及工作区外目录（{grant_root}）")
            paths = []
            for ch in changes:
                if not isinstance(ch, dict):
                    return "policy_decline", None, None, False
                p = ch.get("path")
                if not isinstance(p, str) or not p.strip():
                    return "policy_decline", None, None, False
                if _is_sensitive_path(p, Path.cwd()):
                    logger.warning("Refusing fileChange targeting sensitive credential path for task %s", task_id)
                    return "policy_decline", None, None, False
                if not _path_allowed(p, self.allowed_roots):
                    if self.strict_workspace_fence:
                        logger.warning("Refusing fileChange approval outside allowed roots for task %s", task_id)
                        return "policy_decline", None, None, False
                    high_risk_reasons.append(f"涉及工作区外文件（{p}）")
                kind = ch.get("kind")
                kind_label = kind.get("type") if isinstance(kind, dict) else (str(kind) if kind else "modify")
                if str(kind_label).lower() == "delete":
                    high_risk_reasons.append(f"包含文件删除（{p}）")
                paths.append(f"{kind_label}: {p}")
            summary = "；".join(paths[:5])
            if len(paths) > 5:
                summary += f" 等共 {len(paths)} 个文件"
            reason = params.get("reason")
            reason_text = reason.strip() if isinstance(reason, str) and reason.strip() else "当前任务请求写入或修改文件"
            if not high_risk_reasons and legacy_grant_hint and self._has_task_grant(task_id):
                logger.info("Auto-approved fileChange via task grant for task %s", task_id)
                return "policy_accept", None, None, False
            if high_risk_reasons:
                risk_level = "high"
                risk_basis = "；".join(high_risk_reasons[:4]) + "。请确认确实需要执行后再同意"
                effective_title = f"⚠️ 高风险 · {self.card_title}"
            else:
                risk_level = "medium"
                risk_basis = "将写入或更新工作区内文件（非删除操作）"
                effective_title = self.card_title
            disclosure = {
                "category": "confirmation_required",
                "required_action": "confirm_current",
                "purpose": f"修改文件：{summary[:500]}",
                "impact": f"将写入或更新上述 {len(paths)} 个文件",
                "reason": reason_text[:240],
                "risk": risk_level,
                "risk_basis": risk_basis,
            }
        else:
            logger.warning("Refusing unsupported approval method %s for task %s", method, task_id)
            return "policy_decline", None, None, False

        return "confirmation", disclosure, effective_title, risk_level != "high"

    def decide(
        self,
        task_id: str,
        request_frame: dict,
        *,
        item_context: dict | None = None,
        cancel_event: threading.Event | None = None,
        operation_key: str | None = None,
    ) -> str:
        """Return 'accept' or 'decline' for a single host approval callback."""
        category, disclosure, effective_title, allow_tg = self._classify_codex(
            task_id, request_frame, item_context=item_context, legacy_grant_hint=True)
        if category != 'confirmation':
            return 'accept' if category == 'policy_accept' else 'decline'
        params = request_frame['params']
        cwd = params.get('cwd')
        approver = self.approver_resolver(task_id)
        if not isinstance(approver, str) or not approver.startswith("ou_"):
            logger.warning("Refusing approval without bound human approver for task %s", task_id)
            return "decline"

        op_key = operation_key
        row = self._send_card_once(op_key, task_id, request_frame, cwd=cwd, item_context=item_context,
            approver=approver, disclosure=disclosure, title=effective_title, allow_task_grant=allow_tg)

        state = self.card_handler.wait_decision(
            op_key, timeout=self.approval_timeout, cancel_event=cancel_event
        )
        logger.info("Approval card resolved op=%s state=%s task=%s", op_key, state, task_id)
        self._check_decision_eligibility(op_key, state, row, disclosure)
        if state == "confirmed":
            if allow_tg and hasattr(self.card_handler, "was_task_granted") and self.card_handler.was_task_granted(op_key):
                self.grant_task(task_id)
            return "accept"
        return "decline"

    def _classify_acp(self, task_id, request_frame, *, cwd, legacy_grant_hint=False):
        params = request_frame.get("params") if isinstance(request_frame, dict) else None
        if not isinstance(params, dict):
            return "policy_decline", None, None, False
        options = params.get("options") or []
        allow_id = next(
            (o["optionId"] for o in options if isinstance(o, dict) and o.get("kind") == "allow_once" and o.get("optionId")),
            "allow",
        )
        reject_id = next(
            (o["optionId"] for o in options if isinstance(o, dict) and o.get("kind") == "reject_once" and o.get("optionId")),
            "deny",
        )
        tool = params.get("toolCall")
        if not isinstance(tool, dict):
            return "policy_decline", None, None, False

        tool_name = str(tool.get("name") or "tool")
        kind = str(tool.get("kind") or "")
        args = tool.get("args") or tool.get("rawInput") or {}
        if not isinstance(args, dict):
            args = {}
        title_str = str(tool.get("title") or tool_name)
        cmd = args.get("CommandLine") or args.get("command")
        target_path = args.get("Path") or args.get("TargetFile") or args.get("path")
        summary = args.get("toolSummary") or ""

        high_risk_reasons: list[str] = []
        base = Path(cwd).resolve()

        # Tier 1: hard redlines (credentials / root wipes) never send a card.
        if isinstance(cmd, str) and cmd.strip():
            redline = _command_hits_hard_redline(cmd, cwd)
            if redline is not None:
                logger.warning("Refusing ACP command hitting hard redline (%s) for task %s", redline, task_id)
                return "policy_decline", None, None, False
            if not _path_allowed(cwd, self.allowed_roots):
                if self.strict_workspace_fence:
                    return "policy_decline", None, None, False
                high_risk_reasons.append(f"工作目录位于工作区外（{cwd}）")
            else:
                outside = _command_targets_outside(cmd, cwd, self.allowed_roots)
                if outside is not None:
                    if self.strict_workspace_fence:
                        return "policy_decline", None, None, False
                    high_risk_reasons.append(f"涉及工作区外路径（{outside}）")
            destructive = _command_is_destructive(cmd)
            if destructive is not None:
                high_risk_reasons.append(destructive)
            lark_mut = _command_is_lark_mutating(cmd)
            if lark_mut is not None:
                high_risk_reasons.append(lark_mut)
            if args.get("BypassSandbox"):
                high_risk_reasons.append("请求在沙箱外执行（含网络或本机访问）")
            if not high_risk_reasons and _command_is_safe_readonly(cmd, cwd, self.allowed_roots):
                logger.info("Auto-approved safe read-only ACP command for task %s", task_id)
                return "policy_accept", None, None, False
            disclosure, effective_title, allow_task_grant = _build_command_disclosure(
                cmd,
                cwd,
                high_risk_reasons=high_risk_reasons,
                agent_note=str(summary or "") if summary else None,
                card_title=self.card_title,
            )
            if allow_task_grant and legacy_grant_hint and self._has_task_grant(task_id):
                logger.info("Auto-approved normal ACP op (%s) via task grant for task %s", tool_name, task_id)
                return "policy_accept", None, None, False
            return "confirmation", disclosure, effective_title, allow_task_grant
        elif isinstance(target_path, str) and target_path.strip():
            if _is_sensitive_path(target_path, base):
                logger.warning("Refusing ACP file op on sensitive path for task %s", task_id)
                return "policy_decline", None, None, False
            if not _path_allowed(target_path, self.allowed_roots):
                if self.strict_workspace_fence:
                    return "policy_decline", None, None, False
                high_risk_reasons.append(f"涉及工作区外路径（{target_path}）")
            if kind == "delete":
                high_risk_reasons.append(f"包含文件删除（{target_path}）")
            if not high_risk_reasons and tool_name.lower() in _SAFE_ACP_READONLY_TOOLS:
                logger.info("Auto-approved read-only ACP file op (%s) for task %s", tool_name, task_id)
                return "policy_accept", None, None, False
            purpose = f"修改或操作文件（{tool_name}）：`{target_path[:300]}`"
            impact = f"目标路径 `{target_path[:300]}` · 操作类型：{kind or tool_name}"
        else:
            if kind in {"fetch", "delete"}:
                high_risk_reasons.append(f"涉及高风险工具类别（{kind}）")
            if not high_risk_reasons and tool_name.lower() in _SAFE_ACP_READONLY_TOOLS:
                logger.info("Auto-approved read-only ACP tool (%s) for task %s", tool_name, task_id)
                return "policy_accept", None, None, False
            purpose = f"调用本机工具 `{tool_name}`"
            impact = f"工作目录 `{cwd}`"

        if not high_risk_reasons and legacy_grant_hint and self._has_task_grant(task_id):
            logger.info("Auto-approved normal ACP op (%s) via task grant for task %s", tool_name, task_id)
            return "policy_accept", None, None, False

        if high_risk_reasons:
            risk_level = "high"
            risk_basis = "；".join(high_risk_reasons) + "。请确认确实需要执行后再同意"
            effective_title = f"⚠️ 高风险 · {self.card_title}"
        else:
            risk_level = "medium"
            risk_basis = f"将调用非只读白名单工具（{tool_name}），需人工确认后执行"
            effective_title = self.card_title

        clean_note = _sanitize_plain_note(str(summary or title_str))
        disclosure = {
            "category": "confirmation_required",
            "required_action": "confirm_current",
            "purpose": purpose,
            "impact": impact,
            "reason": clean_note or risk_basis[:240],
            "risk": risk_level,
            "risk_basis": risk_basis,
            "agent_note": clean_note,
        }
        return "confirmation", disclosure, effective_title, risk_level != "high"

    def decide_acp(
        self,
        task_id: str,
        request_frame: dict,
        *,
        cwd: str,
        cancel_event: threading.Event | None = None,
        operation_key: str | None = None,
    ) -> str:
        """Bridge an Antigravity ACP `session/request_permission` callback to three-tier Feishu cards.

        Returns the concrete ACP `optionId` (`allow_once` or `reject_once`).
        """
        category, disclosure, effective_title, allow_tg = self._classify_acp(
            task_id, request_frame, cwd=cwd, legacy_grant_hint=True)
        options = (request_frame.get('params') or {}).get('options') or []
        allow_id = next((o['optionId'] for o in options if isinstance(o, dict) and o.get('kind') == 'allow_once' and o.get('optionId')), 'allow')
        reject_id = next((o['optionId'] for o in options if isinstance(o, dict) and o.get('kind') == 'reject_once' and o.get('optionId')), 'deny')
        if category != 'confirmation':
            return allow_id if category == 'policy_accept' else reject_id
        approver = self.approver_resolver(task_id)
        if not isinstance(approver, str) or not approver.startswith("ou_"):
            logger.warning("Refusing ACP approval without bound human approver for task %s", task_id)
            return reject_id

        op_key = operation_key
        row = self._send_card_once(op_key, task_id, request_frame, cwd=cwd, item_context=None,
            approver=approver, disclosure=disclosure, title=effective_title, allow_task_grant=allow_tg)

        state = self.card_handler.wait_decision(
            op_key, timeout=self.approval_timeout, cancel_event=cancel_event
        )
        logger.info("ACP approval card resolved op=%s state=%s task=%s", op_key, state, task_id)
        self._check_decision_eligibility(op_key, state, row, disclosure)
        if state == "confirmed":
            if allow_tg and hasattr(self.card_handler, "was_task_granted") and self.card_handler.was_task_granted(op_key):
                self.grant_task(task_id)
            return allow_id
        return reject_id
    def resolve_codex(self, task_id, request, *, binding, item_context=None, cancel_event=None):
        return self._resolve_resident(task_id, request, binding=binding, item_context=item_context,
                                      cancel_event=cancel_event)

    def resolve_acp(self, task_id, request, *, binding, cancel_event=None):
        return self._resolve_resident(task_id, request, binding=binding, cancel_event=cancel_event)

    def resolve_peer_owner_card(
        self,
        task_id: str,
        *,
        engine_kind: str,
        engine_session: str,
        process_key: str,
        cwd: str,
        attempt: str,
        generation: int,
        request_id_json: str,
        method: str,
        params: dict,
        disclosure: dict,
        item_context: dict | None = None,
        cancel_event: threading.Event | None = None,
    ) -> tuple[str | None, str]:
        """Send a single-use DM approval card to the single configured human owner for a peer task.

        Returns `(state, peer_label)` where `state` is `'confirmed'`, `'declined'`,
        `'expired'`, or `None` if peer-owner routing is unavailable or cancelled.
        """
        owner = self.peer_owner_open_id
        if (
            not isinstance(owner, str)
            or not owner.startswith("ou_")
            or self.card_sender is None
            or self.card_handler is None
            or getattr(self.card_handler, "store", None) is None
        ):
            return None, ""
        store = self.card_handler.store
        ledger = store.ledger
        with ledger.transaction():
            link = ledger.peer_link(task_id)
            job = ledger.job(task_id)
            root = ledger.root(task_id)
            channel = ledger.root_channel(task_id)
            if not link or not job or not root or not channel or root["state"] != "pending":
                return None, ""
            peer_alias = link.get("peer_alias") or "协作成员"
            peer_label = peer_alias
            if hasattr(ledger, "list_team_bindings"):
                for r in ledger.list_team_bindings(active_only=True):
                    if r["alias"] == peer_alias and (r.get("display_name") or "").strip():
                        peer_label = r["display_name"].strip()
                        break
            root_id = json.loads(job["payload"]).get("root_task_id") or task_id

        peer_disc = dict(disclosure)
        peer_disc["risk"] = "high"
        peer_disc["expand_details"] = True
        orig_impact = str(peer_disc.get("impact") or "").strip()
        orig_basis = str(peer_disc.get("risk_basis") or "").strip()
        peer_disc["impact"] = f"触发来源：协作成员 {peer_label} 派发的任务（非本人直发）" + (f" · {orig_impact}" if orig_impact else "")
        peer_disc["risk_basis"] = f"由协作成员 {peer_label} 触发，强制逐次单次确认" + (f"；{orig_basis}" if orig_basis else "")
        peer_title = f"⚠️ 同伴({peer_label})派发 · {self.card_title}"

        from .approval_state import ApprovalBinding, ApprovalIntent, canonical_operation

        resolved_cwd = str(Path(cwd).resolve())
        boundary_json = _native_boundary_json(resolved_cwd, self, engine_kind)
        canonical_json, digest = canonical_operation(
            method, params, cwd=resolved_cwd, boundary_json=boundary_json, item_context=item_context
        )
        binding = ApprovalBinding(
            app_id=self.card_handler.app_id,
            origin_chat_id=channel["chat_id"],
            root_id=root_id,
            task_id=task_id,
            expected_user=owner,
            attempt=attempt or "attempt_0",
            engine_kind=engine_kind,
            engine_session=engine_session,
            process_key=process_key,
            cwd=resolved_cwd,
            boundary_json=boundary_json,
            generation=generation,
        )
        op_key = f"{self._op_prefix}-peer-{uuid4().hex}"
        intent = ApprovalIntent(
            operation_key=op_key,
            binding=binding,
            operation_type=json.loads(canonical_json)["operation_type"],
            canonical_json=canonical_json,
            operation_digest=digest,
            request_id_json=request_id_json,
            position_json=json.dumps({"method": method, "params": params}, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            disclosure_json=json.dumps(peer_disc, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            title=peer_title,
            task_grant_allowed=False,
        )
        with store._task_gate(task_id):
            if not store._record_peer_owner_approver(
                task_id,
                app_id=self.card_handler.app_id,
                chat_id=channel["chat_id"],
                user_id=owner,
                message_id=channel["source_message_id"],
            ):
                return None, peer_label
            store.put_intent(intent)

        try:
            row = self.card_sender.send_dm(
                op_key,
                user_open_id=owner,
                disclosure=peer_disc,
                title=peer_title,
                allow_task_grant=False,
            )
        except Exception as exc:
            logger.warning("Peer-owner DM approval card send failed (%s) for task %s", type(exc).__name__, task_id)
            return "declined", peer_label

        state = self.card_handler.wait_decision(
            op_key, timeout=self.approval_timeout, cancel_event=cancel_event
        )
        logger.info("Peer-owner DM approval resolved op=%s state=%s task=%s peer=%s", op_key, state, task_id, peer_label)
        if cancel_event is not None and cancel_event.is_set():
            return None, peer_label
        if state == "expired" and isinstance(row, dict) and row.get("message_id"):
            self._patch_expired_card(row["message_id"], peer_disc, op_key)
        return state or "declined", peer_label

    def _resolve_resident(self, task_id, request, *, binding, item_context=None, cancel_event=None):
        from .approval_state import ApprovalInterrupted
        recovery = getattr(self, 'approval_recovery', None)
        if recovery is None or binding.task_id != task_id:
            raise ApprovalInterrupted('blocked_missing_host_recovery')
        return recovery.resolve_request(self, request, binding=binding, item_context=item_context,
                                        cancel_event=cancel_event)


def _native_boundary_json(cwd, bridge, engine_kind):
    """Facts fixed by the host's original launch and workspace policy."""
    cwd = Path(cwd).resolve()
    has_allowed_roots = bool(bridge.allowed_roots)
    roots = tuple(Path(root).resolve() for root in (bridge.allowed_roots or (cwd,)))
    workspace = next((root for root in roots if cwd.is_relative_to(root)),roots[0])
    identity = {'engine':engine_kind,'uid':os.getuid(),'transport':'stdio'}
    if engine_kind == 'codex':
        identity.update(sandbox='readOnly',network_access=False)
    payload = {'workspace':str(workspace),'allowed_roots':[str(root) for root in roots],
        'strict_workspace_fence':bridge.strict_workspace_fence,'execution_identity':identity}
    if not has_allowed_roots:
        payload['unrestricted_allowed_roots'] = True
    return json.dumps(payload,sort_keys=True,separators=(',',':'))


class InteractiveCodexRunner:
    """Run Codex app-server over stdio JSON-RPC with live Feishu card approvals."""

    def __init__(self, approval_bridge: CardApprovalBridge, *, cli_path: str = DEFAULT_CLI, child_factory=None, approval_recovery=None,
                 media_dir: Path | None = None, decline_unverified_peer_approvals: bool = False,
                 rate_limit_backoff_s: float = 6.0):
        self.approval_bridge = approval_bridge
        self.cli_path = cli_path
        self.child_factory = child_factory
        self.approval_recovery = approval_recovery
        self.media_dir = media_dir
        self.decline_unverified_peer_approvals = bool(decline_unverified_peer_approvals)
        self.rate_limit_backoff_s = max(0.0, float(rate_limit_backoff_s))

    def _launch_child(self, cwd: Path, env: dict):
        if self.child_factory is not None:
            return self.child_factory(cwd, env)
        return subprocess.Popen(
            [self.cli_path, "app-server", "--listen", "stdio://"],
            cwd=cwd,
            env={**os.environ, **env},
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            bufsize=0,
        )

    def run_turn(
        self,
        *,
        task_id: str,
        work_dir: Path,
        codex_home: Path,
        original_home: Path,
        prompt_text: str,
        instructions: str,
        session_id: str | None = None,
        timeout: float = 300.0,
        cancel_event: threading.Event | None = None,
        pending_wait=None,
        session_started=None,
    ) -> tuple[str, EngineOutput]:
        """Start or resume a Codex thread, serve command approvals via cards, and return (thread_id, EngineOutput)."""
        recovery = self.approval_recovery or getattr(self.approval_bridge,'approval_recovery',None)
        if recovery is None or recovery._closed.is_set() or recovery.runtime._lease.closed:
            raise RuntimeError('native runner requires host approval recovery')
        execution = recovery.ledger.execution(task_id)
        with recovery.runtime._permit_lock:
            permit = recovery.runtime._permits.get(task_id)
            if permit is None or permit.attempt != execution['attempt']:
                raise RuntimeError('native runner requires its current host permit')
            generation = permit.generation
        def model_write_guard():
            return recovery.runtime.execution_gate.write_guard(task_id, attempt=execution['attempt'],
                generation=generation, purpose='model_start')
        _copy_private_auth(codex_home, original_home)
        env = _build_child_env(codex_home, original_home)
        with model_write_guard():
            child = self._launch_child(work_dir, env)
        process_key = 'codex:'+str(child.pid)+':'+uuid4().hex
        host_cancel = cancel_event or threading.Event()
        native_ready = threading.Event()
        approval_pause = threading.Event()
        native_identity = {'session':None,'turn':None}
        request_snapshots = {}
        active_items = set()
        request_residents = {}
        self._approval_threads = request_residents

        requests_q: queue.Queue = queue.Queue()
        done_event = threading.Event()
        turn_result = {"status": None, "turn_id": None}
        agent_messages: list[tuple[str | None, str]] = []
        state_lock = threading.Lock()
        item_cond = threading.Condition(state_lock)
        resolved_ids: set = set()
        started_items: dict = {}
        approval_waiting = {"count": 0}
        approval_interrupted = []
        stop_flag = threading.Event()
        native_events = []
        pending_requests = set()
        boundary = None
        yielded_wait = None
        self._resident = None

        def request_probe(frame, *, require_pause=False):
            with state_lock:
                identity = dict(native_identity)
            return protocol.native_request_frame(frame,engine_kind='codex',
                engine_session=identity['session'],turn_id=identity['turn'],require_pause=require_pause)

        def pause_probe(frame):
            return request_probe(frame,require_pause=True)

        def update_pause():
            with state_lock:
                frames = list(request_snapshots.values())
                identity = dict(native_identity)
            active = protocol.native_active_items(engine_kind='codex',
                engine_session=identity['session'],turn_id=identity['turn'])
            with state_lock:
                if active is not None:
                    active_items.clear()
                    active_items.update(active)
            paused = bool(frames) and all(pause_probe(frame) is not None for frame in frames)
            if paused: approval_pause.set()
            else: approval_pause.clear()

        def on_request(frame):
            snapshot = json.loads(json.dumps(frame))
            with state_lock:
                key = typed_id(snapshot['id'])
                pending_requests.add(key)
                request_snapshots[key] = snapshot
            update_pause()
            requests_q.put(snapshot)

        def on_notification(frame: dict):
            method = frame.get("method")
            params = frame.get("params") or {}
            with state_lock:
                native_events.append(frame)
            if method == "serverRequest/resolved":
                with state_lock:
                    key = typed_id(params.get("requestId"))
                    resolved_ids.add(key)
                    pending_requests.discard(key)
                    request_snapshots.pop(key,None)
                update_pause()
            elif method == "item/started":
                item = params.get("item") or {}
                item_id = item.get("id")
                if item_id:
                    with item_cond:
                        started_items[(params.get('threadId'),params.get('turnId'),item_id)] = item
                        item_cond.notify_all()
                    update_pause()
            elif method == "item/completed":
                item = params.get("item") or {}
                update_pause()
                if item.get("type") == "agentMessage" and isinstance(item.get("text"), str):
                    with state_lock:
                        agent_messages.append((item.get("phase"), item["text"]))
            elif method == "turn/completed":
                turn = params.get("turn") or {}
                with state_lock:
                    turn_result['thread_id'] = params.get('threadId')
                    turn_result["status"] = turn.get("status")
                    turn_result["turn_id"] = turn.get("id")
                    turn_result["error"] = (turn.get("error") or {}).get("message") if isinstance(turn.get("error"), dict) else None
                done_event.set()

        protocol = ApprovalProtocol(child.stdout, child.stdin, on_request, on_notification)
        protocol.start()

        deadline = time.monotonic() + timeout

        def remaining() -> float:
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("interactive Codex turn timed out")
            return left

        def handle_approval(req):
            req_id = req['id']
            request_key = typed_id(req_id)
            params = req.get('params') or {}
            item_id = params.get('itemId')
            item_key = params.get('threadId'),params.get('turnId'),item_id
            with item_cond:
                if request_key in resolved_ids:
                    return
                if req.get('method') == FILE_CHANGE_APPROVAL_METHOD and item_id and item_key not in started_items:
                    item_cond.wait_for(lambda:item_key in started_items or stop_flag.is_set(),timeout=1.0)
                item_ctx = started_items.get(item_key) if item_id else None
                approval_waiting['count'] += 1
            try:
                from .approval_recovery import ApprovalOwnerUnresolved
                from .approval_state import ApprovalInterrupted
                if not native_ready.wait(min(25.0,timeout)):
                    raise ApprovalInterrupted('blocked_native_session_unverified')
                recovery.register_process(task_id,engine_kind='codex',engine_session=native_identity['session'],
                    process_key=process_key,generation=generation,cwd=str(work_dir.resolve()),
                    boundary_json=_native_boundary_json(work_dir,self.approval_bridge,'codex'),child=child,
                    protocol=protocol,pause_probe=lambda:pause_probe(req),cancel_event=host_cancel,
                    request_probe=lambda:request_probe(req))
                category = self.approval_bridge._classify_codex(task_id,req,item_context=item_ctx)[0]
                policy = recovery.resolve_policy(task_id,req,bridge=self.approval_bridge,item_context=item_ctx) if category != 'confirmation' else None
                if policy is not None:
                    protocol.respond(req_id,json.loads(policy.wire_result_json),
                        write_guard=lambda:recovery.policy_write_guard(policy,bridge=self.approval_bridge,cancel_event=host_cancel))
                else:
                    try:
                        binding = recovery.binding_for(task_id,engine_kind='codex',engine_session=native_identity['session'],
                            process_key=process_key,generation=generation,cwd=str(work_dir.resolve()))
                    except ApprovalOwnerUnresolved:
                        if self.decline_unverified_peer_approvals:
                            from contextlib import contextmanager
                            @contextmanager
                            def _peer_write_guard():
                                if host_cancel.is_set() or recovery.ledger.is_task_stopped(task_id):
                                    raise ApprovalInterrupted('task_cancelled')
                                yield
                            _, disc, _, _ = self.approval_bridge._classify_codex(task_id, req, item_context=item_ctx)
                            decision = 'decline'
                            peer_owner = getattr(self.approval_bridge, 'peer_owner_open_id', None)
                            if isinstance(disc, dict) and isinstance(peer_owner, str) and peer_owner.startswith('ou_'):
                                state, peer_label = self.approval_bridge.resolve_peer_owner_card(
                                    task_id,
                                    engine_kind='codex',
                                    engine_session=native_identity['session'],
                                    process_key=process_key,
                                    cwd=str(work_dir.resolve()),
                                    attempt=execution['attempt'],
                                    generation=generation,
                                    request_id_json=json.dumps({'type': request_key[0], 'value': request_key[1]}, sort_keys=True, separators=(',', ':')),
                                    method=req['method'],
                                    params=req['params'],
                                    disclosure=disc,
                                    item_context=item_ctx,
                                    cancel_event=host_cancel,
                                )
                                if host_cancel.is_set():
                                    raise ApprovalInterrupted('task_cancelled')
                                if state == 'confirmed':
                                    decision = 'accept'
                                logger.info('Resolved Codex peer-owner DM card (%s) for task %s (peer=%s)', decision, task_id, peer_label)
                            else:
                                logger.info('Declined Codex confirmation for peer task without single owner: %s', task_id)
                            protocol.respond(req_id, {'decision': decision}, write_guard=_peer_write_guard)
                            with state_lock:
                                pending_requests.discard(request_key)
                                request_snapshots.pop(request_key, None)
                            return
                        recovery.record_owner_obstacle(task_id,attempt=recovery.ledger.execution(task_id)['attempt'],
                            engine_kind='codex',engine_session=native_identity['session'],process_key=process_key,
                            request_id_json=json.dumps({'type':request_key[0],'value':request_key[1]}))
                        recovery.runtime.release_for_owner_obstacle(task_id,attempt=recovery.ledger.execution(task_id)['attempt'],
                            session=native_identity['session'],process_key=process_key,generation=generation)
                        raise
                    resolution = self.approval_bridge.resolve_codex(task_id,req,binding=binding,
                        item_context=item_ctx,cancel_event=host_cancel)
                    owner_claim = uuid4().hex
                    if not recovery.deliver_resident(resolution,binding=binding,owner_claim=owner_claim,
                        write_response=lambda result:protocol.respond(req_id,result,
                            write_guard=lambda:recovery.delivery_write_guard(resolution.operation_key,binding,owner_claim))):
                        raise ApprovalInterrupted('approval_delivery_interrupted')
                with state_lock:
                    pending_requests.discard(request_key)
                    request_snapshots.pop(request_key,None)
            except Exception as exc:
                from .approval_state import ApprovalInterrupted
                if recovery is not None:
                    recovery.ledger.block_execution(task_id,recovery.ledger.execution(task_id)['attempt'],
                        'approval_delivery_interrupted' if isinstance(exc,(ProtocolError,ProtocolClosedError)) else type(exc).__name__)
                if not isinstance(exc,(ApprovalInterrupted,ProtocolError,ProtocolClosedError)):
                    logger.warning('Codex approval resident failed (%s)',type(exc).__name__)
                with state_lock:
                    approval_interrupted.append(exc)
                done_event.set()
            finally:
                with state_lock:
                    approval_waiting['count'] = max(0,approval_waiting['count']-1)
                update_pause()

        def approval_worker():
            while not stop_flag.is_set():
                try:
                    req = requests_q.get(timeout=.05)
                except queue.Empty:
                    if (protocol._stopped.is_set() or (done_event.is_set()
                            and not protocol.pending_request_count(session_id=native_identity['session']))):
                        return
                    if native_ready.is_set():
                        with state_lock:
                            session = native_identity['session']
                        recovery._release_idle_approval_permit(task_id,attempt=execution['attempt'],
                            process_key=process_key,generation=generation,engine_session=session,protocol=protocol)
                    continue
                if req is None: return
                key = typed_id(req['id'])
                if key in request_residents: continue
                resident = threading.Thread(target=handle_approval,args=(req,),
                    name='codex-permission-'+task_id[:8],daemon=True)
                request_residents[key] = resident
                resident.start()

        worker = threading.Thread(target=approval_worker, name=f"codex-approve-{task_id[:8]}", daemon=True)
        worker.start()

        try:
            protocol.request(
                "initialize",
                {
                    "clientInfo": {"name": "fac_interactive_codex", "version": "1"},
                    "capabilities": {"experimentalApi": False, "explicitGatewayOauth": True},
                },
                timeout=min(20.0, remaining()),
            )
            protocol.notify("initialized", {}, timeout=min(10.0, remaining()))

            if session_id is None:
                thread_res = protocol.request(
                    "thread/start",
                    {
                        "cwd": str(work_dir),
                        "approvalPolicy": "on-request",
                        "approvalsReviewer": "user",
                        "sandbox": "read-only",
                        "ephemeral": False,
                        "developerInstructions": instructions,
                    },
                    timeout=min(25.0, remaining()),
                    write_guard=model_write_guard,
                )
                if (
                    thread_res.get("approvalPolicy") != "on-request"
                    or thread_res.get("approvalsReviewer") != "user"
                ):
                    raise RuntimeError("Codex host refused on-request / user reviewer policy")
                thread_id = thread_res["thread"]["id"]
            else:
                resume_res = protocol.request(
                    "thread/resume",
                    {
                        "threadId": session_id,
                        "cwd": str(work_dir),
                        "approvalPolicy": "on-request",
                        "approvalsReviewer": "user",
                        "sandbox": "read-only",
                        "developerInstructions": instructions,
                    },
                    timeout=min(25.0, remaining()),
                    write_guard=model_write_guard,
                )
                if (
                    isinstance(resume_res, dict)
                    and "approvalPolicy" in resume_res
                    and (
                        resume_res.get("approvalPolicy") != "on-request"
                        or resume_res.get("approvalsReviewer") != "user"
                    )
                ):
                    raise RuntimeError("Codex host refused on-request / user reviewer policy on resume")
                thread_id = session_id

            if session_started is not None:
                session_started(thread_id)
            from .media import build_codex_turn_input
            turn_input = build_codex_turn_input(prompt_text, allowed_media_dir=self.media_dir)
            from .execution_wait import NativePeerBoundary

            def _is_transient_rate_limit(err_msg: str | None) -> bool:
                if not isinstance(err_msg, str) or not err_msg:
                    return False
                low = err_msg.lower()
                return "429" in low or "too many requests" in low or "rate limit" in low

            def _has_turn_side_effects() -> bool:
                with state_lock:
                    if agent_messages or resolved_ids or pending_requests:
                        return True
                    return any(
                        isinstance(it, dict) and it.get("type") not in {None, "userMessage"}
                        for it in started_items.values()
                    )

            retry_attempt = 0
            while True:
                done_event.clear()
                with state_lock:
                    turn_result.clear()
                    turn_result.update(status=None, turn_id=None, error=None)
                turn_res = protocol.request(
                    "turn/start",
                    {
                        "threadId": thread_id,
                        "input": turn_input,
                        "cwd": str(work_dir),
                        "approvalPolicy": "on-request",
                        "approvalsReviewer": "user",
                        "sandboxPolicy": {"type": "readOnly", "networkAccess": False},
                    },
                    timeout=min(25.0, remaining()),
                    write_guard=model_write_guard,
                )
                turn_id = turn_res["turn"]["id"]
                with state_lock:
                    native_identity.update(session=thread_id, turn=turn_id)
                boundary = NativePeerBoundary(thread_id, turn_id)
                if session_started is not None:
                    session_started(thread_id, turn_id)
                if recovery is not None:
                    recovery.register_process(task_id, engine_kind='codex', engine_session=thread_id, process_key=process_key,
                        generation=generation, cwd=str(work_dir.resolve()), boundary_json=_native_boundary_json(work_dir, self.approval_bridge, 'codex'),
                        child=child, protocol=protocol, pause_probe=lambda: None, cancel_event=host_cancel)
                native_ready.set()
                update_pause()

                active_elapsed = 0.0
                last_tick = time.monotonic()
                while not done_event.is_set():
                    if cancel_event is not None and cancel_event.is_set():
                        raise TaskCancelledError("task interrupted by user /stop")
                    if protocol.wait_closed(timeout=0):
                        break
                    now = time.monotonic()
                    update_pause()
                    with state_lock:
                        for frame in native_events:
                            boundary.observe(frame)
                        native_events.clear()
                        paused = approval_pause.is_set()
                        wait = pending_wait() if pending_wait is not None else None
                        safe = not paused and boundary.can_yield(wait)
                    if safe and yielded_wait is None:
                        # No timing assumptions: both real MCP completion and private
                        # transport acknowledgment have been observed for this wait.
                        protocol.request('turn/interrupt', {'threadId': thread_id, 'turnId': turn_id}, timeout=5.0)
                        yielded_wait = wait
                    if not paused:
                        active_elapsed += now - last_tick
                        if active_elapsed >= timeout:
                            raise TimeoutError("interactive Codex turn timed out")
                    last_tick = now
                    done_event.wait(0.2)

                with state_lock:
                    cur_status = turn_result.get("status")
                    cur_error = turn_result.get("error")
                    has_interrupt = bool(approval_interrupted)
                if (
                    retry_attempt == 0
                    and not has_interrupt
                    and not host_cancel.is_set()
                    and not protocol.wait_closed(timeout=0)
                    and cur_status == "failed"
                    and _is_transient_rate_limit(cur_error)
                    and not _has_turn_side_effects()
                    and (deadline - time.monotonic()) > (self.rate_limit_backoff_s + 15.0)
                ):
                    retry_attempt += 1
                    logger.warning(
                        "Interactive Codex turn hit transient 429 rate limit with zero side effects (task=%s); backing off %.1fs before 1 retry",
                        task_id,
                        self.rate_limit_backoff_s,
                    )
                    if host_cancel.wait(self.rate_limit_backoff_s):
                        raise TaskCancelledError("task interrupted by user /stop")
                    continue
                break

            with state_lock:
                if approval_interrupted:
                    raise approval_interrupted[0]
                original_terminal = (turn_result.get('thread_id') == thread_id
                    and turn_result.get('turn_id') == turn_id
                    and turn_result.get('status') in {'completed','interrupted'})
            if original_terminal:
                if not protocol.drain_notifications(timeout=1.0,session_id=thread_id):
                    raise RuntimeError('native Codex notification drainage unverified')
                cleanup_deadline = time.monotonic()+1.0
                while True:
                    with state_lock:
                        if approval_interrupted:
                            raise approval_interrupted[0]
                        waiting = approval_waiting['count'] or any(resident.is_alive() for resident in request_residents.values())
                    # Reader-owned requests precede callback/resident dispatch.
                    # Give that original queued work the same finite drain budget.
                    waiting = waiting or protocol.pending_request_count(session_id=thread_id)
                    if not waiting and not protocol.pending_write_count(session_id=thread_id):
                        break
                    if host_cancel.is_set():
                        raise TaskCancelledError('task interrupted by user /stop')
                    if time.monotonic() >= cleanup_deadline:
                        raise RuntimeError('native Codex approval drainage unverified')
                    threading.Event().wait(.01)
            with state_lock:
                if approval_interrupted:
                    raise approval_interrupted[0]
                for frame in native_events:
                    boundary.observe(frame)
                native_events.clear()
                reader_active = protocol.native_active_items(engine_kind='codex',engine_session=thread_id,turn_id=turn_id)
                if (approval_waiting['count'] or pending_requests or protocol.pending_request_count() or boundary.active_items
                        or reader_active is None or reader_active):
                    raise RuntimeError('native turn ended with unresolved side effects or approvals')

            # Drain any final queued notifications before reading agent_messages.
            stop_flag.set()
            requests_q.put(None)
            _stop_child_group(child)
            protocol.close()
            protocol.wait_closed(timeout=2.0)
            worker.join(timeout=2.0)

            with state_lock:
                status = turn_result["status"]
                turn_error = turn_result.get("error")
                final_answers = [txt for phase, txt in agent_messages if phase == "final_answer"]
                if final_answers:
                    final_text = final_answers[-1]
                elif agent_messages:
                    final_text = agent_messages[-1][1]
                else:
                    final_text = ""

            if (yielded_wait is not None and status == 'interrupted'
                    and turn_result.get('thread_id') == thread_id and turn_result.get('turn_id') == turn_id):
                return thread_id, EngineOutput('', [{'turn_id': turn_id, 'status': 'peer_wait_yield'}], yielded_wait)
            if status != "completed":
                err_note = (turn_error or "").strip()[:240]
                logger.error(
                    "Interactive Codex turn ended with status=%s task=%s error=%s",
                    status,
                    task_id,
                    err_note or "none",
                )
                suffix = f": {err_note}" if err_note else ""
                raise RuntimeError(f"interactive Codex turn did not complete (status={status}){suffix}")
            if turn_result.get('thread_id') != thread_id or turn_result.get('turn_id') != turn_id:
                raise RuntimeError('native completion identity mismatch')
            return thread_id, EngineOutput(final_text, [{"turn_id": turn_id, "status": "completed"}])
        finally:
            with state_lock:
                if boundary is not None:
                    for frame in native_events:
                        boundary.observe(frame)
                reader_active = protocol.native_active_items(engine_kind='codex',
                    engine_session=native_identity['session'],turn_id=native_identity['turn'])
                unsafe = bool(pending_requests or approval_waiting['count'] or protocol.pending_request_count()
                    or (boundary and boundary.active_items)
                    or (boundary and (reader_active is None or reader_active)))
            if unsafe:
                # Phase 1 preserves the live protocol and approval waiter; resident
                # ownership and cold approval recovery belong to Phase 2.
                self._resident = (child, protocol, worker, stop_flag)
            else:
                self._cleanup_turn(child, protocol, worker, stop_flag, requests_q)

    def _cleanup_turn(self, child, protocol, worker, stop_flag, requests_q):
        stop_flag.set()
        requests_q.put(None)
        _stop_child_group(child)
        protocol.close()
        protocol.wait_closed(timeout=2.0)
        worker.join(timeout=2.0)
        for resident in list(self._approval_threads.values()):
            if resident is not threading.current_thread():
                resident.join(timeout=2.0)
        for stream in (child.stdout, child.stdin):
            try:
                stream.close()
            except OSError:
                pass
