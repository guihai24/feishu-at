"""Native Claude Code engine backed by `claude --print --input-format stream-json --output-format stream-json`.

Powers Feishu gateway nodes directly via the official Claude Code CLI bidirectional
`stream-json` control protocol:
- Native multi-turn session continuation via `--resume <session_id>`
- Live model & effort discovery via the `initialize` control handshake (`/model`)
- Collaboration MCP server wiring via per-task private `0600` `--mcp-config`
- Three-tier host-verified Feishu approval cards via `can_use_tool` / `control_response`
- Native multimodal image input via Anthropic base64 content blocks
- Responsive `/stop` cancellation with process-group teardown
"""
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
from uuid import uuid4

from .codex_card_runner import (
    CardApprovalBridge,
    TaskCancelledError,
    _build_command_disclosure,
    _command_hits_hard_redline,
    _command_is_destructive,
    _command_is_lark_mutating,
    _command_is_safe_readonly,
    _command_targets_outside,
    _is_sensitive_path,
    _native_boundary_json,
    _path_allowed,
    _sanitize_plain_note,
    _stop_child_group,
)
from .media import build_claude_user_content
from .runtime import EngineOutput

logger = logging.getLogger(__name__)

DEFAULT_CLAUDE_CLI = (
    os.environ.get("CLAUDE_CLI_PATH")
    or shutil.which("claude")
    or "/opt/homebrew/bin/claude"
)

_SAFE_CLAUDE_READONLY_TOOLS = frozenset({
    "read",
    "glob",
    "grep",
    "ls",
    "notebookread",
    "todoread",
    "taskoutput",
    "toolsearch",
    "listmcpresourcestool",
    "readmcpresourcetool",
})

_CLAUDE_FILE_MUTATION_TOOLS = frozenset({
    "edit",
    "write",
    "multiedit",
    "notebookedit",
})

_CLAUDE_NETWORK_TOOLS = frozenset({
    "webfetch",
    "websearch",
})

_DEFAULT_CLAUDE_MODELS: list[dict] = [
    {
        "id": "opus",
        "display_name": "Opus",
        "is_default": True,
        "efforts": ["low", "medium", "high", "max"],
    },
    {
        "id": "sonnet",
        "display_name": "Sonnet",
        "is_default": False,
        "efforts": ["low", "medium", "high", "max"],
    },
    {
        "id": "haiku",
        "display_name": "Haiku",
        "is_default": False,
        "efforts": ["low", "medium", "high", "max"],
    },
]


def is_collab_mcp_tool(tool_name: str) -> bool:
    """Return True only for this gateway's own collaboration MCP tools."""
    raw = str(tool_name or "").strip().lower()
    if not raw or raw in {"bash", "shell", "execute"}:
        return False
    for token in ("collab_dispatch", "collab_results", "collab_report"):
        if raw == token or raw.endswith(("__" + token, "_" + token, "/" + token, ":" + token)):
            return True
    return False


def parse_claude_models_from_init(init_payload: dict) -> tuple[list[dict], str, str]:
    """Parse live `models` from Claude Code CLI `initialize` control_response."""
    raw_models = init_payload.get("models") if isinstance(init_payload, dict) else None
    if not isinstance(raw_models, list) or not raw_models:
        return list(_DEFAULT_CLAUDE_MODELS), "opus", "high"

    default_resolved = None
    for item in raw_models:
        if isinstance(item, dict) and str(item.get("value") or "").strip().lower() == "default":
            res = str(item.get("resolvedModel") or "").strip()
            if res:
                default_resolved = res
            break

    concrete = [
        item for item in raw_models
        if isinstance(item, dict)
        and str(item.get("value") or "").strip()
        and str(item.get("value") or "").strip().lower() != "default"
    ]
    source = concrete if concrete else [item for item in raw_models if isinstance(item, dict) and str(item.get("value") or "").strip()]

    models: list[dict] = []
    default_id: str | None = None
    for item in source:
        val = str(item.get("value") or "").strip()
        if not val:
            continue
        resolved = str(item.get("resolvedModel") or "").strip()
        disp = str(item.get("displayName") or val).strip()
        if resolved and resolved.lower() not in disp.lower():
            display_name = f"{disp} ({resolved})"
        else:
            display_name = disp
        efforts = [
            str(e).strip().lower()
            for e in (item.get("supportedEffortLevels") or [])
            if isinstance(e, str) and e.strip()
        ]
        if not efforts:
            efforts = ["low", "medium", "high", "max"]
        is_def = bool(default_resolved and resolved == default_resolved and default_id is None)
        if is_def:
            default_id = val
        models.append({
            "id": val,
            "display_name": display_name,
            "is_default": is_def,
            "efforts": efforts,
        })

    if not models:
        return list(_DEFAULT_CLAUDE_MODELS), "opus", "high"
    if default_id is None:
        models[0]["is_default"] = True
        default_id = models[0]["id"]
    default_eff = "high" if "high" in models[0]["efforts"] else models[0]["efforts"][0]
    return models, default_id, default_eff


def _extract_claude_tool_path(tool_input: dict) -> str | None:
    for key in ("file_path", "path", "notebook_path", "target_file", "directory"):
        val = tool_input.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def classify_claude_tool(
    task_id: str,
    tool_name: str,
    tool_input: dict,
    *,
    cwd: str,
    allowed_roots: tuple[Path, ...] | None,
    strict_workspace_fence: bool,
    card_title: str = "Claude 操作审批",
    origin_kind: str = "human_owner",
) -> tuple[str, dict | None, str | None, bool]:
    """Deterministically classify a Claude Code `can_use_tool` request into three tiers.

    Returns `(category, disclosure, effective_title, allow_task_grant)` where
    `category` is one of `"policy_accept"`, `"policy_decline"`, `"confirmation"`.
    """
    if not isinstance(tool_name, str) or not tool_name.strip():
        return "policy_decline", None, None, False
    if not isinstance(tool_input, dict):
        tool_input = {}

    if is_collab_mcp_tool(tool_name):
        return "policy_accept", None, None, False

    low_name = tool_name.strip().lower()
    base = Path(cwd).resolve()
    high_risk_reasons: list[str] = []

    from .nuclear_guard import match_nuclear_resource

    nuclear_hit = match_nuclear_resource(
        tool_name=tool_name,
        tool_args=tool_input,
        origin_kind=origin_kind,
    )
    if nuclear_hit is not None:
        if nuclear_hit["policy"] == "block":
            logger.warning("Refusing peer tool call touching guard_self_policy (%s) for task %s", nuclear_hit["rule"], task_id)
            return "policy_decline", None, None, False
        high_risk_reasons.append(f"核按钮资源（{nuclear_hit['category']}/{nuclear_hit['rule']}）：{nuclear_hit['card_summary']}")

    if low_name == "bash":
        command = tool_input.get("command")
        if not isinstance(command, str) or not command.strip():
            return "policy_decline", None, None, False
        redline = _command_hits_hard_redline(command, cwd)
        if redline is not None:
            logger.warning("Refusing Claude Bash hitting hard redline (%s) for task %s", redline, task_id)
            return "policy_decline", None, None, False
        if not _path_allowed(cwd, allowed_roots):
            if strict_workspace_fence:
                logger.warning("Refusing Claude Bash outside allowed roots for task %s", task_id)
                return "policy_decline", None, None, False
            high_risk_reasons.append(f"工作目录位于工作区外（{cwd}）")
        else:
            outside = _command_targets_outside(command, cwd, allowed_roots)
            if outside is not None:
                if strict_workspace_fence:
                    logger.warning("Refusing Claude Bash targeting path outside allowed roots for task %s", task_id)
                    return "policy_decline", None, None, False
                high_risk_reasons.append(f"涉及工作区外路径（{outside}）")
        destructive = _command_is_destructive(command)
        if destructive is not None:
            high_risk_reasons.append(destructive)
        lark_mut = _command_is_lark_mutating(command)
        if lark_mut is not None:
            high_risk_reasons.append(lark_mut)
        if not high_risk_reasons and _command_is_safe_readonly(command, cwd, allowed_roots):
            logger.info("Auto-approved safe read-only Claude Bash for task %s", task_id)
            return "policy_accept", None, None, False
        desc = tool_input.get("description")
        disclosure, effective_title, allow_task_grant = _build_command_disclosure(
            command,
            cwd,
            high_risk_reasons=high_risk_reasons,
            agent_note=desc if isinstance(desc, str) else None,
            card_title=card_title,
        )
        return "confirmation", disclosure, effective_title, allow_task_grant

    target_path = _extract_claude_tool_path(tool_input)

    if low_name in _SAFE_CLAUDE_READONLY_TOOLS:
        if target_path:
            if _is_sensitive_path(target_path, base):
                logger.warning("Refusing Claude read on sensitive path for task %s", task_id)
                return "policy_decline", None, None, False
            resolved_target = str((base / Path(target_path).expanduser()).resolve()) if not Path(target_path).expanduser().is_absolute() else str(Path(target_path).expanduser().resolve())
            if not _path_allowed(resolved_target, allowed_roots):
                if strict_workspace_fence:
                    logger.warning("Refusing Claude read outside allowed roots for task %s", task_id)
                    return "policy_decline", None, None, False
                high_risk_reasons.append(f"涉及工作区外路径（{target_path}）")
        elif not _path_allowed(cwd, allowed_roots):
            if strict_workspace_fence:
                return "policy_decline", None, None, False
            high_risk_reasons.append(f"工作目录位于工作区外（{cwd}）")
        if not high_risk_reasons:
            logger.info("Auto-approved read-only Claude tool (%s) for task %s", tool_name, task_id)
            return "policy_accept", None, None, False
        purpose = f"读取工作区外路径（{tool_name}）：`{(target_path or cwd)[:300]}`"
        impact = f"目标路径 `{(target_path or cwd)[:300]}` · 只读工具但位于工作区外"
        risk_basis = "；".join(high_risk_reasons) + "。请确认确实需要读取后再同意"
        disclosure = {
            "category": "confirmation_required",
            "required_action": "confirm_current",
            "purpose": purpose,
            "impact": impact,
            "reason": risk_basis[:240],
            "risk": "high",
            "risk_basis": risk_basis,
        }
        return "confirmation", disclosure, f"⚠️ 高风险 · {card_title}", False

    if low_name in _CLAUDE_FILE_MUTATION_TOOLS:
        if not target_path:
            return "policy_decline", None, None, False
        if _is_sensitive_path(target_path, base):
            logger.warning("Refusing Claude file mutation on sensitive path for task %s", task_id)
            return "policy_decline", None, None, False
        resolved_target = str((base / Path(target_path).expanduser()).resolve()) if not Path(target_path).expanduser().is_absolute() else str(Path(target_path).expanduser().resolve())
        if not _path_allowed(resolved_target, allowed_roots):
            if strict_workspace_fence:
                logger.warning("Refusing Claude file mutation outside allowed roots for task %s", task_id)
                return "policy_decline", None, None, False
            high_risk_reasons.append(f"涉及工作区外文件（{target_path}）")
        if high_risk_reasons:
            risk_level = "high"
            risk_basis = "；".join(high_risk_reasons) + "。请确认确实需要修改后再同意"
            effective_title = f"⚠️ 高风险 · {card_title}"
            allow_task_grant = False
        else:
            risk_level = "medium"
            risk_basis = f"将通过 `{tool_name}` 写入或修改工作区内文件（非删除操作）"
            effective_title = card_title
            allow_task_grant = True
        disclosure = {
            "category": "confirmation_required",
            "required_action": "confirm_current",
            "purpose": f"修改或写入文件（{tool_name}）：`{target_path[:300]}`",
            "impact": f"目标文件 `{target_path[:300]}` · 工作目录 `{cwd}`",
            "reason": risk_basis[:240],
            "risk": risk_level,
            "risk_basis": risk_basis,
        }
        return "confirmation", disclosure, effective_title, allow_task_grant

    if low_name in _CLAUDE_NETWORK_TOOLS:
        if strict_workspace_fence:
            logger.warning("Refusing Claude network tool (%s) under strict fence for task %s", tool_name, task_id)
            return "policy_decline", None, None, False
        url_or_query = str(tool_input.get("url") or tool_input.get("query") or "")[:240]
        target_label = _sanitize_plain_note(url_or_query) or "外部网络"
        risk_basis = f"请求访问外部网络（{tool_name}：{target_label}）。请确认后再同意"
        disclosure = {
            "category": "confirmation_required",
            "required_action": "confirm_current",
            "purpose": f"访问外部网络（{tool_name}）：{target_label}",
            "impact": f"将发起外部网络请求 · 工作目录 `{cwd}`",
            "reason": risk_basis[:240],
            "risk": "high",
            "risk_basis": risk_basis,
        }
        return "confirmation", disclosure, f"⚠️ 高风险 · {card_title}", False

    # Any other built-in or third-party MCP tool requires explicit confirmation.
    summary_hint = _sanitize_plain_note(str(tool_input.get("description") or tool_input.get("prompt") or ""))
    risk_basis = f"将调用非只读白名单工具（{tool_name}），需人工确认后执行"
    disclosure = {
        "category": "confirmation_required",
        "required_action": "confirm_current",
        "purpose": f"调用工具 `{tool_name}`",
        "impact": f"工作目录 `{cwd}`",
        "reason": summary_hint or risk_basis[:240],
        "risk": "medium",
        "risk_basis": risk_basis,
        "agent_note": summary_hint,
    }
    return "confirmation", disclosure, card_title, False


def _write_private_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    fd = os.open(tmp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    try:
        os.chmod(tmp, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            json.dump(payload, out, ensure_ascii=False, indent=2)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        tmp.unlink(missing_ok=True)
        raise
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def _extract_assistant_text(frame: dict) -> str:
    msg = frame.get("message")
    if not isinstance(msg, dict):
        return ""
    content = msg.get("content")
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
            parts.append(block["text"])
    return "".join(parts)


class ClaudeEngine:
    """Native Claude Code gateway engine compatible with Runtime & CardApprovalBridge."""

    verified_approval_cold_resume = False

    def __init__(
        self,
        state,
        *,
        timeout: float = 300.0,
        approval_bridge=None,
        workspace: Path | None = None,
        cli_path: str = DEFAULT_CLAUDE_CLI,
        child_factory=None,
    ):
        self.state = Path(state)
        self.timeout = float(timeout)
        self.approval_bridge = approval_bridge
        self.approval_recovery = None
        self.workspace = Path(workspace) if workspace is not None else None
        self.cli_path = cli_path
        self.child_factory = child_factory
        self.rpc = None
        self.tools = None
        self.media_dir: Path | None = None
        self.decline_unverified_peer_approvals: bool = False
        self.deferred_native_session: bool = True
        self.supports_native_continuation: bool = True

        self._lock = threading.Lock()
        self._continuations: dict[str, tuple[str, str]] = {}
        self._pending_sessions: dict[str, str] = {}
        self._task_cwds: dict[str, Path] = {}
        self._task_model_prefs: dict[str, tuple[str | None, str | None]] = {}
        self._active_cancels: dict[str, threading.Event] = {}
        self._active_children: dict[str, object] = {}
        self._process_records: dict[tuple[str, str, int], list[object]] = {}
        self._local_task_grants: set[tuple[str, str, str]] = set()
        self._cached_models: list[dict] = []
        self._default_model: tuple[str, str] = ("opus", "high")
        self._closed = False

    def configure_approval_bridge(self, bridge, recovery) -> None:
        if self._pending_sessions or self._active_children:
            raise RuntimeError("approval bridge must be configured before native admission")
        self.approval_bridge = bridge
        self.approval_recovery = recovery

    def set_continuation(self, task: str, session_task: str, engine_session: str) -> None:
        self._continuations[task] = (session_task, engine_session)

    def session_owner_task(self, task: str) -> str:
        cont = self._continuations.get(task)
        return cont[0] if cont else task

    def engine_session_id(self, task: str) -> str | None:
        return self._pending_sessions.get(task)

    def set_task_cwd(self, task: str, cwd: Path) -> None:
        self._task_cwds[task] = Path(cwd)

    def set_task_model_prefs(self, task: str, model: str | None, reasoning_effort: str | None) -> None:
        self._task_model_prefs[task] = (model, reasoning_effort)

    def default_model_info(self) -> tuple[str, str]:
        with self._lock:
            return self._default_model

    def restore_wait(self, context, native_session: str) -> None:
        self._pending_sessions[context.task] = native_session
        channel = self.tools.ledger.root_channel(context.task) if self.tools is not None else None
        owner = (channel or {}).get("parent_session_task") or context.task
        self._continuations[context.task] = (owner, native_session)

    def has_unsafe_native_execution(self) -> bool:
        with self._lock:
            return any(child.poll() is None for child in self._active_children.values())

    def stop_evidence(self, task: str, *, attempt: str, generation: int) -> str | None:
        with self._lock:
            children = list(self._process_records.get((task, attempt, generation)) or [])
        if not children:
            return None
        if all(child.poll() is not None for child in children):
            return "runner_cancelled"
        return None

    def cancel_task(self, task: str) -> bool:
        with self._lock:
            ev = self._active_cancels.get(task)
            child = self._active_children.get(task)
        if ev is None and child is None:
            return False
        if ev is not None:
            ev.set()
        handler = getattr(self.approval_bridge, "card_handler", None)
        if handler is not None and hasattr(handler, "wake_waiters"):
            handler.wake_waiters()
        if child is not None and child.poll() is None:
            _stop_child_group(child)
        return True

    def _resolve_settings_file(self) -> Path | None:
        """Follow user's active Claude Code provider settings (claudex / CLAUDE_SETTINGS_FILE / cckey)
        when the gateway launches the bare `claude` binary outside interactive shell wrappers."""
        if os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN"):
            return None
        home = Path.home()
        candidates: list[Path] = []
        # 1) claudex-cli active provider (~/.config/claudex-cli/current-provider)
        for state_file in (home / ".config" / "claudex-cli" / "current-provider",):
            try:
                if state_file.is_file():
                    provider = state_file.read_text(encoding="utf-8").strip()
                    if provider and "/" not in provider and "\\" not in provider and ".." not in provider:
                        candidates.append(home / ".claude" / f"settings.{provider}.json")
            except OSError:
                pass
        # 2) Explicit CLAUDE_SETTINGS_FILE env var
        explicit = os.environ.get("CLAUDE_SETTINGS_FILE", "").strip()
        if explicit:
            candidates.append(Path(explicit).expanduser())
        # 3) Legacy ~/.claude/current-provider
        for state_file in (home / ".claude" / "current-provider",):
            try:
                if state_file.is_file():
                    provider = state_file.read_text(encoding="utf-8").strip()
                    if provider and "/" not in provider and "\\" not in provider and ".." not in provider:
                        candidates.append(home / ".claude" / f"settings.{provider}.json")
            except OSError:
                pass
        for candidate in candidates:
            try:
                if candidate.is_file():
                    return candidate
            except OSError:
                continue
        return None

    def fetch_models(self) -> list[dict]:
        """Probe the installed Claude Code CLI via `initialize` to retrieve live models."""
        with self._lock:
            if self._cached_models:
                return list(self._cached_models)
        try:
            cwd = self.workspace if self.workspace is not None else Path.home()
            cmd = [
                self.cli_path,
                "--print",
                "--input-format", "stream-json",
                "--output-format", "stream-json",
                "--verbose",
                "--permission-prompt-tool", "stdio",
            ]
            settings_file = self._resolve_settings_file()
            if settings_file is not None:
                cmd.extend(["--settings", str(settings_file)])
            init_req = json.dumps({
                "type": "control_request",
                "request_id": "probe_" + uuid4().hex[:8],
                "request": {"subtype": "initialize"},
            }) + "\n"
            proc = subprocess.run(
                cmd,
                input=init_req,
                cwd=cwd,
                capture_output=True,
                text=True,
                timeout=20.0,
                check=False,
            )
            for line in (proc.stdout or "").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    frame = json.loads(line)
                except ValueError:
                    continue
                if frame.get("type") == "control_response":
                    inner = (frame.get("response") or {}).get("response") or {}
                    models, def_model, def_eff = parse_claude_models_from_init(inner)
                    if models:
                        with self._lock:
                            self._cached_models = list(models)
                            self._default_model = (def_model, def_eff)
                        return list(models)
        except Exception as exc:
            logger.warning("Claude CLI model catalog probe failed (%s); using fallback catalog", type(exc).__name__)
        return list(_DEFAULT_CLAUDE_MODELS)

    def _work(self, task: str) -> Path:
        return self.state / "claude" / sha256(task.encode("utf-8")).hexdigest()[:24]

    def _session_token_file(self, task: str) -> Path:
        owner = self.session_owner_task(task)
        work = self._work(owner)
        work.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(work, 0o700)
        return work / "capability"

    def _guard_approval_entry(self, task: str) -> None:
        recovery = getattr(self, "approval_recovery", None)
        if recovery is not None:
            recovery.guard_native_entry(task)

    def _write_mcp_config(self, task: str) -> Path | None:
        if self.rpc is None:
            return None
        session_tok = self._session_token_file(task)
        if not session_tok.exists():
            return None
        token = session_tok.read_text(encoding="utf-8")
        repo = str(Path(__file__).resolve().parents[1])
        cfg = {
            "mcpServers": {
                "collaboration": {
                    "command": sys.executable,
                    "args": [
                        "-m",
                        "collab_probe.mcp_server",
                        "--socket",
                        str(self.rpc.path),
                        "--token-file",
                        str(session_tok),
                    ],
                    "env": {
                        "COLLAB_CAPABILITY": token,
                        "PYTHONPATH": repo,
                    },
                }
            }
        }
        cfg_path = self._work(task) / "mcp-config.json"
        _write_private_json(cfg_path, cfg)
        return cfg_path

    def prepare(self, task: str, attempt: str) -> str:
        self._guard_approval_entry(task)
        work = self._work(task)
        work.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(work, 0o700)
        if self.rpc is not None:
            token = self.rpc.reserve()
            tok_file = work / "capability"
            tok_file.write_text(token, encoding="utf-8")
            os.chmod(tok_file, 0o600)
            session_tok = self._session_token_file(task)
            if session_tok != tok_file:
                tmp = session_tok.with_suffix(".tmp")
                tmp.write_text(token, encoding="utf-8")
                os.chmod(tmp, 0o600)
                os.replace(tmp, session_tok)
                os.chmod(session_tok, 0o600)
            self._write_mcp_config(task)
        return f"claude-{task}"

    def bind(self, context) -> None:
        if self.rpc is not None:
            tok_file = self._work(context.task) / "capability"
            if tok_file.exists():
                self.rpc.bind(tok_file.read_text(encoding="utf-8"), context)

    def _collaboration_system_prompt(self) -> str:
        if self.tools is None:
            return ""
        from .node_profile import build_team_prompt_context
        return build_team_prompt_context(
            tools=self.tools,
            engine="claude",
            workspace=self.workspace,
            engine_obj=self,
        )

    def _build_command(
        self,
        *,
        mcp_config_path: Path | None,
        sys_prompt: str,
        prior_session_id: str | None,
        model: str | None,
        effort: str | None,
    ) -> list[str]:
        cmd = [
            self.cli_path,
            "--print",
            "--input-format", "stream-json",
            "--output-format", "stream-json",
            "--verbose",
            "--permission-prompt-tool", "stdio",
        ]
        settings_file = self._resolve_settings_file()
        if settings_file is not None:
            cmd.extend(["--settings", str(settings_file)])
        if mcp_config_path is not None and mcp_config_path.exists():
            cmd.extend(["--mcp-config", str(mcp_config_path)])
        if sys_prompt:
            cmd.extend(["--append-system-prompt", sys_prompt])
        if prior_session_id:
            cmd.extend(["--resume", prior_session_id])
        if model and model.strip() and model.strip().lower() != "default":
            cmd.extend(["--model", model.strip()])
        if effort and effort.strip():
            cmd.extend(["--effort", effort.strip().lower()])
        return cmd

    def _launch_child(self, cmd: list[str], cwd: Path):
        if self.child_factory is not None:
            return self.child_factory(cmd, cwd)
        return subprocess.Popen(
            cmd,
            cwd=cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            bufsize=0,
        )

    def _classifier_policy(self, cwd: Path) -> tuple[tuple[Path, ...] | None, bool, str, str]:
        bridge = self.approval_bridge
        if bridge is not None:
            allowed_roots = bridge.allowed_roots
            strict_fence = bridge.strict_workspace_fence
            card_title = bridge.card_title
            classifier = bridge
        else:
            workspace = Path(self.workspace).resolve() if self.workspace is not None else cwd
            allowed_roots = (workspace,)
            strict_fence = False
            card_title = "Claude 操作审批"
            classifier = CardApprovalBridge(None, None, None, allowed_roots=allowed_roots)
        boundary_json = _native_boundary_json(cwd, classifier, "claude")
        return allowed_roots, strict_fence, card_title, boundary_json

    def _build_approval_binding(
        self,
        *,
        task_id: str,
        approver: str,
        engine_session: str,
        process_key: str,
        cwd: Path,
        boundary_json: str,
        attempt: str,
        generation: int,
    ):
        from .approval_state import ApprovalBinding

        recovery = getattr(self, "approval_recovery", None)
        app_id = None
        origin_chat_id = None
        root_id = task_id
        if recovery is not None:
            app_id = recovery.runtime.endpoint.app_id
            with recovery.ledger.transaction():
                job = recovery.ledger.job(task_id)
                if job:
                    root_id = json.loads(job["payload"]).get("root_task_id") or task_id
                channel = recovery.ledger.root_channel(root_id)
                if channel:
                    origin_chat_id = channel["chat_id"]
        else:
            handler = getattr(self.approval_bridge, "card_handler", None)
            app_id = getattr(handler, "app_id", None) or "cli_local"
            origin_chat_id = "oc_local"
        return ApprovalBinding(
            app_id=app_id or "cli_local",
            origin_chat_id=origin_chat_id or "oc_local",
            root_id=root_id,
            task_id=task_id,
            expected_user=approver,
            attempt=attempt or "attempt_0",
            engine_kind="claude",
            engine_session=engine_session,
            process_key=process_key,
            cwd=str(cwd.resolve()),
            boundary_json=boundary_json,
            generation=generation,
        )

    def _resolve_can_use_tool(
        self,
        *,
        task_id: str,
        request_id: str,
        tool_name: str,
        tool_input: dict,
        cwd: Path,
        engine_session: str,
        process_key: str,
        attempt: str,
        generation: int,
        cancel_ev: threading.Event,
        denials: list[str],
        denials_lock: threading.Lock,
    ) -> dict:
        """Evaluate a Claude Code `can_use_tool` request and return its response payload."""
        allowed_roots, strict_fence, card_title, boundary_json = self._classifier_policy(cwd)
        category, disclosure, effective_title, allow_task_grant = classify_claude_tool(
            task_id,
            tool_name,
            tool_input,
            cwd=str(cwd),
            allowed_roots=allowed_roots,
            strict_workspace_fence=strict_fence,
            card_title=card_title,
        )

        if category == "policy_accept":
            return {"behavior": "allow", "updatedInput": tool_input}

        if category == "policy_decline":
            with denials_lock:
                denials.append(f"{tool_name}（触及安全策略或工作区围栏）")
            return {"behavior": "deny", "message": "操作触及安全红线或工作区围栏限制，宿主已自动拒绝。"}

        bridge = self.approval_bridge
        if bridge is None or getattr(bridge, "card_sender", None) is None or getattr(bridge, "card_handler", None) is None:
            with denials_lock:
                denials.append(f"{tool_name}（未启用飞书交互审批卡片）")
            return {"behavior": "deny", "message": "未启用飞书交互审批卡片，宿主已拒绝需人工确认的本机操作。"}

        approver = bridge.approver_resolver(task_id) if callable(getattr(bridge, "approver_resolver", None)) else None
        if not isinstance(approver, str) or not approver.startswith("ou_"):
            if isinstance(disclosure, dict) and getattr(bridge, "peer_owner_open_id", None):
                req_params = {"sessionId": engine_session, "tool_name": tool_name, "input": tool_input}
                state, peer_label = bridge.resolve_peer_owner_card(
                    task_id,
                    engine_kind="claude",
                    engine_session=engine_session,
                    process_key=process_key,
                    cwd=str(cwd),
                    attempt=attempt,
                    generation=generation,
                    request_id_json=json.dumps({"type": "str", "value": request_id}, sort_keys=True, separators=(",", ":")),
                    method="claude/can_use_tool",
                    params=req_params,
                    disclosure=disclosure,
                    cancel_event=cancel_ev,
                )
                if cancel_ev.is_set():
                    return {"behavior": "deny", "message": "任务已被用户 /stop 中断。"}
                if state == "confirmed":
                    return {"behavior": "allow", "updatedInput": tool_input}
                reason_tag = "主人未在截止前确认该同伴请求" if state == "expired" else "主人已拒绝该同伴请求"
                with denials_lock:
                    denials.append(f"{tool_name}（{reason_tag}）")
                return {"behavior": "deny", "message": f"{reason_tag}，请调整方案或直接向对方说明缺少的输入。"}
            if self.decline_unverified_peer_approvals:
                with denials_lock:
                    denials.append(f"{tool_name}（多主人配置下无法自动定向发卡，需主人直接授权）")
                logger.info(
                    "Declined Claude confirmation for peer task without single owner: %s (%s)",
                    task_id, tool_name,
                )
                return {
                    "behavior": "deny",
                    "message": "当前网关配置了多位主人，无法自动定向发送审批卡，请由主人直接发起授权。",
                }
            with denials_lock:
                denials.append(f"{tool_name}（无绑定人类审批人）")
            return {"behavior": "deny", "message": "未找到可核验的人类审批人，已拒绝执行该操作。"}

        grant_key = (task_id, str(cwd.resolve()), boundary_json)
        if allow_task_grant:
            with self._lock:
                if grant_key in self._local_task_grants:
                    logger.info("Auto-approved Claude tool (%s) via local task grant for task %s", tool_name, task_id)
                    return {"behavior": "allow", "updatedInput": tool_input}

        handler = bridge.card_handler
        store = getattr(handler, "store", None)
        binding = self._build_approval_binding(
            task_id=task_id,
            approver=approver,
            engine_session=engine_session,
            process_key=process_key,
            cwd=cwd,
            boundary_json=boundary_json,
            attempt=attempt,
            generation=generation,
        )
        if allow_task_grant and store is not None and store.has_task_grant(binding):
            logger.info("Auto-approved Claude tool (%s) via persisted task grant for task %s", tool_name, task_id)
            return {"behavior": "allow", "updatedInput": tool_input}

        op_prefix = getattr(bridge, "_op_prefix", "claude")
        op_key = f"{op_prefix}-{uuid4().hex}"
        if store is not None:
            from .approval_state import ApprovalIntent, canonical_operation

            req_params = {
                "sessionId": engine_session,
                "tool_name": tool_name,
                "input": tool_input,
            }
            canonical_json, digest = canonical_operation(
                "claude/can_use_tool",
                req_params,
                cwd=str(cwd.resolve()),
                boundary_json=boundary_json,
            )
            intent = ApprovalIntent(
                operation_key=op_key,
                binding=binding,
                operation_type=json.loads(canonical_json)["operation_type"],
                canonical_json=canonical_json,
                operation_digest=digest,
                request_id_json=json.dumps({"type": "str", "value": request_id}, sort_keys=True, separators=(",", ":")),
                position_json=json.dumps({"method": "claude/can_use_tool", "params": req_params}, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                disclosure_json=json.dumps(disclosure, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                title=effective_title or card_title,
                task_grant_allowed=bool(allow_task_grant),
            )
            with store._task_gate(task_id):
                store.put_intent(intent)

        try:
            row = bridge.card_sender.send_dm(
                op_key,
                user_open_id=approver,
                disclosure=disclosure,
                title=effective_title or card_title,
                allow_task_grant=allow_task_grant,
            )
        except Exception as exc:
            logger.warning("Claude approval card send failed (%s) for task %s", type(exc).__name__, task_id)
            with denials_lock:
                denials.append(f"{tool_name}（审批卡片发送失败）")
            return {"behavior": "deny", "message": "审批卡片发送失败，宿主已按默认安全策略拒绝。"}

        state = handler.wait_decision(
            op_key,
            timeout=getattr(bridge, "approval_timeout", None),
            cancel_event=cancel_ev,
        )
        logger.info("Claude approval card resolved op=%s state=%s task=%s", op_key, state, task_id)
        if cancel_ev.is_set():
            return {"behavior": "deny", "message": "任务已被用户 /stop 中断。"}
        if state == "expired":
            if isinstance(row, dict) and row.get("message_id") and hasattr(bridge, "_patch_expired_card"):
                bridge._patch_expired_card(row["message_id"], disclosure, op_key)
            with denials_lock:
                denials.append(f"{tool_name}（审批已过期）")
            return {"behavior": "deny", "message": "审批已到截止时间，操作未获批准。"}
        if state == "confirmed":
            if allow_task_grant and hasattr(handler, "was_task_granted") and handler.was_task_granted(op_key):
                with self._lock:
                    self._local_task_grants.add(grant_key)
            return {"behavior": "allow", "updatedInput": tool_input}

        with denials_lock:
            denials.append(f"{tool_name}（用户拒绝）")
        return {"behavior": "deny", "message": "用户已拒绝该操作，请调整方案或向用户说明情况。"}

    def _run_prompt(self, context, prompt_text: str, *, prior_session_id: str | None) -> EngineOutput:
        cwd = (
            self._task_cwds.get(context.task)
            or (self.workspace if self.workspace is not None else Path.home())
        ).resolve()
        cancel_ev = self._active_cancels.setdefault(context.task, threading.Event())
        if cancel_ev.is_set():
            raise TaskCancelledError("Claude task interrupted by user /stop")

        recovery = getattr(self, "approval_recovery", None)
        attempt = "attempt_0"
        generation = 0
        if recovery is not None:
            execution = recovery.ledger.execution(context.task)
            if execution:
                attempt = execution["attempt"]
            with recovery.runtime._permit_lock:
                permit = recovery.runtime._permits.get(context.task)
                if permit is not None and permit.attempt == attempt:
                    generation = permit.generation

        mcp_cfg = self._write_mcp_config(context.task)
        sys_prompt = self._collaboration_system_prompt()
        prefs = self._task_model_prefs.get(context.task)
        target_model = prefs[0] if prefs else None
        target_effort = prefs[1] if prefs else None

        cmd = self._build_command(
            mcp_config_path=mcp_cfg,
            sys_prompt=sys_prompt,
            prior_session_id=prior_session_id,
            model=target_model,
            effort=target_effort,
        )
        child = self._launch_child(cmd, cwd)
        process_key = f"claude:{getattr(child, 'pid', 0)}:{uuid4().hex}"
        with self._lock:
            self._active_children[context.task] = child
            self._process_records.setdefault((context.task, attempt, generation), []).append(child)

        stdin_lock = threading.Lock()
        stdout_q: queue.Queue = queue.Queue()
        stderr_chunks: list[str] = []
        denials: list[str] = []
        denials_lock = threading.Lock()
        perm_threads: list[threading.Thread] = []

        def _write_frame(payload: dict) -> bool:
            raw = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
            with stdin_lock:
                try:
                    if child.stdin is None or child.stdin.closed:
                        return False
                    child.stdin.write(raw)
                    child.stdin.flush()
                    return True
                except OSError:
                    return False

        def _read_stdout():
            try:
                if child.stdout is None:
                    return
                for raw_line in child.stdout:
                    text = raw_line.decode("utf-8", errors="replace").strip()
                    if not text:
                        continue
                    try:
                        frame = json.loads(text)
                    except ValueError:
                        logger.debug("Ignoring non-JSON line from Claude CLI: %s", text[:160])
                        continue
                    stdout_q.put(frame)
            except Exception as exc:
                stdout_q.put({"_reader_error": exc})
            finally:
                stdout_q.put(None)

        def _read_stderr():
            try:
                if child.stderr is None:
                    return
                total = 0
                for raw_line in child.stderr:
                    chunk = raw_line.decode("utf-8", errors="replace")
                    if total < 8192:
                        stderr_chunks.append(chunk)
                        total += len(chunk)
            except Exception:
                pass

        reader_t = threading.Thread(target=_read_stdout, name=f"claude-out-{context.task[:8]}", daemon=True)
        stderr_t = threading.Thread(target=_read_stderr, name=f"claude-err-{context.task[:8]}", daemon=True)
        reader_t.start()
        stderr_t.start()

        sid: str | None = prior_session_id
        session_announced = False

        def _announce_session(new_sid: str) -> None:
            nonlocal sid, session_announced
            if not isinstance(new_sid, str) or not new_sid.strip():
                return
            sid = new_sid.strip()
            self._pending_sessions[context.task] = sid
            if not session_announced:
                session_announced = True
                callback = getattr(self, "session_started", None)
                if callable(callback):
                    callback(context.task, sid)

        if prior_session_id:
            _announce_session(prior_session_id)

        try:
            init_id = "init_" + uuid4().hex[:12]
            _write_frame({
                "type": "control_request",
                "request_id": init_id,
                "request": {"subtype": "initialize"},
            })

            user_content = build_claude_user_content(prompt_text, allowed_media_dir=self.media_dir)
            _write_frame({
                "type": "user",
                "message": {
                    "role": "user",
                    "content": user_content,
                },
            })

            assistant_chunks: list[str] = []
            final_result_text: str | None = None
            result_is_error = False
            result_subtype = "success"
            turn_done = False
            active_perm_count = 0
            perm_count_lock = threading.Lock()
            last_activity = time.monotonic()

            def _dispatch_permission(req_id: str, req_body: dict) -> None:
                nonlocal active_perm_count, last_activity
                try:
                    tool_name = str(req_body.get("tool_name") or "")
                    tool_input = req_body.get("input") if isinstance(req_body.get("input"), dict) else {}
                    effective_sid = sid or prior_session_id or f"claude-{context.task}"
                    if not session_announced:
                        _announce_session(effective_sid)
                    resp_payload = self._resolve_can_use_tool(
                        task_id=context.task,
                        request_id=req_id,
                        tool_name=tool_name,
                        tool_input=tool_input,
                        cwd=cwd,
                        engine_session=effective_sid,
                        process_key=process_key,
                        attempt=attempt,
                        generation=generation,
                        cancel_ev=cancel_ev,
                        denials=denials,
                        denials_lock=denials_lock,
                    )
                    _write_frame({
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": req_id,
                            "response": resp_payload,
                        },
                    })
                except Exception as exc:
                    logger.warning("Claude permission worker error (%s) for task %s", type(exc).__name__, context.task)
                    _write_frame({
                        "type": "control_response",
                        "response": {
                            "subtype": "success",
                            "request_id": req_id,
                            "response": {
                                "behavior": "deny",
                                "message": "审批流程发生异常，宿主已按默认安全策略拒绝。",
                            },
                        },
                    })
                finally:
                    with perm_count_lock:
                        active_perm_count = max(0, active_perm_count - 1)
                        last_activity = time.monotonic()

            while not turn_done:
                if cancel_ev.is_set():
                    _stop_child_group(child)
                    raise TaskCancelledError("Claude task interrupted by user /stop")

                with perm_count_lock:
                    waiting_on_human = active_perm_count > 0
                    idle_elapsed = time.monotonic() - last_activity
                if not waiting_on_human and idle_elapsed > self.timeout:
                    _stop_child_group(child)
                    raise TimeoutError(f"Claude turn timed out after {self.timeout:.0f}s")

                try:
                    frame = stdout_q.get(timeout=0.05)
                except queue.Empty:
                    continue

                if frame is None:
                    break
                if "_reader_error" in frame:
                    raise frame["_reader_error"]

                with perm_count_lock:
                    last_activity = time.monotonic()
                ftype = frame.get("type")

                if isinstance(frame.get("session_id"), str) and frame["session_id"].strip():
                    _announce_session(frame["session_id"])

                if ftype == "control_response":
                    resp = frame.get("response") or {}
                    if resp.get("request_id") == init_id and resp.get("subtype") == "success":
                        inner = resp.get("response") or {}
                        models, def_m, def_e = parse_claude_models_from_init(inner)
                        if models:
                            with self._lock:
                                self._cached_models = list(models)
                                self._default_model = (def_m, def_e)
                    continue

                if ftype == "control_request":
                    req_id = str(frame.get("request_id") or "")
                    req_body = frame.get("request") or {}
                    subtype = req_body.get("subtype")
                    if subtype == "can_use_tool" and req_id:
                        with perm_count_lock:
                            active_perm_count += 1
                        t = threading.Thread(
                            target=_dispatch_permission,
                            args=(req_id, req_body),
                            name=f"claude-perm-{context.task[:8]}",
                            daemon=True,
                        )
                        perm_threads.append(t)
                        t.start()
                    elif req_id:
                        _write_frame({
                            "type": "control_response",
                            "response": {
                                "subtype": "error",
                                "request_id": req_id,
                                "error": f"Unsupported control request subtype: {subtype}",
                            },
                        })
                    continue

                if ftype == "assistant":
                    txt = _extract_assistant_text(frame)
                    if txt:
                        assistant_chunks.append(txt)
                    continue

                if ftype == "result":
                    if isinstance(frame.get("result"), str):
                        final_result_text = frame["result"]
                    result_is_error = bool(frame.get("is_error"))
                    result_subtype = str(frame.get("subtype") or "success")
                    turn_done = True
                    break

            if cancel_ev.is_set():
                raise TaskCancelledError("Claude task interrupted by user /stop")

            # Gracefully close stdin so Claude CLI exits cleanly.
            with stdin_lock:
                try:
                    if child.stdin is not None and not child.stdin.closed:
                        child.stdin.close()
                except OSError:
                    pass
            try:
                child.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                _stop_child_group(child)

            for t in perm_threads:
                t.join(timeout=1.0)
            reader_t.join(timeout=1.0)
            stderr_t.join(timeout=0.5)

            if not turn_done:
                stderr_preview = "".join(stderr_chunks).strip()
                rc = child.poll()
                partial_chars = sum(len(c) for c in assistant_chunks)
                logger.warning(
                    "Claude Code stream ended without terminal result event (task=%s rc=%s partial_chars=%d)",
                    context.task,
                    rc,
                    partial_chars,
                )
                if "not logged in" in stderr_preview.lower() or "please run /login" in stderr_preview.lower():
                    raise RuntimeError("Claude Code CLI 未登录，请先在终端运行 `claude login` 后重试")
                if partial_chars > 0:
                    raise RuntimeError(
                        f"Claude Code stream terminated prematurely without terminal result event "
                        f"(rc={rc}, partial_chars={partial_chars}): {stderr_preview[:240]}"
                    )
                raise RuntimeError(
                    f"Claude Code process exited before producing a result (rc={rc}): {stderr_preview[:240]}"
                )

            final_text = (final_result_text if final_result_text is not None else "".join(assistant_chunks)).strip()

            if result_is_error:
                err_detail = final_text or "".join(stderr_chunks).strip()
                low = err_detail.lower()
                if "not logged in" in low or "please run /login" in low:
                    raise RuntimeError("Claude Code CLI 未登录，请先在终端运行 `claude login` 或配置当前供应商后重试")
                raise RuntimeError(f"Claude Code returned error ({result_subtype}): {err_detail[:240]}")

            if not final_text:
                is_waiting_peers = False
                if self.tools is not None and hasattr(self.tools, "ledger"):
                    try:
                        is_waiting_peers = any(
                            b["state"] != "delivered" for b in self.tools.ledger.task_batches(context.task)
                        )
                    except Exception:
                        is_waiting_peers = False
                if not is_waiting_peers:
                    with denials_lock:
                        denied_list = list(denials)
                    if denied_list:
                        summary = "；".join(denied_list[:3])
                        final_text = (
                            f"本轮执行因部分操作未获批准或触发安全红线（{summary}）而中止，"
                            "未能生成最终答复。请调整指令或直接告知需要协调的目标成员。"
                        )
                    else:
                        final_text = "本轮执行已结束，但模型未返回正文内容，请重试或发 `/new` 开启新对话。"

            if sid:
                self._pending_sessions[context.task] = sid
            return EngineOutput(
                final_text,
                [{"session_id": sid, "subtype": result_subtype, "is_error": result_is_error}],
            )
        finally:
            if child.poll() is None:
                _stop_child_group(child)
            for stream in (child.stdin, child.stdout, child.stderr):
                try:
                    if stream is not None and not stream.closed:
                        stream.close()
                except OSError:
                    pass
            with self._lock:
                if self._active_children.get(context.task) is child:
                    self._active_children.pop(context.task, None)
                self._active_cancels.pop(context.task, None)

    def run(self, context, prompt: str) -> EngineOutput:
        self._guard_approval_entry(context.task)
        cont = self._continuations.get(context.task)
        prior_sid = cont[1] if cont else None
        return self._run_prompt(context, prompt, prior_session_id=prior_sid)

    def resume(self, context, history, notice) -> EngineOutput:
        self._guard_approval_entry(context.task)
        sid = self._pending_sessions.get(context.task)
        if not sid:
            raise RuntimeError("missing native Claude session for peer wait resume")
        resume_text = json.dumps(
            {
                "generation": notice["generation"],
                "state": "available",
                "instruction": "通过真实 collab_results 工具读取本代子任务结果后继续。",
            },
            ensure_ascii=False,
        )
        out = self._run_prompt(context, resume_text, prior_session_id=sid)
        return EngineOutput(out.final_response, history + out.history)

    def close(self) -> None:
        self._closed = True
        with self._lock:
            tasks = list(self._active_children.keys())
        for task in tasks:
            self.cancel_task(task)
