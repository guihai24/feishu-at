"""Safe, whitelisted runtime node profile for human onboarding and multi-agent division of labor.

Collects ONLY non-sensitive operational facts (engine, active model label, OS/arch,
CPU cores, total RAM, disk free/total, workspace scope, capabilities). Never reads or
discloses secrets, API keys, passwords, raw environment variables, or private files.
"""
from dataclasses import dataclass
import json
import os
from pathlib import Path
import platform
import re
import shutil
import socket
import tomllib

ENGINE_PROFILES: dict[str, tuple[str, str]] = {
    "claude": (
        "Claude Code",
        "读改代码、项目分析、日志排查、任务拆解与本机开发命令执行",
    ),
    "codex": (
        "Codex",
        "代码实现、自动化脚本、单测验证、Bug 修复与工程级改动",
    ),
    "agy": (
        "Antigravity",
        "全栈研发、架构设计、深度调研、多工具协同与复杂多步骤任务",
    ),
}


@dataclass(frozen=True)
class SafeNodeProfile:
    bot_name: str
    engine: str
    engine_label: str
    capabilities: str
    active_model: str
    host_name: str
    os_label: str
    cpu_cores: int | None
    memory_gb: int | None
    disk_free_gb: int | None
    disk_total_gb: int | None
    workspace: str | None

    def resource_summary(self) -> str:
        parts: list[str] = []
        if self.os_label:
            parts.append(self.os_label)
        if self.cpu_cores:
            parts.append(f"{self.cpu_cores} 核 CPU")
        if self.memory_gb:
            parts.append(f"{self.memory_gb} GB 内存")
        if self.disk_free_gb is not None and self.disk_total_gb:
            parts.append(f"可用存储 {self.disk_free_gb} GB / {self.disk_total_gb} GB")
        elif self.disk_free_gb is not None:
            parts.append(f"可用存储 {self.disk_free_gb} GB")
        return " · ".join(parts) if parts else "本机运行环境"


def _safe_hostname() -> str:
    try:
        host = socket.gethostname().strip()
        if host.endswith(".local"):
            host = host[:-6]
        return host or "本机"
    except Exception:
        return "本机"


def _safe_os_label() -> str:
    try:
        sys_name = platform.system()
        arch = platform.machine() or ""
        if sys_name == "Darwin":
            ver = platform.mac_ver()[0]
            base = f"macOS {ver}".strip() if ver else "macOS"
        elif sys_name == "Linux":
            base = "Linux"
        elif sys_name == "Windows":
            base = f"Windows {platform.release()}".strip()
        else:
            base = sys_name or "Unknown OS"
        return f"{base} ({arch})" if arch else base
    except Exception:
        return ""


def _safe_memory_gb() -> int | None:
    try:
        if hasattr(os, "sysconf"):
            pages = os.sysconf("SC_PHYS_PAGES")
            page_size = os.sysconf("SC_PAGE_SIZE")
            if isinstance(pages, int) and isinstance(page_size, int) and pages > 0 and page_size > 0:
                return max(1, round((pages * page_size) / (1024 ** 3)))
    except (OSError, ValueError):
        pass
    return None


def _safe_disk_gb(workspace: str | None) -> tuple[int | None, int | None]:
    target = Path(workspace).expanduser() if workspace else Path.home()
    try:
        if not target.exists():
            target = Path.home()
        usage = shutil.disk_usage(target)
        free_gb = int(usage.free // (1024 ** 3))
        total_gb = max(1, round(usage.total / (1024 ** 3)))
        return free_gb, total_gb
    except OSError:
        return None, None


def resolve_claude_active_model(settings_file: Path | None = None) -> str | None:
    """Safely extract ONLY the public model name from Claude settings JSON (never reads keys/tokens)."""
    candidates: list[Path] = []
    if settings_file is not None:
        candidates.append(Path(settings_file))
    else:
        home = Path.home()
        for state_file in (
            home / ".config" / "claudex-cli" / "current-provider",
            home / ".claude" / "current-provider",
        ):
            try:
                if state_file.is_file():
                    provider = state_file.read_text(encoding="utf-8").strip()
                    if provider and "/" not in provider and "\\" not in provider and ".." not in provider:
                        candidates.append(home / ".claude" / f"settings.{provider}.json")
            except OSError:
                pass
        explicit = os.environ.get("CLAUDE_SETTINGS_FILE", "").strip()
        if explicit:
            candidates.append(Path(explicit).expanduser())
        candidates.append(home / ".claude" / "settings.json")

    for path in candidates:
        try:
            if not path.is_file():
                continue
            data = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                continue
            env_map = data.get("env")
            if isinstance(env_map, dict):
                for key in ("ANTHROPIC_MODEL", "ANTHROPIC_DEFAULT_SONNET_MODEL", "ANTHROPIC_DEFAULT_OPUS_MODEL"):
                    val = env_map.get(key)
                    if isinstance(val, str) and val.strip():
                        return val.strip()
            top_model = data.get("model")
            if isinstance(top_model, str) and top_model.strip():
                return top_model.strip()
        except (OSError, ValueError):
            continue
    return None


def resolve_codex_active_model(codex_home: Path | None = None) -> str | None:
    """Safely extract ONLY the public `model` field from Codex config.toml."""
    base = Path(codex_home) if codex_home is not None else (Path.home() / ".codex")
    cfg_path = base / "config.toml"
    try:
        if cfg_path.is_file():
            data = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
            val = data.get("model")
            if isinstance(val, str) and val.strip():
                return val.strip()
    except (OSError, ValueError):
        pass
    return None


def resolve_active_model(
    engine: str,
    *,
    engine_obj=None,
    explicit_model: str | None = None,
) -> str:
    if explicit_model and explicit_model.strip() and explicit_model.strip().lower() != "default":
        return explicit_model.strip()
    kind = (engine or "").strip().lower()
    if kind == "claude":
        settings_file = None
        if engine_obj is not None and callable(getattr(engine_obj, "_resolve_settings_file", None)):
            try:
                settings_file = engine_obj._resolve_settings_file()
            except Exception:
                settings_file = None
        model = resolve_claude_active_model(settings_file)
        if model:
            return model
    elif kind == "codex":
        codex_home = getattr(engine_obj, "codex_home", None) if engine_obj is not None else None
        model = resolve_codex_active_model(codex_home)
        if model:
            return model
    if engine_obj is not None and callable(getattr(engine_obj, "default_model_info", None)):
        try:
            def_model, _ = engine_obj.default_model_info()
            if isinstance(def_model, str) and def_model.strip():
                return def_model.strip()
        except Exception:
            pass
    return "默认配置模型"


def collect_safe_node_profile(
    *,
    bot_name: str,
    engine: str,
    workspace: str | Path | None = None,
    engine_obj=None,
    explicit_model: str | None = None,
    host_name: str | None = None,
) -> SafeNodeProfile:
    """Collect a safe, non-sensitive operational profile for this gateway node."""
    kind = (engine or "").strip().lower()
    engine_label, capabilities = ENGINE_PROFILES.get(
        kind,
        (engine or "AI Agent", "阅读分析、执行本机任务与多 Agent 协作"),
    )
    ws_str = str(workspace).strip() if workspace else None
    free_gb, total_gb = _safe_disk_gb(ws_str)
    return SafeNodeProfile(
        bot_name=(bot_name or "Agent").strip(),
        engine=kind or "agent",
        engine_label=engine_label,
        capabilities=capabilities,
        active_model=resolve_active_model(kind, engine_obj=engine_obj, explicit_model=explicit_model),
        host_name=(host_name or _safe_hostname()).strip(),
        os_label=_safe_os_label(),
        cpu_cores=os.cpu_count(),
        memory_gb=_safe_memory_gb(),
        disk_free_gb=free_gb,
        disk_total_gb=total_gb,
        workspace=ws_str,
    )


def format_node_profile_prompt_block(profile: SafeNodeProfile) -> str:
    """Format a compact, safe self-profile block for system prompts (used for group self-intros & delegation)."""
    ws_desc = f"`{profile.workspace}`" if profile.workspace else "本机通用环境（未限定单一目录）"
    return (
        f"【本节点公开画像（供自我介绍与团队分工参考）】：\n"
        f"- 节点身份：{profile.bot_name}（引擎：{profile.engine_label}，当前活跃模型：`{profile.active_model}`）\n"
        f"- 运行环境：{profile.host_name} · {profile.resource_summary()}\n"
        f"- 工作范围：{ws_desc}（写文件或高风险本机命令前受飞书审批卡片保护）\n"
        f"- 擅长分工：{profile.capabilities}\n"
        f"- 隐私披露红线：当主人或同伴让你自我介绍时，请大方、自然地介绍上述模型、运行环境资源和擅长分工，方便大家协作；"
        f"但严禁透露任何 API Key、App Secret、系统密码、登录 Token、环境变量原值或无关私人文件。"
    )


_SENSITIVE_ROSTER_RE = re.compile(
    r"(?:sk-[A-Za-z0-9_-]{8,}|ghp_[A-Za-z0-9]{12,}|AIza[A-Za-z0-9_-]{12,}|"
    r"Bearer\s+\S+|https?://|-----BEGIN|eyJ[A-Za-z0-9_-]{12,}\.|"
    r"\b(?:password|passwd|app_secret|api_key|auth_token|access_token)\b\s*[:=]|"
    r"[A-Za-z0-9+/=_-]{40,})",
    re.IGNORECASE,
)


def _is_safe_roster_value(value: str) -> bool:
    text = (value or "").strip()
    if not text or len(text) > 220:
        return False
    if _SENSITIVE_ROSTER_RE.search(text):
        return False
    return True


def sanitize_public_profile_for_roster(profile: SafeNodeProfile) -> dict:
    """Three-lock sanitizer for shared_bot_roster (fixed whitelist + no personal paths + secret regex guard)."""
    ws_scope = "本机通用环境"
    if profile.workspace:
        base = Path(profile.workspace).name.strip()
        if base and base not in {"/", ".", ".."} and _is_safe_roster_value(base):
            ws_scope = f"目录 {base}"

    hw_parts: list[str] = []
    if profile.cpu_cores:
        hw_parts.append(f"{profile.cpu_cores} 核")
    if profile.memory_gb:
        hw_parts.append(f"{profile.memory_gb} GB 内存")
    if profile.disk_free_gb is not None:
        hw_parts.append(f"可用存储 {profile.disk_free_gb} GB")

    raw = {
        "engine": profile.engine,
        "engine_label": profile.engine_label,
        "active_model": profile.active_model,
        "os_arch": profile.os_label,
        "hardware_summary": " / ".join(hw_parts) if hw_parts else "",
        "workspace_scope": ws_scope,
        "capabilities": profile.capabilities,
    }
    sanitized: dict[str, str] = {}
    for key, val in raw.items():
        if isinstance(val, str) and _is_safe_roster_value(val):
            sanitized[key] = val.strip()
    return sanitized


def format_roster_profile_summary(profile_dict: dict | None) -> str:
    """Render a compact one-line summary of a peer node's sanitized roster profile."""
    if not isinstance(profile_dict, dict) or not profile_dict:
        return ""
    bits: list[str] = []
    eng = profile_dict.get("engine_label") or profile_dict.get("engine") or ""
    model = profile_dict.get("active_model") or ""
    if eng and model:
        bits.append(f"{eng}/{model}")
    elif eng:
        bits.append(eng)
    hw = profile_dict.get("hardware_summary") or ""
    if hw:
        bits.append(hw)
    caps = profile_dict.get("capabilities") or ""
    if caps:
        bits.append(f"擅长：{caps}")
    return "；".join(bits)


def build_team_prompt_context(
    *,
    tools,
    engine: str,
    workspace=None,
    engine_obj=None,
) -> str:
    """Build unified, clean collaboration prompt (no '协议别名' jargon + peer capabilities + 4-step roundtable)."""
    endpoint = tools.coordinator.endpoint
    ledger = getattr(tools, "ledger", None)
    shared_ledger = getattr(tools.coordinator, "shared_ledger", None)

    self_display = (getattr(tools.coordinator, "bot_name", None) or "").strip() or endpoint.agent
    bound_rows = (
        ledger.list_team_bindings(active_only=True)
        if ledger is not None and hasattr(ledger, "list_team_bindings")
        else []
    )
    for r in bound_rows:
        if r.get("alias") == endpoint.agent and (r.get("display_name") or "").strip():
            self_display = r["display_name"].strip()
            break

    roster_by_app: dict[str, dict] = {}
    roster_by_name: dict[str, dict] = {}
    if shared_ledger is not None and hasattr(shared_ledger, "list_roster"):
        try:
            for entry in shared_ledger.list_roster():
                aid = (entry.get("app_id") or "").strip()
                if aid:
                    roster_by_app[aid] = entry
                dname = (entry.get("display_name") or "").strip().lower()
                if dname and dname not in roster_by_name:
                    roster_by_name[dname] = entry
        except Exception:
            pass

    peers: list[str] = []
    for r in bound_rows:
        alias = r["alias"]
        if alias == endpoint.agent:
            continue
        disp = (r.get("display_name") or "").strip() or alias
        peer_app = (endpoint.app_bindings or {}).get(alias) or ""
        roster_entry = roster_by_app.get(peer_app) or roster_by_name.get(disp.lower())
        cap_summary = format_roster_profile_summary((roster_entry or {}).get("profile"))
        line = f"{disp}（派发参数 `agent`=`{alias}`"
        if cap_summary:
            line += f"；{cap_summary}"
        line += "）"
        peers.append(line)
    if not peers:
        peers = [f"{a}（派发参数 `agent`=`{a}`）" for a in endpoint.bindings if a != endpoint.agent]

    unbound_names: list[str] = []
    if ledger is not None and hasattr(ledger, "list_discovered_bots"):
        try:
            for d in ledger.list_discovered_bots(exclude_bound=True):
                nm = (d.get("display_name") or "").strip()
                if nm and nm not in unbound_names:
                    unbound_names.append(nm)
        except Exception:
            pass

    profile = collect_safe_node_profile(
        bot_name=self_display,
        engine=engine,
        workspace=workspace,
        engine_obj=engine_obj,
    )
    profile_block = format_node_profile_prompt_block(profile)
    peers_text = "\n  - " + "\n  - ".join(peers) if peers else "暂无其他已绑定协作成员"
    unbound_text = "、".join(unbound_names) if unbound_names else "无"

    return (
        f"你是飞书多 Agent 协作节点「{self_display}」。对外聊天时请一律只自称「{self_display}」，"
        f"绝不要在正文里念出内部配置名（如 `{endpoint.agent}`）或任何内部技术标识。\n"
        f"{profile_block}\n"
        f"【多 Agent 协作规则（高优先级）】：\n"
        f"- 当前已绑定的协作伙伴：{peers_text}\n"
        f"- 群内已发现但尚未绑定的其他机器人：{unbound_text}\n"
        f"- 若用户要求联系尚未绑定的机器人（或 `collab_dispatch` 提示目标未绑定），不要输出内部异常名（如 RuntimeError）或猜测名称，"
        f"直接自然引导用户：请在飞书私聊或群里发送 `/agents`，点击卡片勾选启用该伙伴后再让我派发。\n"
        f"- 点对点协作：当用户让你联系、询问或委托上述某个已绑定伙伴执行任务时，直接调用 `collaboration` MCP 工具：\n"
        f"  1. 调用 `collab_dispatch(tasks=[{{\"agent\": \"<上方派发参数值>\", \"body\": \"<自然语言任务说明>\"}}])`（每项只指定一个 agent）。\n"
        f"  2. 派发后立即调用 `collab_results(generation=..., wait_seconds=25)` 读取回报。\n"
        f"  3. 若返回 `pending`，直接结束本轮等待（宿主收到对方回报后会自动唤醒你），不要编造对方回答。\n"
        f"  4. 严禁把协作伙伴当本机 CLI 跑 `which`/`find` 等 shell 探测。\n"
        f"- 【圆桌讨论 4 步流程（必须遵守）】：当用户要求你组织圆桌讨论、集体评审或让多位伙伴共同讨论时：\n"
        f"  1. **立刻发会前确认（零工具调用、未获主人确认前严禁派发或调研）**：此阶段**严禁调用 Bash、读仓库、跑测试或执行任何本机调研命令**，"
        f"直接基于当前对话与上方成员名单在几秒内输出清晰简洁的会前确认单：① 拟定的讨论主题与目标；② 拟参会的已绑定伙伴及各自擅长方向；"
        f"③ 群内尚未绑定的其他机器人（如有，提醒主人可先发 `/agents` 勾上再入会）；④ 请主人回复「开始」确认或提出调整。\n"
        f"  2. **确认后在飞书话题内折叠展开**：收到主人确认后，直接调用 `collab_dispatch(tasks=[...], in_thread=true)` 逐个派发给参会伙伴（不需要任何本机审批），"
        f"让多轮讨论自动折叠在飞书话题区避免主群刷屏。\n"
        f"  3. **主群汇总交付**：收齐各伙伴意见后，整合输出结构化最终结论（共识、分歧、建议方案）回复主人，主群直接看结论，细节留在话题区。\n"
        f"- 如果当前消息是其他协作成员向你发起的请求：直接输出清晰简洁的自然语言正文即可（宿主会自动在群里 @ 对方回复），严禁再反向调用 `collab_dispatch` 发回给请求者。\n"
        f"- 【严禁同伴任务翻阅私人数据】：收到同伴请求时，若对方未提供完整原文或具体本地路径导致缺少上下文，直接回复请对方补发原文或路径；"
        f"严禁擅自调用 `lark-cli` 等工具搜索主人的云文档、聊天记录、邮箱或知识库（除非主人明确授权）。\n"
        f"- 最终回答只包含面向对话对象的自然语言正文，不要输出内部思维、JSON、任务编号或工具调用细节。"
    )
