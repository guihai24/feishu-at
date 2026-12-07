"""Built-in chat command parsing and help/status formatting.

Design principle:
- Users only need to remember `/new` (starts a fresh conversation and surfaces
  only the 3 highest-frequency commands plus a pointer to `/help`).
- `/help` shows the complete categorized 9-command reference WITHOUT clearing
  conversation context.
"""
from dataclasses import dataclass
import json
from pathlib import Path

from .task_status import TaskStatus, format_task_status

VALID_EFFORTS = frozenset({"low", "medium", "high", "xhigh", "max", "ultra"})


@dataclass(frozen=True)
class CommandSpec:
    name: str
    category: str
    aliases: tuple[str, ...]
    usage: str
    summary: str
    example: str
    quick: bool = False


COMMANDS: tuple[CommandSpec, ...] = (
    CommandSpec(
        name="/new",
        category="对话控制",
        aliases=("/reset", "/clear"),
        usage="/new [任务内容]",
        summary="开启新对话并清空上下文；单独发送时附带常用指引，带内容直接执行",
        example="/new 或 /new 检查当前目录状态",
        quick=True,
    ),
    CommandSpec(
        name="/stop",
        category="对话控制",
        aliases=("/cancel",),
        usage="/stop",
        summary="立即中断当前会话正在执行的任务并取消挂起的审批等待",
        example="/stop",
        quick=True,
    ),
    CommandSpec(
        name="/cwd",
        category="工作环境",
        aliases=(),
        usage="/cwd [目录路径 | reset]",
        summary="查看、切换或重置当前会话工作目录（默认用户主目录 ~，不清空上下文）",
        example="/cwd ~/vibe_coding/my-app 或 /cwd reset",
        quick=True,
    ),
    CommandSpec(
        name="/model",
        category="工作环境",
        aliases=(),
        usage="/model [序号|模型名] [low..ultra] | /model reset",
        summary="弹出交互式模型选择卡片（支持点击切换、按序号切换与推理强度切换，不清空上下文）",
        example="/model、/model 2、/model high 或 /model reset",
        quick=False,
    ),
    CommandSpec(
        name="/status",
        category="状态与协作",
        aliases=(),
        usage="/status",
        summary="查看当前节点、目录、模型、活跃会话与待审批数量（不清空上下文）",
        example="/status",
        quick=False,
    ),
    CommandSpec(
        name="/approvals",
        category="状态与协作",
        aliases=("/pending",),
        usage="/approvals",
        summary="列出当前所有待处理的审批卡片详情（不清空上下文）",
        example="/approvals",
        quick=False,
    ),
    CommandSpec(
        name="/agents",
        category="状态与协作",
        aliases=("/team",),
        usage="/agents [add @Bot [别名] | remove 名称 | enable | disable]",
        summary="打开交互式协作团队面板，支持多群启用/停用、发现共同群 Bot、卡片确认绑定与解绑",
        example="/team、/team enable、/team add @Mini-Hermes 或 /team remove Mini-Hermes",
        quick=False,
    ),
    CommandSpec(
        name="/roundtable",
        category="状态与协作",
        aliases=(),
        usage="/roundtable [讨论主题]",
        summary="在群聊发起多 Agent 圆桌讨论：先弹出宿主确认卡核对议题与补绑伙伴，确认后自动折叠在飞书话题区讨论并在主群汇总",
        example="/roundtable 架构选型评审",
        quick=False,
    ),
    CommandSpec(
        name="/help",
        category="状态与协作",
        aliases=("/?",),
        usage="/help",
        summary="显示全部内置指令完整清单与示例（不清空当前对话上下文）",
        example="/help",
        quick=False,
    ),
)

_ALIAS_MAP: dict[str, str] = {}
for _spec in COMMANDS:
    _ALIAS_MAP[_spec.name] = _spec.name
    for _alias in _spec.aliases:
        _ALIAS_MAP[_alias] = _spec.name


def parse_command(text: str) -> tuple[str | None, str]:
    """Return (canonical_command, args) if text starts with a built-in command, else (None, stripped)."""
    stripped = (text or "").strip()
    if not stripped or not stripped.startswith("/"):
        return None, stripped
    parts = stripped.split(None, 1)
    head = parts[0].lower()
    canonical = _ALIAS_MAP.get(head)
    if canonical is None:
        return None, stripped
    args = parts[1].strip() if len(parts) > 1 else ""
    return canonical, args


def _display_path(path: Path) -> str:
    try:
        resolved = path.expanduser().resolve()
        home = Path.home().resolve()
        if resolved == home:
            return "~"
        try:
            rel = resolved.relative_to(home)
            return f"~/{rel}"
        except ValueError:
            return str(resolved)
    except OSError:
        return str(path)


def format_new_session_menu(*, bot_name: str, cwd: Path, strict_fence: bool) -> str:
    mode_label = "严格工作区隔离" if strict_fence else "三层风险分级（高风险标红提醒）"
    lines = [
        f"**已开启新对话**，上下文已清空（节点：`{bot_name}`）。",
        f"- 工作目录：`{_display_path(cwd)}` · 审批：{mode_label}",
        "",
        "**最常用指令**：",
        "- `/new [内容]`：开新对话（带内容直接执行）",
        "- `/cwd <目录>`：切换当前工作目录",
        "- `/stop`：立即中断当前执行中的任务",
        "",
        f"查看全部 {len(COMMANDS)} 条内置指令请发 **`/help`**（不会清空上下文）。",
    ]
    return "\n".join(lines)


def format_help_menu(*, bot_name: str, cwd: Path) -> str:
    lines = [
        f"**{bot_name} 全部内置指令（共 {len(COMMANDS)} 条）**",
        f"当前工作目录：`{_display_path(cwd)}` · 本指令**不会**清空当前对话上下文",
    ]
    seen_cats: list[str] = []
    for spec in COMMANDS:
        if spec.category not in seen_cats:
            seen_cats.append(spec.category)
    for cat in seen_cats:
        lines.append("")
        lines.append(f"**{cat}**")
        for spec in COMMANDS:
            if spec.category != cat:
                continue
            alias_note = f"（别名：`{'` / `'.join(spec.aliases)}`）" if spec.aliases else ""
            lines.append(f"- **`{spec.usage}`**{alias_note}")
            lines.append(f"  {spec.summary}。示例：`{spec.example}`")
    lines.append("")
    lines.append("提示：审批卡片除直接点按钮外，也支持**引用卡片回复「同意」或「不同意」**。")
    return "\n".join(lines)


def format_status_report(
    *,
    bot_name: str,
    cwd: Path,
    model_label: str,
    effort_label: str,
    has_active_session: bool,
    is_running: bool,
    pending_approvals: int,
    strict_fence: bool,
    task_rows: tuple[TaskStatus, ...] = (),
) -> str:
    mode_label = "严格工作区隔离" if strict_fence else "三层风险分级（高风险标红）"
    run_label = "执行中（可发 `/stop` 中断）" if is_running else "空闲"
    session_label = "进行中（多轮上下文已连接）" if has_active_session else "全新（下一条消息将建立新线程）"
    lines = [
        f"**{bot_name} 当前状态**",
        f"- 运行状态：{run_label}",
        f"- 工作目录：`{_display_path(cwd)}`",
        f"- 当前模型：`{model_label}`（推理强度：`{effort_label}`）",
        f"- 对话上下文：{session_label}",
        f"- 审批策略：{mode_label}",
        f"- 待审批卡片：{pending_approvals} 张" + ("（发 `/approvals` 查看详情）" if pending_approvals else ""),
    ]
    return "\n".join(lines) + "\n\n" + format_task_status(task_rows)


def format_pending_approvals(rows: list[dict]) -> str:
    if not rows:
        return "当前没有待处理的审批卡片。"
    lines = [f"**待处理审批卡片（共 {len(rows)} 张）**", ""]
    for idx, row in enumerate(rows, 1):
        try:
            disc = json.loads(row.get("disclosure") or "{}")
        except ValueError:
            disc = {}
        purpose = disc.get("purpose") or "（无摘要）"
        lines.append(f"{idx}. **{row.get('title', '操作审批')}** · 操作号 `{row.get('operation_key', '')}`")
        lines.append(f"   {purpose}")
    lines.append("")
    lines.append("可直接点原卡片按钮，或引用原卡片回复「同意 / 不同意」；如需中止任务请发 `/stop`。")
    return "\n".join(lines)


def format_model_list_text(*, bot_name: str, current_model: str, current_effort: str, models: list[dict]) -> str:
    lines = [
        f"**{bot_name} 可用模型列表**",
        f"当前模型：`{current_model}` · 推理强度：`{current_effort}`",
        "",
    ]
    for idx, m in enumerate(models, 1):
        mark = "（当前）" if m["id"] == current_model else ("（默认）" if m.get("is_default") else "")
        efforts = "/".join(m.get("efforts") or ("low", "medium", "high"))
        lines.append(f"{idx}. **`{m['id']}`** {mark} — 档位：`{efforts}`".strip())
    lines.append("")
    lines.append("切换示例：`/model 2`、`/model high`、`/model 2 xhigh` 或 `/model reset`（不清空上下文）。")
    return "\n".join(lines)


def format_agents_report(
    *,
    self_agent: str,
    bot_name: str,
    bindings: dict[str, str],
    discovered: list[dict] | None = None,
) -> str:
    lines = [f"**当前协作团队成员（共 {len(bindings)} 个节点）**", ""]
    for agent in sorted(bindings):
        marker = f"（当前节点：{bot_name}）" if agent == self_agent else ""
        lines.append(f"- `{agent}`{marker}")
    if discovered:
        lines.append("")
        lines.append(f"**共同群近期发现的未绑定 Bot（共 {len(discovered)} 个）**")
        for item in discovered[:8]:
            disp = item.get("display_name") or item.get("open_id", "")[-6:]
            lines.append(f"- {disp}（发现于 {len(item.get('chat_ids') or [])} 个群）")
    lines.append("")
    lines.append("管理指令：群内发 `@本Bot /team add @对方Bot [别名]` 绑定，`/team remove <别名>` 解绑。")
    lines.append("协作规则：群内派发实质任务每次仅 `@` 一个目标节点，完成后会自动回报请求者。")
    return "\n".join(lines)
