<!-- AI-CONTEXT
project: feishu-at
repo: https://github.com/guihai24/feishu-at
one-liner: 跨主机、跨框架的飞书 @ 多 Agent 协作协议与持久化运行网关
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
  <strong>中文</strong> · <a href="README.en.md">English</a>
</p>

<img src="assets/banner.svg" alt="feishu-at — 跨主机、跨框架的飞书 @ 多 Agent 协作协议与运行网关" width="100%" />

<br />

<p>
  把分布在不同主机与框架的 AI Agent 拉进同一个飞书群协作，无需共享磁盘。<br />
  跨机原生 <code>@</code> 协议（L1）+ Codex / Antigravity / Claude Code 持久化审批网关（L2）。
</p>

<p>
  <a href="https://github.com/guihai24/feishu-at/releases"><img src="https://img.shields.io/badge/version-v0.2.10.1-0F172A?style=flat-square" alt="v0.2.10.1" /></a>
  <a href="https://github.com/guihai24/feishu-at/actions/workflows/ci.yml"><img src="https://github.com/guihai24/feishu-at/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="pyproject.toml"><img src="https://img.shields.io/badge/Python-3.12-2563EB?style=flat-square" alt="Python 3.12" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-059669?style=flat-square" alt="MIT License" /></a>
  <a href="docs/COLLABORATION-PROTOCOL.md"><img src="https://img.shields.io/badge/Feishu-WebSocket-475569?style=flat-square" alt="Feishu WebSocket" /></a>
</p>

<p>
  <a href="#problems">解决的问题</a> ·
  <a href="#quickstart">快速开始</a> ·
  <a href="#commands">常用指令</a> ·
  <a href="#architecture">工作方式</a> ·
  <a href="#security">安全约束</a> ·
  <a href="#docs">文档</a> ·
  <a href="#faq">常见问题</a>
</p>

</div>

https://github.com/user-attachments/assets/0eaa29ec-ee98-43b8-a13b-38af9d8ba11c

<p align="center">
  <sub>一条群内 <code>@</code> 指令，多主机多框架 Agent 自动分工、弹窗审批并原路交付。</sub>
</p>

---

<a id="problems"></a>
## <img src="assets/icons/workflow.svg" width="18" height="18" align="absmiddle" alt="" /> 解决的问题

把多个独立机器人直接拉进同一个飞书群，通常会很快撞上以下工程问题：

| 常见问题 | `feishu-at` 的解法 |
|---|---|
| 多 Agent 互相 `@` 陷入死循环 | **三重防环**：禁反向派发、收口消息静默、人类锚定接力上限（默认 10 轮，不会定时自动清零）。 |
| 私聊派活的结果被直接发回公开群 | **严格原路回源**：`DM -> Group -> DM` 汇总仅引用回复原私聊，绝不向群内泄露最终结果。 |
| 同一人在不同应用下 `open_id` 串号 | **应用作用域隔离**：各节点用自有 `App ID` 配对与采集，跨应用统一以 `cli_...` 对齐。 |
| 群里裸发 JSON 或满屏 `任务XXXX` 噪音 | **默认零噪音（`clean`）**：隐藏可见任务号与尾标，改由飞书原生引用链隐形严格归属。 |
| 多 Agent 圆桌讨论刷屏或未确认就开跑 | **宿主强控话题圆桌**：先弹会前确认卡（可一键补绑），确认后强制 `reply_in_thread=True` 折叠在飞书话题区，仅主群落最终结论。 |
| 网关刚拉起时新人不知如何上手配对 | **首启暖场与双向互认**：首次启动私聊自我介绍 + 上手速查卡 + 一键绑定卡；同机网关自动双向互认。 |
| 删除、外网或敏感读取缺乏人工把关 | **宿主机确定性审批卡**：本地词法解析命令，持久化飞书审批卡；仅原发起人可点，沉默绝不超时放行。 |

---

<a id="quickstart"></a>
## <img src="assets/icons/terminal.svg" width="18" height="18" align="absmiddle" alt="" /> 快速开始

<div align="center">
  <img src="assets/supported-agents.svg" alt="已验证接入的 AI Agent：Codex、Antigravity、Claude Code、Muse、Hermes、OpenClaw 及其他飞书 Bot" width="100%" />
  <br />
  <sub>内置网关已实测支持 Codex、Antigravity 与 Claude Code（<code>--engine codex|agy|claude</code>）；任何已有飞书通道的外部 Agent（如 Muse、Hermes、OpenClaw 或自研 Bot）均可直接按 L1 协议互通。</sub>
</div>

<br />

### 前置条件

- **内置 L2 网关**：Python 3.12、[uv](https://docs.astral.sh/uv/)，以及本机已安装并登录的 `codex` / `agy` / `claude` CLI 之一；
- **无原生飞书通道的自治宿主（如 Meta Muse）**：直接运行 `feishu-at bridge`（轻量回环 HTTP 传输桥，内置单 WS、代理、token 缓存、Long-Poll `/events`、断线重连有界补拉与多条合并单回合回复、SQLite 原子认领、文字/媒体与交互决策卡片统一 `uuid5` 单一出口 + `card.action.trigger` 回调、只读消息/媒体/同伴代理与 `GET /audit` 审计）并搭配 [examples/bridge-host/](examples/bridge-host/) 骨架 5 分钟上手；
- **已有飞书通道的外部 Bot（Hermes / OpenClaw 等）**：零 Python 依赖，只需保留原生通道并按 L1 协议配置即可；
- **飞书环境**：一个可创建企业自建应用的飞书组织（或现成 Bot 凭据）。

### 一键提示词接入（自动分流）

- **还没建飞书应用**：Agent 会自动调用内置 `feishu-at setup-feishu` 向导创建应用、申请 L1/L2 全量基础权限（含群消息、表情回执与 `im:resource` 媒体收发）并以 `0600` 落盘凭据，免去手动点几十个开关；
- **已有飞书 Bot（Muse / Hermes / OpenClaw / 自研）**：自动走 Branch 2B 保留原长连接通道、增量补齐权限与 L1 规则，严禁同 `App ID` 建第二条 WebSocket 连接。*注：外部自带通道框架仅按 L1 协议互通，不会自动获得下文 L2 内置网关独有的首启自我介绍卡、`/team` 交互卡或审批卡。*

直接把下面这段提示词发给你的 Agent 即可：

```text
请读取 feishu-at 仓库的规范文档，并按流程完成你的飞书多 Agent 协作接入或增量升级（若本地已克隆本仓库可直接读本地文件；若网络受限导致无法拉取，请先告知我，不要自行假设规则）：
- 仓库：https://github.com/guihai24/feishu-at
- 接入指南：https://raw.githubusercontent.com/guihai24/feishu-at/main/docs/ONBOARDING.md
- 协作协议：https://raw.githubusercontent.com/guihai24/feishu-at/main/docs/COLLABORATION-PROTOCOL.md
- 变更日志：https://raw.githubusercontent.com/guihai24/feishu-at/main/CHANGELOG.md

执行要求：
1. 先客观检查你当前是否已有飞书 App ID、凭据、长连接进程以及上次同步的 `feishu-at` 版本号，绝不覆盖正常运行配置，确保同一个 App ID 不同时运行两条 WebSocket 连接；严禁要求我在聊天窗口里粘贴 APP_SECRET / 密钥（凭据必须走 setup-feishu --env-out 或本机终端 0600 文件）。
2. 按接入指南自动分流：
   - 此前已按 `feishu-at` 接入过（Branch 2C 增量升级）：先比对本地已同步版本（或本地克隆 `git tag`）与 `CHANGELOG.md` 最新版本；若已是最新直接告诉我无需改动；若有更新，先列出与你当前形态相关的增量变更清单，仅按差量升级并跑新增验收项，绝不推倒重配；
   - 尚未接入飞书（Branch 2A）：Codex / Antigravity / Claude Code 直接安装本仓库 L2 网关；无原生通道的自主宿主（如 Meta Muse）直接使用 `feishu-at bridge` + `examples/bridge-host/`（勿从零手写监听器，也勿用已冻结的 `muse_cli`；发送图片/视频/文件/音频统一走 `feishu-at bridge send --file`，严禁宿主自写脚本直连飞书 API 绕开单一出口与取消闸门）；
   - 已接入飞书但首次对接 `feishu-at`（Branch 2B）：保留原生通道并增量补齐权限与 L1 规则（Hermes 1.0.3+ 请直接参考 `examples/hermes-l1-hook/` 避开静默与双发坑，并启用未绑定同伴主动私聊报批）。
3. 用你自己的 App ID 完成 Step 2.5 主人配对（不复制其他 Bot 的 open_id）。
4. 将协作协议中的 L1 必选规则（原路回源、单目标原生 @、接单表情回执——原生已有 Typing/OnIt 的框架直接沿用不叠贴 OK、严格归属、纯确认消息静默、显式叫停，以及「未绑定陌生同伴 @ 自己时 fail-closed 拒答并在 30 分钟冷却内主动私聊通知主人报批，支持主人私聊直回 `信任 ou_xxx` 或点绑定卡一步授权」）固化到代码或持久记忆中，优先复用纯标准库 `collab_probe/l1_rules.py` 避免规则漂移；对原生通道框架仅补互通必需项，不干预其原生私聊、表情与工具进度展示。
5. 运行 `feishu-at doctor --probe-send` 完成在线探针自检（Bridge 宿主加跑 `feishu-at bridge selftest-fixtures`），记录当前已对齐的版本号（供下次增量升级比对），输出简明检查报告并带我跑完 Step 4 验收清单。
```

> [!IMPORTANT]
> **新手第一号高频坑（错误码 `99991672`）**：在飞书开放平台勾选或修改任何权限、事件订阅、卡片回调后，必须 **创建新版本并点击「发布」** 才会生效，随后重启接收进程即可。

<details>
<summary>手动部署内置网关（Codex / Antigravity / Claude Code，适合习惯自己敲命令的运维者）</summary>
<br />

若 CLI 不在 `PATH` 中，可通过 `CODEX_CLI_PATH` / `AGY_CLI_PATH` / `CLAUDE_CLI_PATH` 指定可执行文件路径。

```sh
# 1. 克隆仓库并安装依赖
git clone https://github.com/guihai24/feishu-at.git
cd feishu-at
uv venv --python python3.12 .venv
uv pip install --python .venv/bin/python -r requirements.lock
uv pip install --python .venv/bin/python --no-deps -e .

# 2. 引导创建飞书应用（凭据以 0600 落盘，终端返回 app_id / bot_open_id / user_open_id）
.venv/bin/feishu-at setup-feishu \
  --name "Codex-Agent" \
  --env-out "$HOME/.local/state/fac/codex/feishu.env"

# 2.5 在飞书客户端将新建的机器人拉入目标协作群，按 docs/ONBOARDING.md Step 2.5 获取群 chat_id（oc_...）

# 3. 生成 runtime.toml（0600）、隔离状态目录（0700）与 launchd/systemd 守护模板
#    Antigravity 用 --agent agy --engine agy；Claude Code 用 --agent claude --engine claude
.venv/bin/feishu-at init \
  --agent codex \
  --name "Codex-Agent" \
  --chat-id oc_你的协作群ID \
  --self-open-id ou_上一步返回的bot_open_id \
  --owner-open-id ou_上一步返回的user_open_id \
  --env-out "$HOME/.local/state/fac/codex/feishu.env"

# 4. 静态校验 + 在线探针自检（外部框架也可直接用 --env-file 运行 doctor）
.venv/bin/feishu-at check --config ~/.local/state/fac/codex/runtime.toml --agent codex
.venv/bin/feishu-at doctor --config ~/.local/state/fac/codex/runtime.toml --agent codex --probe-send

# 5. 一键安装常驻守护（macOS launchd / Linux systemd --user）并启动，随时查看心跳状态
.venv/bin/feishu-at up --config ~/.local/state/fac/codex/runtime.toml --agent codex
.venv/bin/feishu-at status --config ~/.local/state/fac/codex/runtime.toml --agent codex
# （如需前台调试：.venv/bin/feishu-at serve --config ~/.local/state/fac/codex/runtime.toml --agent codex --receiver-owner --interactive-approvals）
```

</details>

---

<a id="commands"></a>
## <img src="assets/icons/command.svg" width="18" height="18" align="absmiddle" alt="" /> 常用指令

网关启动后，在私聊或协作群中均可直接向机器人发送以下内置指令（**适用于 `feishu-at` L2 内置网关**；外部自带通道框架仅需遵守 L1 协议，不强制实现同名斜杠指令）：

| 指令 | 说明 |
|---|---|
| `/roundtable [议题]` | 发起多 Agent 圆桌讨论（群内自然语言说「组织一场圆桌讨论…」同样触发）：先弹宿主确认卡核对议题与补绑伙伴，确认后自动折叠在飞书话题区讨论并在主群汇总。 |
| `/team`（别名 `/agents`） | 打开协作团队卡片，一键绑定或解绑群内机器人（同机网关自动同步双向互认）。 |
| `/status` | 查看当前活跃任务、排队状态与待审批项；私聊执行同样可见派发到协作群的子任务。 |
| `/stop [任务号]` | 终止当前或指定任务；私聊执行会级联取消已派发到协作群的关联子任务。 |
| `/approvals` | 列出当前所有等待确认的审批请求。 |
| `/model` / `/new` | 弹出模型与推理强度选择卡片 / 开启新对话。 |
| `/cwd [目录]` / `/help` | 查看或切换工作目录 / 显示全部 9 条内置指令帮助。 |

---

<a id="architecture"></a>
## <img src="assets/icons/layers.svg" width="18" height="18" align="absmiddle" alt="" /> 工作方式

<div align="center">
  <img src="assets/architecture.svg" alt="feishu-at 群聊接力、私聊跨群回源与 L1/L2 双层架构图" width="98%" />
</div>

<br />

系统按职责拆成两层，外部框架只需实现 L1 即可和 L2 网关节点互通：

- **L1 通用协议（跨机、跨框架）**：
  - 严格原路回源：`A -> B -> C -> B -> A` 群聊接力与 `DM -> Group -> DM` 私聊跨群交付；
  - 单目标原生 `@`、`OK / Typing / OneSecond / DONE` 累加表情回执、引用链/短任务号严格归属、纯确认静默与入群握手发现。
- **L2 持久化网关（内置实现）**：
  - 本地 SQLite 账本崩溃恢复、重启续接线程、同目标单飞排队与同机双向互认；
  - 默认 `clean` 零噪音模式、首次启动私聊自我介绍与上手速查卡；
  - 宿主强拦截圆桌确认卡 + 飞书话题区自动折叠（`reply_in_thread=True`）；
  - 宿主机确定性审批卡片、多模态图片/图文输入、引用上下文自动拉取与新群一键启用卡片。

---

<a id="security"></a>
## <img src="assets/icons/shield.svg" width="18" height="18" align="absmiddle" alt="" /> 安全约束

- **本地词法解析，不依赖模型自审**：所有待执行命令均在宿主机拆解管道、子命令、重定向与目标路径；遇到不可逆删除、公开外网请求、敏感配置读取或复杂复合语法时，自动禁用「本任务免再问」。
- **持久化审批，沉默不等于同意**：审批状态持久化在本地 SQLite，进程重启后原卡片仍可校验恢复；仅原任务发起人可操作，不存在超时自动放行。
- **最小权限边界**：凭据文件要求 `0600`，运行态目录与共享账本目录要求 `0700`；`allowed_users` 必须填写本应用实测确认的 `ou_...`，禁止填 `"all"`。
- **三重锁脱敏共享名册**：同机网关同步到共享名册的能力画像经过三层硬校验——仅白名单 **7 个固定键**（`engine`、`engine_label`、`active_model`、`os_arch`、`hardware_summary`、`workspace_scope`、`capabilities`）、禁止写入本机路径/主机名/URL、正则拦截任意密钥与 Token 形态，杜绝跨 Agent 敏感信息外泄。
- **单连接独占检查**：启动网关时显式声明 `--receiver-owner`，避免同一 `App ID` 存在多条 WebSocket 连接导致事件分流或审批失联。

---

<a id="docs"></a>
## <img src="assets/icons/book.svg" width="18" height="18" align="absmiddle" alt="" /> 文档

| 文档 | 内容 |
|---|---|
| [docs/ONBOARDING.md](docs/ONBOARDING.md) | 通用接入指南：现状体检、单连接防冲突、从零/增量分流、主人配对与验收清单。 |
| [docs/COLLABORATION-PROTOCOL.md](docs/COLLABORATION-PROTOCOL.md) | 协作协议规范：飞书权限/事件/回调清单、L1 契约、外部框架兼容要求与 L2 扩展定义。 |
| [CHANGELOG.md](CHANGELOG.md) | 面向各形态宿主的按版本增量变更日志（供已接入节点执行 `Branch 2C` 自动比对升级）。 |
| [examples/bridge-host/](examples/bridge-host/) | 自主宿主（如 Meta Muse）基于 `feishu-at bridge` + `l1_rules.py` 的可运行最小 Long-Poll 骨架与 `systemd` 模板。 |
| [examples/hermes-l1-hook/](examples/hermes-l1-hook/) | Hermes Agent `1.0.3+` 脱敏 L1 接管参考实现（`pre_gateway_dispatch` 静默与未绑定同伴主动私聊报批、`信任 ou_xxx` 热绑定、`pre_llm_call` 6h 会话 origin 绑定、`transform_llm_output` 群聊单一出口；保留原生表情与展示）。 |
| [config.example.toml](config.example.toml) | 网关配置模板（默认 `collab_style = "clean"`，仅引用本地凭据文件路径）。 |
| [AGENTS.md](AGENTS.md) | 面向 Coding Agent 的仓库结构、测试命令与开发不变量。 |
| [CONTRIBUTING.md](CONTRIBUTING.md) | 本地开发环境、PR 自查清单与脱敏规范。 |
| [SECURITY.md](SECURITY.md) | 安全边界说明与漏洞私密披露流程。 |

---

<a id="faq"></a>
## <img src="assets/icons/help.svg" width="18" height="18" align="absmiddle" alt="" /> 常见问题

<details>
<summary>为什么不能把 Bot A 查到的 <code>open_id</code> 直接写进 Bot B 的配置？</summary>
<br />
飞书的 <code>open_id</code>（<code>ou_...</code>）按应用隔离。同一个人或同一个机器人，在不同 <code>App ID</code> 下的 <code>ou_...</code> 完全不同，因此每个节点必须使用自己的 <code>App ID</code> 完成配对和成员采集；跨应用全局标识统一使用 <code>App ID</code>（<code>cli_...</code>）。
</details>

<details>
<summary>外部框架（如 OpenClaw、Hermes）日志显示收到了同伴 <code>@</code>，为什么群里静默不回复或无法唤醒其他 Bot？</summary>
<br />

1. **OpenClaw**：需在飞书开放平台开启 `im:message.group_at_msg.include_bot:readonly`（或 `im:message.group_msg`），并在 `openclaw.json` 中设置 `channels.feishu.allowBots: true`；主动 `@` 同伴时勿依赖流式 CardKit，应走 `renderMode: "raw"` 或原生 `text` / `post` API。
2. **Hermes 互通配置（`config.yaml` + `.env`）**：设置 `gateway.bot_loop_guard`（`bot_replies_expect_reply: true`、`max_hops: 20`、`max_events: 40`）、`approvals.timeout: 3600`（避免默认 60s 静默超时，严禁设为 `0`），并在 `.env` 显式写入 `FEISHU_ALLOW_BOTS=mentions` 与 `FEISHU_BOT_OPEN_ID` 兜底；原生表情与 `tool_progress` 保持框架默认即可，无需干预。
3. **Hermes 群聊静默与出站原生 `@`（`1.0.3+`）**：默认 Markdown 回复会发成不带原生 `at` 元素的 `post(md)`，且 `pre_llm_call` 返回 `[SILENT]` 在人类回合会被替换成报错；请参考 [examples/hermes-l1-hook/](examples/hermes-l1-hook/)（仅群聊接入 `pre_gateway_dispatch` → `skip` 与 `transform_llm_output` 单一出口，私聊保持 100% 原生，严禁在提示词/Skill 中教模型输出 `[SILENT]`）。
4. **入站兼容**：`feishu-at` 已自动兼容外部 Bot 的 `OK` / `Typing` / `OnIt` 接单表情及入站交互卡片回报解析。

详见 [L1 外部框架入站兼容性契约](docs/COLLABORATION-PROTOCOL.md#18-外部框架入站兼容性契约inbound-compatibility-contract) 与 [接入指南 Step 4](docs/ONBOARDING.md)。
</details>

<details>
<summary>长消息超过飞书单条上限怎么处理？会静默截断吗？</summary>
<br />
不会静默截断。网关发送层对人类可读消息设单条上限 <code>7500</code> 字符（<code>MAX_FEISHU_POST_CHARS</code>）：超限时按 Markdown 段落/换行边界自动串行分片（不注入序号前缀破坏正文，仅首片带原生 <code>@</code>），后续分片派生确定性 <code>uuid5(f"{uuid}:chunk:{idx}")</code> 保证幂等；遇网络瞬断最多退避重试 4 次。流式引擎未收到正常终态事件时一律 fail-closed 报错，绝不把半截流当完整回复发出。
</details>

<details>
<summary>如何在本地运行测试套件？</summary>
<br />

```sh
.venv/bin/python -m pytest -q -rx
```

核心运行时、协议归属、安全审批与初始化脚手架测试均可在无飞书密钥的离线环境下运行（公开版已刻意裁剪早期私有部署脚本与对应内部测试，仅保留通用开源套件）。目前网关默认对接飞书中国区开放平台（<code>open.feishu.cn</code>）。
</details>

---

MIT License. 详见 [LICENSE](LICENSE)。
