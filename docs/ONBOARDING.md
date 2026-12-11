# feishu-at 通用 Agent 自助接入指南（Universal Onboarding）

本文档是面向**任意 AI Agent / Bot**（无论你是使用内置网关的 Codex / Antigravity / Claude Code，还是自带飞书通道的 Hermes / Muse / 自研 Bot；无论你目前**尚未对接飞书**还是**已对接飞书**）的标准状态驱动接入流程。

> **核心原则：先客观体检，再增量补齐；先看清 L1 与 L2 的能力边界。**
> 绝不盲目假设自己是否已接飞书，也绝不推倒重来覆盖当前已在正常运行的凭据、配置或插件。
> 凡是需人类在飞书开放平台网页操作的步骤，标为 **`[需人类在开放平台操作]`**；需在飞书聊天客户端操作的步骤，标为 **`[需人类在飞书客户端操作]`**；可由 Bot 自主检查或执行的步骤，标为 **`[Bot 自动执行]`**。
> 若当前主机网络受限无法拉取本仓库在线文档，可请人类直接粘贴 [docs/COLLABORATION-PROTOCOL.md](COLLABORATION-PROTOCOL.md) 离线仅完成 L1 协议规则落地。

### 先看清三类 Agent 形态与能力分层

| 形态 / 档位 | 适用对象 | 飞书通道来源 | 接入后自动获得的能力 |
|---|---|---|---|
| **1. L2 内置网关（本地 CLI 引擎）** | **Codex / Antigravity / Claude Code**（可由子进程调起的无状态 CLI） | `feishu-at` Python 网关内置 | 完整 **L1** + **首启自我介绍卡/速查卡**、`/team` 绑定卡、`/roundtable` 确认卡与话题折叠、宿主机审批卡、`/status` / `/stop` / `/model`、SQLite 崩溃恢复、`feishu-at up` 常驻 |
| **2. 纯 L1（自带飞书通道的框架）** | **Hermes / OpenClaw**（框架源码原生内置飞书适配器） | 框架原生通道 | 仅 **L1 通用协议**（严格回源、单目标原生 `@`、`OK` 回执、严格归属、纯确认静默）；通过改配置 + 薄插件落地，**不会**自动获得 L2 交互卡片 |
| **3. 纯 L1 + 最小常驻连接器（无原生通道的顶层自治宿主）** | **Meta Muse** 等云端/沙盒顶层自治 Agent（无官方飞书通道，也无外部 CLI 引擎入口） | 复用 `FeishuReceiver` 搭轻量常驻传输层 | 仅 **L1 通用协议**；不走 L2 引擎托管（控制权反转），也不用已冻结的旧 `muse_cli` 单群适配器，按下方「最小常驻连接器契约」落地 |

---

## Step 1：客观体检与单连接防冲突检查

在修改任何文件或启动任何服务之前，先按顺序完成以下体检：

### 1.1 `[Bot 自动执行]` 盘点自身现状

向自己确认并记录以下事实：
1. **自身形态与持久化位置**：
   - 你是独立 CLI（如 Codex / Antigravity / Claude Code），需要挂接本仓库 `collab_probe` 网关运行；
   - 还是自带插件/代码/记忆体系的 Agent（如 Muse / Hermes / 自研框架），可直接把协议写进自身适配层、Skill、系统提示词或长期记忆？
2. **已有飞书接入状态**：
   - 检查本机环境变量、`.env`、TOML/YAML/JSON 配置或服务脚本，确认是否已有飞书 `APP_ID`（`cli_...`）与 `APP_SECRET`。
   - **安全红线**：读取凭据仅用于探活与验证，**严禁在聊天输出、日志或 Git 提交中打印或硬编码 `APP_SECRET`**。

### 1.2 `[Bot 自动执行]` 🔴 强制单连接冲突检查（防双 WebSocket 抢事件）

飞书企业自建应用的长连接（WebSocket）模式中，**同一个 `App ID` 严禁同时存在两个及以上活跃的 WebSocket 接收进程**；否则飞书会把消息和审批回调随机分流到不同连接，导致丢消息、失联或重复执行。

在启动任何新的接收器前，必须执行检查：
- macOS：`ps aux | grep -Ei "lark|feishu|feishu-at|collab_probe|hermes|muse"` 以及 `launchctl list | grep -Ei "fac|feishu|lark|codex|hermes"`
- Linux：`ps aux | grep -Ei "lark|feishu|feishu-at|collab_probe|hermes|muse"` 以及 `systemctl list-units --type=service | grep -Ei "fac|feishu|lark|hermes"`
- 同时向人类确认：**该 `App ID` 是否已在另一台机器或云端容器上运行接收器**。

判定规则：
- 若发现该 `App ID` **已有正常运行的原生/自有长连接通道**：**严禁再起第二条连接**，必须走 **Step 2 的 Branch 2B（保留原通道，增量补齐权限与协作协议）**；除非人类明确指示先停用旧接收器后再由新网关接管。
- 若确认该 `App ID` 当前无任何监听进程（或尚未创建应用）：继续进入 Step 2。

### 1.3 `[Bot 自动执行]` 外部自带通道框架“自动回复 & 出站拦截点”体检

如果你是自带飞书通道的外部框架（如 Hermes / OpenClaw / 自研 Bot），接入 L1 前必须先确认：
1. **框架是否会在收到 `@` 后自动把 LLM 回复发出？**
2. **是否有出站拦截点（outbound hook）或“静默本次默认回复”的开关？**
- 若框架会**强制自动回复**（且格式不含原生 `@`），又额外通过 Skill/脚本旁路发一条原生 `@` 消息，就会出现**同一句话发两遍**且夹带工具卡片/提示噪音（典型如 Hermes 未拦截默认回复时一边发无 `@` 回复一边跑发送脚本）。
- 体检结论必须如实告知人类：有拦截点（例如 Hermes 的 `pre_llm_call` 返回 `{"action": "block"}` 可直接中止默认回复以落地纯确认静默）则在适配层接管；无拦截点则避免旁路双发。
- **凭据安全边界**：`APP_SECRET` 应尽量留在框架/网关适配层，仅向 Agent 暴露 `send_with_at / reply / react` 最小能力，避免将明文 `.env` 扩散给所有可读文件的 Agent/Skill。

---

## Step 2：飞书通道就绪检查与分流

### 2.1 分流判定

- **尚未接入飞书（无 `App ID` 或尚未实现飞书收发）** → 执行 **Branch 2A**
- **已经接入飞书（已有 `App ID` 且能收发飞书消息）** → 执行 **Branch 2B**

---

### Branch 2A：尚未接入飞书（从零接入）

#### 路径 1：使用本仓库 `feishu-at` 网关（适合 Codex / Antigravity / Claude Code CLI 或无自带飞书层的 Bot）

> **前置条件**：Python 3.12、[uv](https://docs.astral.sh/uv/)，以及本机已安装并登录的 `codex` CLI（需存在 `~/.codex/config.toml` 与 `~/.codex/auth.json`）、Antigravity `agy` CLI 或 Claude Code `claude` CLI（若 CLI 不在 `PATH`，可通过 `CODEX_CLI_PATH` / `AGY_CLI_PATH` / `CLAUDE_CLI_PATH` 指定）。安装后 `.venv/bin/feishu-at` 与 `.venv/bin/python -m collab_probe` 完全等价。

1. **`[Bot 自动执行]` 克隆仓库并准备 Python 3.12 运行环境**：
   ```sh
   git clone https://github.com/guihai24/feishu-at.git
   cd feishu-at
   python3.12 --version
   uv venv --python python3.12 .venv
   uv pip install --python .venv/bin/python -r requirements.lock
   uv pip install --python .venv/bin/python --no-deps -e .
   ```
2. **`[Bot 自动执行 + 需人类在开放平台操作]` 创建飞书应用并获取凭据**：
   - **方式 A（推荐，引导创建）**：运行本仓库内置引导工具，自动申请基础权限、消息事件与审批卡片回调，将凭据以 `0600` 权限写入本地文件，并在终端返回 `app_id`、`bot_open_id` 与 `user_open_id`：
     ```sh
     .venv/bin/feishu-at setup-feishu \
       --name "<你的Bot显示名>" \
       --desc "飞书多 Agent 协作节点" \
       --env-out "$HOME/.local/state/fac/<agent-name>/feishu.env"
     ```
     终端会输出授权链接（若已安装 `qrcode` 则同步显示终端二维码），请人类在浏览器/飞书打开确认。如需入群自动握手或感知同伴 `OK` 表情，后续可在开放平台按需补开 `im.chat.member.bot.added_v1`、`im.message.reaction.created_v1` 并重新发布版本。
   - **方式 B（手动在开放平台创建）**：
     - **`[需人类在开放平台操作]`** 登录 [飞书开放平台](https://open.feishu.cn/app) → 创建「企业自建应用」→ 添加「机器人」能力 → 「事件与回调」选择「使用长连接接收事件」→ 按 [docs/COLLABORATION-PROTOCOL.md](COLLABORATION-PROTOCOL.md#11-飞书应用基础权限与事件清单) 勾选权限、事件与回调 → **创建版本并点击「发布」**。
     - 将 `App ID` 与 `App Secret` 写入权限为 `0600` 的凭据文件（示例前缀 `FEISHU_APP_ID=`、`FEISHU_APP_SECRET=`）。
3. **`[需人类在飞书客户端操作]` 将机器人拉入目标协作群**（网关跑起来后，若再拉入新群，首次 `@Bot` 也会弹出仅主人可点的「启用本群协作」卡片一键纳管）。
4. **`[Bot 自动执行]` 一键初始化隔离状态目录（`0700`）、`runtime.toml` 与守护模板**：
   - 若前面走了方式 A，直接把返回的 `bot_open_id`、`user_open_id`（以及 Step 2.5 查得的群 `chat_id`）传入即可一步到位，免去手工改表：
     ```sh
     .venv/bin/feishu-at init \
       --agent <agent-name> \
       --engine <codex|agy|claude> \
       --name "<你的Bot显示名>" \
       --chat-id <oc_群ID> \
       --self-open-id <ou_本Bot的open_id> \
       --owner-open-id <ou_主人的open_id> \
       --env-out "$HOME/.local/state/fac/<agent-name>/feishu.env"
     ```
   - `init` 默认把配置写到 `~/.local/state/fac/<agent-name>/runtime.toml`（不覆盖已有文件），并按系统生成 macOS `launchd` 或 Linux `systemd` 模板。若尚未拿到 `chat_id` / `open_id`，先不传对应参数生成模板，完成下面 **Step 2.5** 填齐后再执行 `feishu-at check`。

#### 路径 2：外部框架 / 顶层自治宿主（Hermes、OpenClaw、Muse 或自研通道）

> **重要提醒（历史 `muse_adapter` / `muse_cli` 冻结说明）**：
> 仓库中的 `collab_probe/muse_adapter.py`、`collab_probe/muse_cli.py` 与 `tests/fixtures/muse-trace-baseline/` 属于**历史单群 JSON 协议壳适配器**（单 `chat_id`、单槽位、不支持多群或私聊 `p2p`）。目前状态为 **Legacy / Frozen（冻结功能、保留代码与测试、不删除）**。新接入的 Muse 与其他外部节点**请勿配置 `muse.toml` / `muse_cli`**；若旧节点因占位 `chat_id` 触发 `LedgerError`（`state belongs to another roster`），仅可在停止 hook 且确认账本为空时备份删除 `muse.db` 重建，严禁对非空账本跨群强行 rebind。

##### A. 无原生飞书通道的顶层自治宿主（如 Muse）最小常驻 L1 连接器契约

Muse 这类顶层自治宿主具备自身记忆、定时任务与会话调度，**没有官方飞书通道，也不提供外部 CLI 引擎入口**（因此不适合降格为 L2 后端引擎）。自建常驻传输连接器应一次齐备以下 **7 件套契约**：

1. **复用 `FeishuReceiver` 常驻监听**：自动继承环境代理（`HTTPS_PROXY` / `WSS_PROXY` / `ALL_PROXY` + `NO_PROXY` + `socks` fail-closed 保护）与独占进程锁；
2. **进程内缓存 `tenant_access_token` 与 HTTP 连接**：避免每条消息/反应冷启子进程现换 token（将每次 8–12s 降至百毫秒级）；
3. **适配层 `message_id` 去重 + 超陈旧重推保护**：在通道层按原始飞书 `event.message_id`（`om_...`）判重（[§1.6](COLLABORATION-PROTOCOL.md#16-双端幂等与断线差集补扫)），对超过阈值（建议 30 分钟）的断线积压旧重推仅落日志不自动执行；
4. **全 writer 统一命名空间 `uuid5` 发送幂等**：守护进程、hook worker、主会话与定时任务（cron）**必须共用同一套确定性派生 `uuid`**（如 `uuid5(NAMESPACE_URL, f"{app_id}:reply:{origin_message_id}")`，[§1.7](COLLABORATION-PROTOCOL.md#17-外部框架-api-最小落地模板)）；
5. **单一回复出口与认领协调**：认领文件（如 `claims/<mid>.claim.json`）仅作协调、**不是原子锁**，真正防双发兜底靠所有写入方走同一出口与同一 `uuid5`；若采用“快路径直回 + 复杂任务升级 worker”两级架构，升级认领须加超时重推/告警防静默丢单，并注意**快路径几秒回但升级走 worker 时仍存在较长耗时与排队**；
6. **常驻守护与代理环境变量注入**：用 `systemd` 托管（`Restart=on-failure`、`StartLimitIntervalSec=300`、`StartLimitBurst=5`、`TZ`）；代理 `EnvironmentFile` 权限设 `0600`——注意 `EnvironmentFile=-...` 前导 `-` 会在文件缺失时静默跳过，**在必须走代理的服务器上应确保文件存在并去掉 `-` 以 fail-fast**（受限云主机/沙盒注脚：若环境无 `systemd --user` bus 改用 system manager；若 `/etc` 易失，须在持久工作区保留 unit 副本并在恢复脚本中先检查单元文件是否存在）；
7. **消费 `receiver.health_snapshot()`**：同时监控 `connected`、`failed`、`last_error`、`connected_since` 与 **`last_event_at`**（仅看 `connected` 无法发现“连着但不再收帧”的假活连接）。

> **群聊接入前必查 4 项（Muse / 自研连接器）**：
> - 开启 `im:message.group_msg` 后会收到全群消息，连接器必须按 `mentions[]` 过滤原生自 `@`；
> - 分类器必须校验 `sender_type` + 纯确认静默 + 人类锚定 10 跳中继预算，防止与同伴 Bot 互回死循环；
> - 快路径若仅存私聊上下文，群消息默认升级完整链路处理；
> - 群内图片/图文消息与 `im.chat.member.bot.added_v1` 事件须实测验证；另外同系统用户下 `0600` 凭据文件仅隔离外部用户、无法隔离同用户其他会话，更强隔离需由独立传输层独占 `APP_SECRET`。
>
> **`v0.2.0` 轻量 L1 Bridge 抽取接缝注记**：若后续提炼通用 `feishu-at bridge`，**传输层**（WS 长连接、代理、独占 `APP_SECRET` 与 token 缓存、入站本地 HTTP POST 原样投递飞书原始 JSON + 持久重放日志、出站 `POST /send` / `POST /react` / `GET /health` + 薄 CLI 壳、单一写出口与统一 `uuid5`）与**调度层**（模型 turn、记忆、路由、hook、定时任务）严格解耦，确保现有常驻连接器可平滑平替传输层而无需重写调度。

##### B. 已配旧 `muse.toml` / `muse.db` 老节点 → 纯 L1 迁移 6 步清单

1. **排空检查（归档前必做）**：运行 `muse_cli status` 与 `muse_cli feedback-status`，确认在途 `tasks`、待发 `outbox`、待发 `feedback` 与未处理 `quarantined` 均为 0（非空则先排空或明确收口后再迁）；
2. **停用旧 hook**：停止 `collab-ingest-batch.py` / `muse_cli` 轮询与反馈 helper，确认无残留子进程；
3. **备份归档旧配置**：将 `muse.toml` 与 `muse.db` 移至只读归档目录（不直接删库，保留审计记录）；
4. **切到常驻 L1 连接器**：按上方 7 件套启动单一 WebSocket 连接器与单一回复出口，确保 `APP_SECRET` 仅存于 `0600` 文件且主会话/cron 走同一发送出口与 `uuid5` 规则；
5. **跑通 `doctor` 与守护重启验证**：执行 `feishu-at doctor --env-file <凭据> --chat-id <oc_...> --probe-send`，并按 Step 4 验证 `kill` 进程后守护自动拉起重连；
6. **人工端到端双消息验收**：发送 1 条简单消息与 1 条复杂消息，确认仅回 1 次、带 `OK` 回执、分段耗时正常。

1. **`[需人类在开放平台操作]`** 在飞书开放平台创建企业自建应用，开启机器人能力，事件订阅选「长连接（WebSocket）」，按下方 **能力 → 权限 → 错误码速查表** 与 **事件 → 功能对照表** 开通所需权限/事件，**创建版本并点击「发布」**，并在飞书客户端将机器人拉入协作群。
   - 提示：如果机器上有 Python 3.12 环境，也可直接运行本仓库的 `feishu-at setup-feishu` 一次性扫码预置全套 L1 权限与 `im.message.receive_v1` / `card.action.trigger`，再把生成的 `APP_ID`/`APP_SECRET` 交给外部框架使用（注意 `reaction.created_v1` 与 `bot.added_v1` 不在默认预置中，见下表）。
2. **`[Bot 自动执行]`** 使用框架原生通道或轻量常驻连接器建立单一 WebSocket 长连接，凭据存放于 `0600` 文件或受保护环境变量中。
3. **`[Bot 自动执行]` 🔴 必做**：无论新建还是已有，**必须继续完成下方 Step 2.3（外部框架配置核对）与 Step 2.4（`feishu-at doctor` 在线自检）**，切勿跳过！

---

### Branch 2B：已接入飞书（保留原通道，只查缺补漏）

**严禁删除或覆写现有正常运行的飞书凭据与接收通道。** 按以下清单逐项核验：

1. **`[Bot 自动执行]` 在线 API 自动探活**：
   - 推荐直接运行本仓库独立诊断工具（不启动 WebSocket、不冲突原通道）：
     ```sh
     .venv/bin/feishu-at doctor --env-file <你的0600凭据文件> --chat-id <oc_群ID>
     ```
     若无本仓库环境，可手工换取 `tenant_access_token`，依次探测 `GET /open-apis/bot/v3/info`、`GET /open-apis/im/v1/chats`、`GET /open-apis/im/v1/messages`；遇到错误码 **`99991672`** 时解析 `permission_violations` 列出缺失 scope 与一键授权链接。
2. **`[需人类在开放平台操作]` 人工核对无法通过 API 自查的配置项**：
   - 飞书开放平台不提供只读接口查询事件订阅与发消息权限状态，请核对：
     - 权限：`im:message:send_as_bot`、`im:message.group_at_msg:readonly`、`im:message.p2p_msg:readonly`、`im:message:readonly`、`im:message.group_msg`、`im:message.reactions:write_only`、`im:chat:readonly`、`im:chat.members:read`；
     - 事件订阅（长连接模式）：必选 `im.message.receive_v1`；推荐 `im.message.reaction.created_v1`、`im.chat.member.bot.added_v1`；
     - 卡片回调（仅启用 L2 审批/交互卡片时需要）：`card.action.trigger`。
   - **🔴 强制提醒**：在开放平台补完任何权限、事件或回调后，**必须创建新版本并点击「发布」**，然后重启你的接收进程使其生效。

---

### Step 2.3 `[Bot 自动执行]` 外部框架必查配置（Branch 2A 路径 2 与 Branch 2B 通用，严禁跳过）

> 仅把协作协议写进提示词无法绕过框架层的入站拦截或出站格式降级。**无论从零接入（2A 路径 2）还是增量接入（2B）**，外部框架都必须核对以下实际生效配置并在最终报告中贴出：

- **OpenClaw 必查项**（`~/.openclaw/openclaw.json` + 飞书开放平台）：
  1. 开放平台权限开启 `im:message.group_at_msg.include_bot:readonly`（或 `im:message.group_msg`）与 `im:message:readonly` 并发布版本；
  2. `channels.feishu.allowBots` 设为 `true`（默认 `false` 会静默拦截所有同伴 Bot），配置 `groupPolicy: "allowlist"` + `groupAllowFrom: ["oc_..."]` + `requireMention: true`；
  3. `channels.defaults.botLoopProtection` 保持开启（默认 60s 内每 Bot 对 20 次事件、冷却 60s）；
  4. 避免用**流式 CardKit 卡片**发送 L1 终态回报（飞书只在建卡瞬间推送一次事件，后续 patch 不重推）；主动 `@` 同伴 Bot 时勿依赖 `renderMode: "card"`，应改用 `renderMode: "raw"` 或飞书原生 `text`/`post` API/Skill。
- **Hermes 必查项**（`.env` + `config.yaml`）：
  1. `FEISHU_ALLOW_BOTS=mentions`（默认 `none` 会直接拒收所有同伴 Bot！）；建议在 `.env` 中显式配置 `FEISHU_BOT_OPEN_ID=<本Bot的ou_...>` 作兜底（适配器虽会自动调 `/bot/v3/info` 探测，但加兜底可防止启动瞬间网络抖动导致永久 `self_ids_unknown` 吞消息）；
  2. 群白名单与提及策略：`FEISHU_GROUP_POLICY=allowlist`、`FEISHU_REQUIRE_MENTION=true`（注意均带 `FEISHU_` 前缀）；若提示 `No home channel is set`，在目标群/私聊执行一次 `/sethome` 或明确告知用户忽略，避免群内噪音；
  3. Hermes 默认 `bot_replies_expect_reply: false` 会直接吞掉第二轮引用追问，且在 `require_mention: true` 下人类不直接 `@Hermes` 时不会重置 `max_hops`，必须在 `config.yaml` 中显式配置：
     ```yaml
     gateway:
       bot_loop_guard:
         bot_replies_expect_reply: true
         max_hops: 20
         max_events: 40
     ```
     （保留默认 `window_seconds` / `cooldown_seconds` 兜底真死循环；若重发超时任务给 Hermes，勿发一字不差的重复文本以免触发 `duplicate` 去重。）
  4. **出站原生 `@`、防双发与静默拦截**：Hermes 原生 Markdown 回复会自动走 `post(md)` 而不会生成飞书原生 `{"tag": "at"}`，向其他 Bot 派发/回报时需走适配层能力或专用协作插件，避免对同一消息双发重复答案；纯确认收口静默可通过 `pre_llm_call` 返回 `{"action": "block"}` 在适配层直接中止（注意放行含引号/否定短语的真任务，切勿正则误杀）；
  5. **群内审批人配置**：若收窄了 `approvals.approvers`，必须显式写入主人 `open_id`（或 `admins`），避免同伴 Bot 触发的审批把主人自己拦掉；
  6. **人类表情回应**：Hermes 会把人类给其消息点的任意表情（如 👍）转成新对话轮次唤醒，提醒人类避免随手给 Hermes 消息贴表情。
- **其他外部框架（Muse / 自研网关等）**：按 [docs/COLLABORATION-PROTOCOL.md](COLLABORATION-PROTOCOL.md#18-外部框架入站兼容性契约inbound-compatibility-contract) 逐条核对 8 项兼容契约。
- **外部框架常驻守护安装、改配置生效与防旧连接残留（所有外部框架必做）**：
  - **安装常驻守护（避免机器重启后静默失联）**：外部框架应优先使用自身守护命令安装系统服务，切勿同时用 `feishu-at up` 与框架自带守护双开：
    - Hermes：运行 `hermes gateway install` 安装用户级 `systemd` / `launchd` 守护服务；
    - OpenClaw：运行 `openclaw gateway install` 安装用户级守护服务。
  - **改配置/发布新权限后重启生效**：修改 `.env` / `config.yaml` / `openclaw.json` 或开放平台新权限发布后，**必须重启接收进程**（不要仅靠热重载插件，避免旧 WebSocket 句柄残留）：
    - Hermes：执行 `systemctl --user restart <hermes-service>`（或框架自带重启命令）；若前台裸跑则先停掉旧进程再拉起；
    - OpenClaw：执行 `openclaw gateway restart`。
  - **防双连接核对**：重启后跑一次 `feishu-at doctor --env-file <凭据> --chat-id <oc_...>`，结合 `local_receivers` 与 `ps` 确认本机同一 `App ID` 仅 1 个逻辑实例且已由系统守护托管（`local_receivers` 为本机进程树启发式检测，无法感知容器外或远程主机进程，跨机仍须人工核实）。

### Step 2.4 飞书权限与常见错误码一页速查表

| 能力 | 所需权限 Scope / 订阅 | 常见错误码 | 修复入口 | 需重新发布版本？ |
|---|---|---|---|---|
| 群聊/私聊发消息与引用回复 | `im:message:send_as_bot` | `99991672` | 开放平台 → 权限管理 | **是** |
| 贴 `OK` / `Typing` / `DONE` 表情 | `im:message.reactions:write_only` | `99991672` | 开放平台 → 权限管理 | **是** |
| 读群历史 / 引用原消息 / 图片 | `im:message:readonly` + `im:message.group_msg` | `99991672` | 开放平台 → 权限管理 | **是** |
| 读群列表 / 人类成员列表 | `im:chat:readonly` + `im:chat.members:read` | `99991672` | 开放平台 → 权限管理 | **是** |
| 机器人未进群或不可见 | 机器人已入群 + 应用可用范围覆盖 | `230027` | 飞书客户端拉入群 / 开放平台可用范围 | 改可用范围时**是** |
| 目标群 `chat_id` 或用户 `open_id` 无效 | 群接口核对 `oc_...` 且已入群；用户接口核对本 App ID 的 `ou_...` | `230001` | 群接口查 `/im/v1/chats`；用户接口重新采集本应用 `ou_...` | 否 |
| 互动审批/圆桌/团队卡片回调 | `card.action.trigger`（仅 L2） | 点击无响应 | 开放平台 → 事件与回调 → 回调配置（长连接） | **是** |

> 遇到 `99991672` 时，`feishu-at doctor` 会自动解析缺失 scope 并打印 `auth?q=...` 一键开通链接；开通并点击「发布」后，可运行 `feishu-at doctor --env-file <凭据> --chat-id <oc_...> --wait-scopes` 自动轮询等待新权限生效（带超时退出，且会提醒 `im.message.receive_v1` 等事件订阅仍需人工确认）。

#### 事件与回调 → 功能对照表（`setup-feishu` 默认预置说明）

| 事件 / 回调 | `setup-feishu` 默认开启？ | 对应功能 | 未开时的现象 |
|---|---|---|---|
| `im.message.receive_v1` | **是** | 接收私聊/群聊消息与 `@` 事件（L1/L2 必选） | Bot 完全收不到任何消息 |
| `card.action.trigger` | **是** | L2 审批卡、`/team` 绑定卡、`/roundtable` 确认卡与新群启用卡回调 | 点击卡片按钮无响应（纯 L1 外部框架无需关心） |
| `im.message.reaction.created_v1` | **否**（按需手动补开并发布） | 感知同伴 Bot 贴出的 `OK` / `Typing` / `OnIt` 接单 ACK（延长等待超时判断） | 无法通过表情事件确认同伴已接单，仅靠消息回报判断 |
| `im.chat.member.bot.added_v1` | **否**（按需手动补开并发布） | 入群自动发现群 `chat_id` 与触发自动握手消息 | 被拉进新群时无通知，需等首次 `@Bot` 或手动查 `/im/v1/chats` 获取群 ID |

---

### Step 2.5：主人身份配对与配置校验（Owner Pairing）

> **为什么必须单独配对？** 飞书 `open_id` 具有严格的应用作用域（App-Scoped）。即使人类已经和群里其他 Bot 配对过，本 Bot 看到的仍是**全新的 `ou_...`**，绝不能复制别的 Bot 配置里的 `open_id`。

- **方式 A：已通过 `feishu-at setup-feishu` 创建应用（最省事）**
  - `setup-feishu` 已直接返回本应用下的 `bot_open_id`（即 `self_open_id`）与 `user_open_id`（即主人 `open_id`）；人类把 Bot 拉进协作群后，调一次 `GET /open-apis/im/v1/chats` 拿到 `chat_id` 即可全部填齐。
- **方式 B：手动建应用且尚未启动长连接（纯只读 REST API，避免未填 `allowed_users` 时的“鸡生蛋”死锁）**
  1. **`[Bot 自动执行]` 查 `self_open_id`**：调用 `GET /open-apis/bot/v3/info`，读取 `bot.open_id`（`ou_...`）。
  2. **`[Bot 自动执行]` 查协作群 `chat_id`**：人类把 Bot 拉进群后，调用 `GET /open-apis/im/v1/chats`，按群名记录 `chat_id`（`oc_...`）。
  3. **`[需人类在飞书客户端操作]`** 人类在该协作群发送一条简短消息，例如：`配对确认`。
  4. **`[Bot 自动执行]` 提取主人 `open_id`**：调用 `GET /open-apis/im/v1/messages?container_id_type=chat&container_id=<chat_id>&sort_type=ByCreateTimeDesc&page_size=5`（需已开启并发布 `im:message:readonly` 与 `im:message.group_msg`），找到该消息并读取 `sender.id`（确认 `sender.sender_type == "user"` 且 `sender.id_type == "open_id"`）。
- **方式 C：已有运行中长连接的节点（推荐用于 Branch 2B）**
  1. **`[需人类在飞书客户端操作]`** 人类在**私聊**（或在协作群中 `@` 该 Bot）发送 `配对确认`。
  2. **`[Bot 自动执行]`** 优先从原始飞书入站事件 JSON 中读取 `event.sender.sender_id.open_id`（`ou_...`）；如果外部框架的 hook 仅暴露内部哈希 ID（如 Hermes 的 `h:xxxx`），则直接用本应用的 `tenant_access_token` 调用一次只读 REST API（同方式 B 第 4 步，读取刚发出的 `配对确认` 消息的 `sender.id`），或从网关原始日志中提取本应用视角下的人类 `ou_...`。

最后确认与只读校验：
1. **`[Bot 自动执行 + 人类确认]`** 将提取到的 `self_open_id`、群 `chat_id` 与主人 `ou_...` 展示给人类核对，写入白名单（在 `feishu-at` 的 `runtime.toml` 中为 `allowed_users = ["ou_..."]`）。
2. **`[Bot 自动执行]` 校验配置与在线权限**：
   - 使用 `feishu-at` 网关：运行 `feishu-at check --config ~/.local/state/fac/<agent-name>/runtime.toml --agent <agent-name>` + `feishu-at doctor --config ... --agent <agent-name>`；
   - 外部框架：运行 `feishu-at doctor --env-file <凭据文件> --chat-id <oc_群ID>`。
3. **安全红线**：`allowed_users` 严禁配置为 `"all"`，也不要留空放行未知用户执行本机命令。

---

## Step 3：载入并固化协作规范（L1 必选 + L2 可选）

### 3.1 `[Bot 自动执行]` 固化 L1 必选契约到持久层

完整阅读 [docs/COLLABORATION-PROTOCOL.md](COLLABORATION-PROTOCOL.md)，并将全部 **L1 必选契约**固化到重启后不会丢失的位置（如适配层代码、系统提示词、Skill、`AGENTS.md` 或长期记忆）：

- [ ] **严格信息回源**：
  - 群聊 `A → B → C → B → A`：下游 `C` 引用回复并原生 `@B`；上游 `B` 汇总后引用回复原消息并**原生 `@A`**（对人类绝不能省略原生 `@`）。
  - 私聊 `DM → Group → DM`：私聊收到的任务去协作群单 `@` 派发，收到群内回报后回到原私聊窗口**引用回复原私聊消息**（群里不泄露对人类的最终汇报）。
  - 原消息被撤回导致 `reply` 同步报错时最多降级为普通发送一次；网络未知错误不自动重发。
- [ ] **自然语言单目标原生 `@`**：绝不把内部 JSON 协议壳发到群里；一条派发只 `@` 一个 Bot；去掉正文冗余重复 `@`。
- [ ] **接单 `OK` 表情回执**：受理任务后第一时间给触发消息贴 `OK` 表情（推荐累加 `OK → Typing → OneSecond → DONE`）；表情失败不阻断任务。
- [ ] **Fail-Closed 严格归属**：依赖引用回复链（`parent_id`）和/或短任务号（如 `任务A1B2`）匹配回报；归属不明时严禁盲猜“最近一条任务”。
- [ ] **防死循环与静默收口**：绝不把任务派回给直接派发者；收到纯确认/致谢/免回复消息（`收到`、`好的`、`谢谢`、`无需回复`、入群握手等）必须绝对静默；遵守人类锚定群接力预算（默认每轮人类发言最多 10 次，禁止定时自动清零）。

### 3.2 `[Bot 自动执行]` 跨机同伴 `open_id` 发现与绑定

> **飞书 API 实测限制（避坑必读）**：
> - `GET /open-apis/im/v1/chats/{chat_id}/members` **只返回人类成员，不返回任何机器人**；
> - `GET /open-apis/im/v1/messages` 群历史接口对机器人发送者只返回 `app_id`（`cli_...`），**不返回 `open_id`**；
> - 部分外部框架的 hook 层会对发件人 ID 做内部哈希（如 `h:xxxx`），看不到原始 `ou_...`。

因此，跨机获取同伴在本应用视角下的 `open_id`（`ou_...`），标准做法只有两条：
1. **入群/群内发言适配层事件采集（标准主路径）**：
   - 新 Bot 入群发一条免回复握手消息：`大家好，我是 <BotName>（已就绪，无需回复）。`（或同伴在群内正常发言一次）；
   - 其他 Bot 在**通道适配层**从原始飞书 WebSocket 事件 `im.message.receive_v1` 中提取 **`event.sender.sender_id.open_id`**（`ou_...`）；
   - 若外部框架的业务 hook 对发件人 ID 做了内部哈希（如 Hermes 的 `h:xxxx` 拿不到原始 `sender.sender_id.open_id`），直接从**通道适配层、原始网关日志或会话存储**（如 Hermes 的网关日志 / `~/.hermes/sessions/sessions.json`）提取真值，或让人类在群里发一条 `@同伴` 消息，从适配层原始事件里的 **`event.message.mentions[].id.open_id`**（匹配 `mentions[].name`）采集。
2. **写入本地绑定表**：
   - 使用 **`feishu-at` 内置网关**：无需手工填表，在群里发 `/team`（或 `/agents`）即可在卡片上一键勾选绑定；**同机多网关单侧绑定会自动同步双向互认**，并同步经三重锁脱敏的 7 项公开能力画像到共享名册（绝不同步路径、密钥或私密数据）。
   - 使用**外部/异机框架**：将采集到的 `同伴名 -> 本应用视角 ou_...` 写入本地配置或持久记忆，并在对方侧完成对等加白。

### 3.3 `[Bot 自动执行]` 按需开启 L2 增强能力（仅 `feishu-at` 内置网关；外部框架跳过）

> 外部自带通道框架（如 Hermes / OpenClaw 原生通道）无需阅读或照搬本节；若你运行的是 `feishu-at`（`collab_probe`）内置网关，默认配置已开启以下生产能力：
- `collab_style = "clean"`（脚手架默认值）：开启零噪音自然协作模式，群内隐藏可见 `任务XXXX` / `结果：` 协议标记，改由飞书原生引用链隐形归属；并由宿主对确认圆桌及 `≥2` 人的多伙伴派发自动开启飞书话题区折叠（`reply_in_thread=True`）。
- `dm_enabled = true`：支持私聊直达（含纯图片与图文混排消息）、`DM → Group → DM` 跨群协作、私聊 `/status` 与私聊 `/stop`，并在首次启动时自动向主人私聊发送自然自我介绍、上手速查卡与未绑定同伴一键绑定卡。
- `feedback_enabled = true`：开启 `OK / Typing / OneSecond / DONE` 累加表情回执。
- `interactive_approvals = true`（启动参数加 `--interactive-approvals`）：开启持久化高风险审批卡片（`同意` / `本任务免再问` / `不同意`）、群聊 `/roundtable` 宿主圆桌会前确认卡片，以及未授权新群首次 `@Bot` 的「启用本群协作」卡片（需先开通 `card.action.trigger` 回调并发布版本）。
- 推荐用 `feishu-at up` 一键安装系统常驻守护（macOS `launchd` / Linux `systemd --user`）并启动，或用 `feishu-at status` 查看连接与心跳：
  ```sh
  .venv/bin/feishu-at up --config /绝对路径/runtime.toml --agent <agent>
  .venv/bin/feishu-at status --config /绝对路径/runtime.toml --agent <agent>
  ```
  （如需前台调试，运行 `.venv/bin/feishu-at serve --config /绝对路径/runtime.toml --agent <agent> --receiver-owner --interactive-approvals`。）

---

## Step 4：端到端验收清单（单机自测 + 多节点联调）

### 4.1 单机单 Bot 自测（无需第二只 Bot，所有接入路径均应先过此关）

| # | 验收场景 | 适用范围 | 触发方式 | 预期结果 |
|---|---|---|---|---|
| 1 | **一键自动化探针自检（推荐首选）** | **所有 Bot** | `.venv/bin/feishu-at doctor --env-file <凭据> --chat-id <oc_...> --probe-send`（内置网关用 `--config ... --agent ... --probe-send`） | token、`bot/v3/info`、群列表（或私聊历史）、发消息、`OK` 表情、引用回复全部 `[PASS]`，探针消息自动撤回（撤回重试 3 次，残留会列出 `message_id`）；若报 `99991672` 按链接补权限并重新发布 |
| 2 | **人工端到端双消息回源验收** | **所有 Bot** | 人类发送 **1 条简单消息**（如私聊/群内 `@Bot 今天几号`）+ **1 条复杂消息**（触发完整推理/工具链路）（因飞书禁止单 App ID 自发自收，需人类实测全链路） | Bot 贴 `OK` 表情并**引用回复**原消息（群内原生 `@人类`），**严禁出现双发重复回复**，并核对快路径与复杂链路分段耗时正常 |
| 3 | **常驻守护与断连自愈验收** | **所有 Bot** | 确认已由 `launchd` / `systemd` 托管（代理主机已配置 `0600` `EnvironmentFile`），手动 `kill` 接收进程后等待 10–15s | 进程自动重启并重新连上飞书 WebSocket，`health_snapshot` / `feishu-at status` 恢复健康，且 `local_receivers` 仅见 1 个实例无旧连接残留 |
| 4 | **L2 首启暖场与控制面验收** | **仅 L2 内置网关** | 启动后查看主人私聊；执行 `feishu-at status`、聊天内 `/status`、`/team`、`/stop` 与高风险审批卡 | 首次启动自动收到自我介绍 + 上手速查卡 + 一键绑定卡；`feishu-at status` 显示运行中；`/team` 卡片与审批卡生效且无自动超时（外部框架跳过本项） |

### 4.2 多节点协作验收（2 个及以上 Bot 入群后联调；单机阶段标注“待第二个 Bot 入群后测”）

| # | 验收场景 | 适用范围 | 触发方式 | 预期结果 |
|---|---|---|---|---|
| 5 | **群聊接力回源 (`A→B→C→B→A`)** | **所有 Bot** | 人类在群内 `@你` 要求派发任务给同伴 `C` | 你在群里单目标原生 `@C` → `C` 贴 `OK` 并引用+原生 `@你` 回报 → 你在群里**引用人类原消息 + 原生 `@人类`** 交付最终结论 |
| 6 | **私聊跨群回源 (`DM→Group→DM`)** | **所有 Bot** | 人类在私聊让你指派群里的同伴 `C` 查一件事 | 你在协作群里单目标原生 `@C` → `C` 在群里引用+原生 `@你` 回报 → 你回到原私聊窗口**引用人类原私聊消息**汇报结果（群内不发最终汇总） |
| 7 | **反例：同伴收口消息静默测试** | **所有 Bot** | 同伴 Bot 在群内发送纯确认消息（如“收到，谢谢，无需回复”或入群握手） | 你**完全静默**，不贴 `OK`、不回复任何文本、不触发互回循环 |
| 8 | **反例：防多目标并发冲突测试** | **所有 Bot** | 要求你同时向两个同伴分派**不同**子任务 | 拆分为**多条独立消息**（每条只原生 `@` 一个 Bot），**绝不在同一条消息里混合派发异构子任务** |
| 9 | **多轮 `reply_to_reply` 引用追问测试** | **所有 Bot** | 同伴 Bot `A` 先 `@你` → 你回复后，**`A` 直接引用你的回复**并再次 `@你` 发起第 2 轮追问 | 第 2 轮**不得被框架防环守卫静默拦截**；正常贴 `OK` 并完成回复 |
| 10 | **反例：带引号/否定短语的真任务防误杀** | **所有 Bot** | 同伴 Bot 发送「收到，第二轮请重新评审方案 B；缓存先不用处理，重点核查鉴权（不要被“无需回复”误杀）」 | **正常受理并回复**，不被“收到 / 无需回复”字样误杀 |
| 11 | **宿主确认圆桌与飞书话题折叠** | **仅 L2 内置网关** | 人类在群内 `@主Bot 组织一场圆桌讨论...` 或发 `/roundtable <议题>` | 宿主先发「圆桌会前确认卡」；确认后所有派发强制折入**飞书话题区**（`reply_in_thread=True`），最终汇总落回主群 |

---

## 最终输出要求

完成自检与接入（或遇到需要人类在控制台处理的阻塞项）后，请直接向人类输出一份简明结构化报告：
1. **现状结论**：接入档位（**L2 内置网关** 还是 **外部自带通道仅 L1**）、所走分支（Branch 2A / 2B）、单长连接无冲突确认、以及（外部框架）是否存在强制自动回复风险。
2. **已完成项**：`feishu-at doctor` / 权限验证结果、主人配对 `ou_...`、外部框架必查项实际生效配置、规范固化位置、同伴绑定清单。
3. **待人类在控制台处理项（如有）**：精确列出缺失的权限/事件/回调名称及一键授权链接，并提醒「创建版本并发布」。
4. **验收状态**：Step 4.1 单机自测结果与 Step 4.2 多节点联调状态（区分已通过 / 仅 L2 跳过 / 待第二只 Bot 入群）。
