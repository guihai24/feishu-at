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
| **3. 纯 L1 + `feishu-at bridge`（无原生通道的顶层自治宿主）** | **Meta Muse** 等云端/沙盒顶层自治 Agent（无官方飞书通道，也无外部 CLI 引擎入口） | 本仓库 `feishu-at bridge` 轻量传输守护进程 | 仅 **L1 通用协议** + **开箱即用的传输底座**（单 WS + 代理 + 进程内 token 缓存 + Long-Poll 事件流 + SQLite 原子认领 + 统一 `uuid5` 单一出口 + 只读消息/图片代理 + systemd 模板）；不走 L2 引擎托管，也不用已冻结的旧 `muse_cli` |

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
   - **安全红线（密钥绝不进聊天窗口）**：读取凭据仅用于探活与验证，**严禁要求用户把 `APP_SECRET` / API Key 粘贴到飞书或任意聊天对话框中**，也严禁在聊天输出、日志或 Git 提交中打印或硬编码 `APP_SECRET`；凭据必须仅通过本地终端、`setup-feishu --env-out` 或 `0600` 凭据文件传递。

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
- 体检结论必须如实告知人类：有拦截点（例如 Hermes 1.0.3+ 在 `pre_gateway_dispatch` 返回 `{"action": "skip"}` 可在进模型前直接丢弃纯确认消息）则在适配层接管；无拦截点则避免旁路双发。**重要原则**：对自带原生飞书通道的框架，保留其原生私聊、原生表情（如 `Typing`）与原生进度展示，只介入跨 Bot 互通必需的最小边界。
- **凭据安全边界**：`APP_SECRET` 应尽量留在框架/网关适配层，仅向 Agent 暴露 `send_with_at / reply / react` 最小能力，避免将明文 `.env` 扩散给所有可读文件的 Agent/Skill。

---

## Step 2：飞书通道就绪检查与分流

### 2.1 分流判定

- **此前已按 `feishu-at` 完成接入，本次是复查或拉取新版更新** → 执行 **Branch 2C（增量升级）**（先比对版本与 [CHANGELOG.md](../CHANGELOG.md)，绝不推倒重配）
- **尚未接入飞书（无 `App ID` 或尚未实现飞书收发）** → 执行 **Branch 2A（从零接入）**
- **已经接入飞书（已有 `App ID` 且能收发飞书消息，但从未按 `feishu-at` 接入过）** → 执行 **Branch 2B（增量补齐）**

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
     终端会输出授权链接（若已安装 `qrcode` 则同步显示终端二维码），请人类在浏览器/飞书打开确认。如需入群自动握手或感知同伴 `OK` 表情：扫码创建的应用飞书默认已推送 `im.chat.member.bot.added_v1`、`im.message.reaction.created_v1`（已在真机验证）；仅手动建应用或修复老应用时才需在开放平台补开并重新发布版本。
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

##### A. 无原生飞书通道的顶层自治宿主（如 Meta Muse）：直接运行 `feishu-at bridge`（`v0.2.0` 零胶水方案）

Muse 这类顶层自治宿主具备自身记忆、定时任务与会话调度，**没有官方飞书通道，也不提供外部 CLI 引擎入口**（因此不适合降格为 L2 后端引擎）。从 `v0.2.0` 起，无需再在每个新节点手抄 10+ 个连接器/认领/表情脚本，直接运行本仓库内置的 **`feishu-at bridge`**（严格只管传输、不管 LLM 调度）：

- **统一目录布局（推荐所有节点对齐）**：
  - 凭据：`~/.local/state/fac/<name>/feishu.env`（`0600`，仅 Bridge 进程读取 `APP_SECRET`）
  - 桥状态：`~/.local/state/fac/<name>/bridge/`（`0700`，自动生成 `bridge.db`、`bridge.token` (`0600`)、`bridge.addr`、`bridge.lock`）
  - 代理配置：`~/.local/state/fac/<name>/bridge/proxy.env`（`0600`，如 `HTTPS_PROXY=...`、`NO_PROXY=127.0.0.1,localhost`）
- **单点高可用架构声明**：Bridge 是本节点所有飞书收发的唯一单点传输平面；高可用由 **systemd 自动拉起（`Restart=on-failure`、`StartLimitIntervalSec=300`、`StartLimitBurst=5`，代理主机加 `--require-proxy-env` 去掉前导 `-` 实现 fail-fast）+ SQLite 事件日志 `since_id` 断线续拉** 共同兜底（而非双活 WS）。
- **一键生成 systemd 单元并启动**：
  ```sh
  # 1. 离线验证全部 11 条合成夹具（已内置 l1_rules 一致性断言：11 跳防环、Bot @/非@、私聊回归、1 小时陈旧重推、bot_added）
  .venv/bin/feishu-at bridge selftest-fixtures

  # 2. 生成 systemd 单元（多实例同机共存只需改 --name / --state-dir / --port）
  .venv/bin/feishu-at bridge render-systemd \
    --name muse-2 \
    --env-file "$HOME/.local/state/fac/muse-2/feishu.env" \
    --state-dir "$HOME/.local/state/fac/muse-2/bridge" \
    --port 18790 \
    --require-proxy-env > /etc/systemd/system/fac-bridge-muse-2.service
  systemctl daemon-reload && systemctl enable --now fac-bridge-muse-2.service

  # 3. 探活与按需审计（自动读取 bridge.addr + 0600 bridge.token）
  .venv/bin/feishu-at bridge health --state-dir "$HOME/.local/state/fac/muse-2/bridge"
  .venv/bin/feishu-at bridge audit --state-dir "$HOME/.local/state/fac/muse-2/bridge" --minutes 60
  ```
  *(注：受限 Linux 沙盒若无 `systemd --user` bus，默认 `render-systemd` 已生成 `WantedBy=multi-user.target` 的 system manager 单元；若 `/etc` 在虚拟机替换时会重置，请在持久工作区保留单元副本并在启动恢复脚本中先检查单元是否存在。)*
- **开箱即用宿主骨架与共享规则库（`v0.2.1`）**：
  - 共享纯标准库规则模块：[collab_probe/l1_rules.py](../collab_probe/l1_rules.py)（零第三方依赖，可被外部宿主直接 `import` 复用，统一 4 步入站顺序、收口静默、防误杀短句叫停、按带 `@` Bot 计数的人类锚定中继预算、4 要素进群打招呼 + 30 分钟按群去重键与人类 `/help` 文案）；
  - 可直接运行的最小 Long-Poll 宿主骨架：[examples/bridge-host/](../examples/bridge-host/)（含 `host_daemon.py`、`fac-bridge-host.service.example` 监督单元模板与 `TZ` / `0600 proxy.env` 说明、`README.md`），新接第 2、第 3 台自主宿主时无需再从零手抄连接器与规则。

- **Bridge 完整 HTTP / CLI 契约（仅绑定回环 `127.0.0.1`/`localhost`/`::1`，拒绝 `0.0.0.0`；全接口要求 `Authorization: Bearer <token>`，支持 `SIGHUP` 或改文件热轮换并保留旧 token 60s 宽限期）**：

  | 端点 | 等价薄 CLI (`feishu-at bridge ...`) | 核心语义 |
  |---|---|---|
  | `GET /health` | `health --state-dir <dir>` | 包含 `FeishuReceiver.health_snapshot()` 全部连接字段（`connected` / `failed` / `reconnecting` / `last_error` / `connected_since` / `disconnected_since` / `last_event_at`，保证未连接必有原因；连续断连超 `--max-disconnect-seconds` 默认 `300s` 自动触发 `ReconnectTimeout` 退出交由 `systemd` 自愈）+ `latest_seq` / `open_claims` / `waiting_claims` / `expired_waiting_claims` / `stale_escalated_claims` |
  | `GET /events?since_id=&limit=50&wait_seconds=25` | `events --since-id <N> --wait-seconds 25` | **主用入站方式（Long-Poll）**：客户端超时设 `> 30s` 并落盘 `last_seq`；顶层直接规范化输出 `chat_type`、`message_type`、`sender_type`、`sender_open_id`、`mentions`（统一为 `[{"key","open_id","name","is_self"}]`，兼容 WS/REST 双形态）、`create_time_ms`、`event_age_seconds`、`stale`（永不静默丢弃旧重推，由宿主决定跳过）并原样保留 `raw`；若 `since_id` 早于保留窗口返回 `truncated: true` + `oldest_seq`。亦支持可选 `--webhook-url` 尽力推送 |
  | `POST /claim` | `claim --message-id <om> --decision <fast\|escalated\|silent\|blocked> --extra '{...}'` | **SQLite 原子认领**（首次 `201`，重复 `409`）；支持自由格式 `extra` JSON 对象（`<= 16 KiB`，如 `{chat_id, chat_type, reply_mention_user_id}`）原样存取，支持 `allow_escalate_from="fast"` 原子单向升级并合并 `extra` |
  | `GET /claims/{mid}` / `GET /claims?state=open\|waiting\|completed\|cancelled` / `POST /claims/{mid}/wait` / `POST /claims/{mid}/resume` / `POST /claims/cancel` / `POST /claims/{mid}/complete` | `claims` / `wait-claim` / `resume-claim` / `cancel-claims` / `complete-claim` | `open → waiting`（记录 `waiting_for` 与 `wait_until`，默认 900s；180s 巡查自动跳过 `waiting`；`?state=waiting&expired=true` 查超时等同伴认领）；`wait`/`resume` 打在 `completed`/`cancelled` 上返回 `409` 绝不复活；`POST /claims/cancel` 按 `chat_id`/`message_id` 原子取消全部 `open`/`waiting`；TTL 清理绝不删 `open` 或 `waiting` |
  | `POST /send` | `send --chat-id <oc> --text ... [--reply-to <om>] [--origin-message-id <om> \| --idempotency-key <k>] [--claim-id <om>] [--mention <ou>]` | **唯一出站口（三层防双发 + 叫停物理闸）**：① `origin_message_id` 或 `--claim-id` 指向 `cancelled` 认领直接 **`409 claim_cancelled` 拒发**（`--claim-id` 仅供中间派发校验取消，不结单、不改 `uuid5`）；② `origin_message_id` 已结单短路回 `200 + deduped: true`；③ 发送成功自动结单（`open`/`waiting → completed`）并带统一确定性 `uuid5`（超 7500 字 Markdown 分片 `:chunk:{idx}`、撤回降级 `:reply-fallback`、单目标 `ou_` 原生 `@`、代理瞬断换新 session 重试 1 次、`502` 透传 `feishu_code`/`feishu_msg`） |
  | `POST /react` | `react --message-id <om> --emoji OK [--claim-id <om>]` | 群聊与私聊 `p2p` 通用，复用进程内缓存 token；目标 `message_id` 或 `claim_id` 已 `cancelled` 时返回 `409 claim_cancelled`；SQLite 幂等去重与飞书 `231003` 均返回 `200 + deduped: true` |
  | `GET /messages/{mid}` / `GET /messages?chat_id=<oc>&page_size=20` | `messages --message-id <om>` / `messages --chat-id <oc>` | 只读单条消息/会话历史代理（供 reconcile 与启动回填最近对话，无需业务层碰 `APP_SECRET`） |
  | `GET /messages/{mid}/resources/{file_key}?type=image\|file` | `media --message-id <om> --file-key <key> --out <path>` | 只读消息图片/附件二进制代理（上限 `25 MiB`），复用缓存 token |
  | `GET /chats?page_size=20&page_token=` | `chats [--page-size 20] [--page-token ...]` | 只读群列表代理（支持分页；**飞书 `/im/v1/chats` 只返回群聊，永不包含 `p2p` 私聊**） |
  | `GET /chats/{chat_id}/members?page_size=50` | `chat-members --chat-id <oc>` | 只读群人类成员代理（**飞书该接口仅返回人类，永不返回 Bot**） |
  | `GET /chats/{chat_id}/peers?page_size=50&max_pages=1` | `peers --chat-id <oc> [--page-size 50] [--max-pages 1]` | 只读群同伴发现（最多扫 4 页 = 200 条历史消息 + Bridge 已收 WS 事件）；返回 `humans`、`discovered_bots`（确切 `open_id` / `display_name` / `source` / `tentative:false`）与独立的 `observed_bot_apps`（历史 Bot 发件人 `cli_...`，**绝不按显示名启发式合并**） |
  | `GET /audit?minutes=60&relay_limit=10` | `audit [--minutes 60] [--relay-limit 10] [--json]` | **按需事件/认领/预算审计摘要**：汇总近 N 分钟入站事件、按状态/决策分类的认领数（含 `silent`/`blocked`/`waiting`/`cancelled`）、表情回执、认领结单耗时，以及每个群的**人类锚定中继预算状态**（`anchor_message_id`、`used_with_at/limit`、`exhausted`），不向主人私聊刷屏即可随时排查“为什么静默或停住” |

  > **关键字段区分**：`reply_to_message_id` 仅决定飞书引用回复目标（`reply` vs `create`），`origin_message_id` 仅决定 Bridge 的 `uuid5` 派生、已完成短路与自动结单。直接回复原消息时两者填同一个 `om_...`；跨聊派发（如 `DM → Group`）在群里发新消息时不填 `reply_to_message_id`、改传 `idempotency_key`，回原私聊汇报时两者再同填原私聊 `om_...`。
  >
  > **避坑：`mentions` 双形态差异**：飞书原始 WS 事件里 `mentions[]` 是**嵌套**结构 `{"id": {"open_id": "ou_..."}, "name": "..."}`，而 REST `GET /messages` 返回的是**扁平**结构 `{"id": "ou_...", "id_type": "open_id", "name": "..."}`。在 Bridge 模式下请直接读 `GET /events` 顶层已规范化的 `mentions`（含确定性 `is_self`），若自解析 REST 消息务必同时兼容嵌套与扁平两种形状。

- **Bridge 宿主必做项 1：`waiting` 态防分叉 + 超时巡查（防静默卡死、防双唤醒）**：
  - worker 向同伴 Bot 派发子任务并等待回复时：**① 派发发送带 `--claim-id <人类原消息ID>`**（过叫停闸但不误结单），**② 立刻调 `wait-claim --message-id <人类原消息ID> --waiting-for peer:<ou> --wait-timeout 900 --extra '{"dispatched_chat_id":"<oc_目标群>"}'` **把认领切为 `state="waiting"`（跨聊 `DM → Group → DM` 记下 `dispatched_chat_id` 后，无论主人在私聊还是目标群叫停，`cancel-claims` 都能精准一并取消；若同伴已提前回复结单，`wait-claim` 返回 `409` 无害失败、绝不复活）。
  - 宿主 180s 巡查只扫 `state=open&decision=escalated&stale_seconds=180`（天然跳过 `waiting`，绝不复活 `blocked`/`silent`/`completed`/`cancelled`），且仅在本地在途事件文件/worker 锁**不存在**时重触发：
  ```sh
  # 示例：每 60s 巡查一次超 180s 未结单且非 waiting 的 open escalated 认领
  for mid in $(.venv/bin/feishu-at bridge claims --state-dir "$BRIDGE_DIR" \
      --state open --decision escalated --stale-seconds 180 \
      | python3 -c 'import json,sys; print("\n".join(c["message_id"] for c in json.load(sys.stdin)["claims"]))'); do
    [ -f "$INFLIGHT_DIR/$mid.json" ] || retrigger_or_report_timeout "$mid"
  done
  # 另行巡查 waiting 超时（如 15 分钟）：先调 `bridge messages` 确认同伴确实未回复，再汇报人类超时（防过期重跑分叉）
  .venv/bin/feishu-at bridge claims --state-dir "$BRIDGE_DIR" --state waiting --expired
  ```

- **Bridge 宿主必做项 2：发现不等于信任（Peer 白名单门控）**：
  - `GET /chats/{id}/peers` 或入群事件仅用于**发现候选同伴**，绝不自动授予信任。
  - **飞书字段事实**：实时 WS `im.message.receive_v1` 对同伴 Bot 只给**本应用视角 `open_id`（`ou_...`）**，不带对方 `cli_...` `app_id`。因此正式环境收到 Bot `@` 派发时，宿主必须 **fail-closed 校验本地已绑定可信 `ou_...` 白名单**（跨机/人工对账时用 `app_id` 确认身份后再写入本应用对应 `ou_...`）；未在白名单内的陌生 Bot `@` 一律忽略并记日志，严禁自动升级执行工具。

- **Bridge 宿主必做项 3：人类显式叫停（防误杀）与 4 步入站顺序红线**：
  - **显式叫停**：普通新人类消息**不应**作废同群无关的在途任务；仅当授权人类发送**短消息 + 显式叫停词**（如 `/stop`、`停`、`停止`、`停一下`、`取消任务`、`别数了`、`结束`、`不用了`、`结束，不用计数了`；绝不对正常任务正文如「会议结束了帮我总结」「帮我查停止服务的公告」「不用了先帮我改下代码」做子串误杀，可直接复用 `collab_probe.l1_rules.is_human_stop_command`）时，守护进程立即调用 `feishu-at bridge cancel-claims --chat-id <oc> --reason human_stop`，后续任何带该 `claim_id` 或 `origin_message_id` 的 `/send` 和 `/react` 都会被 Bridge 物理拦截返回 `409 claim_cancelled`。
  - **严格 4 步入站顺序（`OK` 前置优化不得破坏静默铁律；可直接调用 `collab_probe.l1_rules.evaluate_inbound_event`）**：
    1. **过滤与鉴权**：`stale` 检查 → 群聊 `mentions[].is_self` → 主人/可信同伴 `ou_...` 白名单；
    2. **静默与预算判定（必须在任何表情之前！）**：纯确认/致谢/免回复收口判定（防引号真任务误杀）+ 中继预算判定（只统计带原生 `@` 的 Bot 消息） → 命中直接 `claim silent/blocked`，**绝不贴 `OK`/`Typing`、不唤醒 worker**；
    3. **原子认领**：`POST /claim`（`fast` / `escalated`，带 `extra`）；
    4. **贴 `OK` 回执**：仅 1–3 步全通过后才调 `POST /react (emoji="OK")`。

- **自主宿主（Bridge）一页勾选清单（新节点上岗前逐项打勾）**：
  - [ ] **凭据与安全**：已通过 `setup-feishu --env-out` 或本地终端写入 `0600` `feishu.env`（代理主机另备 `0600` `proxy.env`），**全程未将 `APP_SECRET` 发入聊天窗口**；
  - [ ] **常驻守护与单连接（双轨适配）**：
    - **常规持久化主机（Mac / 持久化 Linux）**：Bridge 与宿主守护均由 `launchd` / `systemd` 托管（带 `TZ`、`StartLimit*`、代理机加 `--require-proxy-env`），CLI 路径全部写绝对路径，且同一 `App ID` 全网仅 1 条 WS；
    - **云端临时沙盒（如 VM 替换会清空 `/etc/systemd/system` 的宿主）**：将 unit 文件备份到持久化目录，并用参数化巡检模板 [examples/bridge-host/service-watch.sh.example](../examples/bridge-host/service-watch.sh.example)（单实例 `flock` + unit 丢失自动回装 + `bridge health` 探活）定期兜底。**恢复边界**：保证 VM 回收/崩溃后自动恢复，不保证回收期间零中断，期间消息可延迟但不得丢失。
  - [ ] **身份作用域与群内热绑定**：`allowed_users` 与 `trusted_peer_open_ids` 均采集自**本应用视角 `ou_...`**，跨机对账用 `cli_...` `app_id` 确认，绝不复制其他 Bot 配置里的 `ou_...`。使用 `BridgeHostRuntime` 时支持**仅主人**在群里发 `@我 绑定 @某Bot` / `@我 解绑 @某Bot` 热更新 `0600` `trusted_peers.json` 并向主人私聊发回执（非主人指令一律忽略）。
  - [ ] **入站规范与规则复用**：走 `GET /events` Long-Poll 并落盘 `last_seq`，读顶层规范化 `chat_type` / `message_type` / `mentions[].is_self`（兼容 WS/REST 双形态），直接复用 `collab_probe.l1_rules` 或按 [examples/bridge-host/](../examples/bridge-host/) 落地严格 4 步顺序、防误杀叫停与 4 要素入群欢迎（30 分钟按群去重）；
  - [ ] **派发防分叉、90 秒等待提示与叫停闸**：派发同伴时 `send` 带 `--claim-id <人类原消息ID>` 并立刻 `wait-claim`（跨聊带 `--extra '{"dispatched_chat_id":"<oc_目标群>"}'`），180s 巡查只扫 `state=open&decision=escalated`；`BridgeHostRuntime` 巡检同时对等待超过 `90s`（可配 `--waiting-notice-seconds`）的 `waiting` 任务发送一次去重轻提示，**严格回源到原会话 `extra["chat_id"]`**（私聊任务只提示私聊，绝不泄漏到群）。
  - [ ] **面向用户的文案、精确自我介绍与私聊启停通知**：进群欢迎语与 `@我 你是谁` / `自我介绍`（严格精确短句，不误伤「帮我介绍某项目」）统一走 `collab_probe.l1_rules.build_group_welcome_text`（列同伴**名字**、粗粒度 `--runtime-env` 如 `Muse · 云端沙盒`、具体业务职责 `--responsibilities`、3 条用法、未发现同伴如何纳入；全部字段强制经 `sanitize_welcome_field()` 硬脱敏，绝不泄漏 token/路径/IP/内部 ID），所有回执/拦截提示不含 `认领`/`骨架`/`claim` 等工程词；主人私聊发「状态」/「刚才怎么没回」走 `format_human_status_reply`；按需开启 `--lifecycle-notices --owner-dm-chat-id <oc_私聊>` 后，仅向主人私聊发送停机/崩溃恢复通知（`<60s` 无中断短重启自动抑制，绝不发群）。
  - [ ] **对话上下文连续性与诚实承诺（默认单通道 + 确定性上下文预注入）**：推荐直接复用可导入运行时 **`collab_probe.bridge_host.BridgeHostRuntime`**（默认单通道 `on_turn`——发给谁的飞书由谁本人处理、用自己的额度，不再各节点手抄循环）。**严禁只靠提示词让模型自己查历史**，也不要把历史塞进 Bridge `/events`；必须在 `claim` + 贴 `OK` 之后、唤醒处理回合**之前**由代码确定性预注入三块上下文：① 优先现拉 `GET /messages?page_size=10`（2s 超时 fail-open、内存缓冲兜底，带 `[主人]`/`[自己]`/`[同伴]` 角色标签且长文做**头尾保留截断**）；② 缺 `parent_id` 补拉 `GET /messages/{parent_id}`；③ 跨渠道读本地 `recent_work.jsonl` 尾部（超时/失败标 `context_incomplete=true` 照常唤醒；无真实后台任务承接时绝不承诺「搞定后自动发你」）。*注：若宿主自愿显式启用可选快速通道（`on_fast_turn` + `classify_turn`，默认关闭），须自备独立模型来源并承担跨通道上下文割裂风险，且两条通道必须共用同一份 `turn_context`。*
  - [ ] **上线三联自检**：① `feishu-at bridge selftest-fixtures` 11/11 全过；② `feishu-at doctor --env-file <凭据> --chat-id <oc_...> --probe-send` 全 `[PASS]`；③ `feishu-at bridge audit --state-dir <dir>` 确认认领与预算统计可读，并完成人工 1 简单 + 1 复杂双消息回源实测。

> **群聊接入前必查 4 项（Muse / 自研连接器）**：
> - 开启 `im:message.group_msg` 后会收到全群消息，宿主必须按 `GET /events` 顶层 `mentions[].is_self` 过滤原生自 `@`；
> - 分类器必须校验 `sender_type` + 本地可信 Peer `ou_...` 白名单 + 纯确认静默 + 人类锚定 10 跳中继预算，防止陌生 Bot 触发或同伴互回死循环；
> - 快路径若仅存私聊上下文，群消息默认升级完整链路处理（通过 `POST /claim` 的 `extra` 传递 `{chat_id, chat_type, reply_mention_user_id}`）；
> - 进群前用 `feishu-at bridge selftest-fixtures --dump` 导出 11 条合成事件喂给宿主分类器做离线回归。

##### A2. Muse 权限预授权与无客户端防卡死实操

> **平台安全边界（必读）**：Meta Muse 的原生工具授权门由系统隔离的 Sentinel 进程掌握，目前**不向外部进程开放**「待授权事件拦截 / 飞书回传批准 / 挂起恢复」接口。`feishu-at` 无法绕过 Sentinel 把 Muse 原生授权弹窗转发到飞书卡片。请按以下四条实操把日常卡死概率降到最低：
> 1. **提前预授权只读与高频无害连接器**：在 Muse 客户端中，对常用只读/查询类连接器或工具提前设为 **`Always allow`**（或 **`Ask for some actions`**，仅拦截敏感写操作），避免查日历、读文档、查笔记等日常操作反复弹窗；
> 2. **敏感写操作前置自检与部分交付**：涉及发邮件、支付、外发消息、公开分享等 Sentinel 强制单次确认的操作时，先执行完所有无授权阻塞的步骤并**把已完成部分先行交付到飞书**，再明确告知主人「仅剩哪一步需要回到 Muse 客户端确认」，严禁整单干等或编造已完成；
> 3. **高权限/需手机端随时审批的任务分流**：需要本机终端、代码仓库、服务器运维或「必须能在飞书手机端直接点同意」的任务，通过协作群 `@` 派发给同群的 **L2 内置网关节点（Codex / Antigravity / Claude Code，原生支持飞书持久化审批卡）** 或 **Hermes 节点**执行，Muse 专注负责跨平台记忆、信息整理与调度。

##### B. 老节点（旧 `muse.toml` 或自建 `listener.py`）→ `feishu-at bridge` 排空切换清单

> **🔴 强制红线（严禁并存）**：`feishu-at bridge` **完全替代**已冻结的旧 `collab-ingest-batch.py` / `muse_cli ingest`（Bridge 内的 `bridge_events` + `bridge_claims` 就是唯一持久化账本）。切桥后必须从 hook 中**彻底移除**旧 `ingest`；若仍并行调用，`muse_cli ingest` 现已内置内核锁与进程检测，会直接 fail-closed 报错 `ActiveBridgeConflictError` 拒绝执行。

1. **停旧接收端与 hook**：停止旧 `listener.py` / `collab-ingest-batch.py` / `muse_cli` 轮询，确认无残留监听进程；
2. **确认三项归零（避免新旧 `uuid5` 公式双发）**：
   - 未闭环的文件认领（或旧 `muse.db` 在途 `tasks`/`outbox`/`feedback`/`quarantined`）= `0`；
   - 正在运行的 hook worker = `0`；
   - daemon reconcile 待处理队列 = `0`；
3. **备份归档旧配置**：将旧 `muse.toml`/`muse.db` 或旧 `claims/` 移至只读归档目录；
4. **安静窗口启动 `feishu-at bridge` 并切全量 writer**：在私聊安静时段拉起 Bridge systemd 服务，将 daemon、hook worker、主会话与 cron 全部切到 Bridge 出口（不保留旧 `"muse-reply:"` 公式）；
5. **跑通 `doctor` 与首条静默期测试 DM**：执行 `feishu-at doctor --env-file <凭据> --chat-id <oc_...> --probe-send`（核对 `local_receivers` 识别到 `feishu-at-bridge` 单实例且由 systemd 托管），发 1 条简单测试 DM 验证新 `uuid5` + 原子认领 + `OK` 回执全链路，再恢复正常流量与 `kill` 自愈验证。

1. **`[需人类在开放平台操作]`** 在飞书开放平台创建企业自建应用，开启机器人能力，事件订阅选「长连接（WebSocket）」，按下方 **能力 → 权限 → 错误码速查表** 与 **事件 → 功能对照表** 开通所需权限/事件，**创建版本并点击「发布」**，并在飞书客户端将机器人拉入协作群。
   - 提示：如果机器上有 Python 3.12 环境，也可直接运行本仓库的 `feishu-at setup-feishu` 一次性扫码预置全套 L1 权限与 `im.message.receive_v1` / `card.action.trigger`，再把生成的 `APP_ID`/`APP_SECRET` 交给外部框架使用（扫码创建的应用飞书默认已推送 `reaction.created_v1` 与 `bot.added_v1`，仅手动建应用时需补开，见下表）。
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

### Branch 2C：此前已按 `feishu-at` 接入（版本比对与增量升级）

> 适用场景：主人再次把 README 里的同一段接入提示词发给你，让你检查是否有新版本并升级。**严禁从头重跑全套安装或覆盖现有正常配置。**

1. **`[Bot 自动执行]` 识别当前已同步版本与最新版本**：
   - 本地版本水位线（按优先级读取）：
     - 本机克隆了仓库：在仓库目录执行 `git describe --tags --abbrev=0`（或读本地版本标记文件 `~/.local/state/fac/feishu-at-version`）；
     - 外部原生框架（无本地仓库，如 Hermes / OpenClaw）：读取本机版本标记文件（如 `~/.hermes/feishu_at_version`）或持久记忆中记录的 `feishu_at_synced_version`（若从未记录过，视作未知旧版，与最新 2 个版本逐项核对）。
   - 拉取或读取最新 [CHANGELOG.md](../CHANGELOG.md) 顶部版本号。
2. **`[Bot 自动执行]` 算差量并先汇报，再仅执行增量升级**：
   - **已是最新版**：直接向主人回复「当前已对齐最新 `vX.Y.Z`，配置与进程均正常，无需变更」并结束。
   - **有新版本**：
     1. 从 [CHANGELOG.md](../CHANGELOG.md) 中**只提取与你当前形态（L2 网关 / Bridge 宿主 / 外部原生通道）相关的增量条目**，先简明列出“上次版本 → 最新版本”的变更清单；
     2. 仅执行差量操作：
        - **L2 网关 / Bridge 宿主**：`git pull` 拉取最新代码 → 若依赖有变则同步安装 → 如有新增权限（如 `im:resource`）跑 `feishu-at doctor` 检查并提示补权 → 平滑重启守护进程；
        - **外部原生通道（Hermes / OpenClaw）**：仅对照对应参考实现（如 `examples/hermes-l1-hook/hermes_l1_hook.py`）补齐新增的最小 seam 与规则，保留所有现有正常配置与原生 UX；
     3. 仅补跑新版本在 Step 4 中新增的验收项；
     4. 完成后把最新版本号写回本地版本标记文件（如 `~/.local/state/fac/feishu-at-version` 或 `~/.hermes/feishu_at_version`）及持久记忆，供下次升级自动比对。

---

### Step 2.3 `[Bot 自动执行]` 外部框架必查配置（Branch 2A 路径 2 与 Branch 2B 通用，严禁跳过）

> 仅把协作协议写进提示词无法绕过框架层的入站拦截或出站格式降级。**无论从零接入（2A 路径 2）还是增量接入（2B）**，外部框架都必须核对以下实际生效配置并在最终报告中贴出：

- **OpenClaw 必查项**（`~/.openclaw/openclaw.json` + 飞书开放平台）：
  1. 开放平台权限开启 `im:message.group_at_msg.include_bot:readonly`（或 `im:message.group_msg`）与 `im:message:readonly` 并发布版本；
  2. `channels.feishu.allowBots` 设为 `true`（默认 `false` 会静默拦截所有同伴 Bot），配置 `groupPolicy: "allowlist"` + `groupAllowFrom: ["oc_..."]` + `requireMention: true`；
  3. `channels.defaults.botLoopProtection` 保持开启（默认 60s 内每 Bot 对 20 次事件、冷却 60s）；
  4. 人类普通对话保留 OpenClaw 原生卡片体验即可；**仅在群里向同伴 Bot 发起原生 `@` 派发或 L1 终态回报时**，避开流式 CardKit（飞书只在建卡瞬间推一次事件，后续 patch 不重推）与卡片内 `<at>`，改用 `renderMode: "raw"` 或飞书原生 `text`/`post` API。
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
  4. **群聊静默与原生 `@` 防双发（Hermes 1.0.3+ 最小 2 个 seam，参考 [examples/hermes-l1-hook/](../examples/hermes-l1-hook/)；原生私聊、原生表情与原生 `tool_progress` 一律保留不动）**：
     - **纯确认静默走 `pre_gateway_dispatch` → `{"action": "skip", "reason": ...}`**（判定前先剥离框架注入的 `[Replying to ...]` 含嵌套引用前缀）：在事件进入回合前直接丢弃，零模型调用、零文本、不贴表情。**不要用 `pre_llm_call` 返回 `block` / `[SILENT]`**——Hermes `silence_allowed()` 在人类回合（`reply_expected=True`）会把 `[SILENT]` 替换成可见报错文案；
     - **仅群聊出站防双发收敛**：私聊（`p2p`）100% 走 Hermes 原生通道，**绝不改 `reply_expected`**；仅在群聊需要原生 `@` 时于 `pre_gateway_dispatch` 置 `event.reply_expected = False`，由 `transform_llm_output` 统一发 `post`（原生 `@` + 引用 + `uuid5`），**仅在 `code == 0` 时返回 `[SILENT]`**，发送失败一律返回 `None` 保留原文；
     - **严禁在 Skill / 系统提示词里教模型输出 `[SILENT]`**：`[SILENT]` 只能由 hook 代码在确认发送成功后返回；若模型误吐 `[SILENT]` 且本轮未发过消息，`transform_llm_output` 必须拦截并显式提示，防止吞掉人类回复；
     - **表情与展示完全尊重原生**：Hermes 原生已有 `Typing`（接单）、`CrossMark`（失败）、`tool_progress` 与 `show_reasoning` 等消息平台展示设置，**不要外挂叠贴 `OK`，也无需为接入 L1 改动原生展示设置**。运行 `feishu-at doctor` 可一键只读核验 `FEISHU_ALLOW_BOTS`、`bot_replies_expect_reply` 与 `approvals.timeout`。
  5. **群内审批人配置（严禁留 `["*"]`）**：若 `approvals.approvers` 为通配符 `["*"]`，群里任意成员均可点击审批按钮放行高风险命令（`feishu-at doctor` 会对此输出 `[WARN]`）；请显式收窄为主人本人的 `open_id`（`ou_...`），避免同伴 Bot 触发的审批既拦掉主人、又放行陌生人；
  6. **外部框架执行审批时效（接入 L1 前必检）**：Hermes 默认/旧配置下的 `approvals.timeout`（常见为 `60` 或 `300` 秒）到期后会直接 fail-closed 返回 `BLOCKED`，导致同伴 Bot 异步派发的任务在人类未第一时间点击时静默失败：
     - 建议将所属 profile 的 `config.yaml`（默认 `~/.hermes/config.yaml`，多 profile 时为 `$HERMES_HOME/profiles/<name>/config.yaml`）设为 `approvals.timeout: 3600`（`>= 600` 可通过 `feishu-at doctor` 的 `external_approval_policy` 检查）；
     - **严禁设为 `0` 或负数**：在 Hermes 源码中 `timeout <= 0` **不是无上限**，而是 0 秒窗口立即超时必挂 `BLOCKED`；
     - **真实边界说明**：与 `feishu-at` L2 网关的 SQLite 异步持久化审批卡不同，Hermes 审批会阻塞当前工具调用并占用该会话，且进程重启会丢失该次等待；`3600` 适用于「人类几十分钟内可响应」的异步协作，无人值守场景请走框架自身的 `unattended` 拒绝语义而非调大超时；
     - **鸡生蛋避坑**：若 agent 自己执行 `hermes config set approvals.timeout 3600` 时被它自己的 60 秒审批门禁拦住，请**人类在终端手动执行**该命令（改完即生效）；若设置 `approvals.mode: off`，`doctor` 会输出 `SKIP` 并提示高风险命令无人把关的风险；
     - **安全红线**：凡触发审批超时或被拒（`BLOCKED`），接收方必须立即停下并向派发方如实回报「阻塞于人工审批」，**严禁通过改写命令形态或换工具绕过审批门禁**；
  7. **人类表情回应**：Hermes 会把人类给其消息点的任意表情（如 👍）转成新对话轮次唤醒，提醒人类避免随手给 Hermes 消息贴表情。
- **其他外部框架（Muse / 自研网关等）**：按 [docs/COLLABORATION-PROTOCOL.md](COLLABORATION-PROTOCOL.md#18-外部框架入站兼容性契约inbound-compatibility-contract) 逐条核对 10 项兼容契约。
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
| 上传/发送图片、视频、文件、音频（`bridge send --file`） | `im:resource`（`v0.2.4` `setup-feishu` 已默认预置） | `99991672` | 开放平台 → 权限管理 | **是** |
| 读群列表 / 人类成员列表 | `im:chat:readonly` + `im:chat.members:read` | `99991672` | 开放平台 → 权限管理 | **是** |
| 机器人未进群或不可见 | 机器人已入群 + 应用可用范围覆盖 | `230027` | 飞书客户端拉入群 / 开放平台可用范围 | 改可用范围时**是** |
| 目标群 `chat_id` 或用户 `open_id` 无效 | 群接口核对 `oc_...` 且已入群；用户接口核对本 App ID 的 `ou_...` | `230001` | 群接口查 `/im/v1/chats`；用户接口重新采集本应用 `ou_...` | 否 |
| 互动审批/圆桌/团队卡片回调 | `card.action.trigger`（仅 L2） | 点击无响应 | 开放平台 → 事件与回调 → 回调配置（长连接） | **是** |

> 遇到 `99991672` 时，`feishu-at doctor` 会自动解析缺失 scope 并打印 `auth?q=...` 一键开通链接；开通并点击「发布」后，可运行 `feishu-at doctor --env-file <凭据> --chat-id <oc_...> --wait-scopes` 自动轮询等待新权限生效（带超时退出，且会提醒 `im.message.receive_v1` 等事件订阅仍需人工确认）。

#### 事件与回调 → 功能对照表（`setup-feishu` 完成后会自动打印差量清单与下一步 `doctor` 命令）

| 事件 / 回调 | `setup-feishu` 默认开启？ | 对应功能 | 未开时的现象 |
|---|---|---|---|
| `im.message.receive_v1` | **是** | 接收私聊/群聊消息与 `@` 事件（L1/L2 必选） | Bot 完全收不到任何消息 |
| `card.action.trigger` | **是** | L2 审批卡、`/team` 绑定卡、`/roundtable` 确认卡与新群启用卡回调 | 点击卡片按钮无响应（纯 L1 外部框架无需关心） |
| `im.message.reaction.created_v1` | **扫码创建后飞书默认已推送（实测）**；手动建应用/老应用需手动补开并发布 | 感知同伴 Bot 贴出的 `OK` / `Typing` / `OnIt` 接单 ACK（延长等待超时判断） | 无法通过表情事件确认同伴已接单，仅靠消息回报判断 |
| `im.chat.member.bot.added_v1` | **扫码创建后飞书默认已推送（实测）**；手动建应用/老应用需手动补开并发布 | 入群自动发现群 `chat_id` 与触发 4 要素人话欢迎语 | 被拉进新群时无通知，需等首次 `@Bot` 或手动查 `/im/v1/chats` 获取群 ID |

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
- [ ] **接单表情回执（单一责任方）**：受理任务后第一时间给出唯一接单表情（L2 网关与 Bridge 宿主默认贴 `OK`，推荐 `OK → DONE`；自带原生表情的外部框架如 Hermes `Typing` / OpenClaw `OnIt` 直接沿用原生，**绝不叠贴第二枚 `OK`**）；表情失败不阻断任务。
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
| 1 | **一键自动化探针自检（推荐首选）** | **所有 Bot** | `.venv/bin/feishu-at doctor --env-file <凭据> --chat-id <oc_...> --probe-send`（内置网关用 `--config ... --agent ... --probe-send`；Bridge 宿主另跑 `bridge selftest-fixtures` 与 `bridge audit`） | token、`bot/v3/info`、群列表（或私聊历史）、发消息、`OK` 表情、引用回复全部 `[PASS]`，探针消息自动撤回（撤回重试 3 次，残留会列出 `message_id`）；若报 `99991672` 按链接补权限并重新发布；Bridge 宿主 `selftest-fixtures` 11/11 且 `audit` 可见认领与预算摘要 |
| 2 | **人工端到端双消息回源验收** | **所有 Bot** | 人类发送 **1 条简单消息**（如私聊/群内 `@Bot 今天几号`）+ **1 条复杂消息**（触发完整推理/工具链路）（因飞书禁止单 App ID 自发自收，需人类实测全链路） | Bot 给出接单表情（`OK` 或框架原生 `Typing`/`OnIt`，不重复混贴）并**引用回复**原消息（群内原生 `@人类`），**严禁出现双发重复回复**，并核对回复耗时正常 |
| 3 | **常驻守护与断连自愈验收** | **所有 Bot** | 常规主机确认已由 `launchd` / `systemd` 托管（代理主机已配置 `0600` `EnvironmentFile`），手动 `kill` 接收进程后等待 10–15s；云端临时沙盒另核对 [service-watch.sh.example](../examples/bridge-host/service-watch.sh.example) 备份目录与巡检生效 | 进程自动重启并重新连上飞书 WebSocket，`health_snapshot` / `feishu-at status` 恢复健康，且 `local_receivers` 仅见 1 个实例无旧连接残留（云沙盒明确保证回收后自动恢复、消息可延迟不丢，不保证回收期间零中断） |
| 3.5 | **上下文连续性与诚实承诺验收** | **自主宿主（Bridge）** | ① **同渠道短跟进**：长讨论 + Bot 反问后，用户仅回一句极短补充（如「再加上 X 和 Y」）；② **跨渠道进度追问**：在旁聊/终端做完一件事后，去飞书私聊问进度并试探「搞定后发我」 | ① 准确衔接前文意图，不把短补充当全新问题反问；② 读状态板准确答出最新状态，查不到则明说，无真实后台任务承接时绝不空口承诺「搞定后自动发你」 |
| 3.6 | **断线重连补拉与多条合并验收** | **自主宿主（Bridge，`v0.2.5`）** | 停止 Bridge 5 分钟内主人连续发 3 条普通消息 + 1 条纯确认（“收到，谢谢”），随后重启 Bridge（建议启动参数带 `--seed-chat-id <主人私聊oc_...>`） | 重连后 3 条普通消息按时间升序补回，并由 `BridgeHostRuntime` / `coalesce_backfill_events` 合并为 **1 次完整回复**且不重复；断线期间纯确认静默不补发；`bridge backfill` 二次执行 `inserted=0` |
| 3.7 | **交互决策卡片与回调收起验收** | **自主宿主（Bridge，`v0.2.6`）** | 通过 `feishu-at bridge send-card --option "确认运行:primary" --option "先停:danger" --allowed-user <主人ou_...>` 发送决策卡（老机器人若未开 `card.action.trigger`，先跑 `feishu-at setup-feishu --app-id <cli_xxx>` 一键扫码补权） | 主人点击按钮后卡片 1 秒内原地变绿收起且无重复按钮，宿主通过 `/events` 收到 `card.action.trigger` 并续跑；非本人点击弹警告拒绝；重复点击不二次触发 |
| 3.8 | **防滞留分级 Watchdog、单飞队列与 4 段延迟审计验收** | **自主宿主（Bridge，`v0.2.10.2`）** | ① 模拟 worker 永不启动或启动后死亡（含宿主事件文件重派与本地唤醒去重联动）；② 同会话连续追问 3 次 + 发 `/stop`；③ 检查 `@我` 与 `@所有人互信` 表情回执及 `bridge audit` | ① 30 秒原会话进度提示（私聊不串群，成功打 `INFO`、失败打 `WARNING` 并计入 `audit.progress_notices`）、120 秒未启动自动重派（默认上限 1 次防排队期污染串行槽位，不覆盖首次 `dispatch_at` 改记 `last_redispatch_at`，宿主 `on_turn` 重派须刷新事件文件 `mtime` 且唤醒去重 hook 须按 `mtime` 联动放行）、180 秒告警（私聊与进度提示自动去重），`waiting` claim 不被误重派；② 3 次追问单飞排队并在回合结束后合并为一轮（保留 `parent_id` 且无残留 `open` claim），`/stop` 立即绕过队列生效；③ `@我` 与 `@所有人互信` 秒级贴 `OK`，`audit` 输出 4 段 `p50/p95`、`slow_stages`（>60s）、`progress_notices` 与 `reaction_failures` |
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
| 12 | **未绑定陌生同伴 `@` 主动报批（防黑洞）** | **所有 Bot（`v0.2.4`）** | 新拉进群的未绑定 Bot 在群内 `@你` 发任务 | 接收方仍 fail-closed 拒答且不回 `@` 陌生 Bot，但在 30 分钟冷却内**主动私聊通知主人**（L2 发绑定确认卡，Muse/Hermes 发私聊提醒）；主人点击卡片或私聊直回 `信任 ou_xxx` 即时生效 |
| 13 | **Bridge 媒体单一出口验收** | **自主宿主（Bridge，`v0.2.4`）** | 通过 `feishu-at bridge send --file <path> --msg-type image\|media` 在私聊与群聊（带 `--mention`）发送图片/视频 | 凭据不出 Bridge；群聊发图自动合为单条带原生 `@` 的 `post`；重复调用同 `origin_message_id` 不重发；`/stop` 取消后返 `409 claim_cancelled`；`bridge audit` 的 `recent_sends` 可查 SHA-256 与 key |

---

## 最终输出要求

完成自检与接入（或遇到需要人类在控制台处理的阻塞项）后，请直接向人类输出一份简明结构化报告：
1. **现状结论**：接入档位（**L2 内置网关** 还是 **外部自带通道仅 L1**）、所走分支（Branch 2A / 2B）、单长连接无冲突确认、以及（外部框架）是否存在强制自动回复风险。
2. **已完成项**：`feishu-at doctor` / 权限验证结果、主人配对 `ou_...`、外部框架必查项实际生效配置、规范固化位置、同伴绑定清单，以及**已记录的本机同步版本号**（如 `v0.2.4`，供后续直接发同一提示词触发 `Branch 2C` 增量升级）。
3. **待人类在控制台处理项（如有）**：精确列出缺失的权限/事件/回调名称及一键授权链接，并提醒「创建版本并发布」。
4. **验收状态**：Step 4.1 单机自测结果与 Step 4.2 多节点联调状态（区分已通过 / 仅 L2 跳过 / 待第二只 Bot 入群）。
