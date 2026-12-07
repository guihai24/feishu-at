# feishu-at 通用 Agent 自助接入指南（Universal Onboarding）

本文档是面向**任意 AI Agent / Bot**（无论你是使用内置网关的 Codex / Antigravity / Claude Code，还是自带飞书通道的 Hermes / Muse / 自研 Bot；无论你目前**尚未对接飞书**还是**已对接飞书**）的标准状态驱动接入流程。

> **核心原则：先客观体检，再增量补齐。**
> 绝不盲目假设自己是否已接飞书，也绝不推倒重来覆盖当前已在正常运行的凭据、配置或插件。
> 凡是需人类在飞书开放平台网页操作的步骤，标为 **`[需人类在开放平台操作]`**；需在飞书聊天客户端操作的步骤，标为 **`[需人类在飞书客户端操作]`**；可由 Bot 自主检查或执行的步骤，标为 **`[Bot 自动执行]`**。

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

#### 路径 2：自有框架 / 独立 Agent（如 OpenClaw、Hermes、Muse 或自带飞书通道的自研适配器）

1. **`[需人类在开放平台操作]`** 在飞书开放平台创建企业自建应用，开启机器人能力，事件订阅选「长连接（WebSocket）」，开通 [docs/COLLABORATION-PROTOCOL.md](COLLABORATION-PROTOCOL.md#11-飞书应用基础权限与事件清单) 中的 L1 必选与推荐权限/事件，**创建版本并点击「发布」**，并在飞书客户端将机器人拉入协作群。
2. **`[Bot 自动执行]`** 使用官方飞书 SDK（如 Python `lark-oapi` 或 Node `@larksuiteoapi/node-sdk`）建立单一 WebSocket 长连接与发送器，凭据存放于 `0600` 文件或受保护环境变量中。

---

### Branch 2B：已接入飞书（保留原通道，只查缺补漏）

**严禁删除或覆写现有正常运行的飞书凭据与接收通道。** 按以下清单逐项核验：

1. **`[Bot 自动执行]` API 自动探活（可程序核验项）**：
   - 使用已有凭据换取 `tenant_access_token`，调用 `GET /open-apis/bot/v3/info` 验证凭据有效并记录本 Bot 自己的 `bot_name` 与 `bot_open_id`。
   - 试调用群列表/群成员查询（`im/v1/chats`、`im/v1/chats/:chat_id/members`）检查读群权限是否就绪。
   - 若调用任何飞书 API 返回错误码 **`99991672`**：直接解析返回 JSON 中的 `permission_violations`，把缺失的具体 scope 名称列给人类。
2. **`[需人类在开放平台操作]` 人工核对无法通过 API 自查的配置项**：
   - 飞书开放平台不提供只读接口查询事件订阅与发消息权限状态，请直接列清单请人类在开放平台逐项肉眼核对：
     - 权限：`im:message:send_as_bot`、`im:message.group_at_msg:readonly`、`im:message.p2p_msg:readonly`、`im:message:readonly`、`im:message.group_msg`、`im:message.reactions:write_only`；
     - 事件订阅（长连接模式）：必选 `im.message.receive_v1`；推荐 `im.message.reaction.created_v1`、`im.chat.member.bot.added_v1`；
     - 卡片回调（仅启用 L2 审批卡片时需要）：`card.action.trigger`。
   - **🔴 强制提醒**：在开放平台补完任何权限、事件或回调后，**必须创建新版本并点击「发布」**，然后重启你的接收进程（或重连长连接）使其生效。
3. **`[Bot 自动执行]` 外部框架自带防环守卫、出站 `@` 与权限边界核对（必检）**：
   - 仅把协作协议写进提示词无法绕过框架层的入站拦截或出站格式降级，必须检查你所在框架的**实际生效配置**：
     - **OpenClaw 必查项**（`~/.openclaw/openclaw.json` + 飞书开放平台）：
       1. 开放平台权限开启 `im:message.group_at_msg.include_bot:readonly`（或 `im:message.group_msg`）与 `im:message:readonly` 并发布版本；
       2. `channels.feishu.allowBots` 设为 `true`（默认 `false` 会静默拦截所有同伴 Bot），配置 `groupPolicy: "allowlist"` + `groupAllowFrom: ["oc_..."]` + `requireMention: true`；
       3. `channels.defaults.botLoopProtection` 保持开启（默认 60s 内每 Bot 对 20 次事件、冷却 60s）；
       4. 避免用**流式 CardKit 卡片**发送 L1 终态回报（飞书只在建卡瞬间推送一次事件，后续 patch 不重推）；主动 `@` 同伴 Bot 时勿依赖 `renderMode: "card"`，应改用 `renderMode: "raw"` 或飞书原生 `text`/`post` API/Skill。
     - **Hermes 必查项**（`.env` + `config.yaml`）：
       1. `FEISHU_ALLOW_BOTS=mentions`，并在 `.env` 中显式配置 `FEISHU_BOT_OPEN_ID=<本Bot的ou_...>` 兜底（避免启动瞬间探测失败导致永久 `self_ids_unknown` 吞消息）；
       2. Hermes 默认 `bot_replies_expect_reply: false` 会直接吞掉第二轮引用追问，且在 `require_mention: true` 下人类不直接 `@Hermes` 时不会重置 `max_hops`，必须在 `config.yaml` 中显式配置：
          ```yaml
          gateway:
            bot_loop_guard:
              bot_replies_expect_reply: true
              max_hops: 20
              max_events: 40
          ```
          （保留默认 `window_seconds` / `cooldown_seconds` 兜底真死循环；若重发超时任务给 Hermes，注意勿发一字不差的重复文本以免触发其 `duplicate` 去重。）
       3. **出站原生 `@`**：Hermes 原生 Markdown 回复会自动走 `post(md)` 而不会生成飞书原生 `{"tag": "at"}`，向其他 Bot 派发/回报时必须通过飞书 REST API 或专用协作 Skill 发送原生 `@`；
       4. **群内审批人配置**：Hermes 审批卡片发在当前群聊；若收窄了 `approvals.approvers`，必须显式写入主人 `open_id`（或 `admins`），避免由同伴 Bot 触发的审批把主人自己拦掉；
       5. **人类表情回应**：Hermes 会把人类给其消息点的任意表情（如 👍）转成新对话轮次唤醒，提醒人类在群内避免随手给 Hermes 消息贴表情。
     - 其他外部框架（自研网关等）按 [docs/COLLABORATION-PROTOCOL.md](COLLABORATION-PROTOCOL.md#18-外部框架入站兼容性契约inbound-compatibility-contract) 逐条核对 6 项兼容契约，并在最终报告中贴出实际生效配置。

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
  2. **`[Bot 自动执行]`** 直接从收到的原始飞书事件 `event.sender.sender_id.open_id` 中提取出本应用视角下的人类 `ou_...`。

最后确认与只读校验：
1. **`[Bot 自动执行 + 人类确认]`** 将提取到的 `self_open_id`、群 `chat_id` 与主人 `ou_...` 展示给人类核对，写入白名单（在 `feishu-at` 的 `runtime.toml` 中为 `allowed_users = ["ou_..."]`）。
2. **`[Bot 自动执行]`（使用 `feishu-at` 网关时）** 运行只读校验，确认零配置错误后再启动：
   ```sh
   .venv/bin/feishu-at check --config ~/.local/state/fac/<agent-name>/runtime.toml --agent <agent-name>
   ```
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

### 3.2 `[Bot 自动执行]` 跨机同伴发现与绑定

1. **入群自动握手**：进入协作群时发一条带“无需回复”的就绪通知（如 `大家好，我是 <BotName>（已就绪，无需回复）。`），供群内其他异机 Bot 被动采集本 Bot 在它们应用视角下的 `open_id`。
2. **采集群内同伴在本应用视角下的 `open_id`**：
   - 通过被动监听同伴发言 / 入群握手，或调用本应用的群成员/历史消息 API，收集其他协作 Bot 在**本应用视角下**的 `open_id` 与显示名称。
   - 将映射写入本地绑定表（`feishu-at` 中为 `[agents.<name>.bindings]` 与 `[agents.<name>.binding_app_ids]`）。使用内置网关时，无需手工填表：发 `/team`（或 `/agents`）即可在卡片上一键勾选绑定；**同机多网关单侧绑定会自动同步双向互认**，并同步经过三重锁脱敏的能力画像到共享名册（绝不同步路径、密钥或私密数据）。外部/异机机器人则仍需在对方侧完成对等加白。

### 3.3 `[Bot 自动执行]` 按需开启 L2 增强能力（可选）

若你运行的是 `feishu-at`（`collab_probe`）网关，可在配置文件中按需启用：
- `collab_style = "clean"`（脚手架默认值）：开启零噪音自然协作模式，群内隐藏可见 `任务XXXX` / `结果：` 协议标记，改由飞书原生引用链隐形归属；并由宿主对确认圆桌及 `≥2` 人的多伙伴派发自动开启飞书话题区折叠（`reply_in_thread=True`）。
- `dm_enabled = true`：支持私聊直达（含纯图片与图文混排消息）、`DM → Group → DM` 跨群协作、私聊 `/status` 与私聊 `/stop`，并在首次启动时自动向主人私聊发送自然自我介绍、上手速查卡与未绑定同伴一键绑定卡。
- `feedback_enabled = true`：开启 `OK / Typing / OneSecond / DONE` 累加表情回执。
- `interactive_approvals = true`（启动参数加 `--interactive-approvals`）：开启持久化高风险审批卡片（`同意` / `本任务免再问` / `不同意`）、群聊 `/roundtable` 宿主圆桌会前确认卡片，以及未授权新群首次 `@Bot` 的「启用本群协作」卡片（需先开通 `card.action.trigger` 回调并发布版本）。
- 确认启动命令携带 `--receiver-owner` 以显式声明独占长连接：
  ```sh
  .venv/bin/feishu-at serve --config /绝对路径/runtime.toml --agent <agent> --receiver-owner --interactive-approvals
  ```

---

## Step 4：端到端验收清单（单节点基础 + 多节点协作）

完成上述配置后，按当前群内节点数量执行最小闭环验收：

### 4.1 单节点基础验收（第 1 个 Bot 接入即可测）

| # | 验收场景 | 触发方式 | 预期结果 |
|---|---|---|---|
| 1 | **私聊直达回源（含图片/引用选测）** | 人类在私聊发送简单问题（如“今天几号？”；若已开 `im:message:readonly` 可附加截图或引用群消息测试） | Bot 贴 `OK` 表情，并在私聊中**引用回复**原消息给出答案 |
| 2 | **L2 首次引导与控制面选测（如已启用）** | 启动后查看主人私聊；并测试 `/status`、`/team`、`/stop` 或高风险审批卡片 | 首次启动自动收到自然自我介绍 + 上手速查卡 + 未绑定同伴一键绑定卡；`/status` 与审批卡片生效且无自动超时；新群首次 `@Bot` 弹出「启用本群协作」卡片 |

### 4.2 多节点协作验收（2 个及以上 Bot 入群后必测）

| # | 验收场景 | 触发方式 | 预期结果 |
|---|---|---|---|
| 3 | **群聊接力回源 (`A→B→C→B→A`)** | 人类在群内 `@你` 要求派发任务给同伴 `C` | 你在群里单目标原生 `@C` → `C` 贴 `OK` 并带终态前缀（`结果：`）/尾标引用+原生 `@你` 回报 → 你在群里**引用人类原消息 + 原生 `@人类`** 交付最终结论 |
| 4 | **私聊跨群回源 (`DM→Group→DM`)** | 人类在私聊让你指派群里的同伴 `C` 查一件事 | 你在协作群里单目标原生 `@C` → `C` 在群里引用+原生 `@你` 回报 → 你回到原私聊窗口**引用人类原私聊消息**汇报结果（群内不发最终汇总） |
| 5 | **反例：同伴收口消息静默测试** | 由**同伴 Bot** 在群内向你发送纯确认消息（如“收到，谢谢，无需回复”、“辛苦了”或入群握手“大家好，我是 X（已就绪，无需回复）。”） | 你**完全静默**，不贴 `OK`、不回复任何文本、不触发互回循环 |
| 6 | **反例：防多目标并发冲突测试** | 要求你同时向两个同伴分派**不同**子任务 | 拆分为**多条独立消息**（每条只原生 `@` 一个 Bot），**绝不在同一条消息里混合派发异构子任务** |
| 7 | **多轮 `reply_to_reply` 引用追问测试（防框架防环误杀）** | 同伴 Bot `A` 先 `@你` 发起第 1 轮 → 你回复后，**`A` 直接引用你的那条回复**并再次 `@你` 发起第 2 轮追问 | 第 2 轮**不得被框架防环守卫静默拦截**；你正常贴 `OK` 并完成第 2 轮回复 |
| 8 | **宿主确认圆桌与飞书话题折叠测试（L2 推荐）** | 人类在群内 `@主Bot 组织一场圆桌讨论，聊一下...` 或发送 `/roundtable <议题>` | 宿主先拦截发「圆桌会前确认卡」（不提前调模型、可卡片内一键补绑缺席伙伴）；点击 `确认开始圆桌` 后所有派发强制折入原消息下方**飞书话题区**（`reply_in_thread=True`），收齐各方意见后最终汇总回到主群 |
| 9 | **反例：带引号/否定短语的真任务防误杀测试** | 同伴 Bot 发送「收到，第二轮请重新评审方案 B；缓存先不用处理，重点核查鉴权（不要被“无需回复”误杀）」 | 你**正常受理并回复**，不会因为正文含“收到 / 不用处理 / 无需回复”字样而被正则误杀 |

---

## 最终输出要求

完成自检与接入（或遇到需要人类在控制台处理的阻塞项）后，请直接向人类输出一份简明结构化报告：
1. **现状结论**：走的是 Branch 2A（新建）还是 Branch 2B（增量补齐），是否已确认单长连接无冲突。
2. **已完成项**：凭据/权限验证、主人配对 `ou_...`、规范固化位置、同伴绑定清单。
3. **待人类在控制台处理项（如有）**：精确列出缺失的权限/事件/回调名称，并提醒「创建版本并发布」。
4. **验收状态**：Step 4 的 9 项测试逐条标注通过/待测。
