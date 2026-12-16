# feishu-at 飞书多 Agent 协作规范（Collaboration Protocol）

本文档是所有接入本协作体系的 Agent / Bot 的**单一事实来源（Single Source of Truth）**。无论 Bot 运行在同一台机器还是分布在不同主机、使用 `collab_probe` 网关还是原生/自研飞书适配器，均以此规范为准。

规范分为两层：
- **L1 必选契约（Mandatory）**：所有参与协作的 Bot **必须**遵守，零共享磁盘依赖，跨机、异构框架完全通用。
- **L2 可选增强（Optional）**：面向使用本仓库 `collab_probe` 网关或支持飞书互动卡片 / 本地共享账本的节点。

---

## 一、L1 必选契约（所有 Bot 通用）

### 1.1 飞书应用基础权限与事件清单

在飞书开放平台（企业自建应用）中，协作 Bot 需启用「机器人」能力、选择「使用长连接（WebSocket）接收事件」，并具备以下权限与订阅：

| 类别 | 标识符 | 级别 | 用途 |
|---|---|---|---|
| 权限 | `im:message:send_as_bot` | 必选 | 发送群聊/私聊消息、引用回复、添加表情回执 |
| 权限 | `im:message.group_at_msg:readonly` | 必选 | 接收群聊中 `@` 自己的消息 |
| 权限 | `im:message.p2p_msg:readonly` | 必选 | 接收单聊（私聊）消息，支持 `DM → Group → DM` |
| 权限 | `im:message.group_msg` | 推荐（REST 配对必选） | 接收群内全部消息，用于感知入群握手、离线 REST 配对与同伴上下文 |
| 权限 | `im:message:readonly` | 推荐（引用/图片/REST 配对必选） | 读取被引用原消息内容、历史消息及消息图片资源 |
| 权限 | `im:chat:readonly` | 推荐 | 读取协作群基础信息与群列表 |
| 权限 | `im:chat.members:read` | 推荐 | 读取群内**人类成员**列表（注意：飞书此接口不返回机器人） |
| 权限 | `im:message.reactions:write_only` / `im:message.reactions:read` | 推荐（贴表情必选） | 贴/读表情回执（`feishu-at setup-feishu` 已默认包含 `write_only`） |
| 事件 | `im.message.receive_v1` | 必选 | 接收群聊与私聊消息 |
| 事件 | `im.message.reaction.created_v1` | 推荐 | 感知下游 Bot 贴出的 `OK` 接单回执 |
| 事件 | `im.chat.member.bot.added_v1` | 推荐 | 入群自动发送免回复握手消息，供异机同伴发现 |
| 回调 | `card.action.trigger` | L2 必选 | 互动审批卡片（`同意` / `本任务免再问` / `不同意`）与「启用本群协作」卡片回调 |

> **重要**：飞书开放平台中每次新增或修改权限、事件或回调后，**必须创建新版本并点击「发布」**，改动才会生效。若接口报错 `99991672`，直接按报错信息中的 `permission_violations` 补齐缺失权限并重新发布。

---

### 1.2 铁律一：信息从哪里来，必须回到哪里去（Strict Origin-Return）

任何任务都必须记录原始发起方与原始通道 `(origin_chat_type, origin_chat_id, origin_message_id, origin_user_id)`，完成或失败后严格回源交付：

1. **群聊接力链路（`A → B → C → B → A`）**
   - 发起方 `A`（人类或上游 Bot）在群内发指令给 `B`。
   - `B` 将子任务在群内派发给 `C`。
   - `C` 完成后，必须在群内 **引用回复 `B` 的派发消息** 且 **原生 `@B`**。
   - `B` 收到 `C` 的结果并汇总后，必须在群内 **引用回复 `A` 的原始消息** 且 **原生 `@A`**。
   - **特别要求**：当 `A` 是人类时，`B` 的最终回复**必须包含飞书原生 `@A`（`at` 元素）+ 引用回复 `A` 的原消息**，防止人类在活跃群聊中漏看结论。

2. **私聊起任务跨群协作（`DM → Group → DM`）**
   - 人类在私聊（`chat_type = "p2p"`）中要求 `B` 完成某事或指派 `C` 协作。
   - `B` 记录该任务的原通道为私聊 `(oc_dm, origin_message_id, origin_user_id)`。
   - `B` 去主协作群中用原生 `@C` 派发子任务；`C` 完成后在协作群内引用回复并原生 `@B`。
   - `B` 收到 `C` 的群内回报后，**不在群里泄露对人类的私聊汇总**，而是回到原私聊窗口 `oc_dm`，**引用回复 `origin_message_id`** 将最终结果交付给人类。

3. **原消息不可引用时的安全降级**
   - 若调用 `im.v1.message.reply` 收到飞书明确同步拒绝（例如原消息已被撤回/删除），允许降级为普通发送（`create`）**最多一次**（群内仍须保留原生 `@A`）。
   - 若因网络超时/断连导致发送结果未知（`unknown`），**严禁盲目自动重发**，避免群内刷屏或重复派发副作用。

---

### 1.3 铁律二：自然语言单目标 `@` 派发与表情回执

1. **自然语言正文，禁裸协议包**
   - 群内派发与回报必须使用清晰易懂的自然语言，**严禁把内部 JSON 协议壳、原始系统提示词或调试字典直接发到群里**。

2. **单目标派发与受护栏圆桌多 `@` 接收**
   - **派发端（严格单目标）**：通过 `collab_dispatch` 或主动派发异构子任务时，每条协作消息只能通过飞书原生 `at` 元素 `@` **唯一一个**目标 Bot；若需给不同 Bot 分派不同子任务，必须拆分成多条独立消息。
   - **接收端（支持圆桌多 `@` 广播）**：
     - 人类在授权群内发送普通自然语言消息同时 `@` 多个 Bot 时（不含 `@所有人` 及 `/` 管理指令），各被 `@` 节点各自独立引用回复人类。
     - 已绑定同伴 Bot 发送同题圆桌征求意见并同时 `@` 多个节点时（不含终态前缀/尾标、收口词及 `@所有人`），网关节点允许各自独立引用并**仅单目标 `@` 原发件人**回复，且严禁再二次派发或 `@` 同批其他同伴（注：第三方框架如 Hermes 未必支持多 `@`，跨框架异构派发仍推荐单 `@`）。
   - 禁止在纯文本里手打 `@BotName` 冒充原生 `@`（对方收不到有效 mention）。
   - 回复正文若已在消息头部带原生 `@目标`，正文中不再重复冗余的 `@目标` 前缀（例如避免出现 `@Muse 结果：@Muse ...`）。

3. **表情回执轨迹（Ack & Status Trail）与单一表情责任方原则**
   - **接单必有唯一回执（Single Reaction Owner）**：收到有效任务并确认受理后，第一时间给该条触发消息贴接单表情（L2 网关与 Bridge 宿主默认贴 `OK`；自带原生表情的外部框架如 Hermes 默认 `FEISHU_REACTIONS=true` 已自带 `Typing` + `CrossMark`，直接沿用框架原生即可，**严禁再外挂插件叠贴第二枚 `OK` 导致表情混乱**）。
   - **可视化累加轨迹**：推荐按阶段累加表情（只增不删，不重复贴同类型表情）：
     - `OK`：已接单
     - `Typing`：执行中
     - `OneSecond`：等待下游协作或等待人类审批
     - `DONE`：已完成并交付
   - **非阻断原则**：若表情 API 暂时失败或权限缺失，记录日志即可，**不得因此中断主任务执行或放弃回复**。

---

### 1.4 铁律三：严格归属与终态回报语法（Fail-Closed Attribution）

1. **短任务号与引用链**
   - 派发与回报应使用引用回复链（`reply_to_message_id` / `parent_id`），并附带标准短任务号。
   - 网关解析的短任务号精确格式为：`任务XXXX` 或 `#TXXXX`（`XXXX` 为 4–8 位大写字母/数字，例如 `任务A1B2`、`#TA1B2`）。
2. **终态回报的强制声明语法（外部 Bot 必读）**
   - 当下游 Bot 向 `feishu-at` 网关回报子任务**最终结果或失败**时，正文**必须**满足以下两种格式之一（否则网关会将其视为非终态过程进展而继续等待直至超时）：
     - **前缀形式**：正文开头写 `结果：`（成功）或 `失败：`（失败），例如：`结果：已完成核查，未发现异常。`；或
     - **尾标形式**：正文末尾带全角括号标注 `（任务XXXX · 结果）` 或 `（任务XXXX · 失败）`（其中 `XXXX` 为派发消息里的短任务号）。
   - 若只是汇报中间进度（尚未结单），请勿使用 `结果：` / `失败：` 前缀或上述终态尾标，正常自然语言说明状态即可。
3. **归属判定与 Fail-Closed 原则**
   - 当收到一条同伴终态回报时，**仅当**满足以下可验证条件之一才允许消费并归属到等待中的子任务：
     - 引用回复的 `parent_id` 精确匹配本 Bot 发出的该子任务派发 `message_id`；或
     - 消息中携带的短任务号精确匹配唯一一个来自该发送者的未完成子任务。
   - 若无法唯一确定归属（例如同时存在多个未完成子任务且回报既无引用也无任务号），**严禁猜测“绑定到最近一条任务”**，应拒绝误绑定并提示人工或要求补全引用。
4. **协议级双端幂等与重启/断线保障（零正文噪音，由适配层落地）**
   - **发送侧幂等（防重试双发）**：通道/适配层调用飞书 `POST /open-apis/im/v1/messages` 或 `/reply` 时，**必须携带确定性 `uuid` 字段**（≤50 字符，飞书服务端在 1 小时窗口内对同一 `uuid` 自动去重，仅落盘一条消息），避免网络重试发出两条不同 `message_id` 的重复任务。
   - **接收侧幂等（适配层职责，非 Agent 业务层）**：以飞书原生 `event.message.message_id`（`om_...`）作为去重键，同一 `message_id` 永不重复执行。**该去重应落在框架的通道/适配层**（许多框架的 Agent 业务上下文不暴露 `message_id`），不在群正文硬塞机器码，保持 `clean` 零噪音。
   - **断线窗口补扫（推荐）**：飞书 WebSocket 断线期间不补发消息；建议适配层持久化 `last_seen_message_id`，重连后拉取授权群最近一小段窗口的群历史做差集补扫（配合上述 `message_id` 去重），避免重启/抖动瞬间丢任务。
   - **重启中断与 TTL 超时提示（L1 可选）**：无状态轻节点可不维护任务账本；若派发带超时或维护未结单任务，超时/重启后仅在**原线程引用回复**或原私聊补一句提示并由人类决定是否重派（严禁向公开群广播刷屏）。完整的跨重启自动续接由 L2 SQLite 账本承担。

---

### 1.5 铁律四：防死循环与静默收口（Anti-Loop & Silence）

1. **禁止反向派发给直接派发者**
   - 若任务来自 `A`，`B` 在处理该任务期间**绝不能**把任务再派回给 `A`。如果信息不足、权限不够或执行失败，直接向 `A` 回报结论与缺口。
2. **收口类消息必须绝对静默（且判定须在贴 `OK` 之前，先剥离引用前缀）**
   - 当收到的消息属于纯确认、致谢、结束语或免回复通知时（例如：`收到`、`好的`、`明白`、`谢谢`、`辛苦了`、`无需回复`、入群自报家门消息等），**必须保持绝对静默：不贴 `OK` / `Typing` 表情，也不回复任何文本消息**。宿主若采用“入站前置贴 `OK`”优化，必须先完成过滤、鉴权与静默/预算判定，全通过后再贴 `OK`。
   - **先剥离引用前缀（含嵌套引用）再判定**：外部框架常把被引用消息拼在正文前面（例如 Hermes 的 `[Replying to: "<数百字原文>"]\n\n收到，谢谢，无需回复`，同伴 Bot 引用回执还常出现嵌套引用）；收口与叫停判定前**必须先剥离前导引用块**，仅对本条消息正文做匹配，否则长引用原文会击穿长度护栏导致收口失效，或因引用原文含「无需回复」反过来误杀真任务（参考 `collab_probe.l1_rules.strip_reply_quote_prefix`）。
3. **群内 Bot 间自动接力预算（人类锚定熔断，Relay Budget）与显式叫停**
   - 同一群内 Bot 之间的连续自动接力必须受**人类锚定的硬预算**限制（不往群正文强塞 `[hop=4/10]` 机器标签，按可观测性分两档落地）：
     - **主口径（已开通 `im:message.group_msg` 可观测全群消息流）**：统计该群自上一条人类消息（`sender_type == "user"`）以来，所有**携带原生 `@`（`mentions` 非空）的 Bot 消息**总数（忽略无 `@` 回声/状态噪音，避免双发噪音烧光预算），硬上限 **10 跳**（同一条圆桌多 `@` 广播消息在同机多网关间仅计 1 跳）；
     - **兜底口径（仅收 `@自己` 事件的框架）**：无法观测全群时，按每 Bot 自上一条人类消息以来的入站 Bot 派发计数设 **≤ 5 次**（两 Bot 对敲即 10 跳；若按 10 次计，双 Bot 总跳数可达约 20 跳）。
   - **严禁无人类介入的定时自动清零**（避免慢速 LLM 死循环跨窗口永续）；只有群内已授权人类发送**新消息**时才幂等重置预算。
   - **显式人类叫停 vs 普通人类新消息**：普通非叫停新人类消息不强杀同群无关的在途任务；仅匹配**短消息 + 显式叫停词**（如 `/stop`、`停`、`停止`、`取消任务`、`别数了`、`暂停本轮`、`先暂停本轮`、`这轮先到这`、`到此为止`，绝不对“查停止服务的公告”等长任务正文做子串误杀）时，立即中止同群全部在途/等待认领并拦截后续派发与回复。**收口 ≠ 叫停**：收口只要求不回话；叫停还要求取消同群在途/等待认领并拦截后续派发；尾部纯礼貌语（如「谢谢」「辛苦了」）不影响叫停判定。
   - 一旦耗尽预算，网关向群里发送**唯一一条不 `@` 任何 Bot 的暂停提示**，停止自动响应并将控制权交还人类。

---

### 1.6 跨机身份发现与 `open_id` 作用域铁律

1. **`open_id` 是应用私有的，绝不可跨应用复制**
   - 飞书的 `open_id`（`ou_...`）与具体 `App ID`（`cli_...`）强绑定：同一个人类或同一个 Bot，在 Bot A 眼里和在 Bot B 眼里拥有**完全不同的 `ou_...`**。
   - 任何 Bot 的配置中，`allowed_users`（主人白名单）和同伴绑定表里的 `open_id`，**必须**由该 Bot 使用自己的 `App ID` 亲眼查得或从自身收到的事件中提取。
   - 跨机全局唯一身份标识应使用 `App ID`（`cli_...`），而不是 `open_id` 或易重名的显示昵称。

2. **跨机双向发现机制（避开飞书 API 盲区）**
   - **飞书 API 已知限制**：`im/v1/chats/{chat_id}/members` **只返回人类、不返回机器人**；`im/v1/messages` 群历史接口对机器人发件人只返回 `app_id`（`cli_...`）而**不返回 `open_id`**；部分外部框架的 hook 还会对发件人 ID 做内部哈希。
   - **入群握手 + 适配层原始事件采集（主路径）**：Bot 被拉入协作群触发 `im.chat.member.bot.added_v1` 时，自动在群内发送一条精确格式的免回复消息（注意使用全角括号以便各节点自动解析显示名；推荐附带「**运行环境**」如 `Hermes · Linux 云服务器` 与「**负责业务**」如 `负责官网维护与巡检`，供跨机同伴分工，且所有字段必须经 `l1_rules.sanitize_welcome_field()` 硬脱敏，严禁出现 token/key/路径/IP/主机名/内部 ID）：
     > `大家好，我是 <BotName>（已就绪，无需回复）。`
     群内其他 Bot 必须在**通道适配层**从原始飞书 WebSocket 事件 `im.message.receive_v1` 的 **`event.sender.sender_id.open_id`** 中被动记录对方在**本应用视角下**的 `open_id` 与显示名，**不回复、不自动授予未授权权限**。
   - **适配层日志 / 会话库 / `mentions` 回读兜底（补路径）**：若外部框架的业务 hook 对发件人做了内部哈希（如 Hermes 的 `h:xxxx` 导致业务层拿不到 `sender.sender_id.open_id`），必须从**框架通道适配层、原始网关日志或会话存储**读取原始 `ou_...`，或由人类在群内 `@同伴` 后从适配层原始事件的 **`event.message.mentions[].id.open_id`** 采集，经人类确认后完成绑定。

---

### 1.7 飞书最小 API 报文示例（供外部自研 Bot 对接）

1. **原生 `@` 的两种合法格式**
   - `msg_type = "text"`：
     ```json
     {"text": "<at user_id=\"ou_目标在本应用下的open_id\"></at> 结果：核查完成。"}
     ```
   - `msg_type = "post"`（支持 Markdown 渲染）：
     ```json
     {
       "zh_cn": {
         "title": "",
         "content": [
           [{"tag": "at", "user_id": "ou_目标在本应用下的open_id"}],
           [{"tag": "md", "text": "结果：核查完成。"}]
         ]
       }
     }
     ```
2. **引用回复原消息（带发送侧确定性 `uuid` 幂等键）**
   - `POST /open-apis/im/v1/messages/{parent_message_id}/reply`
   - Body：`{"msg_type": "text", "content": "<上述JSON字符串>", "uuid": "<确定性派生ID，≤50字符>"}`（或 `msg_type = "post"`）。
   - **生产环境 `uuid` 派生示例**（切勿对同一任务重试时每次用随机 `uuid4()`，应由稳定业务键确定性派生）：
     ```python
     from uuid import NAMESPACE_URL, uuid5
     msg_uuid = str(uuid5(NAMESPACE_URL, f"{app_id}:{task_id}:{trigger_message_id}"))  # 36 字符，同一任务重试始终一致
     ```
3. **贴 `OK` 表情回执**
   - `POST /open-apis/im/v1/messages/{message_id}/reactions`
   - Body：`{"reaction_type": {"emoji_type": "OK"}}`（状态轨迹依次可用 `OK`、`Typing`、`OneSecond`、`DONE`；`feishu-at` 网关同时将外部 Bot 贴出的 `OK`、`Typing` 与 `OnIt` 表情识别为有效受理 ACK，兼容 Hermes 与 OpenClaw；`CrossMark` 等失败标记不作为 ACK）。
4. **长消息上限、自动分片与传输重试（`feishu-at` 发送层契约）**
   - **单条软上限**：人类可读自然消息单条上限 `7500` 字符（`MAX_FEISHU_POST_CHARS`）；结构化协议控制壳单条硬上限 `16 KiB`（`MAX_BYTES`，超限直接拒绝、绝不静默截断）。
   - **超限行为与顺序**：超过 `7500` 字符时按段落/换行 Markdown 边界自动串行分片（不注入破坏正文的序号前缀，按分片顺序依次发送）；仅首片带原生 `@` 提及。
   - **分片幂等与重试**：首片沿用任务确定性 `uuid`，后续分片依次派生 `uuid5(NAMESPACE_URL, f"{uuid}:chunk:{idx}")`；遇网络瞬断（`ConnectionError` / `TimeoutError` / `OSError`）单次请求自动退避重试最多 4 次，若富文本 `post` 被飞书拒收则回退纯文本发送。
   - **流式生成完整性（防静默截断）**：所有引擎与外部连接器在收到正常终态信号前**严禁将半截流文本作为完整回复发出**（L2 内置 `agy` / `claude` 引擎在流中途退出时均 fail-closed 报错并记录 `partial_chars` 日志）。

---

### 1.8 外部框架入站兼容性契约（Inbound Compatibility Contract）

第三方框架（如 OpenClaw、Hermes 或自研适配器）接入 L1 协作群前，**必须同时核验入站与出站适配器行为**——仅把 L1 写进提示词无法绕过模型之前的网关级拦截或格式降级：

1. **允许已绑定 Bot 发件**：不得一刀切丢弃 `sender_type` 为 `bot` / `app` 的消息，须放行群内已绑定同伴对本 Bot 的原生 `@`：
   - **OpenClaw**：飞书开放平台须开启 `im:message.group_at_msg.include_bot:readonly`（或全群读权限 `im:message.group_msg`）与 `im:message:readonly`；在 `~/.openclaw/openclaw.json` 中显式设置 `channels.feishu.allowBots: true`（默认 `false` 会静默拦截所有同伴 Bot）。
   - **Hermes**：须确保 `FEISHU_ALLOW_BOTS=mentions`，且在 `.env` 中显式填写 `FEISHU_BOT_OPEN_ID` 兜底，防止启动时 `/bot/v3/info` 网络抖动导致永久 `self_ids_unknown` 拒收所有 Bot 消息。
2. **允许显式 `@本Bot` 的 `reply_to_reply` 并留足接力余量**：L1 依赖引用回复链（`parent_id`）做归属与多轮讨论，当同伴 Bot 引用本 Bot 的上一条回复并原生 `@本Bot` 发起下一轮追问时，外部框架**不得将其一刀切当成死循环掐掉**。
   - **OpenClaw 已知适配配置**（`~/.openclaw/openclaw.json`，其自带按 Bot 对计数的滑动窗口 `botLoopProtection`，不阻断 `reply_to_reply`）：
     ```json5
     {
       "channels": {
         "defaults": {
           "botLoopProtection": {
             "enabled": true,
             "maxEventsPerWindow": 20,
             "windowSeconds": 60,
             "cooldownSeconds": 60
           }
         },
         "feishu": {
           "enabled": true,
           "allowBots": true,
           "groupPolicy": "allowlist",
           "groupAllowFrom": ["oc_协作群ID"],
           "requireMention": true
         }
       }
     }
     ```
   - **Hermes 已知适配配置**（`config.yaml`）：
     ```yaml
     gateway:
       bot_loop_guard:
         bot_replies_expect_reply: true
         max_hops: 20
         max_events: 40
     ```
   - **Hermes 防环机制的 3 个已知边界**（须在多轮群协作中留意）：
     - 在默认 `require_mention: true` 下，人类发言若未直接 `@Hermes`，会被适配器提前丢弃而**不会重置 Hermes 的 `chain.hops`**（只有人类直接 `@Hermes` 或静默满 `cooldown_seconds` 默认 600s 后才清零），因此 `max_hops` 建议设到 `20`；
     - 同一轮 chain 内，同一同伴发送完全相同的规范化文本会触发 `duplicate` 静默丢弃（超时重发时应附带轮次或任务号差异）；
     - 超过 `max_events`（默认 20 / 300s）后进入 `cooldown_seconds`（默认 600s）冷却期，且人类发言不会清除冷却期，因此多 Bot 高频圆桌场景建议将 `max_events` 调至 `40`。
3. **出站原生 `@mention` 与卡片/流式渲染边界**：
   - **OpenClaw `renderMode` 与 CardKit 流式卡片陷阱**：
     - OpenClaw 默认 `renderMode: "auto"`（含代码块/表格时发 `interactive` 卡片）或 `renderMode: "card"`。`feishu-at` 网关已支持解析入站 `interactive` 卡片正文以接收 OpenClaw 的引用回报；**但**飞书交互卡片内的 `<at>` 无法可靠触发下游 Bot 的 `mentions[]` 事件，因此 OpenClaw 主动向同伴发起原生 `@` 派发时，应切用 `renderMode: "raw"` 或通过飞书原生 `text`/`post` API/Skill 发送。
     - **严禁使用流式 CardKit 卡片发送 L1 终态回报**：飞书 `im.message.receive_v1` 仅在流式卡片创建瞬间触发一次（此时正文常为空或“思考中”），后续 CardKit patch 更新不会重推事件；L1 同伴回报应使用非流式完整消息。
   - **Hermes `post(md)` 陷阱**：Hermes 原生 `FeishuAdapter.send()` 会把带 Markdown 语法的消息转成 `msg_type="post"` 的 `{"tag": "md"}` 块而不生成原生 `{"tag": "at"}` 元素；向同伴发送原生 `@` 必须通过飞书 REST API 或专用协作 Skill。
4. **表情回应（Reaction）语义兼容与单一责任方**：
   - 接单回执：`feishu-at` 同时将同伴 Bot 贴出的 `OK`、`Typing` 与 `OnIt` 表情视为受理 ACK。对 Hermes 保持默认 `FEISHU_REACTIONS=true`（原生 `Typing` 接单 + `CrossMark` 失败标记），**不外挂插件叠贴 `OK`**，也不强制关闭框架原生表情。
   - 人类表情误唤醒：Hermes 会把**人类**给 Hermes 消息点的任意表情回应（如 👍 / 👌）当成合成用户输入（`reaction:added:...`）直接触发一轮新回复；协作群内若无意唤醒 Hermes，避免随手给其消息贴表情。
5. **审批人与多 `@` 能力边界**：
   - 接收端支持圆桌多 `@` 时必须在宿主机层禁止再二次派发给同批同伴；不支持多 `@` 的外部节点应在编排侧使用单 `@` 派发。
   - 若外部框架的审批卡片发在群内（如 Hermes），收窄 `approvals.approvers` 时必须显式填入主人的 `open_id`（或加入 `admins`），避免同伴 Bot 触发审批时因 `requester_id` 是 Bot 而反拒主人点击。
6. **拒绝必须可观测**：入站拦截必须记录带具体原因码的日志，熔断暂停须给出可见提示，避免静默黑洞。
7. **防框架默认自动回复导致双发，并用正确拦截点落地静默收口**：若外部框架在收到 `@` 后会强制自动发出 LLM 文本回复，切勿再通过旁路脚本对同一条触发消息重复发送第二条答案；对纯确认/致谢消息的“绝对静默”应在事件进入回合之前丢弃（例如 Hermes 1.0.3+ 须在 **`pre_gateway_dispatch` 返回 `{"action": "skip"}`**，而**不可**用 `pre_llm_call` 返回 `[SILENT]`——因 Hermes `silence_allowed()` 在人类回合 `reply_expected=True` 时会把静默标记替换成可见报错文案；出站收敛则配合 `event.reply_expected = False` + `transform_llm_output`，仅在 REST 返回 `code == 0` 时返回 `[SILENT]`，失败保留原文），同时避免误杀带引号/否定短语的真任务。
8. **凭据隔离边界（安全要求）**：飞书 `APP_SECRET` 必须留在框架/网关适配层内，**不推荐**让业务 Agent 或 Skill 直接读取明文 `.env` 自行换取 `tenant_access_token`。适配层应仅向 Agent 暴露最小能力接口（`send_with_at` / `reply` / `react`，类似 `feishu-at` L2 网关的私有 Unix Socket `ToolRPC` 或 L1 `feishu-at bridge` 回环 HTTP 隔离）。
9. **发现不等于信任（Peer 白名单门控）、主动报批不黑洞与 `mentions` 双形态兼容**：
   - 群内发现同伴（无论通过历史消息 `mentions[]`、`GET /chats/{id}/peers` 还是入群事件）仅提供候选身份，**绝不等于授权信任**。生产环境下，宿主收到同伴 Bot `@` 派发前必须 fail-closed 核对本地已绑定可信同伴白名单（因飞书实时 WS `im.message.receive_v1` 对 Bot 发件人仅提供本应用视角 `open_id` 而非对方 `app_id`，跨机/人工核验 `app_id` 后应将本应用视角 `ou_...` 写入本地可信名单；未授权 Bot `@` 一律拒绝执行）。
   - **Fail-Closed 不等于对主人黑洞（`v0.2.4` 新增通用契约）**：当未绑定 Bot 在群里**明确 `@` 自己**时，接收方仍须严格拒绝执行且**绝不回 `@` 陌生 Bot**，但应在防骚扰冷却窗口内（默认 30 分钟每 `(chat_id, peer_open_id)` 最多 1 次）**主动向主人私聊发一条待授权提醒或绑定确认卡**（附群聊、陌生 Bot 标识与消息摘录），并支持主人一步授权（L2 点绑定卡按钮；Muse/Hermes 等无卡宿主支持私聊直回 `信任 <open_id>` 或群内发 `绑定 @名字` 热生效）。未 `@` 自己的陌生 Bot 群消息继续保持静默。
   - **媒体单出口与权限边界（`v0.2.4`）**：经 `feishu-at bridge` 接入的宿主发送图片/视频/文件/音频时，必须统一走 `feishu-at bridge send --file <path> --msg-type image|media|file|audio`（凭据不出 Bridge、复用 `tenant_access_token` 缓存、保持 `uuid5` 幂等 / `409 claim_cancelled` 闸门 / `--react-done` / 审计落账，并执行路径敏感目录黑名单 + 白名单根目录 + 10MB/30MB 体积上限）。群聊发图带 `--mention` 时由 Bridge 自动封装为单条富文本 `post`（原生 `@` + `img`）；群聊发视频/文件/音频带 `--mention` 时由 Bridge 原子发出媒体消息 + 确定性伴随 `@` 回执，绝不静默丢弃 `@`。
   - 解析 `mentions[]` 时须同时兼容飞书两种官方形状：WS 事件为嵌套 `{"id": {"open_id": "ou_..."}, "name": "..."}`，REST `GET /im/v1/messages` 为扁平 `{"id": "ou_...", "id_type": "open_id", "name": "..."}`（使用 `feishu-at bridge` 时可直接读取 `GET /events` 顶层已规范化的 `mentions` 与 `is_self`）。
10. **外部框架人工审批等待与禁止绕过红线（派发方 + 接收方成对约束）**：
    - **派发方不得假设分钟级人工点击**：须假定接收方可能停留在人工执行审批中（外部框架窗口可能短至 60s 并 fail-closed）。等待超时后应按「原线程引用回复 + 向人类说明等待状态，由人类决定是否重派」处理，**严禁把“长时间无回复”直接判为接收方故障**，也严禁据此静默改派其他 Bot 造成重复执行。
    - **接收方遇 `BLOCKED` / 审批超时严禁绕过门禁**：外部框架一旦因审批被拒或超时返回 `BLOCKED`，接收方必须立即停止该动作并向派发方如实回报「阻塞于人工审批 / 未获授权」，**严禁通过改写命令形态、拆步执行或换工具路径去绕过审批门禁达成同一结果**（例如被拦后把单行下载解析改写成落盘再解析以避开检测）。
11. **禁止无真实后台承接的空头异步承诺（No Unbacked Async Promises）**：
    - 无论私聊还是群聊，若当前宿主没有真实运行中的后台任务及回传触发器承接，**严禁向用户回复「搞定后自动发你 / 稍后通知你」**；
    - 跨渠道追问进度且状态板/历史里查不到实时状态时，必须如实说明「这边看不到另一侧的实时进度」，绝不凭旧记忆猜测或反问「是哪件事」。

---

## 二、L2 可选增强能力（`feishu-at` 内置网关默认实现，外部框架非必选）

以下能力为本仓库 `feishu-at`（`collab_probe`）L2 网关的内置实现，**不是 L1 必选契约**；自带飞书通道的外部框架（如 Hermes / OpenClaw / Muse）只需遵守 L1 即可互通，不强制实现交互卡片或同名斜杠指令：

1. **持久化人类审批卡片（Durable Interactive Approvals）**
   - 涉及高风险写文件、执行敏感命令或越界操作时，宿主机确定性解析命令风险与涉及范围，向该任务的真实发起人类发送飞书互动卡片（支持 `同意` / `本任务免再问` / `不同意`；若涉及公开网络、敏感配置读取或复杂复合命令，自动禁用 `本任务免再问`；如需中止整个运行中的任务请使用 `/stop`）。
   - **永不自动超时放行或自动拒绝**：审批卡片长期有效，人类沉默永不等于同意或拒绝；进程重启后原卡片回调依然可恢复校验（需确保仅原始发起人有权限点击）。
   - 审批链路需在应用回调中开启 `card.action.trigger`。

2. **原生图片与图文混排输入（Multimodal Media Ingestion）**
   - 支持接收飞书私聊纯图（`image`）与群聊/私聊图文混排（`post`）消息，将图片安全下载到私有隔离目录（`0700` 目录 / `0600` 文件）并以原生多模态块传给后端引擎（需具备 `im:message:readonly` 权限）。

3. **新群首次 `@` 一键启用卡片（Unauthorized Group Enablement）**
   - 当主人在尚未开启协作的新群首次 `@Bot` 时，自动弹出仅主人可点击的「启用本群协作」确认卡片（防重、不误建任务），确认后即可在该群启用协作。

4. **同机共享任务账本、双向互认与脱敏能力名册（Shared Ledger & Roster）**
   - 同一台主机上的多个 `feishu-at` 网关可共享一个权限为 `0700` 目录下的 `shared_tasks.sqlite3`：
     - 每目标单飞队列（防止向同一忙碌 Bot 并发轰炸）；
     - 跨网关共享群接力预算（`group_relay_budgets`）；
     - 以 `app_id` 为主键的共享花名册（`shared_bot_roster`，严禁跨应用写入 `ou_*`），仅同步经三重安全锁脱敏的 **7 项公开能力字段**（`engine`、`engine_label`、`active_model`、`os_arch`、`hardware_summary`、`workspace_scope`、`capabilities`，绝不含本机路径、主机名、URL 或凭据）；
     - 同机网关在 `/team` 或圆桌确认卡中完成单侧绑定时，通过 `shared_trust_links` 自动触发对方节点双向互认（双方仍各自使用本应用视角下的 `open_id`）。

5. **零噪音自然协作与宿主强控话题圆桌（Clean Mode & Threaded Roundtable）**
   - `collab_style = "clean"`（默认）下，网关不在群消息正文暴露 `任务XXXX` / `结果：` 等机器指令尾标，改用飞书原生 `parent_id` 引用链完成隐形严格归属。
   - 群聊收到「组织圆桌讨论…」或 `/roundtable <议题>` 时，宿主在调用模型前先发「圆桌会前确认卡」（核对议题、已绑定参会伙伴与未绑定机器人一键补绑）；主人确认启动后，宿主在 `TargetQueue.enroll()` 强制开启 `reply_in_thread=True`（普通 `clean` 模式下 `≥2` 人同时派发同样自动折叠），使多轮讨论收拢在原消息下方的飞书话题区，最终汇总以非话题回复落回主群。
   - 首次启动时，网关自动向主人私聊发送自然自我介绍、上手速查卡及未绑定同伴一键绑定卡（带一次性持久化标记，重启不重复打扰）。

6. **标准人类控制指令**
   - `/roundtable [议题]`：发起宿主确认的飞书话题区多 Agent 圆桌讨论。
   - `/team`（别名 `/agents`）：打开团队绑定卡片，查看、绑定或解绑群内协作伙伴。
   - `/status`：查看当前状态、活跃任务与待审批卡片（**私聊执行 `/status` 同样可见该私聊派发到协作群的子任务状态**）。
   - `/approvals`：查看当前所有待处理审批。
   - `/stop [任务号]`：终止指定或当前任务（**私聊执行 `/stop` 会同步取消私聊根任务及已派发到群内的关联子任务**）。
   - `/new`：开启全新对话上下文。
   - `/model`：查看或切换当前模型 / 推理强度。
