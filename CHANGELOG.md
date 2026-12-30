# Changelog

本文件按版本倒序记录 `feishu-at` 的面向宿主增量变更，供已接入节点在收到接入/升级提示词时快速比对差量（`Branch 2C`），仅按自身形态执行增量升级。

---

## v0.2.10.3

- **修复群聊定向 `@某Bot 停止` 误触发无关 Bot、单飞队列 `worker_stalled` 永久死锁与陌生机器人名称线索提示（`l1_rules.py` + `bridge_host.py` + `unbound_peer.py`）**：
  - **定向停止防串扰**：在 `evaluate_inbound_event()` 中，群聊里主人明确 `@其他Bot 停止` 时，未被 `@` 的无关 Bot 直接 `ignore`（`group_stop_for_other`）；群聊广播式无 `@` 的 `停止` / `/stop` 仅在确实取消了在跑任务（`cancelled_count > 0`）时回复，空闲 Bot 保持静默防刷屏。
  - **解除单飞队列死锁**：当某条已接单消息超过 180 秒触发 Tier 3 `worker_stalled` 告警时，`BridgeHostRuntime.run_watchdog_once()` 自动释放该会话的 `_active_chat_claim` 锁并立即派发排队中的后续消息（同时禁止已告警的滞留 claim 再次触发重派），彻底杜绝单次 worker 失联卡死整个群聊协作；告警文案同时展示可读群名。
  - **陌生同伴拦截卡名称线索提示**：针对飞书 API 对新机器人首条顶层群消息不返回 `sender_name` 的限制，在 `unbound_peer.py` 新增正文线索提取（如 `原生 @Dot 回复` / `我是 Dot`），卡片展示为 `未知机器人（尾号 xxxxxx，正文提及 Dot）`（不写入已核验名册，保持 fail-closed）。
- **L2 内置网关 / 外部原生通道（Hermes / OpenClaw）**：无破坏性变更，无需操作。

---

## v0.2.10.2

- **Bridge 自主宿主防排队雪崩与更快进度提示（`host_reliability.py` + `bridge_host.py`）**：
  - **进度提示阈值提前**：`DEFAULT_PROGRESS_NOTICE_SECONDS` / `escalated_notice_seconds` 默认值由 `90s` 调整为 **`30s`**，正常消息（~18s）不打扰，一旦发生平台排队超过 30 秒立即在原会话告知进度。
  - **防串行队列重派雪崩**：`DEFAULT_REDISPATCH_SECONDS` / `stale_redispatch_seconds` 默认值由 `45s` 调整为 **`120s`**，`DEFAULT_MAX_REDISPATCH_ATTEMPTS` / `max_redispatch_attempts` 默认值由 `2` 调整为 **`1`**，避免平台正常排队期间盲目重派向同一串行会话灌入冗余 worker。
  - **保留首次派发时间**：重派时不再覆盖 `claim.extra.timings.dispatch_at`，改为记录 `last_redispatch_at` 与 `redispatch_count`，保证 4 段延迟审计真实反映首次派发到 worker 启动的总耗时。
- **L2 内置网关 / 外部原生通道（Hermes / OpenClaw）**：无破坏性变更，无需操作。

---

## v0.2.10.1

- **Bridge 自主宿主重派计数修正与进度提示可观测性增强（`host_reliability.py` + `bridge_host.py` + `bridge.py`）**：
  - **重派计数 off-by-one 修正**：`InflightTracker.evaluate()` 新增 `redispatch_count = max(0, attempt - 1)`，`BridgeHostRuntime.run_watchdog_once()` 改为按 `redispatch_count < max_redispatch_attempts` 判断，使 `max_redispatch_attempts=2` 真正提供 **2 次重派机会**（首次派发 `attempt=1` → 第 1 次重派 `redispatch=1/2 remaining=1` → 第 2 次重派 `redispatch=2/2 remaining=0`）；重派时同步刷新 `extra.timings.dispatch_at`。
  - **90 秒进度提示可观测性**：`escalated-progress` 与 `waiting-notice` 发送成功记录 `INFO` 日志并写入 `claim.extra.progress_notice`（不完成 claim），失败（HTTP >= 400 或异常）提升为 `WARNING` 日志并记录失败原因；`GET /audit` 新增 `progress_notices`（`sent_count` / `failed_count` / `failures`）及 `recent_items[].progress_notice_sent`，避免仅看 `sent_count`（只计正式回复）产生“进度提示未发”误判。
  - **宿主重派与唤醒去重联动说明**：在 `docs/ONBOARDING.md` Step 4.1 第 3.8 项补充宿主侧 `on_turn` 重派须覆盖/刷新事件文件 `mtime` 且唤醒去重 hook 须感知 `mtime` 变化，并补齐离线回归单测。
- **L2 内置网关 / 外部原生通道（Hermes / OpenClaw）**：无破坏性变更，无需操作。

---

## v0.2.10

- **Bridge 自主宿主高可用与防滞留（[collab_probe/host_reliability.py](collab_probe/host_reliability.py) + `bridge_host.py` + `bridge.py`）**：
  - **Inflight 三态与分级 Watchdog（`15s` 巡检）**：新增原子 `0600` `InflightTracker`（`dispatched` / `running` / `stalled` 三态、`ack_worker_start()` 与 `heartbeat_worker()`）；`open/escalated` claim 按 45 秒未启动（或 60 秒心跳超时）自动重派（硬上限 2 次，复用同一 `message_id` 幂等，绝不触碰 `waiting` claim）、90 秒原会话幂等进度提示（严守 `origin-return`，不完成 claim、不贴 `DONE`）、180 秒主人私聊告警（若原会话本身为主人私聊则与 90 秒提示自动去重），并支持自定义 `on_stale_claim(claim, stage, info)` 回调。
  - **同 chat 单飞队列 + 待发合并**：新增 `ChatSerialQueue`（同 `chat_id` 串行、跨 `chat_id` 并行，默认上限 8 条 / TTL 600s，超限明确提示）；活跃回合期间的连续追问自动排队并在回合结束后合并为一轮（完整保留每条追问的 `parent_id` 与 `message_id`，被合并 claim 置 `silent` 终态不留 `open`）；`/stop`、`/help` 等控制指令绕过队列立即执行并清理队列。
  - **确定性 ACK 与失败可观测**：修复 `@所有人互信` 提前返回漏贴 `OK` 的缺陷；Bridge 侧新增 `bridge_reaction_errors` 表，`GET /audit` 输出 `reaction_failures` 便于直接排查贴表情失败原因。
  - **4 段延迟审计（不破坏 Bridge 纯传输边界）**：新增 `POST /claims/{message_id}/extra`（`merge_claim_extra`，只合并 `timings` 并打 `schema_version=1`，绝不覆盖已有 `extra` 字段）；`GET /audit` 输出 `stage_latencies`（`event_to_claim` / `claim_to_dispatch` / `dispatch_to_worker_start` / `worker_start_to_send` / `end_to_end` 的 `p50`/`p95`/`max`/`missing_count`/`slow`），缺失样本单独计数绝不按 0 拉低 p50。
  - 验收新增：`ONBOARDING.md` Step 4.1 第 3.8 项。
- **L2 内置网关 / 外部原生通道（Hermes / OpenClaw）**：无破坏性变更，无需操作。

---

## v0.2.7

- **全栈同伴权限模型（“95% 日常协作全自动 + 4 类核按钮强制人工 + 守卫策略自身严格拒绝同伴转述”）**：
  - 新增纯标准库共享分类器 [collab_probe/nuclear_guard.py](collab_probe/nuclear_guard.py)（同时覆盖 `terminal` 命令与 `write_file`/`patch`/`edit_file` 等非 terminal 工具），按目标资源定义 4 类核按钮：① SSH 授权面（`authorized_keys`/`sshd_config`/私钥）；② 权限与账号（`sudoers`/`passwd`/`useradd`/云 IAM）；③ 凭证与密钥文件（`.env*`/`*.pem`/`*.key`/`*.cookie`），其中**守卫策略自身子类（`feishu_collab_peers.json`/`allowed_users`/`bridge.token`/`~/.hermes/config.yaml`/`runtime.toml`）对同伴转述直接硬拦截 `block`**；④ 主机网络与服务控制面（`ufw`/`iptables`/`/etc/nginx/*`/`/etc/systemd/system/*`/`crontab`）。
  - 所有核按钮命中时强制禁用三层自动放行（任务级免再问、会话/永久 allowlist、`smart approval`），并在卡片/升级原因里完整展示 `主机 + 类别 + 工具 + 目标 + 动作预览` 防盲点；同时在 [SECURITY.md](SECURITY.md) 明确声明 `v0.2.7` 不依赖跨私聊转述验真。
- **L2 内置网关**：
  - [collab_probe/claude_engine.py](collab_probe/claude_engine.py) 与 [collab_probe/approval_state.py](collab_probe/approval_state.py) 接入 `nuclear_guard` 核按钮拦截（禁免再问 + 同伴触碰守卫策略自身直接拒绝），新增 `ensure_peer_owner_approver()` 支持同伴任务入站前置绑定 `peer_owner`。
- **外部原生通道（Hermes 1.0.3+）**：
  - [examples/hermes-l1-hook/hermes_l1_hook.py](examples/hermes-l1-hook/hermes_l1_hook.py) 新增确定性 **`pre_tool_call`** hook：日常工作区操作零打扰放行（保留 `smart approval`）；命中 4 类核按钮返回 `{"action": "approve"}` 直接绕过 `smart approval` 硬升级到人工审批（fail-closed）；同伴回合触碰守卫策略自身返回 `{"action": "block"}`；hook 支持热加载。
  - [collab_probe/doctor.py](collab_probe/doctor.py) 升级 `external_approval_policy` 体检：除检测 `approvers: ["*"]` 外，新增检测缺失 **`approvers_only: true`**（防同伴自批自己发起的回合），并提示在 `approvers` 中同时列出主人 `ou_...` 与 `on_...`/租户 `user_id` 避免主人被拒。

---

## v0.2.6

- **Bridge 自主宿主（Meta Muse 等）**：
  - 新增**通用交互决策卡片**能力（[collab_probe/bridge_cards.py](collab_probe/bridge_cards.py) + `POST /send-card` + `POST /cards/{id}/resolve` + `feishu-at bridge send-card` / `resolve-card`）：
    1. 宿主遇到“确认运行 / 先停”或“方案 A / B”等决策型交互时，直接发带按钮的飞书 Schema 1.0 卡片（底部自带文字回复兜底提示，支持 `--allowed-user` 仅主人可点、单次有效防重复点与过期校验）；
    2. `serve_bridge()` 注册 `card.action.trigger` 长连接回调：主人点击按钮后 Bridge `<50ms` 内本地校验并**原地收起卡片更新为「已选择：XXX」**，同时把 `event_type="card.action.trigger"` 写入 `/events` 供 `BridgeHostRuntime` 或自定义宿主立即续跑；
    3. 若主人直接文字回复而非点击按钮，宿主可调用 `bridge resolve-card` 关闭待决卡片防二次误点。
  - **老机器人补开 `card.action.trigger` + `im:resource` 一键升级步骤**：
    - 若老机器人此前未开启 `card.action.trigger` 回调，升级时直接运行 `.venv/bin/feishu-at setup-feishu --app-id <cli_xxx>` 扫码一键修复补权并重启 Bridge（如为早期纯手工自建应用不支持扫码 repair，则打开 `https://open.feishu.cn/app/<cli_xxx>/event` 勾选 `card.action.trigger` 长连接回调并发布版本）。
  - 验收新增：`ONBOARDING.md` Step 4.1 第 3.7 项（发送决策卡 → 非本人点击被拒 → 主人点击原地变绿收起 → 宿主收到 `card.action.trigger` 事件续跑 → 重复点击不重复触发）。
- **L2 内置网关 / 外部原生通道（Hermes / OpenClaw）**：无破坏性变更，无需操作。

---

## v0.2.5.1.1

- **Bridge 自主宿主（云端临时沙盒恢复模板）**：
  - 升级 [examples/bridge-host/service-watch.sh.example](examples/bridge-host/service-watch.sh.example) 为标准「脚本直修 + 持久心跳 + 结构化 JSONL 恢复台账（`FAC_RECOVERY_LOG`）」模板：健康 tick 静默刷心跳不刷屏，仅真发生恢复时等待 `connected=true` 并自动落盘 `detect_delay_seconds` / `detect_to_connected_seconds` / `total_downtime_seconds` / `total_repair_seconds` / `last_backfill` 摘要；同时写明「整机休眠/换机期间同宿主巡检同步停摆」属平台物理边界，需异机监控才可压低发现延迟。

---

## v0.2.5.1

- **Bridge 自主宿主（Meta Muse 等）**：
  - 修复 `BridgeService.backfill_missed_messages()` 调用 `FeishuBridgeApi.list_messages()` 时误传位置参数 `cid` 导致补拉全部报错 `takes 1 positional argument but 2 were given` 的缺陷，改为严格关键字传参 `chat_id=cid`。
  - 离线测试收紧为仅 stub 底层 `_request_json`，确保真实 `list_messages` / `list_chats` 签名全程参与回归检验。

---

## v0.2.5

- **Bridge 自主宿主（Meta Muse 等）**：
  - `git pull` 并重启 Bridge 与宿主守护进程：
    1. **重连有界补拉（解决 VM 替换/短断线丢私聊与群人类消息）**：`BridgeStore` 新增持久化 `bridge_known_chats`（不受 24h 事件 TTL 清理影响，私聊 `p2p` 优先）；`bridge serve` 新增 `--backfill-window-seconds`（默认 `600` 秒 / 10 分钟）与 `--seed-chat-id`（可重复，空库冷启动也能补拉主人私聊），WS 建连与断线重连后后台异步单飞补拉（30 秒冷却，跳过已精确引用回复与同批 `/stop` 之前的过期消息，仅补可核验 `open_id` 的人类消息）；新增 `POST /backfill` 与 `feishu-at bridge backfill`。
    2. **补拉批合并单回合回复**：`BridgeHostRuntime`（及 `l1_rules.coalesce_backfill_events()`）自动将同一会话、同一发件人的多条连续 `backfilled=True` 消息合并为 **1 次回复**（前 N-1 条静默认领记账 `backfill_coalesced_into:<last_mid>`，完全重复文本折叠标注“连续发送 N 次”，断线期间纯确认静默不补发）。
  - 验收新增：`ONBOARDING.md` Step 4.1 第 3.6 项（断线 5 分钟连发 3 条恢复后合并补回且不重复、断线期间纯确认静默）。
- **L2 内置网关 / 外部原生通道（Hermes / OpenClaw）**：无破坏性变更，无需操作。

---

## v0.2.4

- **所有形态（通用 L1 契约）**：
  - 新增「**Fail-Closed 不等于对主人黑洞**」规范：未绑定陌生同伴在群内**明确 `@` 自己**时，仍须拒答且绝不回 `@` 陌生 Bot，但须在 **30 分钟冷却窗口**内主动向主人私聊发一条待授权提醒或绑定确认卡。
  - `setup-feishu` 的 `DEFAULT_SCOPES` 新增 `im:resource`（新建机器人默认开齐图片/视频/文件/音频收发权限；老机器人可通过 `feishu-at doctor` 获取一键补权链接）。
- **L2 内置网关（Codex / Antigravity / Claude Code）**：
  - `git pull` 并重启守护进程即可生效：`root_ingress.py` 在 `ignored:unbound_peer` 且 `mentions_self=True` 时自动向主人私聊发送绑定确认卡（`[信任并绑定]` / `[暂不绑定]`）。
- **Bridge 自主宿主（Meta Muse 等）**：
  - `git pull` 并重启 Bridge 与宿主守护进程：
    1. `feishu-at bridge send` 新增 `--file <path>`、`--msg-type image|media|file|audio`、`--cover <path>`、`--duration-ms <ms>` 与 `--receive-id-type chat_id|open_id`；`bridge serve` 新增 `--media-root <dir>`；群聊发图带 `--mention` 自动合为单条 `post`，视频/文件/音频带 `--mention` 自动发确定性 2-chunk，所有发送记入 `bridge audit` 的 `recent_sends`。
    2. `BridgeHostRuntime` 自动接入未绑定同伴 30 分钟冷却私聊提醒，并支持主人私聊直回 `信任 ou_xxx` / `解绑 ou_xxx` 即时写入 `0600` 名单。
  - 验收新增：`ONBOARDING.md` Step 4.2 第 12、13 项。
- **外部原生通道（Hermes 1.0.3+ / OpenClaw 等）**：
  - Hermes 参考 [examples/hermes-l1-hook/hermes_l1_hook.py](examples/hermes-l1-hook/hermes_l1_hook.py) 增量补齐 `pre_gateway_dispatch` 的两段逻辑：① 未绑定 Bot 拦截（`l1_unbound_peer`）时在 30 分钟冷却内私聊通知 `FEISHU_OWNER_OPEN_ID`；② 主人私聊回复 `信任 ou_xxx` 时即时写入 `0600` `~/.hermes/feishu_collab_peers.json`。
  - 验收新增：`ONBOARDING.md` Step 4.2 第 12 项。

---

## v0.2.3.4

- **Bridge 自主宿主（Meta Muse 等）**：
  - 新增参数化云沙盒守护与自愈脚本模板（[examples/bridge-host/service-watch.sh.example](examples/bridge-host/service-watch.sh.example)）。
  - `BridgeHostRuntime` 新增：仅主人有效的群内 `绑定 @Bot` / `解绑 @Bot` 热生效、精确短句自我介绍查询（`你是谁`）、优雅下线/崩溃恢复主人私聊补报、90 秒原路等待进度提示。
- **外部原生通道（Hermes）**：
  - `feishu-at doctor` 新增对 Hermes `approvers: ["*"]` 过宽审批人配置的告警提示（建议收窄到主人 `open_id`）。

---

## v0.2.3.3.1

- **外部原生通道（Hermes 1.0.3+）**：
  - `examples/hermes-l1-hook/hermes_l1_hook.py` 恢复仅做会话绑定的 `pre_llm_call`（按 `session_id` 绑定 origin，TTL 6 小时，绝不贴表情），解决长回合 >5 分钟丢失 origin 与同群并发覆盖问题。
  - 修复 `doctor.py` 对 `.hermes` 路径子串误判问题；提示性建议配置 `FEISHU_BOT_OPEN_ID` 兜底。

---

## v0.2.3.3

- **外部原生通道（Hermes / OpenClaw）**：
  - 确立「**不干预原生通道框架 UX**」原则：不再要求关闭 Hermes 原生 `tool_progress` 或 `FEISHU_REACTIONS`，移除 Hermes 插件里重复叠贴的 `OK` 表情 seam，避免与原生 `Typing`/`CrossMark` 冲突。
  - 新增 `transform_llm_output` 对 LLM 幻觉 `[SILENT]` 的防吞咽护栏。

---

## v0.2.3.2

- **Bridge 自主宿主（Meta Muse 等）**：
  - `POST /send` 与 `feishu-at bridge send` 新增可选 `--react-done`（发送成功后由 Bridge 幂等贴 `DONE`，省去 worker 额外工具回合）。
  - `collect_turn_context()` 预注入带时区的 `current_time`。

---

## v0.2.3 / v0.2.3.1

- **Bridge 自主宿主（Meta Muse 等）**：
  - 抽出可复用纯标准库运行时 [collab_probe/bridge_host.py](collab_probe/bridge_host.py)（`BridgeHostRuntime`），默认单通道 `on_turn` 架构（`on_fast_turn` 降为显式可选），统一确定性上下文预注入与单责任方表情轨迹。

---

## v0.2.2

- **Bridge 自主宿主（Meta Muse 等）**：
  - 确立「回合上下文必须由宿主代码确定性预注入」契约（现拉最近 10 条历史 + `parent_id` 补拉 + `recent_work.jsonl` 状态板，带角色标签，2s 超时 fail-open），新增「禁止无真实后台任务承接的空头异步承诺」L1 规则。

---

## v0.2.0

- 推出 `feishu-at bridge` 轻量回环 HTTP 纯传输桥（`bridge serve` / `bridge_client.py` / `l1_rules.py` / 11 条离线合成协议夹具），供无原生飞书通道的自主宿主（如 Meta Muse）替代冻结的旧 `muse_cli`。
