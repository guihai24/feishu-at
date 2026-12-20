# `examples/hermes-l1-hook` — Hermes 1.0.3+ 最小 L1 接管参考实现

> **适用版本**：Hermes Agent `1.0.3+`（原生飞书 WebSocket 通道）。
> **核心原则（不干预原生体验）**：完全保留 Hermes 原生的 `Typing`/`CrossMark` 表情、原生 `tool_progress` / `show_reasoning` 展示与原生私聊（`p2p`）回复；本片段仅介入跨 Bot 群聊互通必需的最小 seam（`pre_gateway_dispatch` 静默与 origin 捕获、`pre_llm_call` 6 小时 `session_id` 绑定且不贴表情、`transform_llm_output` 群聊单一出口）。

## 核心设计要点

1. **纯确认静默不能走 `pre_llm_call` 返回 `[SILENT]`**：Hermes `gateway/response_filters.py::silence_allowed()` 在人类回合（`reply_expected=True`）会把 `[SILENT]` 替换成可见报错文案。正解是在 **`pre_gateway_dispatch`** 返回 `{"action": "skip", "reason": "l1_closing_ack"}`，在事件进入回合前直接丢弃（零模型调用、零文本、不贴表情）。
2. **群聊原生 `@` + 引用回复防双发（绝不碰私聊、绝不教模型吐 `[SILENT]`）**：
   - 仅在 **群聊（`chat_type == "group"`）** 的 `pre_gateway_dispatch` 记录回源信息并置 `event.reply_expected = False`，私聊（`p2p`）100% 走 Hermes 原生不动；
   - 由 **`pre_llm_call`** 仅将待处理 `chat_id` 的 origin 绑定到 `session_id`（**6 小时 TTL**，解决长回合 >5 分钟丢失与同群并发覆盖问题；**绝不贴任何表情**）；
   - 由 **`transform_llm_output`** 优先按 `session_id` 取出 origin 发 `post`（原生 `@` + 引用 + `uuid5`），**仅在 `code == 0` 时返回 `[SILENT]`**；发送失败一律返回 `None` 保留原文；
   - **安全红线**：严禁在 LLM Skill 或系统提示词里教模型自己输出 `[SILENT]`；若模型误吐 `[SILENT]` 且本轮并未发过消息，`transform_llm_output` 会拒绝静默并返回可见提示。
3. **长引用前缀击穿收口判定**：Hermes 会把被引用消息拼在正文前（含 `your previous message` 与 `cron delivery` 变体及嵌套引用）。判定前先调用 `strip_reply_quote_prefix()` 再判 `is_closing_ack()`。
4. **未绑定陌生同伴主动私聊报批（`v0.2.4`，防静默黑洞）**：`pre_gateway_dispatch` 核对 `FEISHU_COLLAB_PEERS` 与 `0600` `~/.hermes/feishu_collab_peers.json`；未绑定 Bot `@` 自己时仍 fail-closed 丢弃（`l1_unbound_peer`）且绝不回 `@`，但在 30 分钟冷却窗口内主动给 `FEISHU_OWNER_OPEN_ID` 发私聊提醒（附群聊、陌生 Bot ID 与消息摘录），主人直接在私聊回复 `信任 ou_xxx` 即可即时写入白名单生效。
5. **4 类核按钮确定性 `pre_tool_call` 硬升级（`v0.2.7`）**：保留日常工作区协作的 `smart approval` 流畅度，但当任何 `terminal` 或 `write_file`/`patch`/`edit_file` 工具触碰 4 类核按钮资源（SSH 授权面、权限与账号、凭证密钥、主机网络与服务控制面）时，`pre_tool_call` 硬返回 `{"action": "approve"}` 直接绕过 `smart approval` 升人工审批（卡片附带完整主机/工具/目标/动作预览）；若同伴回合企图修改守卫策略自身（`feishu_collab_peers.json`/`config.yaml`/`bridge.token` 等），直接硬返回 `{"action": "block"}`。**务必在 `~/.hermes/config.yaml` 同时开启 `approvals.approvers_only: true` 并在 `approvers` 中列出主人 `ou_...` 与 `on_...`/租户 `user_id`。**

## 最小必要配置（`~/.hermes/config.yaml`）

仅配置跨 Bot 互通必需项，**无需修改 Hermes 原生 `tool_progress` 或 `FEISHU_REACTIONS`**：

```yaml
gateway:
  bot_loop_guard:
    bot_replies_expect_reply: true
    max_hops: 20
    max_events: 40

approvals:
  timeout: 3600              # 避免默认 60s 静默超时 BLOCKED（严禁设为 0）
```

详细接入步骤见 [docs/ONBOARDING.md](../../docs/ONBOARDING.md) Step 2.3「Hermes 必查项」。
