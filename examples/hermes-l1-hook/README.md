# `examples/hermes-l1-hook` — Hermes 1.0.3+ 最小 L1 接管参考实现

> **适用版本**：Hermes Agent `1.0.3+`（原生飞书 WebSocket 通道）。本目录仅作脱敏参考片段，不与 `feishu-at` 核心运行时耦合。

## 解决哪三个真实坑

1. **纯确认静默不能走 `pre_llm_call` 返回 `[SILENT]`**：Hermes `gateway/response_filters.py::silence_allowed()` 在人类回合（`reply_expected=True`）会把 `[SILENT]` 替换成可见报错文案。正解是在 **`pre_gateway_dispatch`** 返回 `{"action": "skip", "reason": "l1_closing_ack"}`，在事件进入回合前直接丢弃（零模型调用、零文本、不贴表情）。
2. **原生 `@` + 引用回复导致双发**：Hermes 原生回复走 `post(md)` 不含原生 `{"tag": "at"}`，旁路发 REST 会产生两条消息。正解是在 `pre_gateway_dispatch` 记录回源信息并置 **`event.reply_expected = False`**，再由 **`transform_llm_output`** 统一发 `post`（原生 `@` + 引用 + `uuid5`），**仅在 `code == 0` 时返回 `[SILENT]`**；发送失败一律返回 `None` 保留原文，绝不吞掉真故障。
3. **长引用前缀击穿收口判定**：Hermes 会把被引用消息拼在正文前（`[Replying to: "<原文>"]\n\n收到，谢谢，无需回复`，同伴回执还可能嵌套引用）。判定前必须先调用 `strip_reply_quote_prefix()`（支持嵌套引用）再判 `is_closing_ack()`。

## 配套推荐配置（`~/.hermes/config.yaml`）

```yaml
display:
  platforms:
    feishu:
      tool_progress: false   # 关闭群内每个工具调用刷出的 Working/terminal 卡片噪音

gateway:
  bot_loop_guard:
    bot_replies_expect_reply: true
    max_hops: 20
    max_events: 40

approvals:
  timeout: 3600              # 避免默认 60s 静默超时 BLOCKED（严禁设为 0）
```

详细接入步骤见 [docs/ONBOARDING.md](../../docs/ONBOARDING.md) Step 2.3「Hermes 必查项」。
