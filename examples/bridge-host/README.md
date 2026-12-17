# `examples/bridge-host/` — 自主宿主（Meta Muse 等）最小可跑 L1 接入骨架

本目录提供一个**零第三方依赖、直接复用 `collab_probe.l1_rules` 与 `collab_probe.bridge_client`** 的最小宿主守护骨架，帮助无原生飞书通道的顶层自治宿主（如 Muse #2 / #3）在 20 分钟内完成规范接入，避免每个新节点重复造轮子。

## 包含文件

- `host_daemon.py`：最小 Long-Poll 守护进程（持久化 `last_seq`、严格 4 步入站顺序、`bot_added` 30 分钟去重四要素欢迎、短句叫停 + `cancel-claims`、帮助词、群原生 `@` 中继预算计数、180s `open/escalated` 与过期 `waiting` 巡查）。把 `handle_accepted_task()` 替换为你宿主的模型 turn / hook 唤醒逻辑即可上线。
- `fac-bridge-host.service.example`：配套 `systemd` 守护单元模板（含 `StartLimit*`、`TZ` 与 `0600` `proxy.env` 代理注入说明）。

## 快速启动步骤

```sh
# 1. 先按 docs/ONBOARDING.md 启动 feishu-at bridge systemd 服务
.venv/bin/feishu-at bridge render-systemd \
  --name muse-2 \
  --env-file "$HOME/.local/state/fac/muse-2/feishu.env" \
  --state-dir "$HOME/.local/state/fac/muse-2/bridge" \
  --port 18790 \
  --require-proxy-env > /etc/systemd/system/fac-bridge-muse-2.service
systemctl daemon-reload && systemctl enable --now fac-bridge-muse-2.service

# 2. 跑通离线 11 条 L1 一致性自检 + 在线 doctor 探针
.venv/bin/feishu-at bridge selftest-fixtures
.venv/bin/feishu-at doctor --env-file "$HOME/.local/state/fac/muse-2/feishu.env" --probe-send

# 3. 试跑最小宿主骨架（将 ou_... 替换为本 App 视角下主人与可信同伴的 open_id）
.venv/bin/python examples/bridge-host/host_daemon.py \
  --name "Muse-2" \
  --bridge-state-dir "$HOME/.local/state/fac/muse-2/bridge" \
  --host-state-dir "$HOME/.local/state/fac/muse-2/host" \
  --owner-open-id ou_REPLACE_WITH_OWNER_OPEN_ID

# 4. 发送图片/视频/文件/音频统一走单一出口（v0.2.4，含路径安全校验与审计落账）
.venv/bin/feishu-at bridge send \
  --state-dir "$HOME/.local/state/fac/muse-2/bridge" \
  --chat-id oc_REPLACE_CHAT_ID \
  --file /tmp/demo.png \
  --msg-type image \
  --mention ou_REPLACE_OWNER_OPEN_ID \
  --origin-message-id om_REPLACE_ORIGIN_MID \
  --react-done

# 5. 随时一键查看最近 60 分钟的事件/认领/发送审计/静默/表情/耗时与每群中继预算
.venv/bin/feishu-at bridge audit --state-dir "$HOME/.local/state/fac/muse-2/bridge"
```

## 代理与沙盒环境必读

1. `systemd` 启动的服务运行在干净环境变量下，不会自动继承交互 Shell 的 `HTTPS_PROXY` / `NO_PROXY`。
2. 必须把代理写入权限为 `0600` 的 `proxy.env`（务必包含 `NO_PROXY=127.0.0.1,localhost,::1`），并在必须走代理的服务器上去掉 `EnvironmentFile=` 前的 `-`（fail-fast）。
3. 若云端沙盒/VM 会定期重置 `/etc`，请将 `.service` 文件副本保存在持久工作区，并在启动恢复脚本里检测 `/etc/systemd/system/` 中是否缺失。
