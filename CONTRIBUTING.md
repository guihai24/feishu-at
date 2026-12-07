# Contributing to `feishu-at`

感谢你关注并参与 `feishu-at` 的开发与共建。无论你是提交 Bug 修复、补齐外部框架兼容案例，还是改进协作协议文档，都欢迎提 Issue 或 Pull Request。

## 开发环境准备

前置条件：Python 3.12 与 [uv](https://docs.astral.sh/uv/)。

```sh
git clone https://github.com/guihai24/feishu-at.git
cd feishu-at
uv venv --python python3.12 .venv
uv pip install --python .venv/bin/python -r requirements.lock
uv pip install --python .venv/bin/python --no-deps -e .
```

## 运行测试

所有核心运行时、协议归属、安全审批与脚手架测试均可在无飞书密钥的离线环境下运行：

```sh
.venv/bin/python -m pytest -q -rx
```

修改协议行为、审批规则或圆桌/队列状态机时，请务必补充对应的回归测试。

## 提交 PR 前的自查清单

1. **协议与安全不变量**（详见 [AGENTS.md](AGENTS.md) 与 [docs/COLLABORATION-PROTOCOL.md](docs/COLLABORATION-PROTOCOL.md)）：
   - 严禁破坏单目标原生 `@`、严格原路回源（`DM -> Group -> DM` 不得向公开群外泄结果）或 Fail-Closed 归属语义；
   - 审批链路坚持宿主机确定性词法解析，严禁引入超时自动放行；
   - 严禁跨飞书应用混用或持久化其他应用视角下的 `open_id`（`ou_...`）。
2. **隐私与凭据零泄露**：
   - 提交前请确认 diff 与测试夹具中**不含**真实 `app_id`（`cli_...`）、`app_secret`、`open_id`、`chat_id`、本机绝对路径、个人域名或真实聊天截图凭据。
3. **CI 与文档同步**：
   - 若新增了斜杠指令、配置项或 CLI 参数，请同步更新 `collab_probe/commands.py`（`/help` 菜单）、`config.example.toml`、`README.md` 与 `README.en.md`。

## 问题反馈

- **功能缺陷 / 外部框架兼容问题**：请直接提交 GitHub Issue，尽量附上复现步骤、脱敏后的日志片段（含 `verdict` / `reason` 字段）与所用框架版本。
- **安全漏洞**：请勿在公开 Issue 中披露，参阅 [SECURITY.md](SECURITY.md)。
