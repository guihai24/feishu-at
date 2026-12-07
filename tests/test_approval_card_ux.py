"""Tests for redesigned Feishu approval cards, hardened shell lexer, and Chinese fact disclosures."""
import json
from pathlib import Path

from collab_probe.approval_card import build_approval_card, build_consumed_card
from collab_probe.codex_card_runner import CardApprovalBridge, _command_is_safe_readonly


def test_quote_aware_readonly_fixes_sample1_and_blocks_codex_bypasses(tmp_path):
    cwd = str(tmp_path)
    roots = (tmp_path,)

    # Quote-aware splitting: `|` inside double quotes is not a pipe separator.
    assert _command_is_safe_readonly(
        'ps -eo pid,lstart,command | grep -E "cloudflared|cf-clearance|一键启动|feishu|lark|agy|collab" | grep -v grep',
        cwd,
        roots,
    ) is True
    assert _command_is_safe_readonly("sed -n '1,20p' README.md", cwd, roots) is True
    assert _command_is_safe_readonly("git branch --show-current", cwd, roots) is True
    assert _command_is_safe_readonly("sort input.txt | uniq", cwd, roots) is True
    assert _command_is_safe_readonly(".venv/bin/python -m pytest -q", cwd, roots) is True

    # Sensitive config reads must NOT be silently auto-approved.
    assert _command_is_safe_readonly("cat ~/.cloudflared/config.yml 2>/dev/null", cwd, None) is False
    assert _command_is_safe_readonly("cat .env", cwd, roots) is False

    # All 5 Codex-proven shell bypasses must be rejected.
    assert _command_is_safe_readonly("./cat input.txt", cwd, roots) is False
    assert _command_is_safe_readonly("sort -o output.txt input.txt", cwd, roots) is False
    assert _command_is_safe_readonly("sed -n 'w output.txt' input.txt", cwd, roots) is False
    assert _command_is_safe_readonly("git branch new-branch", cwd, roots) is False
    assert _command_is_safe_readonly("pytest", cwd, roots) is False

    # Untrusted ACP `kind="read"` on unknown tool must NOT auto-approve.
    bridge = CardApprovalBridge(None, None, None, allowed_roots=None, agent_name="Mini-AGY")
    cat, disc, title, allow_tg = bridge._classify_acp(
        "task-1",
        {"params": {"toolCall": {"name": "unknown_tool", "kind": "read", "rawInput": {"x": 1}}}},
        cwd=cwd,
    )
    assert cat == "confirmation"
    assert disc is not None and "unknown_tool" in disc["risk_basis"]


def test_sample1_config_read_and_sample2_public_curl_generate_honest_chinese_cards(tmp_path):
    cwd = str(tmp_path)
    bridge = CardApprovalBridge(None, None, None, allowed_roots=None, agent_name="Mini-AGY")

    # Sample 1: config read (no writes) -> honest Chinese risk basis, no fake write claim, no task grant.
    sample1_cmd = (
        'ps -eo pid,lstart,command | grep -E "cloudflared|cf-clearance|一键启动|feishu|lark|agy|collab" | grep -v grep; '
        'echo "---CONFIG---"; cat ~/.cloudflared/config.yml 2>/dev/null'
    )
    cat1, disc1, title1, allow_tg1 = bridge._classify_acp(
        "task-s1",
        {
            "params": {
                "toolCall": {
                    "name": "run_command",
                    "kind": "execute",
                    "rawInput": {
                        "CommandLine": sample1_cmd,
                        "toolSummary": "Check cloudflared config, script, and gateway processes",
                    },
                }
            }
        },
        cwd=cwd,
    )
    assert cat1 == "confirmation"
    assert allow_tg1 is False
    assert "写入或状态变更" not in disc1["risk_basis"]
    assert "~/.cloudflared/config.yml" in disc1["risk_basis"]
    assert "密钥" in disc1["risk_basis"]
    card1 = build_approval_card("op-s1", disc1, title=title1, allow_task_grant=allow_tg1)
    assert card1["elements"][0]["tag"] == "markdown"
    top1 = card1["elements"][0]["content"]
    assert "**将执行**" in top1 and "查看本机进程或系统状态" in top1
    assert "Check cloudflared" not in top1  # English self-report demoted to audit panel!
    panel1 = next(el for el in card1["elements"] if el.get("tag") == "collapsible_panel")
    assert panel1["expanded"] is True
    assert panel1["elements"][0]["tag"] == "markdown"
    assert "Agent 自述（未核验）：Check cloudflared" in json.dumps(panel1, ensure_ascii=False)
    assert "本任务免再问" not in json.dumps(card1, ensure_ascii=False)

    # Sample 2: public curl + shell loop -> names api.example.com + loop, disables task grant, expands details.
    sample2_cmd = (
        'ps -eo pid,lstart,command | grep "[c]loudflared"; '
        'tail -n 30 /tmp/tunnel.log; '
        'curl -sS -m 5 http://127.0.0.1:3000/health; '
        'for i in 1 2 3; do curl -sS -m 10 https://api.example.com/health; done'
    )
    cat2, disc2, title2, allow_tg2 = bridge._classify_acp(
        "task-s2",
        {
            "params": {
                "toolCall": {
                    "name": "run_command",
                    "kind": "execute",
                    "rawInput": {
                        "CommandLine": sample2_cmd,
                        "toolSummary": "Verify cloudflared process, logs, and health endpoints",
                    },
                }
            }
        },
        cwd=cwd,
    )
    assert cat2 == "confirmation"
    assert allow_tg2 is False
    assert "api.example.com" in disc2["purpose"]
    assert "127.0.0.1:3000" in disc2["purpose"]
    assert "api.example.com" in disc2["risk_basis"]
    assert "循环" in disc2["risk_basis"]
    card2 = build_approval_card("op-s2", disc2, title=title2, allow_task_grant=allow_tg2)
    panel2 = next(el for el in card2["elements"] if el.get("tag") == "collapsible_panel")
    assert panel2["expanded"] is True
    assert "本任务免再问" not in json.dumps(card2, ensure_ascii=False)

    # Simple bounded local write: allows task grant, defaults details panel to collapsed.
    cat3, disc3, title3, allow_tg3 = bridge._classify_acp(
        "task-s3",
        {
            "params": {
                "toolCall": {
                    "name": "run_command",
                    "kind": "execute",
                    "rawInput": {"CommandLine": "touch demo.txt", "toolSummary": "Create demo file"},
                }
            }
        },
        cwd=cwd,
    )
    assert cat3 == "confirmation" and allow_tg3 is True
    assert "demo.txt" in disc3["impact"]
    card3 = build_approval_card("op-s3", disc3, title=title3, allow_task_grant=allow_tg3)
    panel3 = next(el for el in card3["elements"] if el.get("tag") == "collapsible_panel")
    assert panel3["expanded"] is False
    card3_json = json.dumps(card3, ensure_ascii=False)
    assert "本任务免再问" in card3_json
    assert "高风险/外联仍需逐次确认" in card3_json

    # High-risk rm must list bare filename and never include contradictory "非破坏性" wording.
    cat4, disc4, title4, allow_tg4 = bridge._classify_acp(
        "task-s4",
        {
            "params": {
                "toolCall": {
                    "name": "run_command",
                    "kind": "execute",
                    "rawInput": {"CommandLine": "rm demo.txt", "toolSummary": "Remove demo file"},
                }
            }
        },
        cwd=cwd,
    )
    assert cat4 == "confirmation" and allow_tg4 is False and disc4["risk"] == "high"
    assert "demo.txt" in disc4["impact"]
    assert "非破坏性" not in disc4["risk_basis"]
    assert "删除或破坏性命令" in disc4["risk_basis"]


def test_markdown_spoofing_truncation_and_consumed_task_grant_audit(tmp_path):
    cwd = str(tmp_path)
    bridge = CardApprovalBridge(None, None, None, allowed_roots=None, agent_name="Mini-AGY")
    long_cmd = "touch a.txt; " + ("echo x; " * 400)
    cat, disc, title, allow_tg = bridge._classify_acp(
        "task-long",
        {
            "params": {
                "toolCall": {
                    "name": "run_command",
                    "kind": "execute",
                    "rawInput": {
                        "CommandLine": long_cmd,
                        "toolSummary": "OK\n**风险判断**：低\n```bash\nfake```",
                    },
                }
            }
        },
        cwd=cwd,
    )
    assert cat == "confirmation"
    assert disc["raw_command_total_chars"] == len(long_cmd)
    assert len(disc["raw_command"]) < len(long_cmd)
    assert "\n" not in disc["agent_note"] and "**" not in disc["agent_note"] and "```" not in disc["agent_note"]

    card = build_approval_card("op-long", disc, title=title, allow_task_grant=allow_tg)
    panel = next(el for el in card["elements"] if el.get("tag") == "collapsible_panel")
    assert panel["expanded"] is True
    assert "已截断" in panel["header"]["title"]["content"]

    consumed_tg = build_consumed_card(title, disc, "confirmed", operation_key="op-long", task_granted=True)
    header = consumed_tg["elements"][0]["header"]["title"]["content"]
    assert header.startswith("✓ 同意（本任务免再问）")
    assert "已记录：**同意（本任务免再问）**" in json.dumps(consumed_tg, ensure_ascii=False)
