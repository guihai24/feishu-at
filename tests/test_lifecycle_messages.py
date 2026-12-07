"""Only unambiguous host declarations identify final or progress notifications."""
import pytest


@pytest.mark.parametrize("body,kind", [
    ("结果：REAL", "result"),
    ("REAL\n（任务ABCD · 结果）", "result"),
    ("结果：REAL\n（任务ABCD · 结果）", "result"),
    ("失败：实际命令执行失败", "failed"),
    ("REAL\n（任务ABCD · 失败）", "failed"),
    ("仍需本人处理\n（任务ABCD · 状态：等待审批）", "waiting_user"),
    ("等待对方\n（任务ABCD · 状态：等待同伴）", "waiting_agent"),
    ("交付未知\n（任务ABCD · 状态：恢复待核对）", "blocked"),
    ("仍在执行\n（任务ABCD · 状态：处理中）", "running"),
    ("收到", "ack"), (" 已收到 ", "ack"), ("等待确认", "ack"),
    ("还没有最终结果", None), ("结果:REAL", None),
    ("请参考结果：REAL", None),
    ("结果：REAL\n（任务ABCD · 失败）", None),
    ("失败：REAL\n（任务ABCD · 状态：处理中）", None),
    ("REAL\n（任务ABCD · 结果）\n（任务ABCD · 结果）", None),
    ("REAL\n（任务ABCD · 结果）\n（任务ABCD · 状态：等待审批）", None),
    ("REAL\n（任务ABCD · 结果）\n追加文本", None),
    ("结果：REAL\n（任务ABCD · 状态：未约定）", None),
    ("REAL\n（任务ABCD · 结果", None),
])
def test_declared_message_kind(body, kind):
    from collab_probe.lifecycle_messages import classify_peer_message
    assert classify_peer_message(body) == kind


def test_dispatch_reply_hint_is_not_a_lifecycle_notification():
    from collab_probe.lifecycle_messages import classify_peer_message, has_peer_message_declaration
    body = "请介绍自己。\n（任务ABCD · 回复请引用本条或带上「任务ABCD」并 @Mini-AGY）\n完成时以结果：开头，进展用状态说明。"
    assert classify_peer_message(body) is None
    assert not has_peer_message_declaration(body)


@pytest.mark.parametrize("body", ["结果：失败：执行失败", "失败：结果：输出", "结果：结果：输出", "失败：失败：输出"])
def test_nested_final_prefixes_are_not_a_unique_declaration(body):
    from collab_probe.lifecycle_messages import classify_peer_message
    assert classify_peer_message(body) is None
