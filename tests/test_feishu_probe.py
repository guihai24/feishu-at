import pytest

from collab_probe.feishu_probe import MARKER,probe_post


def test_live_probe_payload_has_one_native_target_and_explicit_label():
    value=probe_post('ou_hermes',MARKER+' 请只回复验证结果，不派发任务。')
    elements=[e for row in value['zh_cn']['content'] for e in row]
    assert [e['user_id'] for e in elements if e['tag']=='at'] == ['ou_hermes']
    assert all(e['tag'] != 'md' for e in elements)


@pytest.mark.parametrize('target,body',[('all',MARKER),('ou_bot','no marker')])
def test_live_probe_rejects_broadcast_and_unlabeled_messages(target,body):
    with pytest.raises(ValueError):probe_post(target,body)
