from types import SimpleNamespace as N
import pytest
from collab_probe.feedback_transport import FeishuFeedbackTransport, FeedbackRejected
from collab_probe.roster import Endpoint
C=Endpoint('codex','cli_c','oc_test',{'codex':'ou_c'})
I={'kind':'reaction','message_id':'om_1','emoji':'THUMBSUP'}
def reaction(app='cli_c',emoji='THUMBSUP',rid='real'):
    return N(operator=N(operator_type='app',operator_id=app),reaction_type=N(emoji_type=emoji),reaction_id=rid)
def response(data,code=0): return N(data=data,code=code,success=lambda:code==0)
def client(create=None,pages=(),timeout=5,app='cli_c'):
    pages=iter(pages)
    return N(_config=N(app_id=app,timeout=timeout),im=N(v1=N(message_reaction=N(create=lambda req:create,list=lambda req:next(pages)),message=N(create=lambda req:response(N(message_id='om_notice'))))))
@pytest.mark.parametrize('timeout',[None,0,-1,float('inf'),float('nan'),True])
def test_timeout_validation(timeout):
    with pytest.raises(ValueError): FeishuFeedbackTransport(C,client(timeout=timeout))
def test_identity_and_success():
    with pytest.raises(ValueError): FeishuFeedbackTransport(C,client(app='other'))
    assert FeishuFeedbackTransport(C,client(response(reaction()))).send(I)=='real'
    with pytest.raises(RuntimeError): FeishuFeedbackTransport(C,client(response(reaction('other')))).send(I)
    with pytest.raises(RuntimeError): FeishuFeedbackTransport(C,client(response(None,999))).send(I)
def test_full_pagination_and_loop_unknown():
    pages=[response(N(items=[reaction('other')],has_more=True,page_token='p')),response(N(items=[reaction()],has_more=False,page_token=None))]
    assert FeishuFeedbackTransport(C,client(pages=pages)).find_reaction(I)=='real'
    pages=[response(N(items=[reaction()],has_more=True,page_token='p'))]*2
    with pytest.raises(RuntimeError): FeishuFeedbackTransport(C,client(pages=pages)).find_reaction(I)
    assert FeishuFeedbackTransport(C,client(pages=[response(N(items=[],has_more=False))])).find_reaction(I) is None

def test_sdk_shaped_receipt_and_notice():
    from lark_oapi.api.im.v1 import CreateMessageReactionResponseBody
    data=CreateMessageReactionResponseBody({'reaction_id':'sdk_real','operator':{'operator_type':'app','operator_id':'cli_c'},'reaction_type':{'emoji_type':'THUMBSUP'}})
    assert FeishuFeedbackTransport(C,client(response(data))).send(I)=='sdk_real'
    notice={'kind':'notice','target':'ou_human','notice_uuid':'fixed','category':'execution_unknown','task':'task','message_id':'om_1','source_agent':'hermes'}
    assert FeishuFeedbackTransport(C,client()).send(notice)=='om_notice'

def test_nonzero_provider_response_is_unknown_with_numeric_code():
    with pytest.raises(RuntimeError) as error: FeishuFeedbackTransport(C,client(response(None,500))).send(I)
    assert error.value.code==500


@pytest.mark.parametrize('peer', [False, True])
def test_notice_renders_trusted_requester_and_current_executor(tmp_path, peer):
    import json
    from dataclasses import replace
    from collab_probe.feedback import FeedbackStore
    from collab_probe.ledger import Ledger
    from collab_probe.protocol import Envelope
    root = Envelope('root_event','root',None,'root','dispatch','codex','codex','codex','PRIVATE')
    with Ledger(tmp_path/'db') as ledger:
        store = FeedbackStore(ledger, C)
        store.register_receipt('om_root', root)
        store.register_human('om_root', 'ou_original')
        task = 'child' if peer else 'root'
        if peer:
            store.register_receipt('om_peer', replace(root,event_id='peer_event',task_id=task,parent_task_id='root',from_agent='hermes'))
        store.block_task(task, 'block', 'delivery_unknown')
        while (item := store.claim_one()) is not None:
            if item['kind'] == 'notice': break
            store.finish(item['key'], 'actual')
        sdk = client()
        captured = []
        def create(request):
            captured.append(json.loads(request.request_body.content))
            return response(N(message_id='om_notice'))
        sdk.im.v1.message.create = create
        assert FeishuFeedbackTransport(C, sdk).send(item) == 'om_notice'
        elements = captured[0]['zh_cn']['content'][0]
        assert [e for e in elements if e['tag']=='at'] == [{'tag':'at','user_id':'ou_original'}]
        text = ''.join(e['text'] for e in elements if e['tag']=='text')
        assert ('请求者：hermes' if peer else '请求者：原始人类请求者') in text
        assert '执行者：codex' in text
        assert 'PRIVATE' not in text
