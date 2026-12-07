"""Real SDK request objects with only remote calls replaced."""
from types import SimpleNamespace as N
from copy import deepcopy
import json
import pytest

from notification_helpers import MUSE, ordinary, register, services


def response(payload):
    return N(success=lambda: payload['code']==0, code=payload['code'],
             raw=N(content=json.dumps(payload).encode()), data=N(message_id='om_actual_notice'))


def official(item, **changes):
    post = json.loads(item['content'])['zh_cn']
    post['content'][0][0]['user_id'] = '@_user_1'
    m = dict(message_id='om_actual_notice', chat_id=MUSE.chat_id, msg_type='post',
             deleted=False, create_time=str(int(item['attempted_at']*1000)),
             sender=dict(id=MUSE.app_id,id_type='app_id',sender_type='app'),
             mentions=[dict(id=item['target'],id_type='open_id',key='@_user_1')],
             body=dict(content=json.dumps(post,ensure_ascii=False)))
    m.update(changes)
    return m


def client(create, get, pages=(), app=MUSE.app_id, timeout=5):
    iterator = iter(pages)
    return N(_config=N(app_id=app,timeout=timeout), im=N(v1=N(message=N(
        create=create, get=get, list=lambda req: next(iterator)))))


def pending_item(tmp_path):
    with services(tmp_path / 's' / 'db') as (ss, aa):
        register(ss[0])
        from types import SimpleNamespace
        captured=[]
        ss[0].flush_one(SimpleNamespace(send=lambda item: captured.append(item) or 'om_actual_notice'))
        return captured[0]


def test_send_uses_persisted_uuid_and_requires_official_matching_readback(tmp_path):
    from collab_probe.notification_transport import FeishuNotificationTransport
    item = pending_item(tmp_path)
    requests=[]
    sdk = client(lambda req: requests.append(req) or response({'code':0,'data':{}}),
                 lambda req: response({'code':0,'data':{'items':[official(item)]}}))
    assert FeishuNotificationTransport(MUSE,sdk).send(item) == 'om_actual_notice'
    body = requests[0].request_body
    assert (body.receive_id,body.msg_type,body.uuid,body.content) == (MUSE.chat_id,'post',item['key'],item['content'])


def enriched_official(item):
    """Observed Feishu GET/List projection, including its duplicate v2 rows."""
    message=official(item)
    post=json.loads(message['body']['content'])
    for row in post['content']:
        for node in row:
            node['style']=[]
            if node['tag']=='at': node['user_name']='直接请求方'
    post['content_v2']=deepcopy(post['content'])
    message['body']['content']=json.dumps(post,ensure_ascii=False)
    return message


@pytest.mark.parametrize('phase',['send','find'])
def test_provider_enriched_post_confirms_same_native_target_and_disclosure(tmp_path,phase):
    from collab_probe.notification_transport import FeishuNotificationTransport
    item=pending_item(tmp_path);message=enriched_official(item)
    transport=FeishuNotificationTransport(MUSE,client(
        lambda req:response({'code':0,'data':{}}),
        lambda req:response({'code':0,'data':{'items':[message]}}),
        [response({'code':0,'data':{'items':[message],'has_more':False}})]))
    if phase=='send': assert transport.send(item)=='om_actual_notice'
    else: assert transport.find(item,start_time=int(item['created_at'])-1,
                                 end_time=int(item['attempted_at'])+2)=='om_actual_notice'


@pytest.mark.parametrize('fault',['different_v2_text','different_v2_target','extra_v2_at','nonempty_style',
                                 'unexpected_node_field','unexpected_top_field','invalid_user_name'])
def test_enriched_projection_never_hides_changed_or_unsupported_content(tmp_path,fault):
    from collab_probe.notification_transport import FeishuNotificationTransport
    item=pending_item(tmp_path);message=enriched_official(item)
    post=json.loads(message['body']['content'])
    if fault=='different_v2_text':post['content_v2'][0][1]['text']+=' changed'
    elif fault=='different_v2_target':post['content_v2'][0][0]['user_id']='ou_other'
    elif fault=='extra_v2_at':post['content_v2'][0].append(deepcopy(post['content_v2'][0][0]))
    elif fault=='nonempty_style':post['content'][0][1]['style']=['bold']
    elif fault=='unexpected_node_field':post['content'][0][1]['href']='https://unrequested.invalid/'
    elif fault=='unexpected_top_field':post['extra']='unrequested'
    elif fault=='invalid_user_name':post['content'][0][0]['user_name']={'invalid':'name'}
    message['body']['content']=json.dumps(post)
    transport=FeishuNotificationTransport(MUSE,client(
        lambda req:response({'code':0,'data':{}}),
        lambda req:response({'code':0,'data':{'items':[message]}}),
        [response({'code':0,'data':{'items':[message],'has_more':False}})]))
    with pytest.raises(RuntimeError):transport.send(item)
    assert transport.find(item,start_time=int(item['created_at'])-1,
                          end_time=int(item['attempted_at'])+2) is None


def test_successful_create_then_rejected_get_remains_unknown_for_reconciliation(tmp_path):
    # Catches treating a GET error as definitive rejection of an earlier send.
    from collab_probe.notification_transport import FeishuNotificationTransport
    with services(tmp_path / 's' / 'db') as (ss, aa):
        register(ss[0])
        sdk=client(lambda req: response({'code':0,'data':{}}),
                   lambda req: response({'code':230001,'data':{}}))
        result=ss[0].flush_one(FeishuNotificationTransport(MUSE,sdk))
        assert result['state']=='unknown'


@pytest.mark.parametrize('mutation', ['sender','group','deleted','target','content'])
def test_mismatched_readback_does_not_claim_sent(tmp_path,mutation):
    from collab_probe.notification_transport import FeishuNotificationTransport
    item=pending_item(tmp_path)
    m=official(item)
    if mutation=='sender': m['sender']['id']='cli_foreign'
    elif mutation=='group': m['chat_id']='oc_foreign'
    elif mutation=='deleted': m['deleted']=True
    elif mutation=='target': m['mentions'][0]['id']='ou_other'
    elif mutation=='content': m['body']['content']=m['body']['content'].replace('核对接入状态','changed')
    sdk=client(lambda req: response({'code':0,'data':{}}), lambda req: response({'code':0,'data':{'items':[m]}}))
    with pytest.raises(RuntimeError): FeishuNotificationTransport(MUSE,sdk).send(item)


@pytest.mark.parametrize('fault',['null_at','missing_at','missing_key'])
def test_incomplete_native_mention_never_confirms_send_or_reconciliation(tmp_path,fault):
    from collab_probe.notification_transport import FeishuNotificationTransport
    item=pending_item(tmp_path)
    m=official(item)
    m['mentions'][0].pop('key')
    content=json.loads(m['body']['content'])
    if fault=='null_at': content['content'][0][0]['user_id']=None
    elif fault=='missing_at': content['content'][0][0].pop('user_id')
    m['body']['content']=json.dumps(content)
    sdk=client(lambda req:response({'code':0,'data':{}}),
               lambda req:response({'code':0,'data':{'items':[m]}}),
               [response({'code':0,'data':{'items':[m],'has_more':False}})])
    transport=FeishuNotificationTransport(MUSE,sdk)
    with pytest.raises(RuntimeError): transport.send(item)
    assert transport.find(item,start_time=int(item['created_at'])-1,
                           end_time=int(item['attempted_at'])+2) is None


def test_complete_pagination_reconciles_only_unique_matching_notice(tmp_path):
    from collab_probe.notification_transport import FeishuNotificationTransport
    item=pending_item(tmp_path)
    wrong=official(item, message_id='om_wrong',chat_id='oc_other')
    pages=[response({'code':0,'data':dict(items=[wrong],has_more=True,page_token='next')}),
           response({'code':0,'data':dict(items=[official(item)],has_more=False)})]
    transport=FeishuNotificationTransport(MUSE,client(None,None,pages))
    assert transport.find(item,start_time=int(item['created_at'])-1,end_time=int(item['attempted_at'])+2)=='om_actual_notice'


@pytest.mark.parametrize('fault', ['incomplete','loop','multiple','narrow_range'])
def test_incomplete_or_ambiguous_reconciliation_stays_unknown(tmp_path,fault):
    from collab_probe.notification_transport import FeishuNotificationTransport
    item=pending_item(tmp_path)
    if fault=='multiple':
        data=dict(items=[official(item),official(item,message_id='om_second')],has_more=False)
        pages=[response({'code':0,'data':data})]
    else:
        data=dict(items=[official(item)],has_more=True,page_token='loop' if fault=='loop' else None)
        pages=[response({'code':0,'data':data})]*2
    transport=FeishuNotificationTransport(MUSE,client(None,None,pages))
    with pytest.raises((RuntimeError,ValueError)):
        transport.find(item,start_time=int(item['created_at'])+1 if fault=='narrow_range' else int(item['created_at'])-1,
                       end_time=int(item['attempted_at'])+2)
