"""SDK requests scoped to the user-authorized existing collaboration chat."""
import json
import os
from pathlib import Path

CHAT_ID=os.environ.get("FAC_CHAT_ID","oc_REPLACE_WITH_YOUR_GROUP_CHAT_ID")
MARKER="COLLAB-PROBE"
CONFIGS={
    "codex":(Path.home()/".claude-to-im-codex"/"config.env","CTI_FEISHU_"),
    "hermes":(Path.home()/".hermes"/".env","FEISHU_"),
}


def read_env(path):
    values={}
    for line in path.read_text().splitlines():
        if '=' in line and not line.lstrip().startswith('#'):
            key,value=line.split('=',1)
            values[key.strip()]=value.strip().strip('\"\'')
    return values


def client_for(name):
    import lark_oapi as lark
    path,prefix=CONFIGS[name]
    values=read_env(path)
    return lark.Client.builder().app_id(values[prefix+'APP_ID']).app_secret(values[prefix+'APP_SECRET']).log_level(lark.LogLevel.ERROR).build()


def check(response):
    if not response.success():
        raise RuntimeError(f"Feishu API code={response.code}; see permission diagnostic locally")
    return response


def bot_info(client):
    import lark_oapi as lark
    req=lark.BaseRequest.builder().http_method(lark.HttpMethod.GET).uri('/open-apis/bot/v3/info').token_types({lark.AccessTokenType.TENANT}).build()
    res=check(client.request(req))
    payload=json.loads(res.raw.content)
    return payload.get('bot',payload.get('data',{}).get('bot',{}))


def probe_post(target_id,body):
    if not target_id or target_id == 'all':raise ValueError('one target required')
    if MARKER not in body:raise ValueError('explicit probe marker required')
    return {'zh_cn':{'title':'协作通道验证','content':[
        [{'tag':'at','user_id':target_id}],
        [{'tag':'text','text':body}],
    ]}}


def send_probe(client,target_id,body):
    from lark_oapi.api.im.v1 import CreateMessageRequest,CreateMessageRequestBody
    post=probe_post(target_id,body)
    content=json.dumps(post,ensure_ascii=False)
    req=CreateMessageRequest.builder().receive_id_type('chat_id').request_body(
        CreateMessageRequestBody.builder().receive_id(CHAT_ID).msg_type('post').content(content).uuid(MARKER+'-native-at-01').build()).build()
    return check(client.im.v1.message.create(req))
