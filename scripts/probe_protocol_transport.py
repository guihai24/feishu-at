"""Roundtrip the visible protocol through real post send/query APIs.

Self-at avoids starting another agent task. Query metadata is mapped to the
parser shape; this is content transport validation, not raw event validation.
"""
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from collab_probe.feishu_probe import CHAT_ID,MARKER,client_for,bot_info,check
from collab_probe.protocol import Envelope,parse_event,render_post
from lark_oapi.api.im.v1 import CreateMessageRequest,CreateMessageRequestBody,GetMessageRequest


def main():
    client=client_for('codex');identity=bot_info(client)
    self_id=identity['open_id']
    envelope=Envelope(event_id=MARKER+'-protocol',task_id='transport-probe',parent_task_id=None,
        root_task_id='transport-probe',kind='dispatch',from_agent='codex',to_agent='codex',reply_to_agent='codex',
        body=MARKER+' 仅用于协议载荷验证，不执行任务、不回复。\n引号："示例"；换行及JSON字符验证。')
    post=render_post(envelope,self_id)
    create=CreateMessageRequest.builder().receive_id_type('chat_id').request_body(CreateMessageRequestBody.builder()
        .receive_id(CHAT_ID).msg_type('post').content(json.dumps(post,ensure_ascii=False)).uuid(MARKER+'-protocol-01').build()).build()
    sent=check(client.im.v1.message.create(create))
    query=check(client.im.v1.message.get(GetMessageRequest.builder().message_id(sent.data.message_id).build()))
    message=query.data.items[0]
    app_id=message.sender.id
    raw={'header':{'app_id':app_id},'event':{
        'sender':{'sender_type':'bot','sender_id':{'open_id':self_id}},
        'message':{'message_type':message.msg_type,'content':message.body.content,
                   'mentions':[{'id':{'open_id':m.id},'mentioned_type':'bot'} for m in message.mentions]}}}
    decoded=parse_event(raw,local_agent='codex',app_id=app_id,bindings={'codex':self_id})
    result={'message_id':sent.data.message_id,'protocol_preserved':decoded==envelope,
            'single_native_at':len(message.mentions)==1,'query_sender_app_id':message.sender.id,
            'kind':'real_send_query_content_transport; query mapped to parser shape, not raw event',
            'content':message.body.content}
    (ROOT/'reports/protocol-transport-probe.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in result.items() if k!='content'},ensure_ascii=False),flush=True)
    return 0 if result['protocol_preserved'] and result['single_native_at'] else 1


if __name__=='__main__':raise SystemExit(main())
