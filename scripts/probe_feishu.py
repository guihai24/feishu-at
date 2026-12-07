"""Inspect identities, send a labeled native-at test, or collect its messages."""
import argparse
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from collab_probe.feishu_probe import CHAT_ID,MARKER,CONFIGS,read_env,bot_info,check,client_for,send_probe
from lark_oapi.api.im.v1 import GetChatRequest,GetChatMembersRequest,ListMessageRequest,GetMessageRequest


def main():
    args=argparse.ArgumentParser();args.add_argument('mode',choices=['inspect','send','poll']);opts=args.parse_args()
    reports=ROOT/'reports';reports.mkdir(exist_ok=True)
    if opts.mode=='inspect':
        result={}
        for name in ['codex','hermes']:
            client=client_for(name)
            bot=bot_info(client)
            chat=check(client.im.v1.chat.get(GetChatRequest.builder().chat_id(CHAT_ID).build()))
            members=client.im.v1.chat_members.get(GetChatMembersRequest.builder().chat_id(CHAT_ID).member_id_type('open_id').page_size(100).build())
            result[name]={'name':bot.get('bot_name') or bot.get('app_name'),'open_id':bot.get('open_id'),'chat_name':chat.data.name,
                          'members_checked':members.success()}
            if members.success():
                result[name]['members']=[{'id':m.member_id,'type':m.member_id_type,'name':m.name} for m in members.data.items]
            else:
                result[name]['members_error_code']=members.code
                payload=json.loads(members.raw.content)
                result[name]['missing_scopes']=[v.get('subject') for v in payload.get('error',{}).get('permission_violations',[]) if v.get('type')=='action_scope_required']
            recent=client.im.v1.message.list(ListMessageRequest.builder().container_id_type('chat').container_id(CHAT_ID).sort_type('ByCreateTimeDesc').page_size(10).build())
            if recent.success():
                result[name]['recent_route_metadata']=[{'sender_id':m.sender.id,'sender_type':m.sender.sender_type,
                    'mentions':[{'id':a.id,'name':a.name} for a in (m.mentions or [])]} for m in recent.data.items]
            else:result[name]['messages_read_error_code']=recent.code
            if name=='codex':
                mention_ids={}
                cursor=None
                for _ in range(4):
                    builder=ListMessageRequest.builder().container_id_type('chat').container_id(CHAT_ID).sort_type('ByCreateTimeDesc').page_size(50)
                    if cursor:builder.page_token(cursor)
                    page=check(client.im.v1.message.list(builder.build()))
                    for item in page.data.items:
                        for mention in item.mentions or []:
                            if mention.name in ['Mini-Hermes','RN-Hermes','Mini-Codex','Muse']:
                                mention_ids.setdefault(mention.name,mention.id)
                    if 'Mini-Hermes' in mention_ids or not page.data.has_more:break
                    cursor=page.data.page_token
                result[name]['verified_mentions_from_history']=mention_ids
        (reports/'feishu-identities.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
        print(json.dumps(result,ensure_ascii=False),flush=True)
    elif opts.mode=='send':
        identity=json.loads((reports/'feishu-identities.json').read_text())
        values=read_env(CONFIGS['codex'][0])
        mappings=json.loads(values['CTI_FEISHU_MENTION_TARGETS'])[CHAT_ID]
        # Use the sending application's existing cross-app mapping; self open IDs are scoped.
        target=identity['codex']['verified_mentions_from_history'][identity['hermes']['name']]
        reply=next(m['id'] for row in identity['hermes']['recent_route_metadata'] for m in row['mentions'] if m['name']==identity['codex']['name'])
        body=(f'{MARKER} 通道测试，由用户授权在本群进行。\n'
              f'请只做一次回报：在本群原生 @ Mini-Codex，回复“{MARKER} RECEIVED”。Mini-Codex 在你的应用下可见的提及 ID 为 {reply}；请使用原生提及，勿把正文普通 @ 当成原生 @。\n'
              '请在回报末尾写“仅供通道记录，接收方无需回复”。请不要再派发子任务，不要修改配置或代码，不要启动或安装任何东西。此标记不是正式项目任务。')
        res=send_probe(client_for('codex'),target,body)
        value={'message_id':res.data.message_id,'chat_id':CHAT_ID,'target_open_id':target,'reply_open_id':reply,'marker':MARKER,
               'returned_mentions':[{'id':m.id,'name':m.name,'key':m.key} for m in (res.data.mentions or [])]}
        (reports/'feishu-native-at-sent.json').write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
        print(json.dumps(value),flush=True)
    else:
        rows=[]
        for name in ['codex','hermes']:
            res=check(client_for(name).im.v1.message.list(ListMessageRequest.builder().container_id_type('chat').container_id(CHAT_ID).sort_type('ByCreateTimeDesc').page_size(30).build()))
            for item in res.data.items:
                if MARKER not in item.body.content.replace('\\',''):continue
                rows.append({'observed_by':name,'message_id':item.message_id,'type':item.msg_type,'content':item.body.content,
                             'sender':{'id':item.sender.id,'type':item.sender.sender_type},
                             'mentions':[{'id':m.id,'name':m.name,'key':m.key} for m in (item.mentions or [])]})
        (reports/'feishu-native-at-observed.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n')
        print(json.dumps([{'observed_by':row['observed_by'],'message_id':row['message_id'],'sender':row['sender'],
                           'mentions':row['mentions'],'content_excerpt':row['content'][:220]} for row in rows],ensure_ascii=False),flush=True)


if __name__=='__main__':main()
