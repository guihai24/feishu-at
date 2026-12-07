"""Bounded SDK send and strict complete-window reconciliation for notices."""
import json

from .feedback_transport import FeishuFeedbackTransport, FeedbackRejected, FeedbackUncertain


def _canonical_post(post, target, mention_key):
    """Remove only observed server display fields; require v2 to agree exactly."""
    if not isinstance(post,dict) or set(post)-{'title','content','content_v2'} or not isinstance(post.get('title'),str):
        raise ValueError('unsupported notification post projection')
    def rows(value):
        if not isinstance(value,list): raise ValueError('post rows required')
        result=[]
        for row in value:
            if not isinstance(row,list): raise ValueError('post row required')
            output=[]
            for node in row:
                if not isinstance(node,dict) or ('style' in node and node['style']!=[]):
                    raise ValueError('unsupported notification formatting')
                if node.get('tag')=='at':
                    if (set(node)-{'tag','user_id','user_name','style'}
                            or not isinstance(node.get('user_id'),str) or not node['user_id']
                            or node['user_id'] not in {target,mention_key}
                            or ('user_name' in node and not isinstance(node['user_name'],str))):
                        raise ValueError('notification target projection mismatch')
                    output.append({'tag':'at','user_id':target})
                elif node.get('tag')=='text':
                    if set(node)-{'tag','text','style'} or not isinstance(node.get('text'),str):
                        raise ValueError('unsupported notification text projection')
                    output.append({'tag':'text','text':node['text']})
                else: raise ValueError('unsupported notification element')
            result.append(output)
        return result
    content=rows(post['content'])
    if 'content_v2' in post and rows(post['content_v2'])!=content:
        raise ValueError('notification v2 projection differs')
    return {'title':post['title'],'content':content}


class FeishuNotificationTransport(FeishuFeedbackTransport):
    def _json(self, response, *, create=False):
        if not response.success():
            # Invalid-parameter rejection is definitive; unclassified failures
            # are uncertain and must never trigger a new UUID or retry.
            if create and response.code == 230001:
                raise FeedbackRejected(response.code)
            raise FeedbackUncertain(response.code)
        result = json.loads(response.raw.content)
        if type(result.get('code')) is not int or result['code'] != 0:
            raise FeedbackUncertain(None)
        return result['data']

    def _matches(self, message, item):
        return matches_notification(message, item, self.endpoint)

    def send(self, item):
        from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody, GetMessageRequest
        request = CreateMessageRequest.builder().receive_id_type('chat_id').request_body(
            CreateMessageRequestBody.builder().receive_id(self.endpoint.chat_id).msg_type('post')
            .content(item['content']).uuid(item['key']).build()).build()
        response = self.client.im.v1.message.create(request)
        self._json(response, create=True)
        message_id = getattr(response.data, 'message_id', None)
        if not isinstance(message_id,str) or not message_id.startswith('om_'):
            raise FeedbackUncertain(None)
        data = self._json(self.client.im.v1.message.get(GetMessageRequest.builder().message_id(message_id).build()))
        messages = data.get('items', [])
        if (len(messages) != 1 or messages[0]['message_id'] != message_id
                or not self._matches(messages[0],item)):
            raise FeedbackUncertain(None)
        return message_id

    def find(self, item, *, start_time, end_time):
        from lark_oapi.api.im.v1 import ListMessageRequest
        if (type(start_time) is not int or type(end_time) is not int or start_time < 0
                or start_time > int(item['created_at']) or item['attempted_at'] is None
                or end_time <= int(item['attempted_at'])+1 or end_time <= start_time):
            raise ValueError('complete notice time window required')
        token, seen, found = None, set(), set()
        for _ in range(self.MAX_PAGES):
            builder = ListMessageRequest.builder().container_id_type('chat').container_id(self.endpoint.chat_id)
            builder.start_time(str(start_time)).end_time(str(end_time)).sort_type('ByCreateTimeAsc').page_size(50)
            if token:
                builder.page_token(token)
            data = self._json(self.client.im.v1.message.list(builder.build()))
            for message in data.get('items', []):
                if self._matches(message,item):
                    created = int(message['create_time'])
                    if not start_time*1000 <= created < end_time*1000:
                        raise FeedbackUncertain(None)
                    found.add(message['message_id'])
            if data.get('has_more') is False:
                if len(found) > 1:
                    raise FeedbackUncertain(None)
                return next(iter(found),None)
            token = data.get('page_token')
            if not token or token in seen:
                raise FeedbackUncertain(None)
            seen.add(token)
        raise FeedbackUncertain(None)


def matches_notification(message, item, endpoint):
    """Pure official-message matcher shared by delivery and consent verification."""
    try:
        if (message['chat_id'] != endpoint.chat_id or message.get('deleted') is not False
                or message['msg_type'] != 'post' or
                (message['sender']['id'],message['sender']['id_type'],message['sender']['sender_type']) !=
                (endpoint.app_id,'app_id','app')):
            return False
        mentions = message.get('mentions', [])
        if len(mentions) != 1 or (mentions[0]['id'],mentions[0]['id_type']) != (item['target'],'open_id'):
            return False
        mention_key = mentions[0].get('key')
        if not isinstance(mention_key,str) or not mention_key:
            return False
        actual = json.loads(message['body']['content'])
        actual = actual.get('zh_cn', actual)
        ats = [e for row in actual['content'] for e in row if e.get('tag') == 'at']
        if (len(ats) != 1 or not isinstance(ats[0].get('user_id'),str)
                or not ats[0]['user_id'] or ats[0]['user_id'] not in {item['target'],mention_key}):
            return False
        return (_canonical_post(actual,item['target'],mention_key)
                == _canonical_post(json.loads(item['content'])['zh_cn'],item['target'],mention_key))
    except (KeyError,TypeError,ValueError,AttributeError):
        return False
