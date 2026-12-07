"""Bounded official Feishu SDK transport; uncertain receipts remain unknown."""
import json
import math
import time


class FeedbackRejected(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f'feedback rejected code={code}')


class FeedbackUncertain(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f'feedback API outcome unknown code={code}')


class FeishuFeedbackTransport:
    MAX_PAGES = 100

    def __init__(self, endpoint, client):
        config = getattr(client, '_config', None)
        timeout = getattr(config, 'timeout', None)
        if getattr(config, 'app_id', None) != endpoint.app_id:
            raise ValueError('feedback SDK application mismatch')
        if isinstance(timeout, bool) or not isinstance(timeout, (int,float)) or not math.isfinite(timeout) or timeout <= 0 or timeout > 5:
            raise ValueError('feedback SDK timeout must be finite and at most five seconds')
        self.endpoint, self.client = endpoint, client

    @staticmethod
    def _data(response):
        if not response.success(): raise FeedbackUncertain(response.code)
        if response.data is None: raise RuntimeError('feedback receipt unknown')
        return response.data

    def _reaction(self, reaction, item):
        operator = getattr(reaction, 'operator', None)
        emoji = getattr(reaction, 'reaction_type', None)
        if (getattr(operator, 'operator_type', None) == 'app'
            and getattr(operator, 'operator_id', None) == self.endpoint.app_id
            and getattr(emoji, 'emoji_type', None) == item['emoji']):
            rid = getattr(reaction, 'reaction_id', None)
            if isinstance(rid, str) and rid: return rid
        return None

    @staticmethod
    def _call_with_retry(fn, request):
        for attempt in range(1, 4):
            try:
                return fn(request)
            except (ConnectionError, TimeoutError, OSError):
                if attempt == 3:
                    raise
                time.sleep(0.5 * attempt)

    def send(self, item):
        from lark_oapi.api.im.v1 import (CreateMessageReactionRequest, CreateMessageReactionRequestBody,
            Emoji, CreateMessageRequest, CreateMessageRequestBody)
        if item['kind']=='reaction':
            request = CreateMessageReactionRequest.builder().message_id(item['message_id']).request_body(
                CreateMessageReactionRequestBody.builder().reaction_type(Emoji.builder().emoji_type(item['emoji']).build()).build()).build()
            receipt = self._reaction(self._data(self._call_with_retry(self.client.im.v1.message_reaction.create, request)), item)
        elif item['kind']=='notice':
            if not item.get('target') or not item.get('notice_uuid'):
                raise ValueError('missing notice identity')
            labels = {'execution_unknown':'执行状态待核对', 'delivery_unknown':'发送状态待核对', 'lease_expired':'执行租约已过期'}
            text = (f" {labels[item['category']]}。请求者：{item.get('requester', item['source_agent'])}；执行者：{self.endpoint.agent}；任务：{item['task']}；原消息：{item['message_id']}。"
                    '已有事实：本地记录尚无可靠完成回执。下一步：核对原宿主执行/发送状态，无需重复项目授权。')
            content = json.dumps({'zh_cn':{'title':'协作状态待核对','content':[[{'tag':'at','user_id':item['target']},{'tag':'text','text':text}]]}}, ensure_ascii=False)
            request = CreateMessageRequest.builder().receive_id_type('chat_id').request_body(
                CreateMessageRequestBody.builder().receive_id(self.endpoint.chat_id).msg_type('post').content(content).uuid(item['notice_uuid']).build()).build()
            receipt = getattr(self._data(self._call_with_retry(self.client.im.v1.message.create, request)), 'message_id', None)
        else: raise ValueError('unsupported feedback kind')
        if not isinstance(receipt, str) or not receipt: raise RuntimeError('feedback receipt unknown')
        return receipt

    def find_reaction(self, item):
        from lark_oapi.api.im.v1 import ListMessageReactionRequest
        token, seen, found = None, set(), None
        for _ in range(self.MAX_PAGES):
            builder = ListMessageReactionRequest.builder().message_id(item['message_id']).page_size(50)
            if token: builder.page_token(token)
            data = self._data(self.client.im.v1.message_reaction.list(builder.build()))
            for reaction in getattr(data, 'items', None) or []:
                found = self._reaction(reaction, item) or found
            if getattr(data, 'has_more', None) is False: return found
            token = getattr(data, 'page_token', None)
            if not token or token in seen: raise RuntimeError('feedback pagination incomplete')
            seen.add(token)
        raise RuntimeError('feedback pagination limit')
