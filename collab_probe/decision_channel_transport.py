"""Directed current-app SDK sends and bounded official channel reconciliation."""
import math
import re
from uuid import NAMESPACE_URL, uuid5

from .confirmation_service import _timestamp
from .decision_channel_evidence import matches_channel_message
from .decision_channel_store import _key
from .feedback_transport import FeedbackUncertain
from .notification_transport import FeishuNotificationTransport


class FeishuDecisionChannelTransport(FeishuNotificationTransport):
    def _json(self, response, *, create=False):
        try:
            data = super()._json(response, create=create)
        except (ValueError, KeyError, AttributeError, TypeError) as exc:
            raise FeedbackUncertain(None) from exc
        if not isinstance(data, dict):
            raise FeedbackUncertain(None)
        return data

    def _identity(self, item, operation):
        try:
            snapshot, channel = operation['snapshot'], item['channel']
            expected_uuid = str(uuid5(NAMESPACE_URL, 'fac-channel/1/' + self.endpoint.scope +
                                     '/' + operation['key'] + '/' + channel))
            if (snapshot['source'] != 'ordinary' or snapshot['target'] != snapshot['requester']
                    or not isinstance(snapshot['requester'], str)
                    or not re.fullmatch(r'ou_[A-Za-z0-9_]{1,157}', snapshot['requester'])
                    or channel not in {'dm', 'group'} or item['key'] != operation['key']
                    or operation['key'] != _key(self.endpoint.scope, snapshot)
                    or item['uuid'] != expected_uuid or not isinstance(item['content'], str)
                    or not item['content']):
                raise ValueError('persisted direct-human channel identity required')
            for name in ('created_at', 'attempted_at'):
                value = item[name]
                if (isinstance(value, bool) or not isinstance(value, (int, float))
                        or not math.isfinite(value) or value < 0):
                    raise ValueError('finite channel attempt time required')
            if item['attempted_at'] < item['created_at']:
                raise ValueError('channel attempt cannot precede creation')
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError('persisted channel identity required') from exc

    @staticmethod
    def _time(message):
        try:
            return _timestamp(message)
        except (ValueError, AttributeError, TypeError) as exc:
            raise FeedbackUncertain(None) from exc

    def send(self, item, operation, on_created):
        from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody, GetMessageRequest
        self._identity(item, operation)
        if (item.get('state') != 'attempting' or item.get('receipt') or item.get('chat_id')
                or not callable(on_created)):
            raise ValueError('new claimed channel attempt and receipt callback required')
        channel = item['channel']
        request = CreateMessageRequest.builder().receive_id_type(
            'open_id' if channel == 'dm' else 'chat_id').request_body(
                CreateMessageRequestBody.builder().receive_id(
                    operation['snapshot']['requester'] if channel == 'dm' else self.endpoint.chat_id)
                .msg_type('post').content(item['content']).uuid(item['uuid']).build()).build()
        created = self._json(self.client.im.v1.message.create(request), create=True)
        receipt, chat_id = created.get('message_id'), created.get('chat_id')
        sender = created.get('sender')
        if (not isinstance(receipt, str) or not re.fullmatch(r'om_[A-Za-z0-9_]{1,157}', receipt)
                or not isinstance(chat_id, str) or not re.fullmatch(r'oc_[A-Za-z0-9_]{1,157}', chat_id)
                or created.get('msg_type') != 'post'
                or not isinstance(sender, dict)
                or (sender.get('id'), sender.get('id_type'), sender.get('sender_type')) !=
                    (self.endpoint.app_id, 'app_id', 'app')
                or (channel == 'dm' and chat_id == self.endpoint.chat_id)
                or (channel == 'group' and chat_id != self.endpoint.chat_id)):
            raise FeedbackUncertain(None)
        on_created(receipt, chat_id)
        bound = item | dict(receipt=receipt, chat_id=chat_id)
        data = self._json(self.client.im.v1.message.get(GetMessageRequest.builder().message_id(receipt).build()))
        messages = data.get('items')
        if (not isinstance(messages, list) or len(messages) != 1
                or not matches_channel_message(messages[0], bound, operation, self.endpoint)
                or self._time(messages[0]) < int(item['attempted_at'] * 1000)):
            raise FeedbackUncertain(None)
        return dict(message_id=receipt, chat_id=chat_id)

    def find(self, item, operation, *, start_time, end_time):
        from lark_oapi.api.im.v1 import ListMessageRequest
        self._identity(item, operation)
        if (type(start_time) is not int or type(end_time) is not int or start_time < 0
                or start_time > int(item['created_at'])
                or end_time <= int(item['attempted_at']) + 1 or end_time <= start_time):
            raise ValueError('complete channel time window required')
        if not item.get('receipt') or not item.get('chat_id'):
            # The driver has no trusted DM binding when the entire create reply was lost.
            return None
        chat_id = item['chat_id']
        if (not isinstance(item['receipt'], str)
                or not re.fullmatch(r'om_[A-Za-z0-9_]{1,157}', item['receipt'])
                or not isinstance(chat_id, str) or not re.fullmatch(r'oc_[A-Za-z0-9_]{1,157}', chat_id)
                or (item['channel'] == 'dm' and chat_id == self.endpoint.chat_id)
                or (item['channel'] == 'group' and chat_id != self.endpoint.chat_id)):
            raise ValueError('persisted official channel binding required')
        token, seen, found, previous_time = None, set(), set(), None
        for _ in range(self.MAX_PAGES):
            builder = ListMessageRequest.builder().container_id_type('chat').container_id(chat_id)
            builder.start_time(str(start_time)).end_time(str(end_time)).sort_type('ByCreateTimeAsc').page_size(50)
            if token is not None:
                builder.page_token(token)
            data = self._json(self.client.im.v1.message.list(builder.build()))
            messages = data.get('items')
            if (not isinstance(messages, list) or len(messages) > 50
                    or type(data.get('has_more')) is not bool):
                raise FeedbackUncertain(None)
            for message in messages:
                created = self._time(message)
                if (message.get('chat_id') != chat_id
                        or not start_time * 1000 <= created < end_time * 1000
                        or (previous_time is not None and created < previous_time)):
                    raise FeedbackUncertain(None)
                previous_time = created
                # Detect duplicate disclosures too, but never replace the saved receipt.
                candidate = item | dict(receipt=message.get('message_id'))
                if (created >= int(item['attempted_at'] * 1000)
                        and matches_channel_message(message, candidate, operation, self.endpoint)):
                    if message['message_id'] in found:
                        raise FeedbackUncertain(None)
                    found.add(message['message_id'])
            if data['has_more'] is False:
                if len(found) > 1:
                    raise FeedbackUncertain(None)
                if found == {item['receipt']}:
                    return dict(message_id=item['receipt'], chat_id=chat_id)
                return None
            token = data.get('page_token')
            if not isinstance(token, str) or not token or token in seen:
                raise FeedbackUncertain(None)
            seen.add(token)
        raise FeedbackUncertain(None)
