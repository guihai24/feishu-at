"""Pure official receipt matcher shared by service and the SDK transport."""
import json
import re
from uuid import NAMESPACE_URL, uuid5

from .notification_transport import _canonical_post


def matches_channel_message(message, item, operation, endpoint):
    """Compare exact internally bound receipt, destination and persisted post."""
    try:
        snapshot = operation['snapshot']
        channel = item['channel']
        target = snapshot['target']
        expected_uuid = str(uuid5(NAMESPACE_URL, 'fac-channel/1/' + endpoint.scope + '/' + operation['key'] + '/' + channel))
        if (channel not in {'dm', 'group'} or item['key'] != operation['key']
                or item['uuid'] != expected_uuid or not item['content']
                or not re.fullmatch(r'om_[A-Za-z0-9_]{1,157}', item['receipt'])
                or not re.fullmatch(r'oc_[A-Za-z0-9_]{1,157}', item['chat_id'])
                or message['message_id'] != item['receipt'] or message['chat_id'] != item['chat_id']
                or message.get('deleted') is not False or message['msg_type'] != 'post'
                or (message['sender']['id'], message['sender']['id_type'], message['sender']['sender_type']) !=
                   (endpoint.app_id, 'app_id', 'app')):
            return False
        if channel == 'dm' and item['chat_id'] == endpoint.chat_id:
            return False
        if channel == 'group' and item['chat_id'] != endpoint.chat_id:
            return False
        mentions = message.get('mentions', [])
        if not isinstance(mentions, list):
            return False
        mention_key = None
        if channel == 'dm':
            if mentions:
                return False
        else:
            if len(mentions) != 1 or (mentions[0]['id'], mentions[0]['id_type']) != (target, 'open_id'):
                return False
            mention_key = mentions[0].get('key')
            if not isinstance(mention_key, str) or not mention_key:
                return False
        actual = json.loads(message['body']['content'])
        if 'zh_cn' in actual and set(actual) != {'zh_cn'}:
            return False
        actual = actual.get('zh_cn', actual)
        expected = json.loads(item['content'])
        if set(expected) != {'zh_cn'}:
            return False
        normalized = _canonical_post(actual, target, mention_key)
        persisted = _canonical_post(expected['zh_cn'], target, mention_key)
        ats = [e for row in normalized['content'] for e in row if e['tag'] == 'at']
        return (len(ats) == (1 if channel == 'group' else 0) and normalized == persisted
                and normalized['title'] == ('协作操作确认' if channel == 'dm' else '协作决定状态')
                and operation['key'] in ''.join(e.get('text', '') for row in normalized['content'] for e in row))
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
        return False
