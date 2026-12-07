"""Real channel SQLite; replace only official remote message queries."""
from contextlib import contextmanager
from copy import deepcopy
import importlib
import json
from pathlib import Path

from notification_helpers import DISCLOSURE, MUSE, USER, ordinary, services
from test_muse_adapter import QueryAPI

PRIVATE = dict(purpose='PRIVATE_PURPOSE 操作核对', impact='PRIVATE_IMPACT 只读',
               reason='PRIVATE_REASON 需要决定', risk='low', risk_basis='PRIVATE_BASIS 无写入')


def service_class():
    assert (Path(__file__).resolve().parents[1] / 'collab_probe' / 'decision_channel_service.py').is_file(), 'channel evidence service required'
    return importlib.import_module('collab_probe.decision_channel_service').DecisionChannelService


def response(message):
    return {'code': 0, 'data': {'items': [message]}}


def delivered(service, api, operation, channel, *, state='sent'):
    # Internal driver callback persists create receipt, never a user supplied proof.
    with service.notifications.network_lock() as acquired:
        assert acquired
        item = service.store.claim(operation['key'], channel, service.render(operation, channel,
                                   service.store.delivery(operation['key'], 'dm')['state']))
        notice = deepcopy(api.responses['om_assignment']['data']['items'][0])
        notice.update(message_id='om_' + channel + '_notice', create_time='1001000', msg_type='post',
                      chat_id='oc_dm' if channel == 'dm' else MUSE.chat_id)
        notice.pop('parent_id', None); notice.pop('root_id', None)
        notice['sender'] = dict(id=MUSE.app_id, id_type='app_id', sender_type='app')
        notice['body']['content'] = item['content']
        notice['mentions'] = [] if channel == 'dm' else [dict(id=USER, id_type='open_id', key='@_user_1')]
        api.responses[notice['message_id']] = response(notice)
        service.store.note_receipt(item['key'], channel, item['uuid'], notice['message_id'], notice['chat_id'])
        service.store.finish(item['key'], channel, item['uuid'], state)
    return notice


def reply(api, notice, *, text='同意', mid=None):
    m = deepcopy(api.responses['om_assignment']['data']['items'][0])
    m.update(message_id=mid or ('om_' + ('dm' if notice['chat_id'] == 'oc_dm' else 'group') + '_reply'),
             create_time='1002000', chat_id=notice['chat_id'], parent_id=notice['message_id'],
             root_id=notice.get('root_id') or notice['message_id'], msg_type='text')
    m['sender'] = dict(id=USER, id_type='open_id', sender_type='user')
    m['mentions'] = []
    m['body']['content'] = json.dumps({'text': text})
    api.responses[m['message_id']] = response(m)
    return m


@contextmanager
def channel_services(path, *, count=1, channels=('dm', 'group')):
    with services(path / 's' / 'db', count) as (notifications, adapters):
        svc = service_class()(notifications[0])
        api = QueryAPI(ordinary())
        api.responses['om_assignment']['data']['items'][0]['create_time'] = '1000000'
        operation = svc.register('om_assignment', api, **PRIVATE)
        for channel in channels:
            reply(api, delivered(svc, api, operation, channel))
        yield svc, api, operation['key']


class RemoteDriver:
    """Task 3 contract fixture: SDK object creation, remote send/find substituted."""
    endpoint = MUSE

    def __init__(self, service, api, *, failure=None, callback=True):
        self.service, self.api = service, api
        self.failure, self.callback = failure, callback
        self.requests = []
        self.finds = []

    def send(self, item, operation, on_created):
        import warnings
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore', category=DeprecationWarning, module=r'lark_oapi\..*')
            from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody
        assert not self.service.store.ledger.db.in_transaction
        channel = item['channel']
        receive_id = operation['snapshot']['target'] if channel == 'dm' else MUSE.chat_id
        request = CreateMessageRequest.builder().receive_id_type('open_id' if channel == 'dm' else 'chat_id').request_body(
            CreateMessageRequestBody.builder().receive_id(receive_id).msg_type('post').content(item['content']).uuid(item['uuid']).build()).build()
        self.requests.append(request)
        if self.failure == 'reject':
            from collab_probe.feedback_transport import FeedbackRejected
            raise FeedbackRejected(230001)
        original = self.api.responses[operation['snapshot']['message']]['data']['items'][0]
        message = deepcopy(original)
        message.update(message_id='om_' + channel + '_created', create_time='1001000',
                       msg_type='post', chat_id='oc_dm' if channel == 'dm' else MUSE.chat_id)
        message.pop('parent_id', None); message.pop('root_id', None)
        message['sender'] = dict(id=MUSE.app_id, id_type='app_id', sender_type='app')
        message['mentions'] = [] if channel == 'dm' else [dict(id=USER, id_type='open_id', key='@_user_1')]
        message['body']['content'] = item['content']
        self.api.responses[message['message_id']] = response(message)
        if self.callback:
            on_created(message['message_id'], message['chat_id'])
        if self.failure == 'unknown':
            raise TimeoutError('PRIVATE_TIMEOUT_CONTENT')
        return dict(message_id=message['message_id'], chat_id=message['chat_id'])

    def find(self, item, operation, *, start_time, end_time):
        assert not self.service.store.ledger.db.in_transaction
        self.finds.append((item, operation, start_time, end_time))
        if self.failure == 'unknown':
            raise TimeoutError('PRIVATE_PAGINATION_UNAVAILABLE')
        return dict(message_id=item['receipt'], chat_id=item['chat_id'])
