"""Real SQLite and SDK builders; substitute only remote create/get/list I/O."""
from contextlib import contextmanager
from copy import deepcopy
import importlib
import json
from pathlib import Path
from types import SimpleNamespace as N
import warnings

import pytest

from collab_probe.feedback_transport import FeedbackRejected, FeedbackUncertain
from decision_channel_helpers import channel_services, response
from notification_helpers import MUSE, USER


def transport_class():
    assert (Path(__file__).resolve().parents[1] / 'collab_probe' /
            'decision_channel_transport.py').is_file(), 'real channel SDK driver required'
    return importlib.import_module('collab_probe.decision_channel_transport').FeishuDecisionChannelTransport


def sdk_response(kind, payload):
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore', category=DeprecationWarning, module=r'lark_oapi\..*')
        from lark_oapi.api.im.v1 import CreateMessageResponse, GetMessageResponse, ListMessageResponse
        from lark_oapi.core.model import RawResponse
    result = {'create': CreateMessageResponse, 'get': GetMessageResponse,
              'list': ListMessageResponse}[kind](payload)
    result.raw = RawResponse()
    result.raw.content = json.dumps(payload, ensure_ascii=False).encode()
    return result


def official(item):
    post = json.loads(item['content'])['zh_cn']
    for row in post['content']:
        for node in row:
            node['style'] = []
            if node['tag'] == 'at':
                node.update(user_id='@_user_1', user_name='原本人')
    post['content_v2'] = deepcopy(post['content'])
    return dict(message_id='om_' + item['channel'] + '_actual',
                chat_id='oc_dm_actual' if item['channel'] == 'dm' else MUSE.chat_id,
                msg_type='post', deleted=False, updated=True,
                create_time=str(int(item['attempted_at'] * 1000) + 1),
                sender=dict(id=MUSE.app_id, id_type='app_id', sender_type='app'),
                mentions=[] if item['channel'] == 'dm' else
                    [dict(id=USER, id_type='open_id', key='@_user_1')],
                body=dict(content=json.dumps(post, ensure_ascii=False)))


@contextmanager
def channel_sdk_fixture(tmp_path, channel='dm'):
    with channel_services(tmp_path, channels=()) as (service, api, key):
        operation = service.store.get(key)
        with service.notifications.network_lock() as acquired:
            assert acquired
            item = service.store.claim(key, channel, service.render(operation, channel, 'pending'))
            message = official(item)
            with warnings.catch_warnings():
                warnings.filterwarnings('ignore', category=DeprecationWarning, module=r'lark_oapi\..*')
                import lark_oapi
            sdk = lark_oapi.Client.builder().app_id(MUSE.app_id).app_secret('offline_fixture').timeout(5).build()
            state = N(service=service, api=api, operation=operation, item=item, message=message,
                      sdk=sdk, requests=[], gets=[], lists=[], captured=[],
                      create_payload={'code': 0, 'data': deepcopy(message)},
                      get_payload=response(deepcopy(message)), pages=[], events=[])

            def create(request):
                assert not service.store.ledger.db.in_transaction
                state.requests.append(request)
                state.events.append('create')
                if isinstance(state.create_payload, Exception):
                    raise state.create_payload
                return sdk_response('create', state.create_payload)

            def get(request):
                assert not service.store.ledger.db.in_transaction
                state.gets.append(request)
                state.events.append('get')
                stored = service.store.delivery(key, channel)
                assert (stored['receipt'], stored['chat_id']) == state.captured[-1]
                if isinstance(state.get_payload, Exception):
                    raise state.get_payload
                return sdk_response('get', state.get_payload)

            def list_messages(request):
                assert not service.store.ledger.db.in_transaction
                state.lists.append(request)
                payload = state.pages.pop(0)
                if isinstance(payload, Exception):
                    raise payload
                return sdk_response('list', payload)

            def on_created(receipt, chat_id):
                state.events.append('persist')
                state.captured.append((receipt, chat_id))
                service.store.note_receipt(key, channel, item['uuid'], receipt, chat_id)

            state.on_created = on_created
            sdk.im.v1.message.create = create
            sdk.im.v1.message.get = get
            sdk.im.v1.message.list = list_messages
            yield state


@pytest.mark.parametrize('channel', ['dm', 'group'])
def test_sdk_request_targets_grounded_requester_and_persists_before_get(tmp_path, channel):
    # Wrong receive_id_type/UUID or GET-before-persist breaks directed app binding.
    with channel_sdk_fixture(tmp_path, channel) as f:
        result = transport_class()(MUSE, f.sdk).send(f.item, f.operation, f.on_created)
        request = f.requests[0]
        assert request.receive_id_type == ('open_id' if channel == 'dm' else 'chat_id')
        assert request.request_body.receive_id == (USER if channel == 'dm' else MUSE.chat_id)
        assert request.request_body.uuid == f.item['uuid']
        assert request.request_body.msg_type == 'post'
        assert request.request_body.content == f.item['content']
        assert result == dict(message_id='om_' + channel + '_actual',
                              chat_id='oc_dm_actual' if channel == 'dm' else MUSE.chat_id)
        assert f.gets[0].message_id == result['message_id']
        assert f.events == ['create', 'persist', 'get']


@pytest.mark.parametrize('change', ['source', 'target', 'requester', 'version', 'key', 'uuid',
                                  'channel', 'empty_content', 'missing_attempt', 'infinite_attempt'])
def test_invalid_source_or_delivery_identity_never_creates_a_message(tmp_path, change):
    with channel_sdk_fixture(tmp_path) as f:
        item, operation = deepcopy(f.item), deepcopy(f.operation)
        if change == 'source': operation['snapshot']['source'] = 'ordinary_peer'
        elif change == 'target': operation['snapshot']['target'] = 'ou_other'
        elif change == 'requester': operation['snapshot']['requester'] = ''
        elif change == 'version': operation['snapshot']['version'] = '0' * 64
        elif change == 'key': item['key'] = 'wrong_key'
        elif change == 'uuid': item['uuid'] = operation['key']
        elif change == 'channel': item['channel'] = 'other'
        elif change == 'empty_content': item['content'] = ''
        elif change == 'missing_attempt': item['attempted_at'] = None
        else: item['attempted_at'] = float('inf')
        with pytest.raises(ValueError):
            transport_class()(MUSE, f.sdk).send(item, operation, f.on_created)
        assert not f.requests and not f.captured


@pytest.mark.parametrize('app,timeout', [('cli_foreign', 5), (MUSE.app_id, None),
    (MUSE.app_id, True), (MUSE.app_id, 0), (MUSE.app_id, 6),
    (MUSE.app_id, float('nan')), (MUSE.app_id, float('inf'))])
def test_sdk_binding_and_finite_timeout_are_required(tmp_path, app, timeout):
    with channel_sdk_fixture(tmp_path) as f:
        f.sdk._config.app_id, f.sdk._config.timeout = app, timeout
        with pytest.raises(ValueError): transport_class()(MUSE, f.sdk)
        assert not f.requests


@pytest.mark.parametrize('channel', ['dm', 'group'])
@pytest.mark.parametrize('fault', ['sender', 'sender_type', 'id_type', 'chat', 'message_id',
                                 'missing_sender', 'missing_chat', 'type'])
def test_create_must_bind_an_actual_current_app_channel_before_callback(tmp_path, channel, fault):
    with channel_sdk_fixture(tmp_path, channel) as f:
        m = f.create_payload['data']
        if fault == 'sender': m['sender']['id'] = 'cli_foreign'
        elif fault == 'sender_type': m['sender']['sender_type'] = 'user'
        elif fault == 'id_type': m['sender']['id_type'] = 'open_id'
        elif fault == 'chat': m['chat_id'] = MUSE.chat_id if channel == 'dm' else 'oc_foreign'
        elif fault == 'message_id': m['message_id'] = 'om_bad value'
        elif fault == 'missing_sender': m.pop('sender')
        elif fault == 'missing_chat': m.pop('chat_id')
        else: m['msg_type'] = 'text'
        with pytest.raises(FeedbackUncertain):
            transport_class()(MUSE, f.sdk).send(f.item, f.operation, f.on_created)
        assert not f.captured and not f.gets


def test_create_sender_tenant_metadata_does_not_change_app_binding(tmp_path):
    with channel_sdk_fixture(tmp_path) as f:
        f.create_payload['data']['sender']['tenant_key'] = 'offline_tenant'
        assert transport_class()(MUSE, f.sdk).send(f.item, f.operation, f.on_created)['chat_id'] == 'oc_dm_actual'


def changed_message(message, fault, item):
    m = deepcopy(message)
    if fault == 'sender': m['sender']['id'] = 'cli_foreign'
    elif fault == 'chat': m['chat_id'] = 'oc_other'
    elif fault == 'deleted': m['deleted'] = True
    elif fault == 'missing_deleted': m.pop('deleted')
    elif fault == 'type': m['msg_type'] = 'text'
    elif fault == 'receipt': m['message_id'] = 'om_other'
    elif fault == 'missing_time': m.pop('create_time')
    elif fault == 'time_type': m['create_time'] = int(m['create_time'])
    elif fault == 'invalid_time': m['create_time'] = 'NaN'
    elif fault == 'before_attempt': m['create_time'] = str(int(item['attempted_at'] * 1000) - 1)
    elif fault == 'mentions': m['mentions'] = [dict(id='ou_other', id_type='open_id', key='@_user_1')]
    else:
        post = json.loads(m['body']['content'])
        if fault == 'v2': post['content_v2'][-1][-1]['text'] += 'changed'
        elif fault == 'extra': post['content'].append([dict(tag='text', text='extra')])
        elif fault == 'style': post['content'][0][0]['style'] = ['bold']
        elif fault == 'foreign_locale': post = dict(zh_cn=post, en_us=post)
        elif fault == 'title': post['title'] = 'changed'
        elif fault == 'key':
            post['content'][0][-1]['text'] = post['content'][0][-1]['text'].replace(item['key'], 'wrong_key')
        elif fault == 'missing_at': post['content'][0].pop(0)
        m['body']['content'] = json.dumps(post, ensure_ascii=False)
    return m


@pytest.mark.parametrize('channel', ['dm', 'group'])
@pytest.mark.parametrize('fault', ['sender', 'chat', 'deleted', 'missing_deleted', 'type', 'receipt',
    'missing_time', 'time_type', 'invalid_time', 'before_attempt', 'mentions', 'v2', 'extra',
    'style', 'foreign_locale', 'title', 'key'])
def test_mismatched_get_never_claims_sent_after_persisting_receipt(tmp_path, channel, fault):
    with channel_sdk_fixture(tmp_path, channel) as f:
        f.get_payload = response(changed_message(f.message, fault, f.item))
        with pytest.raises(RuntimeError):
            transport_class()(MUSE, f.sdk).send(f.item, f.operation, f.on_created)
        assert f.captured == [('om_' + channel + '_actual', f.message['chat_id'])]
        assert f.events == ['create', 'persist', 'get']


@pytest.mark.parametrize('phase', ['create', 'get'])
@pytest.mark.parametrize('failure', [230001, 230002, TimeoutError('remote uncertainty')])
def test_only_known_invalid_parameter_create_rejection_is_definitive(tmp_path, phase, failure):
    with channel_sdk_fixture(tmp_path) as f:
        payload = failure if isinstance(failure, Exception) else {'code': failure, 'data': {}}
        setattr(f, phase + '_payload', payload)
        expected = FeedbackRejected if phase == 'create' and failure == 230001 else RuntimeError
        if isinstance(failure, TimeoutError): expected = TimeoutError
        with pytest.raises(expected):
            transport_class()(MUSE, f.sdk).send(f.item, f.operation, f.on_created)
        assert len(f.requests) == 1
        assert f.captured == ([] if phase == 'create' else [('om_dm_actual', 'oc_dm_actual')])


def bound_item(f):
    f.service.store.note_receipt(f.item['key'], f.item['channel'], f.item['uuid'],
                               f.message['message_id'], f.message['chat_id'])
    f.service.store.finish(f.item['key'], f.item['channel'], f.item['uuid'], 'unknown')
    return f.service.store.delivery(f.item['key'], f.item['channel'])


def page(items, *, more=False, token=None):
    payload = {'code': 0, 'data': dict(items=items, has_more=more)}
    if token is not None: payload['data']['page_token'] = token
    return payload


def find(transport, item, operation):
    return transport.find(item, operation, start_time=int(item['created_at']) - 1,
                          end_time=int(item['attempted_at']) + 2)


@pytest.mark.parametrize('channel', ['dm', 'group'])
def test_full_pages_use_only_persisted_chat_and_complete_ascending_window(tmp_path, channel):
    with channel_sdk_fixture(tmp_path, channel) as f:
        item = bound_item(f)
        unrelated = []
        for n in range(50):
            other = deepcopy(f.message)
            other['message_id'], other['body']['content'] = 'om_unrelated_' + str(n), '{}'
            unrelated.append(other)
        f.pages = [page(unrelated, more=True, token='next'), page([f.message])]
        result = find(transport_class()(MUSE, f.sdk), item, f.operation)
        assert result == dict(message_id=f.message['message_id'], chat_id=f.message['chat_id'])
        assert len(f.lists) == 2 and not f.requests
        for request in f.lists:
            assert (request.container_id_type, request.container_id) == ('chat', f.message['chat_id'])
            assert request.start_time == str(int(item['created_at']) - 1)
            assert request.end_time == str(int(item['attempted_at']) + 2)
            assert (request.sort_type, request.page_size) == ('ByCreateTimeAsc', 50)
        assert f.lists[0].page_token is None and f.lists[1].page_token == 'next'


@pytest.mark.parametrize('missing', ['receipt', 'chat_id', 'both'])
def test_lost_create_response_never_invents_a_private_chat_or_retries(tmp_path, missing):
    with channel_sdk_fixture(tmp_path) as f:
        item = f.item.copy()
        if missing != 'chat_id': item['receipt'] = None
        if missing != 'receipt': item['chat_id'] = None
        assert find(transport_class()(MUSE, f.sdk), item, f.operation) is None
        assert not f.lists and not f.requests and not f.captured


@pytest.mark.parametrize('fault', ['loop', 'missing_token', 'missing_has_more', 'invalid_has_more',
                                 'multiple', 'limit', 'malformed_items', 'missing_items', 'wrong_chat',
                                 'out_of_window', 'bad_time', 'late_error'])
def test_incomplete_or_ambiguous_pages_cannot_reconcile(tmp_path, fault):
    with channel_sdk_fixture(tmp_path) as f:
        item = bound_item(f)
        if fault == 'loop': f.pages = [page([f.message], more=True, token='repeat')] * 2
        elif fault == 'missing_token': f.pages = [page([f.message], more=True)]
        elif fault in {'missing_has_more', 'invalid_has_more'}:
            p = page([f.message]); p['data'].pop('has_more')
            if fault == 'invalid_has_more': p['data']['has_more'] = 'false'
            f.pages = [p]
        elif fault == 'multiple':
            m = deepcopy(f.message); m['message_id'] = 'om_duplicate'
            f.pages = [page([f.message], more=True, token='next'), page([m])]
        elif fault == 'limit': f.pages = [page([], more=True, token=str(n)) for n in range(101)]
        elif fault == 'malformed_items': f.pages = [page(None)]
        elif fault == 'missing_items': f.pages = [{'code': 0, 'data': {'has_more': False}}]
        elif fault == 'wrong_chat': f.pages = [page([changed_message(f.message, 'chat', item)])]
        elif fault == 'out_of_window':
            m = deepcopy(f.message); m['create_time'] = str((int(item['attempted_at']) + 2) * 1000)
            f.pages = [page([m])]
        elif fault == 'bad_time': f.pages = [page([changed_message(f.message, 'invalid_time', item)])]
        else: f.pages = [page([f.message], more=True, token='next'), {'code': 230001, 'data': {}}]
        with pytest.raises(RuntimeError): find(transport_class()(MUSE, f.sdk), item, f.operation)
        assert not f.requests
        assert f.service.store.delivery(item['key'], 'dm')['state'] == 'unknown'
        if fault == 'limit': assert len(f.lists) == 100


def test_unrelated_content_or_alternate_receipt_never_returns_a_new_binding(tmp_path):
    with channel_sdk_fixture(tmp_path) as f:
        item = bound_item(f)
        other = deepcopy(f.message); other['message_id'] = 'om_other'
        f.pages = [page([other])]
        assert find(transport_class()(MUSE, f.sdk), item, f.operation) is None
        f.pages = [page([changed_message(f.message, 'key', item)])]
        assert find(transport_class()(MUSE, f.sdk), item, f.operation) is None


@pytest.mark.parametrize('fault', ['pending', 'unknown', 'already_bound', 'callback'])
def test_stale_send_or_missing_callback_never_replays_create(tmp_path, fault):
    with channel_sdk_fixture(tmp_path) as f:
        item, callback = f.item.copy(), f.on_created
        if fault in {'pending', 'unknown'}: item['state'] = fault
        elif fault == 'already_bound': item.update(receipt='om_prior', chat_id='oc_prior')
        else: callback = None
        with pytest.raises(ValueError): transport_class()(MUSE, f.sdk).send(item, f.operation, callback)
        assert not f.requests


@pytest.mark.parametrize('fault', ['narrow_start', 'narrow_end', 'reversed', 'negative', 'bool', 'float'])
def test_incomplete_query_windows_are_rejected_before_remote_list(tmp_path, fault):
    with channel_sdk_fixture(tmp_path) as f:
        item = bound_item(f)
        start, end = int(item['created_at']) - 1, int(item['attempted_at']) + 2
        if fault == 'narrow_start': start = int(item['created_at']) + 1
        elif fault == 'narrow_end': end = int(item['attempted_at']) + 1
        elif fault == 'reversed': end = start
        elif fault == 'negative': start = -1
        elif fault == 'bool': start = True
        else: end = float(end)
        with pytest.raises(ValueError):
            transport_class()(MUSE, f.sdk).find(item, f.operation, start_time=start, end_time=end)
        assert not f.lists


@pytest.mark.parametrize('point,expected', [('start', None), ('attempt', 'om_dm_actual'),
                                         ('end_minus_one', 'om_dm_actual')])
def test_reconciliation_window_boundaries_and_attempt_lower_bound(tmp_path, point, expected):
    with channel_sdk_fixture(tmp_path) as f:
        item = bound_item(f)
        start, end = int(item['created_at']) - 1, int(item['attempted_at']) + 2
        m = deepcopy(f.message)
        m['create_time'] = str({'start': start * 1000, 'attempt': int(item['attempted_at'] * 1000),
                               'end_minus_one': end * 1000 - 1}[point])
        f.pages = [page([m])]
        result = find(transport_class()(MUSE, f.sdk), item, f.operation)
        assert result == (None if expected is None else dict(message_id=expected, chat_id='oc_dm_actual'))


@pytest.mark.parametrize('fault', ['repeated_match', 'descending', 'oversized_page', 'token_type'])
def test_inconsistent_page_projection_remains_unknown(tmp_path, fault):
    with channel_sdk_fixture(tmp_path) as f:
        item = bound_item(f)
        if fault == 'repeated_match':
            f.pages = [page([f.message], more=True, token='next'), page([f.message])]
        elif fault == 'descending':
            earlier = deepcopy(f.message)
            earlier.update(message_id='om_earlier', create_time=str(int(f.message['create_time']) - 1))
            earlier['body']['content'] = '{}'
            f.pages = [page([f.message], more=True, token='next'), page([earlier])]
        elif fault == 'oversized_page':
            unrelated = []
            for n in range(51):
                m = deepcopy(f.message)
                m['message_id'], m['body']['content'] = 'om_unrelated_' + str(n), '{}'
                unrelated.append(m)
            f.pages = [page(unrelated)]
        else: f.pages = [page([f.message], more=True, token=123)]
        with pytest.raises(FeedbackUncertain): find(transport_class()(MUSE, f.sdk), item, f.operation)


@pytest.mark.parametrize('phase', ['send', 'find'])
@pytest.mark.parametrize('channel', ['dm', 'group'])
@pytest.mark.parametrize('fault', ['malformed_json', 'data_none', 'data_list', 'code_bool'])
def test_malformed_official_response_cannot_confirm_delivery(tmp_path, phase, channel, fault):
    with channel_sdk_fixture(tmp_path, channel) as f:
        item = f.item if phase == 'send' else bound_item(f)
        payload = {'code': 0, 'data': None if fault == 'data_none' else []}
        if fault == 'code_bool': payload = {'code': False, 'data': {}}
        # Keep real SDK objects; corrupt only the remote raw projection after decoding.
        malformed = sdk_response('create' if phase == 'send' else 'list', {'code': 0, 'data': {}})
        malformed.raw.content = b'{' if fault == 'malformed_json' else json.dumps(payload).encode()
        if phase == 'send': f.sdk.im.v1.message.create = lambda req: malformed
        else: f.sdk.im.v1.message.list = lambda req: malformed
        with pytest.raises(FeedbackUncertain):
            transport = transport_class()(MUSE, f.sdk)
            if phase == 'send': transport.send(item, f.operation, f.on_created)
            else: find(transport, item, f.operation)


@pytest.mark.parametrize('channel', ['dm', 'group'])
@pytest.mark.parametrize('fault', ['sender', 'deleted', 'mentions', 'v2', 'extra', 'style',
                                 'foreign_locale', 'title', 'key'])
def test_pagination_reuses_strict_receipt_content_and_native_target_matching(tmp_path, channel, fault):
    with channel_sdk_fixture(tmp_path, channel) as f:
        item = bound_item(f)
        f.pages = [page([changed_message(f.message, fault, item)])]
        assert find(transport_class()(MUSE, f.sdk), item, f.operation) is None


def test_real_service_retains_partial_create_then_reconciles_complete_pages(tmp_path):
    # Service, driver, and SQLite remain real across GET failure and recovery.
    with channel_services(tmp_path, channels=()) as (service, api, key):
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore', category=DeprecationWarning, module=r'lark_oapi\..*')
            import lark_oapi
        sdk = lark_oapi.Client.builder().app_id(MUSE.app_id).app_secret('offline_fixture').timeout(5).build()
        created, lists = [], []

        def create(request):
            item = service.store.delivery(key, 'dm')
            assert not service.store.ledger.db.in_transaction
            assert (request.receive_id_type, request.request_body.receive_id) == ('open_id', USER)
            message = official(item)
            created.append(message)
            api.responses[message['message_id']] = response(message)
            return sdk_response('create', {'code': 0, 'data': message})

        def failed_get(request):
            item = service.store.delivery(key, 'dm')
            assert not service.store.ledger.db.in_transaction
            assert (item['receipt'], item['chat_id']) == ('om_dm_actual', 'oc_dm_actual')
            return sdk_response('get', {'code': 230001, 'data': {}})

        sdk.im.v1.message.create, sdk.im.v1.message.get = create, failed_get
        transport = transport_class()(MUSE, sdk)
        assert service.flush_one(transport, api)['state'] == 'unknown'
        item = service.store.delivery(key, 'dm')
        assert (item['receipt'], item['chat_id']) == ('om_dm_actual', 'oc_dm_actual')
        pages = [page([], more=True, token='next'), page(created)]

        def list_messages(request):
            assert not service.store.ledger.db.in_transaction
            lists.append(request)
            return sdk_response('list', pages.pop(0))

        sdk.im.v1.message.list = list_messages
        result = service.reconcile(key, 'dm', transport, api,
                                   start_time=int(item['created_at']) - 1,
                                   end_time=int(item['attempted_at']) + 2)
        assert result['state'] == 'sent' and result['host_acceptance'] == 'unsupported'
        assert len(created) == 1 and len(lists) == 2
        assert all(request.container_id == 'oc_dm_actual' for request in lists)


def test_real_service_lost_entire_create_response_preserves_unknown_without_list(tmp_path):
    with channel_services(tmp_path, channels=()) as (service, api, key):
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore', category=DeprecationWarning, module=r'lark_oapi\..*')
            import lark_oapi
        sdk = lark_oapi.Client.builder().app_id(MUSE.app_id).app_secret('offline_fixture').timeout(5).build()
        creates = []

        def timeout(request):
            creates.append(request)
            raise TimeoutError('entire response lost')

        sdk.im.v1.message.create = timeout
        sdk.im.v1.message.list = lambda req: pytest.fail('unbound private sessions must not be listed')
        transport = transport_class()(MUSE, sdk)
        assert service.flush_one(transport, api)['state'] == 'unknown'
        item = service.store.delivery(key, 'dm')
        assert item['receipt'] is None and item['chat_id'] is None
        assert service.reconcile(key, 'dm', transport, api,
                                 start_time=int(item['created_at']) - 1,
                                 end_time=int(item['attempted_at']) + 2)['state'] == 'unknown'
        with pytest.raises(ValueError): transport.send(item, service.store.get(key), lambda *x: None)
        assert len(creates) == 1


@pytest.mark.parametrize('fault', ['bad_receipt', 'bad_chat', 'dm_group', 'group_other'])
def test_malformed_saved_binding_never_queries_any_chat(tmp_path, fault):
    channel = 'group' if fault == 'group_other' else 'dm'
    with channel_sdk_fixture(tmp_path, channel) as f:
        item = bound_item(f)
        if fault == 'bad_receipt': item['receipt'] = 'om_bad value'
        elif fault == 'bad_chat': item['chat_id'] = 'oc_bad value'
        elif fault == 'dm_group': item['chat_id'] = MUSE.chat_id
        else: item['chat_id'] = 'oc_other'
        f.pages = [page([])]
        with pytest.raises(ValueError): find(transport_class()(MUSE, f.sdk), item, f.operation)
        assert not f.lists


def test_complete_hundredth_page_is_reachable_before_the_bound(tmp_path):
    with channel_sdk_fixture(tmp_path) as f:
        item = bound_item(f)
        f.pages = [page([], more=True, token=str(n)) for n in range(99)] + [page([f.message])]
        assert find(transport_class()(MUSE, f.sdk), item, f.operation) == dict(
            message_id='om_dm_actual', chat_id='oc_dm_actual')
        assert len(f.lists) == 100
