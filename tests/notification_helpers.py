"""Real ledger fixtures; only the remote message API is replaced."""
from contextlib import contextmanager
import json

from test_muse_adapter import QueryAPI, adapter, intake
from test_muse_api import APPS, MUSE, response_for

DISCLOSURE = dict(category='reason_unavailable', required_action='verify_platform',
                  purpose='核对接入状态', impact='只读配置摘要，不修改服务', reason='',
                  risk='low', risk_basis='不写文件，不领取业务任务')
USER = 'ou_user_muse'


def ordinary(sender='user'):
    r = response_for()
    m = r['data']['items'][0]
    m['msg_type'] = 'text'
    if sender == 'user':
        m['sender'] = dict(id=USER, id_type='open_id', sender_type='user')
    else:
        m['sender']['id'] = APPS[sender]
    m['body']['content'] = json.dumps({'text': '@_user_1 PRIVATE_ORIGINAL_REQUEST'})
    return r


@contextmanager
def services(path, count=1, protocol=False):
    from contextlib import ExitStack
    from collab_probe.notification_service import NotificationService
    with ExitStack() as stack:
        adapters = [stack.enter_context(adapter(path, feedback_enabled=True,
                                                acceptance_enabled=True)) for _ in range(count)]
        if protocol:
            intake(adapters[0], body='PRIVATE_PROTOCOL_REQUEST')
        result = [NotificationService(a.ledger, MUSE, APPS, allowed_users={USER}) for a in adapters]
        yield result, adapters


def register(service, response=None, **changes):
    return service.register('om_assignment', QueryAPI(response or ordinary()), **(DISCLOSURE | changes))


def business_rows(adapter):
    tables = ['jobs', 'roots', 'receipts', 'muse_tasks', 'muse_children',
              'muse_preparations', 'sends', 'feedback_receipts', 'feedback_items']
    return {name: [tuple(r) for r in adapter.ledger.db.execute('SELECT * FROM '+name)]
            for name in tables}
