"""Trusted notification helper; receipt provenance grants no execution rights."""
from hashlib import sha256
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import stat

from .journal import encode
from .ledger import LedgerError
from .muse_api import (_read_item, parse_api_message, verified_ordinary_peer,
                       verified_ordinary_user)
from .notification_store import NotificationStore
from .protocol import ProtocolError
from .protocol import Envelope

CATEGORIES = {'confirmation_required', 'platform_denied', 'reason_unavailable'}
ACTIONS = {'confirm_current', 'verify_platform', 'provide_scope', 'provide_resource'}
RISKS = {'low', 'high', 'unknown'}


class NotificationService:
    def __init__(self, ledger, endpoint, peer_apps, *, allowed_users=(), confirmation_enabled=False):
        if (set(peer_apps) != set(endpoint.bindings) or peer_apps.get(endpoint.agent) != endpoint.app_id
                or len(set(peer_apps.values())) != len(peer_apps)):
            raise LedgerError('notification roster mismatch')
        binding = ledger.db.execute('SELECT binding FROM muse_identity').fetchall()
        expected = dict(agent=endpoint.agent, scope=endpoint.scope,
                        bindings=dict(endpoint.bindings), apps=dict(peer_apps))
        if len(binding) != 1 or json.loads(binding[0]['binding']) != expected:
            raise LedgerError('notification host identity mismatch')
        self.ledger, self.endpoint = ledger, endpoint
        self.peer_apps, self.allowed_users = dict(peer_apps), frozenset(allowed_users)
        self.store = NotificationStore(ledger, endpoint, suppress_decisions=confirmation_enabled)

    @contextmanager
    def network_lock(self):
        database = Path(self.ledger.db.execute('PRAGMA database_list').fetchone()[2]).resolve()
        if database.stat().st_nlink != 1 or database.parent.stat().st_mode & 0o077:
            raise LedgerError('private single-link notification database required')
        fd = os.open(str(database)+'.notification-send.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode) or os.fstat(fd).st_nlink != 1:
                raise LedgerError('regular private notification lock required')
            os.fchmod(fd, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            try:
                yield True
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def _terminal(self, item):
        db = self.ledger.db
        if item['root'] and db.execute('SELECT 1 FROM root_aborts WHERE scope=? AND root=?',
                                      (self.endpoint.scope, item['root'])).fetchone():
            return True
        if item['source'] != 'dispatch':
            return False  # No supported completion interface for ordinary host work.
        task = db.execute('SELECT payload,state,report FROM muse_tasks WHERE task=?', (item['task'],)).fetchone()
        if task is None:
            raise LedgerError('notification assignment disappeared')
        assigned = Envelope(**json.loads(task['payload']))
        assigned.validate()
        if (assigned.task_id,assigned.parent_task_id,assigned.root_task_id,assigned.from_agent) != (
                item['task'],item['parent'],item['root'],item['requester']):
            raise LedgerError('notification task relationship changed')
        if task['state'] != 'report_queued' or task['report'] is None:
            return False
        report = Envelope(**json.loads(task['report']))
        report.validate()
        if (report.kind not in {'result','failed'} or
                (report.task_id,report.parent_task_id,report.root_task_id,report.from_agent,report.to_agent,report.reply_to_agent) !=
                (item['task'],item['parent'],item['root'],self.endpoint.agent,item['requester'],item['requester'])):
            raise LedgerError('notification report relationship changed')
        send = db.execute('SELECT envelope,state,message FROM sends WHERE event=?', (report.event_id,)).fetchone()
        return bool(send and send['envelope'] == task['report'] and send['state'] == 'sent'
                    and isinstance(send['message'],str) and send['message'].startswith('om_'))

    def render(self, item):
        labels = {'confirmation_required':'需要这项操作的具体确认', 'platform_denied':'检查未通过',
                  'reason_unavailable':'检查未通过，具体原因未提供'}
        next_steps = {'confirm_current':'请确认本项已披露操作',
                      'verify_platform':'核对平台检查与现有权限，无需重复项目范围授权',
                      'provide_scope':'请补充本项操作允许的范围', 'provide_resource':'请补充本项操作缺少的资料'}
        risk = {'low':'低', 'high':'高', 'unknown':'无法判断'}[item['risk']]
        reason = item['reason'] or '具体原因未提供'
        text = (f"目的：{item['purpose']}。影响：{item['impact']}。\n"
                f"已知事实（宿主报告）：{labels[item['category']]}；{reason}。\n"
                f"风险判断：{risk}；依据：{item['risk_basis']}。\n"
                f"下一步：{next_steps[item['required_action']]}。操作：{item['key']}。")
        return json.dumps({'zh_cn':{'title':'协作受阻通知','content':[[
            {'tag':'at','user_id':item['target']}, {'tag':'text','text':text}]]}}, ensure_ascii=False)

    def flush_one(self, transport):
        from .feedback_transport import FeedbackRejected
        with self.network_lock() as acquired:
            if not acquired:
                return None
            if transport is None:
                # The CLI's earlier queue snapshot can become stale. Reclaim
                # orphaned attempts under lock, but leave new intents pending.
                with self.ledger.transaction():
                    self.ledger.db.execute("UPDATE notification_intents SET state='unknown',error_type='Interrupted' WHERE state='attempting'")
                return None
            item = self.store.claim_one(self._terminal, self.render)
            if item is None:
                return None
            try:
                receipt = transport.send(item)
                self.store.finish(item['key'], 'sent', receipt=receipt)
            except FeedbackRejected:
                self.store.finish(item['key'], 'rejected', error_type='ProviderRejected')
            except Exception as exc:
                self.store.finish(item['key'], 'unknown', error_type=type(exc).__name__)
            return {'key':item['key'], 'state':self.store.get(item['key'])['state']}

    def reconcile(self, key, transport, *, start_time, end_time):
        with self.network_lock() as acquired:
            if not acquired:
                return None
            with self.ledger.transaction():
                self.ledger.db.execute("UPDATE notification_intents SET state='unknown',error_type='Interrupted' WHERE state='attempting'")
                item = self.store.get(key)
            if item['state'] == 'unknown' and item['content']:
                receipt = transport.find(item, start_time=start_time, end_time=end_time)
                if receipt:
                    self.store.finish(key, 'sent', receipt=receipt)
            return {'key':key, 'state':self.store.get(key)['state']}

    @staticmethod
    def _disclosure(category, required_action, purpose, impact, reason, risk, risk_basis):
        if category not in CATEGORIES or required_action not in ACTIONS or risk not in RISKS:
            raise LedgerError('unsupported notification disclosure')
        values = dict(category=category, required_action=required_action, purpose=purpose,
                      impact=impact, reason=reason, risk=risk, risk_basis=risk_basis)
        for field in ('purpose', 'impact', 'reason', 'risk_basis'):
            text = values[field]
            if (not isinstance(text, str) or len(text) > 240 or (field != 'reason' and not text.strip())
                    or re.search(r'[@<>\x00-\x1f]|sk-[A-Za-z0-9_-]{16,}|Bearer\s|app_secret|access_token|PRIVATE KEY|(?:password|secret|token|authorization|密码|密钥)\s*[:=]', text, re.I)):
                raise LedgerError('bounded redacted disclosure required')
        if category == 'reason_unavailable':
            values['reason'] = ''
        return values

    def register(self, message_id, api, *, category, required_action, purpose,
                 impact, reason, risk, risk_basis):
        disclosure = self._disclosure(category, required_action, purpose, impact, reason, risk, risk_basis)
        snapshot, original_text = self._snapshot(message_id, api)
        if len(original_text) >= 16 and any(original_text in disclosure[k]
                for k in ('purpose','impact','reason','risk_basis')):
            raise LedgerError('original instructions cannot be a disclosure')
        return self.store.register(snapshot, disclosure)

    def snapshot(self, message_id, api):
        """Authenticate the current operation without registration or execution."""
        return self._snapshot(message_id, api)[0]

    def _snapshot(self, message_id, api):
        if (not isinstance(message_id, str) or not re.fullmatch(r'om_[A-Za-z0-9_]{1,157}', message_id)
                or getattr(api, 'app_id', None) != self.endpoint.app_id):
            raise LedgerError('authenticated notification query required')
        try:
            response = api.get_message(message_id)
            item = _read_item(response, message_id)
            if item.get('deleted') is not False:
                raise LedgerError('undeleted original request required')
            envelope = parse_api_message(response, message_id=message_id,
                                         endpoint=self.endpoint, peer_apps=self.peer_apps)
            task = parent = root = None
            if envelope is not None:
                if envelope.kind != 'dispatch':
                    raise LedgerError('only original assignments can need a decision')
                with self.ledger._lock:
                    old = self.ledger.db.execute('SELECT payload FROM receipts WHERE scope=? AND message=?',
                                                 (self.endpoint.scope, message_id)).fetchone()
                if old is None or old['payload'] != encode(envelope):
                    raise LedgerError('existing immutable assignment receipt required')
                source, requester = 'dispatch', envelope.from_agent
                target = self.endpoint.bindings[requester]
                task, parent, root = envelope.task_id, envelope.parent_task_id, envelope.root_task_id
                original_text = envelope.body.strip()
            else:
                user = verified_ordinary_user(response, message_id=message_id,
                                              endpoint=self.endpoint, allowed_users=self.allowed_users)
                peer = verified_ordinary_peer(response, message_id=message_id,
                                             endpoint=self.endpoint, peer_apps=self.peer_apps)
                if user:
                    source, requester, target = 'ordinary', user, user
                elif peer:
                    source, requester, target = 'ordinary_peer', peer, self.endpoint.bindings[peer]
                else:
                    raise LedgerError('verified direct notification requester required')
                body = json.loads(item['body']['content'])
                if item['msg_type'] == 'text':
                    original_text = body['text'].replace(item['mentions'][0]['key'], '').strip()
                else:
                    post = body.get('zh_cn',body)
                    original_text = ''.join(e.get('text','') for row in post['content']
                                            for e in row if e.get('tag')=='text').strip()
            snapshot = dict(message=message_id, version=sha256(item['body']['content'].encode()).hexdigest(),
                            source=source, requester=requester, target=target, task=task, parent=parent,
                            root=root, reply_parent=item.get('parent_id'), reply_root=item.get('root_id'))
            return snapshot, original_text
        except ProtocolError as exc:
            raise LedgerError('notification source verification failed') from exc
