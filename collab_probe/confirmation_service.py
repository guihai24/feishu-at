"""Verify human reply chains; never approve platform checks or execute work."""
from hashlib import sha256
import json
import re
from uuid import UUID

from .confirmation_store import ConfirmationStore
from .ledger import LedgerError
from .muse_api import _read_item, verified_ordinary_user
from .notification_store import OP_FIELDS
from .notification_transport import matches_notification


def _message_id(value):
    if not isinstance(value,str) or not re.fullmatch(r'om_[A-Za-z0-9_]{1,157}',value):
        raise LedgerError('official confirmation message ID required')


def _timestamp(item):
    value = item.get('create_time')
    if not isinstance(value,str) or not re.fullmatch(r'[1-9][0-9]{0,15}',value):
        raise LedgerError('official confirmation timestamp required')
    return int(value)


class ConfirmationService:
    def __init__(self, notification_service):
        self.service = notification_service
        self.store = ConfirmationStore(notification_service)

    def _chain(self, key, confirmation_message_id, api):
        try:
            if not isinstance(key,str) or str(UUID(key)) != key:
                raise LedgerError('canonical notification key required')
            _message_id(confirmation_message_id)
            s = self.service
            if getattr(api,'app_id',None) != s.endpoint.app_id:
                raise LedgerError('current application confirmation query required')
            item = s.store.get(key)
            if (item['state'] != 'sent' or item['category'] != 'confirmation_required'
                    or item['required_action'] != 'confirm_current' or not item['content']
                    or item['source'] != 'ordinary' or item['requester'] not in s.allowed_users
                    or item['target'] != item['requester']):
                raise LedgerError('sent direct-human confirmation disclosure required')
            operation = s.snapshot(item['message'],api)
            with s.ledger._lock:
                stored = s.ledger.db.execute('SELECT * FROM notification_operations WHERE message=?',
                                             (item['message'],)).fetchone()
                if stored is None or any(stored[k] != operation[k] for k in OP_FIELDS):
                    raise LedgerError('immutable confirmation scope changed')
            original = _read_item(api.get_message(item['message']),item['message'])
            # Re-authenticate the very GET snapshot used for time ordering too.
            class OriginalAPI:
                app_id = s.endpoint.app_id
                def get_message(self, message_id):
                    return {'code':0,'data':{'items':[original]}}
            if s.snapshot(item['message'],OriginalAPI()) != operation:
                raise LedgerError('original confirmation request changed during query')
            notice_id = item['receipt']; _message_id(notice_id)
            notice = _read_item(api.get_message(notice_id),notice_id)
            if not matches_notification(notice,item,s.endpoint):
                raise LedgerError('official confirmation disclosure mismatch')
            response = api.get_message(confirmation_message_id)
            c = _read_item(response,confirmation_message_id)
            if (c.get('deleted') is not False or c['chat_id'] != s.endpoint.chat_id
                    or c['msg_type'] != 'text' or
                    (c['sender']['id'],c['sender']['id_type'],c['sender']['sender_type']) !=
                    (item['requester'],'open_id','user') or c.get('parent_id') != notice_id
                    or c.get('root_id') != (notice.get('root_id') or notice_id)):
                raise LedgerError('direct original-human confirmation reply required')
            mentions = c.get('mentions',[])
            if not isinstance(mentions,list):
                raise LedgerError('confirmation mentions required')
            content = c['body']['content']
            if len(content.encode()) > 32768:
                raise LedgerError('bounded confirmation reply required')
            text = json.loads(content)['text']
            if not isinstance(text,str):
                raise LedgerError('confirmation text required')
            if mentions:
                if verified_ordinary_user(response,message_id=confirmation_message_id,
                        endpoint=s.endpoint,allowed_users={item['requester']}) != item['requester']:
                    raise LedgerError('single native confirmation target required')
                text = text.replace(mentions[0]['key'],'',1)
            text = text.strip().rstrip('。.!！').strip()
            if text in {'同意','同意执行','确认','确认执行'}:
                choice = 'confirmed'
            elif text in {'不同意','拒绝','取消'}:
                choice = 'declined'
            else:
                raise LedgerError('unambiguous same-operation confirmation required')
            original_ms, notice_ms, confirmation_ms = map(_timestamp,(original,notice,c))
            if not original_ms <= notice_ms <= confirmation_ms:
                raise LedgerError('confirmation reply time ordering mismatch')
            evidence = dict(key=key,message=item['message'],version=operation['version'],
                disclosure_message=notice_id,user=item['requester'],decision=choice,
                confirmation_message=confirmation_message_id,confirmed_at_ms=confirmation_ms,
                confirmation_digest=sha256(content.encode()).hexdigest(),disclosure_at_ms=notice_ms,
                reply_root=c['root_id'])
            return evidence, operation, item
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError('confirmation chain verification failed') from exc

    def _verify_stored(self, record, api):
        current, _, _ = self._chain(record['key'],record['confirmation_message'],api)
        if current != record:
            raise LedgerError('recorded confirmation evidence changed')

    def record(self, key, confirmation_message_id, api):
        with self.service.network_lock() as acquired:
            if not acquired:
                return None
            evidence, operation, item = self._chain(key,confirmation_message_id,api)
            old = self.store.get(key)
            if old:
                self._verify_stored(old,api)
                if old['decision'] != evidence['decision']:
                    raise LedgerError('conflicting human decision')
                if old['confirmation_message'] == confirmation_message_id and old != evidence:
                    raise LedgerError('recorded confirmation evidence changed')
                evidence = old
            return self.store.record(evidence,operation,item)

    def check(self, key, api):
        old = self.store.get(key)
        if old is None:
            raise LedgerError('no recorded confirmation')
        self._verify_stored(old,api)
        return self.store.public(old)
