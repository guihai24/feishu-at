"""Authenticate channel delivery and first human intent; never execute work."""
from hashlib import sha256
import json
from uuid import UUID

from .confirmation_service import ConfirmationService, _message_id, _timestamp
from .confirmation_store import PUBLIC_FIELDS
from .decision_channel_store import (DecisionChannelStore, LegacyChannelDecision,
                                     LegacyChannelOperation, _key)
from .ledger import LedgerError
from .muse_api import _read_item
from .notification_store import DISCLOSURE_FIELDS, OP_FIELDS
from .protocol import is_control_content


class DecisionChannelService:
    def __init__(self, notifications):
        self.notifications = notifications
        self.store = DecisionChannelStore(notifications.ledger, notifications.endpoint)

    def _app(self, api):
        if getattr(api, 'app_id', None) != self.notifications.endpoint.app_id:
            raise LedgerError('current application channel query required')

    def _source(self, operation, api):
        self._app(api)
        with self.store.ledger._lock:
            self.store._scope()
        snapshot = operation['snapshot']
        current = self.notifications.snapshot(snapshot['message'], api)
        if (current != snapshot or snapshot['source'] != 'ordinary'
                or snapshot['requester'] not in self.notifications.allowed_users
                or snapshot['target'] != snapshot['requester']):
            raise LedgerError('immutable direct-human channel source required')
        original = _read_item(api.get_message(snapshot['message']), snapshot['message'])
        class OriginalAPI:
            app_id = self.notifications.endpoint.app_id
            def get_message(self, mid):
                return {'code': 0, 'data': {'items': [original]}}
        if self.notifications.snapshot(snapshot['message'], OriginalAPI()) != snapshot:
            raise LedgerError('original channel request changed during query')
        return original

    def register(self, message_id, api, *, purpose, impact, reason, risk, risk_basis):
        s = self.notifications
        disclosure = s._disclosure('confirmation_required', 'confirm_current', purpose,
                                   impact, reason, risk, risk_basis)
        snapshot, text = s._snapshot(message_id, api)
        if (snapshot['source'] != 'ordinary' or snapshot['requester'] not in s.allowed_users
                or snapshot['target'] != snapshot['requester']):
            raise LedgerError('original allowed human channel request required')
        if len(text) >= 16 and any(text in disclosure[k] for k in ('purpose', 'impact', 'reason', 'risk_basis')):
            raise LedgerError('original instructions cannot be a disclosure')
        try:
            return self.store.register(snapshot, disclosure)
        except LegacyChannelOperation:
            key = _key(s.endpoint.scope, snapshot)
            legacy = self.store.legacy(key)
            status = {'key': key, 'message': message_id, 'mode': 'legacy',
                      'host_acceptance': 'unsupported'}
            if legacy:
                status['state'] = legacy['state']
                if self._legacy_decision(key):
                    status.update(self._legacy_check(key, api))
            return status

    def render(self, operation, channel, dm_state):
        snapshot, d = operation['snapshot'], operation['disclosure']
        if channel == 'dm':
            risk = {'low': '低', 'high': '高', 'unknown': '无法判断'}[d['risk']]
            text = (f"目的：{d['purpose']}。影响：{d['impact']}。\n"
                    f"原因：{d['reason'] or '具体原因未提供'}。\n"
                    f"风险判断：{risk}；依据：{d['risk_basis']}。\n"
                    f"请直接回复本条消息：同意或不同意。操作：{operation['key']}。")
            post = {'title': '协作操作确认', 'content': [[{'tag': 'text', 'text': text}]]}
        elif channel == 'group':
            text = {'sent': '这项操作需要决定，详细说明已发私信',
                    'rejected': '这项操作需要决定，私信暂未送达'}.get(
                        dm_state, '这项操作需要决定，私信投递正在核对')
            post = {'title': '协作决定状态', 'content': [[{'tag': 'at', 'user_id': snapshot['target']},
                    {'tag': 'text', 'text': text + '。操作：' + operation['key'] + '。'}]]}
        else:
            raise LedgerError('supported decision channel required')
        return json.dumps({'zh_cn': post}, ensure_ascii=False)

    @staticmethod
    def _canonical_key(key):
        try:
            valid = isinstance(key, str) and str(UUID(key)) == key
        except ValueError:
            valid = False
        if not valid:
            raise LedgerError('canonical decision channel key required')

    def _legacy_decision(self, key):
        db = self.store.ledger.db
        with self.store.ledger._lock:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='confirmation_decisions'").fetchone():
                return None
            row = db.execute('SELECT * FROM confirmation_decisions WHERE key=?', (key,)).fetchone()
            return dict(row) if row else None

    def _legacy_item(self, key, api):
        self._canonical_key(key)
        self._app(api)
        item = self.store.legacy(key)
        if item is None:
            raise LedgerError('unknown decision channel key')
        with self.store.ledger._lock:
            row = self.store.ledger.db.execute('SELECT * FROM notification_operations WHERE message=?',
                                                (item['message'],)).fetchone()
            if row is None:
                raise LedgerError('legacy channel source disappeared')
            snapshot = {k: row[k] for k in OP_FIELDS}
        self._source({'snapshot': snapshot}, api)
        with self.store.ledger._lock:
            new = self.store.ledger.db.execute('SELECT 1 FROM decision_channel_operations WHERE key=?', (key,)).fetchone()
        if new:
            operation = self.store.get(key)
            if operation['snapshot'] != snapshot or any(operation['disclosure'][k] != item[k] for k in DISCLOSURE_FIELDS):
                raise LedgerError('immutable legacy channel registration conflict')
        return item

    def _legacy_status(self, item):
        return {'key': item['key'], 'message': item['message'], 'state': item['state'],
                'mode': 'legacy', 'host_acceptance': 'unsupported'}

    def _legacy_check(self, key, api):
        item = self._legacy_item(key, api)
        if (item['category'], item['required_action']) != ('confirmation_required', 'confirm_current'):
            return self._legacy_status(item)
        result = ConfirmationService(self.notifications).check(key, api)
        return result | {'channel': 'group', 'host_acceptance': 'unsupported'}

    def _operation_or_legacy(self, key, api):
        self._canonical_key(key)
        self._app(api)
        with self.store.ledger._lock:
            exists = self.store.ledger.db.execute('SELECT 1 FROM decision_channel_operations WHERE key=?', (key,)).fetchone()
        if exists:
            return self.store.get(key)
        self._legacy_item(key, api)
        return None

    def _notice(self, operation, channel, api):
        from .decision_channel_evidence import matches_channel_message
        item = self.store.delivery(operation['key'], channel)
        if item['state'] != 'sent':
            raise LedgerError('sent channel disclosure required')
        _message_id(item['receipt'])
        notice = _read_item(api.get_message(item['receipt']), item['receipt'])
        if not matches_channel_message(notice, item, operation, self.notifications.endpoint):
            raise LedgerError('official channel disclosure mismatch')
        return item, notice

    def _chain(self, key, confirmation_message_id, api):
        try:
            self._canonical_key(key)
            self._app(api)
            _message_id(confirmation_message_id)
            operation = self.store.get(key)
            original = self._source(operation, api)
            c = _read_item(api.get_message(confirmation_message_id), confirmation_message_id)
            with self.store.ledger._lock:
                rows = self.store.ledger.db.execute('SELECT channel FROM decision_channel_deliveries WHERE key=? AND receipt=?',
                                                    (key, c.get('parent_id'))).fetchall()
            if len(rows) != 1:
                raise LedgerError('direct delivered channel reply required')
            channel = rows[0]['channel']
            item, notice = self._notice(operation, channel, api)
            if channel == 'group':
                _, dm = self._notice(operation, 'dm', api)
                if not _timestamp(original) <= _timestamp(dm) <= _timestamp(c):
                    raise LedgerError('formal DM disclosure time ordering mismatch')
            requester = operation['snapshot']['requester']
            if (c.get('deleted') is not False or c['chat_id'] != item['chat_id'] or c['msg_type'] != 'text'
                    or (c['sender']['id'], c['sender']['id_type'], c['sender']['sender_type']) !=
                       (requester, 'open_id', 'user') or c.get('parent_id') != item['receipt']
                    or c.get('root_id') != (notice.get('root_id') or item['receipt'])):
                raise LedgerError('direct original-human channel reply required')
            content = c['body']['content']
            if len(content.encode()) > 32768 or is_control_content(content):
                raise LedgerError('bounded ordinary channel reply required')
            parsed = json.loads(content)
            if set(parsed) != {'text'} or not isinstance(parsed['text'], str):
                raise LedgerError('channel confirmation text required')
            text = parsed['text']
            mentions = c.get('mentions', [])
            if not isinstance(mentions, list) or len(mentions) > 1:
                raise LedgerError('single native channel self mention required')
            if mentions:
                mention = mentions[0]
                if ((mention['id'], mention['id_type']) !=
                    (self.notifications.endpoint.bindings[self.notifications.endpoint.agent], 'open_id')
                    or not isinstance(mention.get('key'), str) or not mention['key']
                    or text.count(mention['key']) != 1):
                    raise LedgerError('single native channel self mention required')
                text = text.replace(mention['key'], '', 1)
            text = text.strip().rstrip('。.!！').strip()
            if text in {'同意', '同意执行', '确认', '确认执行'}:
                choice = 'confirmed'
            elif text in {'不同意', '拒绝', '取消'}:
                choice = 'declined'
            else:
                raise LedgerError('unambiguous same-operation channel choice required')
            original_ms, notice_ms, confirmation_ms = map(_timestamp, (original, notice, c))
            if not original_ms <= notice_ms <= confirmation_ms:
                raise LedgerError('channel reply time ordering mismatch')
            return dict(key=key, message=operation['snapshot']['message'], version=operation['snapshot']['version'],
                        disclosure_message=item['receipt'], user=requester, decision=choice,
                        confirmation_message=confirmation_message_id, confirmed_at_ms=confirmation_ms,
                        confirmation_digest=sha256(content.encode()).hexdigest(), disclosure_at_ms=notice_ms,
                        reply_root=c['root_id'], channel=channel)
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError('channel chain verification failed') from exc

    def _verified_first(self, record, api):
        if self._chain(record['key'], record['confirmation_message'], api) != record:
            raise LedgerError('recorded channel evidence changed')
        return {k: record[k] for k in PUBLIC_FIELDS + ('channel',)} | {'host_acceptance': 'unsupported'}

    def record(self, key, confirmation_message_id, api):
        operation = self._operation_or_legacy(key, api)
        if operation is None:
            item = self._legacy_item(key, api)
            if (item['category'], item['required_action']) != ('confirmation_required', 'confirm_current'):
                return self._legacy_status(item)
            result = ConfirmationService(self.notifications).record(key, confirmation_message_id, api)
            return result | {'channel': 'group', 'host_acceptance': 'unsupported'} if result else None
        legacy_race = False
        with self.notifications.network_lock() as acquired:
            if not acquired:
                return None
            evidence = self._chain(key, confirmation_message_id, api)
            if self._legacy_decision(key):
                legacy_race = True
            else:
                first = self.store.decision(key)
                if first:
                    result = self._verified_first(first, api)
                    if first['decision'] != evidence['decision']:
                        raise LedgerError('conflicting human channel decision')
                    if first['confirmation_message'] == confirmation_message_id and first != evidence:
                        raise LedgerError('recorded channel evidence changed')
                    return result
                try:
                    return self.store.record(evidence)
                except LegacyChannelDecision:
                    legacy_race = True
        if legacy_race:
            result = self._legacy_check(key, api)
            if result.get('decision') != evidence['decision']:
                raise LedgerError('conflicting legacy human decision')
            return result

    def check(self, key, api):
        operation = self._operation_or_legacy(key, api)
        if operation is None or self._legacy_decision(key):
            return self._legacy_check(key, api)
        with self.notifications.network_lock() as acquired:
            if not acquired:
                return None
            first = self.store.decision(key)
            if first is None:
                raise LedgerError('no recorded channel decision')
            return self._verified_first(first, api)

    def match(self, message_id, api):
        self._app(api)
        _message_id(message_id)
        try:
            c = _read_item(api.get_message(message_id), message_id)
            if is_control_content(c['body']['content']) or not c.get('parent_id'):
                return None
            parent = _read_item(api.get_message(c['parent_id']), c['parent_id'])
            with self.store.ledger._lock:
                rows = self.store.ledger.db.execute(
                    "SELECT key,channel FROM decision_channel_deliveries WHERE receipt=? AND state='sent'",
                    (parent['message_id'],)).fetchall()
            if len(rows) != 1:
                return None
            candidate = rows[0]
            evidence = self._chain(candidate['key'], message_id, api)
            return {'key': evidence['key'], 'channel': evidence['channel'],
                    'confirmation_message_id': message_id}
        except LedgerError:
            return None
        except Exception as exc:
            raise LedgerError('official channel reply query failed') from exc

    def _recover_attempts(self):
        with self.store.ledger.transaction():
            self.store.ledger.db.execute("UPDATE decision_channel_deliveries SET state='unknown',error_type='Interrupted' WHERE state='attempting'")

    def _delivery_status(self, key, channel):
        return {'key': key, 'channel': channel, 'state': self.store.delivery(key, channel)['state'],
                'host_acceptance': 'unsupported'}

    def _transport(self, transport):
        if getattr(transport, 'endpoint', None) != self.notifications.endpoint:
            raise LedgerError('current application channel transport required')

    def _suppress_legacy_pending(self, key, api):
        # Legacy verification runs after the new lock is released.
        result = self._legacy_check(key, api)
        with self.notifications.network_lock() as acquired:
            if acquired:
                with self.store.ledger.transaction():
                    self.store.ledger.db.execute("UPDATE decision_channel_deliveries SET state='obsolete' WHERE key=? AND state='pending'", (key,))
        return result

    def flush_one(self, transport, api):
        from .decision_channel_evidence import matches_channel_message
        from .feedback_transport import FeedbackRejected
        self._app(api)
        legacy_key = None
        with self.notifications.network_lock() as acquired:
            if not acquired:
                return None
            self._recover_attempts()
            if transport is None:
                return None
            self._transport(transport)
            with self.store.ledger._lock:
                pending = self.store.ledger.db.execute("""SELECT key,channel FROM decision_channel_deliveries
                    WHERE state='pending' ORDER BY CASE channel WHEN 'dm' THEN 0 ELSE 1 END,created_at,rowid""").fetchall()
            for row in pending:
                key, channel = row['key'], row['channel']
                operation = self.store.get(key)
                self._source(operation, api)
                if self._legacy_decision(key):
                    legacy_key = key
                    break
                first = self.store.decision(key)
                if first:
                    self._verified_first(first, api)
                    with self.store.ledger.transaction():
                        self.store.ledger.db.execute("UPDATE decision_channel_deliveries SET state='obsolete' WHERE key=? AND state='pending'", (key,))
                    continue
                dm_state = self.store.delivery(key, 'dm')['state']
                item = self.store.claim(key, channel, self.render(operation, channel, dm_state))
                if item is None:
                    continue
                def on_created(receipt, chat_id):
                    self.store.note_receipt(key, channel, item['uuid'], receipt, chat_id)
                try:
                    created = transport.send(item, operation, on_created)
                    current = self.store.delivery(key, channel)
                    if (not isinstance(created, dict) or
                            (created.get('message_id'), created.get('chat_id')) !=
                            (current['receipt'], current['chat_id'])):
                        raise LedgerError('official channel create binding mismatch')
                    notice = _read_item(api.get_message(current['receipt']), current['receipt'])
                    if not matches_channel_message(notice, current, operation, self.notifications.endpoint):
                        raise LedgerError('official created channel disclosure mismatch')
                    self.store.finish(key, channel, item['uuid'], 'sent')
                except FeedbackRejected:
                    current = self.store.delivery(key, channel)
                    possible = bool(current['receipt'] or current['chat_id'])
                    self.store.finish(key, channel, item['uuid'], 'unknown' if possible else 'rejected',
                                      error_type='ProviderRejected')
                except Exception:
                    self.store.finish(key, channel, item['uuid'], 'unknown', error_type='DeliveryUncertain')
                return self._delivery_status(key, channel)
        if legacy_key:
            return self._suppress_legacy_pending(legacy_key, api)
        return None

    def reconcile(self, key, channel, transport, api, *, start_time, end_time):
        from .decision_channel_evidence import matches_channel_message
        self._canonical_key(key)
        self._app(api)
        with self.notifications.network_lock() as acquired:
            if not acquired:
                return None
            operation = self.store.get(key)
            self._source(operation, api)
            self._recover_attempts()
            item = self.store.delivery(key, channel)
            if item['state'] != 'unknown':
                return self._delivery_status(key, channel)
            if (type(start_time) is not int or type(end_time) is not int or start_time < 0
                    or start_time > int(item['created_at']) or item['attempted_at'] is None
                    or end_time <= int(item['attempted_at']) + 1 or end_time <= start_time):
                raise LedgerError('complete channel time window required')
            if not item['receipt'] or not item['chat_id'] or not item['content']:
                return self._delivery_status(key, channel)
            self._transport(transport)
            first = self.store.decision(key)
            if first:
                self._verified_first(first, api)
            try:
                found = transport.find(item, operation, start_time=start_time, end_time=end_time)
                if (not isinstance(found, dict) or (found.get('message_id'), found.get('chat_id')) !=
                        (item['receipt'], item['chat_id'])):
                    return self._delivery_status(key, channel)
                notice = _read_item(api.get_message(item['receipt']), item['receipt'])
                if (matches_channel_message(notice, item, operation, self.notifications.endpoint)
                        and start_time * 1000 <= _timestamp(notice) < end_time * 1000):
                    self.store.finish(key, channel, item['uuid'], 'sent')
            except Exception:
                # Pagination or read uncertainty preserves every persisted binding.
                pass
            return self._delivery_status(key, channel)
