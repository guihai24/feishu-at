"""Bind one current host callback to one officially authenticated human request.

This internal adapter neither starts a host nor writes protocol responses. Its
SQLite claim is irreversible: attempting/unknown responses are never retried.
The pilot owns the session nonce, actual lifecycle context and response writer.
"""
from dataclasses import dataclass, field, fields
from hashlib import sha256
import json
import math
import sqlite3
import time
from uuid import uuid4

from .codex_approval_protocol import ProtocolError, typed_id
from .ledger import Ledger, LedgerError


METHOD = 'item/commandExecution/requestApproval'


@dataclass(frozen=True)
class HostApprovalContext:
    session: str
    thread_id: str
    turn_id: str
    item_id: str
    source_message_id: str
    command: str
    cwd: str
    deadline: float
    api: object = field(repr=False, compare=False)


def _json(value):
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)
    except (ValueError, TypeError, RecursionError):
        raise LedgerError('canonical host data required') from None


def _text(value):
    return isinstance(value, str) and bool(value.strip())


def _integer(value, *, minimum=0, maximum=2 ** 63 - 1):
    return type(value) is int and minimum <= value <= maximum


def _actions(value, *, nullable=False):
    if nullable and value is None:
        return
    if not isinstance(value, list):
        raise LedgerError('official command actions required')
    for action in value:
        if not isinstance(action, dict) or not isinstance(action.get('command'), str):
            raise LedgerError('official command action required')
        kind = action.get('type')
        keys = {'unknown': {'type', 'command'}, 'read': {'type', 'command', 'name', 'path'},
                'listFiles': {'type', 'command', 'path'}, 'search': {'type', 'command', 'path', 'query'}}
        if (not isinstance(kind, str) or kind not in keys or set(action) - keys[kind]
                or (kind == 'read' and any(not isinstance(action.get(k), str) for k in ('name', 'path')))
                or any(action.get(k) is not None and not isinstance(action[k], str) for k in ('path', 'query'))):
            raise LedgerError('supported official command action required')


def _identity(context, request):
    if not isinstance(context, HostApprovalContext):
        raise LedgerError('internal current host context required')
    if (any(not _text(getattr(context, k)) for k in ('session', 'thread_id', 'turn_id', 'item_id',
            'source_message_id', 'command', 'cwd')) or type(context.deadline) not in (int, float)
            or not math.isfinite(context.deadline)):
        raise LedgerError('complete current host context required')
    if (not isinstance(request, dict) or set(request) - {'id', 'method', 'params', 'jsonrpc'}
            or request.get('method') != METHOD or request.get('jsonrpc', '2.0') != '2.0'):
        raise LedgerError('supported host approval request required')
    try:
        id_type, request_id = typed_id(request.get('id'))
    except ProtocolError:
        raise LedgerError('typed host request id required') from None
    p = request.get('params')
    if (not isinstance(p, dict) or p.get('kind', 'command') != 'command'
            or not _integer(p.get('startedAtMs'))
            or any(p.get(k) != getattr(context, c) for k, c in (
                ('threadId', 'thread_id'), ('turnId', 'turn_id'), ('itemId', 'item_id'),
                ('command', 'command'), ('cwd', 'cwd')))
            or p.get('networkApprovalContext') is not None
            or p.get('proposedNetworkPolicyAmendments') not in (None, [])
            or any(p.get(k) is not None and not isinstance(p[k], str)
                   for k in ('approvalId', 'environmentId', 'reason'))):
        raise LedgerError('exact supported host command scope required')
    if 'commandActions' in p:
        _actions(p['commandActions'], nullable=True)
    raw = _json(p)
    canonical_context = _json({f.name: getattr(context, f.name) for f in fields(context) if f.name != 'api'})
    return dict(session=context.session, transport_type=id_type, transport_id=_json(request_id),
                method=METHOD, thread_id=context.thread_id, turn_id=context.turn_id, item_id=context.item_id,
                source_message_id=context.source_message_id, command=context.command, cwd=context.cwd,
                deadline=context.deadline, approval_id=p.get('approvalId'), kind='command',
                started_at_ms=p['startedAtMs'], params=raw, params_sha=sha256(raw.encode()).hexdigest(),
                context=canonical_context)


class HostApprovalBindings:
    """The channel service and this binding must share the same actual ledger.

    register() is an internal callback, never a JSON/CLI authorization API. A
    new instance has no current registrations and cannot consume persisted rows.
    Re-registering a crash attempt preserves unknown rather than freeing a claim.
    """

    def __init__(self, ledger, channel_service):
        if (not isinstance(ledger, Ledger) or channel_service.store.ledger is not ledger
                or channel_service.notifications.ledger is not ledger):
            raise LedgerError('same actual channel ledger required')
        self.ledger, self.channel_service = ledger, channel_service
        self._current = {}
        self._claimed = set()
        self._session = None
        with ledger.transaction():
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS codex_approval_bindings (
                binding_id TEXT PRIMARY KEY, session TEXT NOT NULL, transport_type TEXT NOT NULL,
                transport_id TEXT NOT NULL, method TEXT NOT NULL, thread_id TEXT NOT NULL,
                turn_id TEXT NOT NULL, item_id TEXT NOT NULL, source_message_id TEXT NOT NULL UNIQUE,
                command TEXT NOT NULL, cwd TEXT NOT NULL, deadline REAL NOT NULL,
                approval_id TEXT, kind TEXT NOT NULL, started_at_ms INTEGER NOT NULL,
                params TEXT NOT NULL, params_sha TEXT NOT NULL, context TEXT NOT NULL,
                source_snapshot TEXT NOT NULL, disclosure TEXT NOT NULL,
                channel_key TEXT REFERENCES decision_channel_operations(key),
                host_lifecycle TEXT NOT NULL DEFAULT 'pending'
                    CHECK(host_lifecycle IN ('pending','responded','resolved','completed','failed','declined','interrupted','expired')),
                response_state TEXT CHECK(response_state IN ('attempting','written','unknown')),
                response_result TEXT, completed_at_ms INTEGER, exit_code INTEGER, duration_ms INTEGER,
                UNIQUE(session,transport_type,transport_id))''')
            ledger.db.execute('''CREATE TABLE IF NOT EXISTS codex_approval_response_claims (
                binding_id TEXT PRIMARY KEY REFERENCES codex_approval_bindings(binding_id),
                decision TEXT NOT NULL CHECK(decision IN ('accept','decline')), claimed_at REAL NOT NULL)''')

    def _row(self, binding_id):
        row = self.ledger.db.execute('SELECT * FROM codex_approval_bindings WHERE binding_id=?', (binding_id,)).fetchone()
        return dict(row) if row else None

    @staticmethod
    def _same(row, expected):
        if any(row[k] != value for k, value in expected.items()):
            raise LedgerError('immutable host binding conflict')

    @staticmethod
    def _status(row):
        return {k: row[k] for k in ('binding_id', 'channel_key', 'host_lifecycle', 'response_state')}

    def register(self, context, wire_request, *, impact=None):
        identity = _identity(context, wire_request)
        if context.deadline <= time.time():
            raise LedgerError('unexpired current host context required')
        disclosure = self.channel_service.notifications._disclosure(
            'confirmation_required', 'confirm_current', f'单次宿主命令：{context.command}',
            f'工作目录：{context.cwd}' if impact is None else impact,
            '当前宿主已请求这一条命令的单次决定', 'unknown',
            '操作范围已与当前宿主核对，执行风险需本人判断')
        expected = identity | {'disclosure': _json(disclosure)}
        with self.ledger.transaction():
            if self._session is not None and self._session != context.session:
                raise LedgerError('one current host session required')
            old = self.ledger.db.execute('''SELECT * FROM codex_approval_bindings
                WHERE (session=? AND transport_type=? AND transport_id=?) OR source_message_id=?''',
                (context.session, identity['transport_type'], identity['transport_id'], context.source_message_id)).fetchall()
            if old:
                if len(old) != 1:
                    raise LedgerError('one original request callback required')
                stored = dict(old[0])
                self._same(stored, expected)
                binding_id = stored['binding_id']
            else:
                if self.ledger.db.execute('SELECT 1 FROM decision_channel_operations WHERE message=?',
                                          (context.source_message_id,)).fetchone():
                    raise LedgerError('fresh original request channel required')
                binding_id = str(uuid4())
                # A reservation is already visible to lifecycle callbacks before
                # the first remote read. It cannot be consumed without a channel.
                data = {'binding_id': binding_id, 'source_snapshot': '{}'} | expected
                self.ledger.db.execute('INSERT INTO codex_approval_bindings (' + ','.join(data) +
                                       ') VALUES (' + ','.join('?' for _ in data) + ')', tuple(data.values()))
            stored = self._row(binding_id)
            current_expected = expected | {'source_snapshot': stored['source_snapshot']}
            self._session = context.session
            self._current[binding_id] = (context, wire_request, current_expected, stored['channel_key'])
            if stored['response_state'] == 'attempting' and binding_id not in self._claimed:
                self.ledger.db.execute("UPDATE codex_approval_bindings SET response_state='unknown' WHERE binding_id=?", (binding_id,))
        # Official reads and channel registration never run inside our SQL transaction.
        try:
            snapshot = self.channel_service.notifications.snapshot(context.source_message_id, context.api)
            operation = self.channel_service.register(context.source_message_id, context.api,
                **{k: disclosure[k] for k in ('purpose', 'impact', 'reason', 'risk', 'risk_basis')})
            if (operation.get('mode') == 'legacy' or operation.get('snapshot') != snapshot
                    or operation.get('disclosure') != disclosure):
                raise LedgerError('actual fresh channel registration required')
        except Exception as exc:
            with self.ledger.transaction():
                self.ledger.db.execute("""UPDATE codex_approval_bindings SET host_lifecycle='failed'
                    WHERE binding_id=? AND channel_key IS NULL AND host_lifecycle='pending'""", (binding_id,))
            if isinstance(exc, LedgerError):
                raise
            raise LedgerError('official original host channel registration failed') from None
        with self.ledger.transaction():
            current = self._row(binding_id)
            self._same(current, expected)
            if current['source_snapshot'] not in ('{}', _json(snapshot)):
                raise LedgerError('immutable original host source required')
            if current['channel_key'] is not None and current['channel_key'] != operation['key']:
                raise LedgerError('immutable channel key required')
            self.ledger.db.execute('UPDATE codex_approval_bindings SET channel_key=?,source_snapshot=? WHERE binding_id=?', (operation['key'], _json(snapshot), binding_id))
            self._current[binding_id] = (context, wire_request, expected | {'source_snapshot': _json(snapshot)}, operation['key'])
            return self._status(self._row(binding_id))

    def _verify(self, row, current):
        context, request, expected, key = current
        actual = _identity(context, request)
        self._same(actual, {k: expected[k] for k in actual})
        self._same(row, expected | {'channel_key': key})
        operation = self.channel_service.store.get(key)
        if (_json(operation['snapshot']) != expected['source_snapshot']
                or _json(operation['disclosure']) != expected['disclosure']):
            raise LedgerError('immutable host channel operation required')

    def consume(self, binding_id, api):
        with self.ledger._lock:
            current = self._current.get(binding_id)
            row = self._row(binding_id)
            if (current is None or row is None or row['channel_key'] is None
                    or row['host_lifecycle'] != 'pending' or row['response_state'] is not None):
                return None
            self._verify(row, current)
        if row['deadline'] <= time.time():
            self.expire(time.time())
            return None
        first = self.channel_service.store.decision(row['channel_key'])
        if first is None:
            return None
        verified = self.channel_service.check(row['channel_key'], api)
        if verified is None:
            return None
        if (verified.get('key') != row['channel_key'] or verified.get('message') != row['source_message_id']
                or verified.get('decision') not in {'confirmed', 'declined'}):
            raise LedgerError('verified original channel decision required')
        decision = {'confirmed': 'accept', 'declined': 'decline'}[verified['decision']]
        result = {'decision': decision}
        with self.ledger.transaction():
            row = self._row(binding_id)
            self._verify(row, current)
            if row['host_lifecycle'] != 'pending' or row['response_state'] is not None:
                return None
            if row['deadline'] <= time.time():
                self.ledger.db.execute("UPDATE codex_approval_bindings SET host_lifecycle='expired' WHERE binding_id=?", (binding_id,))
                return None
            if self.channel_service.store.decision(row['channel_key']) != first:
                raise LedgerError('immutable verified first channel decision required')
            try:
                self.ledger.db.execute('INSERT INTO codex_approval_response_claims VALUES (?,?,?)', (binding_id, decision, time.time()))
            except sqlite3.IntegrityError:
                return None
            self.ledger.db.execute("UPDATE codex_approval_bindings SET response_state='attempting',response_result=? WHERE binding_id=?", (_json(result), binding_id))
            self._claimed.add(binding_id)
            return {'request_id': json.loads(row['transport_id']), 'result': result}

    def note_response(self, binding_id, *, written):
        if type(written) is not bool:
            raise LedgerError('actual protocol write outcome required')
        with self.ledger.transaction():
            if binding_id not in self._claimed:
                raise LedgerError('owned response claim required')
            row = self._row(binding_id)
            if row['response_state'] != 'attempting':
                return
            self.ledger.db.execute('''UPDATE codex_approval_bindings SET response_state=?,
                host_lifecycle=CASE WHEN ? AND host_lifecycle='pending' THEN 'responded' ELSE host_lifecycle END
                WHERE binding_id=?''', ('written' if written else 'unknown', written, binding_id))

    def resolved(self, thread_id, request_id):
        try:
            kind, value = typed_id(request_id)
        except ProtocolError:
            raise LedgerError('typed resolved request id required') from None
        with self.ledger.transaction():
            for binding_id, (context, _, _, _) in self._current.items():
                row = self._row(binding_id)
                if (context.thread_id == thread_id and row['transport_type'] == kind
                        and row['transport_id'] == _json(value)):
                    self.ledger.db.execute("""UPDATE codex_approval_bindings SET host_lifecycle='resolved'
                        WHERE binding_id=? AND host_lifecycle IN ('pending','responded')""", (binding_id,))

    def item_completed(self, item):
        if (not isinstance(item, dict) or not {'completedAtMs', 'threadId', 'turnId', 'item'} <= set(item)
                or not _integer(item['completedAtMs']) or not _text(item['threadId']) or not _text(item['turnId'])):
            raise LedgerError('full official item completion params required')
        actual = item['item']
        if (not isinstance(actual, dict) or not {'command', 'commandActions', 'cwd', 'id', 'status', 'type'} <= set(actual)
                or actual['type'] != 'commandExecution' or not _text(actual['id'])
                or not _text(actual['command']) or not _text(actual['cwd'])
                or not isinstance(actual['status'], str) or actual['status'] not in {'inProgress', 'completed', 'failed', 'declined'}
                or (actual.get('exitCode') is not None and not _integer(actual['exitCode'], minimum=-(2 ** 31), maximum=2 ** 31 - 1))
                or (actual.get('durationMs') is not None and not _integer(actual['durationMs']))):
            raise LedgerError('actual command execution completion required')
        _actions(actual['commandActions'])
        with self.ledger.transaction():
            for binding_id, (context, _, _, _) in self._current.items():
                if (context.thread_id, context.turn_id, context.item_id) != (item['threadId'], item['turnId'], actual['id']):
                    continue
                if (context.command, context.cwd) != (actual['command'], actual['cwd']):
                    raise LedgerError('immutable completed host command required')
                if actual['status'] == 'inProgress':
                    continue
                row = self._row(binding_id)
                # Local interrupt/expiry blocks responses, but is not an item
                # completion receipt. Preserve the first actual terminal fact.
                if row['completed_at_ms'] is not None:
                    continue
                self.ledger.db.execute('''UPDATE codex_approval_bindings SET host_lifecycle=?,completed_at_ms=?,exit_code=?,duration_ms=?
                    WHERE binding_id=?''', (actual['status'], item['completedAtMs'], actual.get('exitCode'), actual.get('durationMs'), binding_id))

    def interrupt(self, thread_id, turn_id):
        with self.ledger.transaction():
            for binding_id, (context, _, _, _) in self._current.items():
                if (context.thread_id, context.turn_id) == (thread_id, turn_id):
                    # A response claim does not hide an observed turn interrupt.
                    # Only an actual item completion outranks this local event.
                    self.ledger.db.execute("""UPDATE codex_approval_bindings SET host_lifecycle='interrupted'
                        WHERE binding_id=? AND completed_at_ms IS NULL
                        AND host_lifecycle NOT IN ('expired','failed')""", (binding_id,))

    def expire(self, now):
        if type(now) not in (int, float) or not math.isfinite(now):
            raise LedgerError('finite expiry time required')
        with self.ledger.transaction():
            for binding_id in self._current:
                self.ledger.db.execute("""UPDATE codex_approval_bindings SET host_lifecycle='expired'
                    WHERE binding_id=? AND deadline<=? AND host_lifecycle='pending'
                    AND (response_state IS NULL OR response_state IN ('attempting','unknown'))""", (binding_id, now))
