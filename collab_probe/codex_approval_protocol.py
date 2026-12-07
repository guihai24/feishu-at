"""JSONL transport with independent host-request and lifecycle dispatchers."""

from contextlib import nullcontext
from dataclasses import dataclass, field
import io
import json
import os
import select
import math
import queue
import threading
import time


class ProtocolError(ValueError):
    """The peer sent an invalid or ambiguous frame."""


class ProtocolClosedError(RuntimeError):
    """The transport can no longer complete requests."""


class RemoteError(RuntimeError):
    """A JSON-RPC request received an error response."""

    def __init__(self, code):
        self.code = code
        super().__init__("peer returned a JSON-RPC error")


def typed_id(value):
    """Preserve wire identity; bool is an int subclass but not a request ID."""
    if type(value) not in (str, int):
        raise ProtocolError("wire request id required")
    return type(value).__name__, value


def _unique_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ProtocolError("duplicate JSON key")
        value[key] = item
    return value


def _reject_constant(value):
    raise ProtocolError("non-JSON numeric constant")


@dataclass
class _Waiter:
    ready: threading.Event = field(default_factory=threading.Event)
    result: object = None
    error: Exception | None = None


@dataclass
class _Incoming:
    wire_id: str | int
    state: str = "pending"
    response_written: bool = False
    frame_json: str | None = None
    session_id: str | None = None


@dataclass(eq=False)
class _Write:
    data: bytes
    incoming_key: tuple | None = None
    outgoing_key: tuple | None = None
    ready: threading.Event = field(default_factory=threading.Event)
    error: Exception | None = None
    state: str = "queued"
    write_guard: object = None
    deadline: float | None = None
    io_deadline: float | None = None
    flushed_at: float | None = None
    write_started: bool = False
    transport_failed: bool = False
    session_id: str | None = None


def _canonical(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def _frame_session(frame):
    params = frame.get('params') or {}
    return params.get('sessionId') or params.get('threadId')


@dataclass(frozen=True,eq=False)
class NativeRequestObservation:
    method: str
    params_json: str


@dataclass(frozen=True)
class NativeRequestCompletion:
    request_id_json: str
    method: str
    params_json: str
    result_json: str


class _ReaderPauseEvent(threading.Event):
    def __init__(self, protocol, engine_kind, engine_session, turn_id):
        super().__init__()
        self._protocol = protocol
        self._scope = engine_kind, engine_session, turn_id

    def is_set(self):
        kind, session, turn = self._scope
        return super().is_set() and self._protocol.native_scope_is_paused(
            engine_kind=kind, engine_session=session, turn_id=turn)


class ApprovalProtocol:
    """Use binary streams; the caller owns their child process and streams.

    Callbacks receive a complete decoded wire dict, and their return values do
    not send decisions. Only respond() writes a server-request result.
    max_bytes includes the newline and bounds inbound frames. close() shares a
    0.25-second join budget; it does not close streams or interrupt callbacks.
    A bounded writer queue isolates callers from pipe backpressure. Timeout
    skips unsent requests; a write already in progress has unknown outcome.
    callback_errors contains only request_id and exception_type, without text
    or params. A request callback failure makes that request unhandled.
    Shutdown invalidates approvals, while complete notifications already parsed
    before shutdown still drain in FIFO order to the notification sentinel.
    """

    def __init__(self, reader, writer, on_request, on_notification, *,
                 max_bytes=1048576, write_timeout=10.0):
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("positive integer max_bytes required")
        if type(write_timeout) not in (int, float) or not math.isfinite(write_timeout) or write_timeout <= 0:
            raise ValueError("finite positive write timeout required")
        self.write_timeout = float(write_timeout)
        self.reader = reader
        self.writer = writer
        self.max_bytes = max_bytes
        self.callback_errors = queue.Queue()
        self._state_lock = threading.Lock()
        self._native_cond = threading.Condition(self._state_lock)
        self._native_version = 0
        self._write_lock = threading.Lock()
        self._stopped = threading.Event()
        self._requests = queue.Queue()
        self._notifications = queue.Queue()
        self._notif_cond = threading.Condition()
        self._notif_inflight = 0
        self._notif_sessions = {}
        self._writes = queue.Queue(maxsize=64)
        self._pending_writes = set()
        self._writer_jobs = set()
        self._outgoing_frames = {}
        self._outgoing_writes = {}
        self._observations = {}
        self._completions = {}
        self._caller_completion = threading.local()
        self._pending = {}
        self._outgoing_states = {}
        self._incoming = {}
        self._native_lifecycle = {}
        self._native_turns = {}
        self._native_unknown_scopes = set()
        self._counter = 0
        self._started = False
        self._threads = [
            threading.Thread(target=self._read, daemon=True),
            threading.Thread(target=self._write_loop, daemon=True),
            threading.Thread(target=self._dispatch, args=(self._requests, on_request),
                             daemon=True),
            threading.Thread(target=self._dispatch,
                             args=(self._notifications, on_notification), daemon=True),
        ]

    def pending_request_count(self, *, session_id=None):
        """Count only this original native session when a host scope is supplied."""
        with self._state_lock:
            keys = {key for key,request in self._incoming.items()
                    if (session_id is None or request.session_id == session_id)
                    and (request.state in {'pending','unhandled'}
                         or (request.state in {'responded','unknown'} and not request.response_written))}
            keys.update(job.incoming_key for job in self._writer_jobs
                        if job.incoming_key is not None and job.state in {'queued','writing'}
                        and (session_id is None or job.session_id == session_id))
            return len(keys)

    def pending_write_count(self, *, session_id=None):
        with self._state_lock:
            return sum(1 for job in self._writer_jobs
                if (session_id is None or job.session_id == session_id)
                and (job.state in {'queued','writing'} or (job.state == 'unknown' and not job.ready.is_set())))

    def pending_notification_count(self, *, session_id=None):
        with self._notif_cond:
            return self._notif_inflight if session_id is None else self._notif_sessions.get(session_id,0)

    @staticmethod
    def _native_scope(engine_kind, engine_session, turn_id=None):
        if not isinstance(engine_session, str) or not engine_session:
            return None
        if engine_kind == 'acp':
            return ('acp', engine_session)
        if engine_kind == 'codex' and isinstance(turn_id, str) and turn_id:
            return ('codex', engine_session, turn_id)
        return None

    def _lifecycle_locked(self, scope):
        return self._native_lifecycle.setdefault(scope, {'active':set(), 'completed':set(), 'types':{}})

    def _unknown_lifecycle_locked(self, kind, session=None, turn=None):
        prefix = (kind,)
        if isinstance(session, str) and session:
            prefix += (session,)
            if kind == 'codex' and isinstance(turn, str) and turn:
                prefix += (turn,)
        self._native_unknown_scopes.add(prefix)

    def _observe_lifecycle_locked(self, frame):
        # Only pure reader-owned state changes occur under the transport lock.
        method, params = frame.get('method'), frame.get('params') or {}
        if method in {'item/started', 'item/completed'}:
            scope = self._native_scope('codex', params.get('threadId'), params.get('turnId'))
            item = params.get('item')
            if (scope is None or not isinstance(item, dict)
                    or not isinstance(item.get('id'), str) or not item['id']
                    or not isinstance(item.get('type'), str) or not item['type']):
                self._unknown_lifecycle_locked('codex', params.get('threadId'), params.get('turnId'))
                return
            state = self._lifecycle_locked(scope)
            item_id, item_type = item['id'], item['type']
            effects = {'commandExecution', 'fileChange', 'mcpToolCall', 'dynamicToolCall'}
            passive = {'agentMessage', 'userMessage', 'reasoning', 'plan', 'contextCompaction'}
            if (item_type not in effects | passive
                    or state['types'].get(item_id,item_type) != item_type
                    or (method == 'item/started' and item_id in state['completed'])):
                self._unknown_lifecycle_locked(*scope)
                return
            state['types'][item_id] = item_type
            if method == 'item/completed':
                state['active'].discard(item_id)
                state['completed'].add(item_id)
            elif item_type in effects:
                state['active'].add(item_id)
        elif method == 'session/update':
            update = params.get('update')
            if not isinstance(update, dict):
                self._unknown_lifecycle_locked('acp', params.get('sessionId'))
                return
            update_kind = update.get('sessionUpdate')
            if not isinstance(update_kind,str) or not update_kind:
                self._unknown_lifecycle_locked('acp', params.get('sessionId'))
                return
            if update_kind not in {'tool_call', 'tool_call_update'}:
                return
            scope = self._native_scope('acp', params.get('sessionId'))
            item_id, status = update.get('toolCallId'), update.get('status')
            if (scope is None or not isinstance(item_id, str) or not item_id or not isinstance(status,str)
                    or status not in {'pending', 'in_progress', 'inProgress', 'completed', 'failed', 'cancelled'}):
                self._unknown_lifecycle_locked('acp', params.get('sessionId'))
                return
            state = self._lifecycle_locked(scope)
            if status in {'completed', 'failed', 'cancelled'}:
                state['active'].discard(item_id)
                state['completed'].add(item_id)
            elif item_id in state['completed']:
                self._native_unknown_scopes.add(scope)
            else:
                state['active'].add(item_id)

    def _native_permission_locked(self, frame):
        params = frame.get('params') or {}
        if frame.get('method') in {'item/commandExecution/requestApproval', 'item/fileChange/requestApproval'}:
            scope = self._native_scope('codex', params.get('threadId'), params.get('turnId'))
            item_id = params.get('itemId')
            item_type = 'fileChange' if frame['method'] == 'item/fileChange/requestApproval' else 'commandExecution'
        elif frame.get('method') == 'session/request_permission':
            scope = self._native_scope('acp', params.get('sessionId'))
            tool = params.get('toolCall')
            item_id = tool.get('toolCallId') if isinstance(tool, dict) else None
            item_type = None
        else:
            return
        # A genuine approval itself retains its original tool until an actual
        # terminal lifecycle frame, even if no earlier started frame was sent.
        if scope in self._native_turns:
            if not isinstance(item_id, str) or not item_id:
                self._native_unknown_scopes.add(scope)
            else:
                state = self._lifecycle_locked(scope)
                if (item_id in state['completed']
                        or (item_type is not None and state['types'].get(item_id,item_type) != item_type)):
                    self._native_unknown_scopes.add(scope)
                else:
                    state['active'].add(item_id)
                    if item_type is not None:
                        state['types'][item_id] = item_type

    def _native_active_locked(self, scope):
        if scope is None or any(scope[:len(prefix)] == prefix for prefix in self._native_unknown_scopes):
            return None
        key = self._native_turns.get(scope)
        job = self._outgoing_writes.get(key)
        if (key is None or self._outgoing_states.get(key) not in {'pending', 'received'}
                or job is None or job.state != 'written' or job.flushed_at is None):
            return None
        return frozenset(self._lifecycle_locked(scope)['active'])

    def native_active_items(self, *, engine_kind, engine_session, turn_id=None):
        """Snapshot facts already read for this original native scope, or unknown."""
        scope = self._native_scope(engine_kind, engine_session, turn_id)
        with self._state_lock:
            return self._native_active_locked(scope)

    def _native_pause_state_locked(self, scope):
        active = self._native_active_locked(scope)
        if active is None or self._stopped.is_set():
            return 'unverified'
        kind, session = scope[:2]
        pending_items = set()
        for incoming in self._incoming.values():
            if incoming.session_id != session:
                continue
            frame = json.loads(incoming.frame_json)
            params = frame.get('params') or {}
            if kind == 'codex' and params.get('turnId') != scope[2]:
                if not isinstance(params.get('turnId'), str) or not params['turnId']:
                    return 'unverified'
                continue
            unresolved = (incoming.state in {'pending', 'unhandled'}
                or (incoming.state in {'responded', 'unknown'} and not incoming.response_written))
            if not unresolved:
                continue
            if incoming.state != 'pending':
                return 'unverified'
            if kind == 'codex':
                if frame.get('method') not in {'item/commandExecution/requestApproval', 'item/fileChange/requestApproval'}:
                    return 'unverified'
                item_id = params.get('itemId')
            else:
                if frame.get('method') != 'session/request_permission':
                    return 'unverified'
                tool = params.get('toolCall')
                item_id = tool.get('toolCallId') if isinstance(tool, dict) else None
            if not isinstance(item_id, str) or not item_id:
                return 'unverified'
            pending_items.add(item_id)
        if not pending_items:
            return 'unverified'
        return 'paused' if active.issubset(pending_items) else 'known_busy'

    def _native_scope_is_paused_locked(self, scope):
        return self._native_pause_state_locked(scope) == 'paused'

    def _native_changed_locked(self):
        self._native_version += 1
        self._native_cond.notify_all()

    def native_pause_state(self, *, engine_kind, engine_session, turn_id=None):
        scope = self._native_scope(engine_kind,engine_session,turn_id)
        with self._state_lock:
            return self._native_pause_state_locked(scope),self._native_version

    def wait_native_change(self, version, *, timeout):
        """A reader change before entering this wait cannot be lost."""
        with self._native_cond:
            return self._native_cond.wait_for(
                lambda:self._native_version != version or self._stopped.is_set(),timeout=timeout)

    def native_scope_is_paused(self, *, engine_kind, engine_session, turn_id=None):
        scope = self._native_scope(engine_kind, engine_session, turn_id)
        with self._state_lock:
            return self._native_scope_is_paused_locked(scope)

    def native_pending_request_ids(self, *, engine_kind, engine_session, turn_id=None):
        """Current reader-owned pending IDs only at a verified original pause."""
        scope = self._native_scope(engine_kind, engine_session, turn_id)
        with self._state_lock:
            if not self._native_scope_is_paused_locked(scope):
                return None
            return frozenset(key for key,incoming in self._incoming.items()
                if incoming.state == 'pending' and incoming.session_id == engine_session
                and (engine_kind != 'codex' or json.loads(incoming.frame_json)['params'].get('turnId') == turn_id))

    def native_pause_event(self, *, engine_kind, engine_session, turn_id=None):
        """Host pause signals cannot hide newer reader-owned active lifecycle."""
        return _ReaderPauseEvent(self, engine_kind, engine_session, turn_id)

    def native_request_frame(self, request, *, engine_kind, engine_session, turn_id=None, require_pause=False):
        """Original typed request identity and whole-turn pause are separate facts."""
        try:
            key, snapshot = typed_id(request['id']), _canonical(request)
        except (KeyError, TypeError, ValueError):
            return None
        scope = self._native_scope(engine_kind, engine_session, turn_id)
        with self._state_lock:
            incoming = self._incoming.get(key)
            if (scope is None or scope not in self._native_turns or self._stopped.is_set()
                    or self._outgoing_states.get(self._native_turns[scope]) not in {'pending', 'received'}
                    or incoming is None or incoming.state != 'pending' or incoming.frame_json != snapshot):
                return None
            frame = json.loads(incoming.frame_json)
            params = frame.get('params') or {}
            if engine_kind == 'codex':
                valid = (frame.get('method') in {'item/commandExecution/requestApproval', 'item/fileChange/requestApproval'}
                    and (params.get('threadId'), params.get('turnId')) == scope[1:]
                    and isinstance(params.get('itemId'), str) and bool(params['itemId']))
            else:
                tool = params.get('toolCall')
                valid = (frame.get('method') == 'session/request_permission' and params.get('sessionId') == engine_session
                    and isinstance(tool, dict) and isinstance(tool.get('toolCallId'), str) and bool(tool['toolCallId']))
            if not valid or (require_pause and not self._native_scope_is_paused_locked(scope)):
                return None
            return frame

    def observe_next_request(self, method, params):
        """Private host registration occurs before allocation or any first byte."""
        observation = NativeRequestObservation(method,_canonical(params))
        with self._state_lock:
            if self._stopped.is_set():
                raise ProtocolClosedError('transport closed')
            if any(saved.method == method and saved.params_json == observation.params_json and key is None
                   for saved,key in self._observations.items()):
                raise ProtocolError('ambiguous native turn observation')
            self._observations[observation] = None
        return observation

    def completed_request_for_caller(self):
        with self._state_lock:
            fact = self._completions.get(getattr(self._caller_completion,'key',None))
        return fact if self.validate_completed_request(fact) else None

    def validate_completed_request(self, completion, *, observation=None):
        if not isinstance(completion,NativeRequestCompletion):
            return False
        try:
            identity = json.loads(completion.request_id_json)
            key = typed_id(identity['value'])
            if key[0] != identity['type']:
                return False
        except (ValueError,KeyError,TypeError):
            return False
        with self._state_lock:
            job = self._outgoing_writes.get(key)
            return bool(self._completions.get(key) is completion
                and self._outgoing_states.get(key) == 'received'
                and job is not None and job.state == 'written' and job.flushed_at is not None
                and (observation is None or self._observations.get(observation) == key))

    def start(self):
        with self._state_lock:
            if self._stopped.is_set():
                raise ProtocolClosedError("transport closed")
            if self._started:
                return
            self._started = True
        for thread in self._threads:
            thread.start()

    def _enqueue_write(self, frame, *, incoming_key=None, outgoing_key=None,
                       write_guard=None, deadline=None, io_deadline=None):
        data = (json.dumps(frame, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
        job = _Write(data, incoming_key, outgoing_key, write_guard=write_guard, deadline=deadline, io_deadline=io_deadline)
        with self._state_lock:
            if self._stopped.is_set():
                raise ProtocolClosedError("transport closed")
            try:
                self._writes.put_nowait(job)
            except queue.Full:
                raise ProtocolError("outbound write queue full") from None
            job.session_id = self._incoming[incoming_key].session_id if incoming_key is not None else _frame_session(frame)
            self._pending_writes.add(job)
            self._writer_jobs.add(job)
            if outgoing_key is not None:
                self._outgoing_writes[outgoing_key] = job
        return job

    @staticmethod
    def _write_error(error, *, started):
        error.response_write_state = 'unknown' if started else 'not_sent'
        return error

    def _check_write_locked(self, job):
        if self._stopped.is_set():
            raise self._write_error(ProtocolClosedError('transport closed'), started=False)
        if job.state != 'queued':
            raise self._write_error(TimeoutError('outbound write expired'), started=False)
        if job.deadline is not None and time.monotonic() >= job.deadline:
            raise self._write_error(TimeoutError('outbound write expired'), started=False)
        if job.outgoing_key is not None and self._outgoing_states.get(job.outgoing_key) != 'pending':
            raise self._write_error(ProtocolError('request is not pending'), started=False)
        if job.incoming_key is not None and self._incoming[job.incoming_key].state != 'pending':
            raise self._write_error(ProtocolError('request is not pending'), started=False)

    def _check_write(self, job):
        with self._state_lock:
            self._check_write_locked(job)

    def _check_first_byte_locked(self, job, deadline):
        # Timeout and native first-byte admission use the same state lock. A
        # select wakeup cannot revive a caller-expired or resolved original job.
        if self._stopped.is_set():
            raise self._write_error(ProtocolClosedError('transport closed'),started=False)
        if (job.state != 'writing' or time.monotonic() >= deadline
                or (job.deadline is not None and time.monotonic() >= job.deadline)):
            raise self._write_error(TimeoutError('outbound write expired'),started=False)
        if job.outgoing_key is not None and self._outgoing_states.get(job.outgoing_key) != 'pending':
            raise self._write_error(ProtocolError('request is not pending'),started=False)
        if job.incoming_key is not None and self._incoming[job.incoming_key].state != 'responded':
            raise self._write_error(ProtocolError('request is not pending'),started=False)

    def _write_frame(self, job):
        # Native stdio uses owned binary pipe descriptors. Nonblocking writes
        # keep both the host task gate and transport shutdown finitely bounded.
        deadline = job.io_deadline if job.io_deadline is not None else time.monotonic() + self.write_timeout
        descriptor,blocking = None,None
        try:
            descriptor = self.writer.fileno() if isinstance(self.writer,(io.FileIO,io.BufferedWriter)) else None
            if descriptor is None:
                # Custom streams provide their own finite contract. Mark the
                # adapter attempt under state lock; never hold it across I/O.
                with self._state_lock:
                    self._check_first_byte_locked(job,deadline)
                    job.write_started = True
                written = self.writer.write(job.data)
                if written != len(job.data):
                    raise OSError('incomplete frame write')
            else:
                blocking = os.get_blocking(descriptor)
                os.set_blocking(descriptor,False)
                offset = 0
                while offset < len(job.data):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError('native write time exhausted')
                    if self._stopped.is_set():
                        raise ProtocolClosedError('transport closed')
                    writable = select.select([], [descriptor], [], min(.05,remaining))[1]
                    if not writable:
                        continue
                    with self._state_lock:
                        if not job.write_started:
                            self._check_first_byte_locked(job,deadline)
                        try:
                            written = os.write(descriptor,job.data[offset:offset+65536])
                        except BlockingIOError:
                            continue
                        if written <= 0:
                            raise OSError('incomplete frame write')
                        job.write_started = True
                    offset += written
            self.writer.flush()
        except BaseException as exc:
            # A broken/closed native stream must release every waiter even when
            # its failed syscall provably emitted zero bytes. Host refusal and
            # an unsent technical timeout do not establish transport failure.
            job.transport_failed = isinstance(exc,(OSError,ValueError)) and not isinstance(exc,(TimeoutError,ProtocolError))
            raise self._write_error(exc, started=job.write_started)
        finally:
            if blocking is not None:
                try:
                    os.set_blocking(descriptor,blocking)
                except OSError:
                    pass

    def _write_loop(self):
        while not self._stopped.is_set():
            job = self._writes.get()
            if job is None:
                return
            try:
                self._check_write(job)
                # The caller never holds the host task gate while waiting here.
                # Authorization runs after queue delays and stays through flush
                # and the guard's durable completion transaction.
                guard = job.write_guard() if job.write_guard is not None else nullcontext()
                with self._write_lock, guard as authorization:
                    self._check_write(job)
                    if authorization is False:
                        raise self._write_error(ProtocolError('host write refused'), started=False)
                    if authorization is not None:
                        result = getattr(authorization, 'wire_result', None)
                        if result is None and hasattr(authorization, 'wire_result_json'):
                            result = json.loads(authorization.wire_result_json)
                        if result is not None:
                            frame = json.loads(job.data)
                            identity = json.loads(authorization.request_id_json)
                            if (typed_id(frame.get('id')) != (identity['type'], identity['value'])
                                    or frame.get('result') != result):
                                raise self._write_error(ProtocolError('host response identity changed'), started=False)
                    with self._state_lock:
                        self._check_write_locked(job)
                        if job.incoming_key is not None:
                            self._incoming[job.incoming_key].state = 'responded'
                        job.state = 'writing'
                        self._native_changed_locked()
                    self._write_frame(job)
                    with self._state_lock:
                        if job.incoming_key is not None:
                            self._incoming[job.incoming_key].response_written = True
                        job.flushed_at = time.monotonic()
                        # Frame is flushed; let write_guard.__exit__ finish committing without
                        # transport EOF prematurely failing an already-flushed write.
                        self._pending_writes.discard(job)
                with self._state_lock:
                    self._pending_writes.discard(job)
                    self._writer_jobs.discard(job)
                    job.state = 'written'
                    job.error = None
                    job.ready.set()
                    self._native_changed_locked()
            except BaseException as exc:
                error = exc if isinstance(exc, (ProtocolError, ProtocolClosedError, TimeoutError)) else ProtocolClosedError('transport write failed' if job.write_started or job.transport_failed else 'host write refused')
                self._write_error(error, started=job.write_started)
                with self._state_lock:
                    job.error = error
                    job.state = 'unknown' if job.write_started else 'cancelled'
                    self._pending_writes.discard(job)
                    self._writer_jobs.discard(job)
                    job.ready.set()
                    self._native_changed_locked()
                if job.write_started or job.transport_failed:
                    self._shutdown(error)
                    return

    def _wait_write(self, job, deadline):
        if not job.ready.wait(max(0, deadline - time.monotonic())):
            with self._state_lock:
                if not job.ready.is_set():
                    job.state = 'unknown' if job.write_started else 'cancelled'
                    self._pending_writes.discard(job)
                    raise self._write_error(TimeoutError('response write outcome unknown'), started=job.write_started)
        if job.error is not None:
            raise self._write_error(job.error, started=job.write_started)

    def notify(self, method, params, *, timeout):
        """Write a client notification once, without allocating a wire ID.

        Timeout cancels an undispatched job; an in-flight write is unknown.
        Neither outcome is replayed. Success means the writer flushed bytes.
        """
        if not isinstance(method, str) or not method.strip() or not isinstance(params, dict):
            raise ValueError("nonempty method and object params required")
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("finite positive timeout required")
        deadline = time.monotonic() + timeout
        with self._state_lock:
            if not self._started or self._stopped.is_set():
                raise ProtocolClosedError("transport not running")
        job = self._enqueue_write({"method": method, "params": params}, deadline=deadline)
        if not job.ready.wait(max(0, deadline - time.monotonic())):
            with self._state_lock:
                if not job.ready.is_set():
                    job.state = "unknown"
                    self._pending_writes.discard(job)
                    raise TimeoutError("notification outcome unknown")
        if job.error is not None:
            raise job.error

    def request(self, method, params, *, timeout, active_timeout=None, pause_event=None, write_guard=None):
        if write_guard is not None and not callable(write_guard):
            raise ValueError('host writer guard factory required')
        if not isinstance(method, str) or not method.strip() or not isinstance(params, dict):
            raise ValueError("nonempty method and object params required")
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("finite positive timeout required")
        if (active_timeout is None) != (pause_event is None):
            raise ValueError('active timeout and host pause event must be supplied together')
        if active_timeout is not None and (type(active_timeout) not in (int, float)
                or not math.isfinite(active_timeout) or active_timeout <= 0
                or not isinstance(pause_event, threading.Event)):
            raise ValueError('finite active timeout and host pause event required')
        deadline = time.monotonic() + timeout
        with self._state_lock:
            if not self._started or self._stopped.is_set():
                raise ProtocolClosedError("transport not running")
            self._counter += 1
            request_id = self._counter
            key = typed_id(request_id)
            waiter = _Waiter()
            self._pending[key] = waiter
            self._outgoing_states[key] = "pending"
            self._caller_completion.key = None
            self._outgoing_frames[key] = {'method':method,'params_json':_canonical(params)}
            if method == 'session/prompt':
                scope = self._native_scope('acp', params.get('sessionId'))
                if scope is not None:
                    self._native_turns[scope] = key
                    self._lifecycle_locked(scope)
                else:
                    self._unknown_lifecycle_locked('acp')
            for observation,observed_key in self._observations.items():
                if observed_key is None and observation.method == method and observation.params_json == _canonical(params):
                    self._observations[observation] = key
        try:
            job = self._enqueue_write({"id": request_id, "method": method, "params": params},
                                      outgoing_key=key, deadline=deadline,
                                      write_guard=write_guard,
                                      io_deadline=deadline if active_timeout is not None else None)
        except Exception:
            with self._state_lock:
                self._pending.pop(key, None)
                self._outgoing_states[key] = "unknown"
            raise
        if write_guard is not None and active_timeout is None:
            # A refused first-byte write cannot have a native response. Join the
            # original writer before waiting for the peer, preserving not_sent.
            try:
                self._wait_write(job, deadline)
            except BaseException:
                with self._state_lock:
                    self._pending.pop(key, None)
                    self._outgoing_states[key] = 'unknown' if job.write_started else 'cancelled'
                raise
        if active_timeout is not None:
            try:
                self._wait_write(job, deadline)
                elapsed = 0.0
                last_tick = job.flushed_at
                was_paused = pause_event.is_set()
                while not waiter.ready.wait(.05):
                    now = time.monotonic()
                    paused = pause_event.is_set()
                    if not paused and not was_paused:
                        elapsed += max(0.0, now - last_tick)
                    last_tick, was_paused = now, paused
                    if elapsed >= active_timeout:
                        raise TimeoutError('request active time exhausted')
            except BaseException:
                with self._state_lock:
                    if self._pending.pop(key, None) is waiter:
                        self._outgoing_states[key] = 'unknown'
                raise
        elif not waiter.ready.wait(max(0, deadline - time.monotonic())):
            with self._state_lock:
                # Reader completion and timeout claim this waiter under one lock.
                if self._pending.pop(key, None) is waiter:
                    self._outgoing_states[key] = "unknown"
                    self._pending_writes.discard(job)
                    raise TimeoutError("request outcome unknown")
        if active_timeout is None:
            # Reader arrival proves only the peer response, not our original
            # prompt flush. Preserve the ordinary absolute timeout while joining
            # the actual writer before publishing a successful result.
            try:
                self._wait_write(job, deadline)
            except BaseException:
                with self._state_lock:
                    self._pending.pop(key, None)
                    self._outgoing_states[key] = 'unknown'
                raise
        if waiter.error is not None:
            raise waiter.error
        self._caller_completion.key = key
        return waiter.result

    def respond(self, request_id, result, *, write_guard=None):
        key = typed_id(request_id)
        if write_guard is not None and not callable(write_guard):
            raise ValueError('host write guard factory required')
        deadline = time.monotonic() + self.write_timeout
        try:
            with self._state_lock:
                if self._stopped.is_set():
                    raise ProtocolClosedError('transport closed')
                request = self._incoming.get(key)
                if request is None or request.state != 'pending':
                    raise ProtocolError('request is not pending')
                wire_id = request.wire_id
            job = self._enqueue_write({'id':wire_id, 'result':result}, incoming_key=key,
                                      write_guard=write_guard, deadline=deadline, io_deadline=deadline)
        except BaseException as exc:
            raise self._write_error(exc, started=False)
        self._wait_write(job, deadline)

    def _decode(self, line):
        if not isinstance(line, bytes) or len(line) > self.max_bytes or not line.endswith(b"\n"):
            raise ProtocolError("oversized, unterminated or non-binary frame")
        try:
            frame = json.loads(line.decode("utf-8"), object_pairs_hook=_unique_object,
                               parse_constant=_reject_constant)
        except (ValueError, UnicodeError, RecursionError):
            raise ProtocolError("invalid JSON frame") from None
        if not isinstance(frame, dict):
            raise ProtocolError("JSON object frame required")
        if "jsonrpc" in frame and frame["jsonrpc"] != "2.0":
            raise ProtocolError("invalid JSON-RPC version")
        if "id" in frame:
            typed_id(frame["id"])
        if "method" in frame:
            if not isinstance(frame["method"], str) or not frame["method"].strip():
                raise ProtocolError("nonempty method required")
            if "result" in frame or "error" in frame:
                raise ProtocolError("mixed request and response")
            if "params" in frame and not isinstance(frame["params"], dict):
                raise ProtocolError("object params required")
            if frame["method"] == "serverRequest/resolved":
                if "id" in frame:
                    raise ProtocolError("resolved must be a notification")
                params = frame.get("params", {})
                typed_id(params.get("requestId"))
                if not isinstance(params.get("threadId"), str):
                    raise ProtocolError("resolved threadId required")
        else:
            if "id" not in frame or ("result" in frame) == ("error" in frame) or "params" in frame:
                raise ProtocolError("unambiguous response required")
            if "error" in frame:
                error = frame["error"]
                if (not isinstance(error, dict) or type(error.get("code")) is not int
                        or not isinstance(error.get("message"), str)):
                    raise ProtocolError("invalid JSON-RPC error")
        return frame

    def _route(self, frame):
        with self._state_lock:
            if self._stopped.is_set():
                return
            if "method" in frame:
                if "id" in frame:
                    key = typed_id(frame["id"])
                    if key in self._incoming:
                        raise ProtocolError("duplicate server request id")
                    self._incoming[key] = _Incoming(frame["id"],frame_json=_canonical(frame),session_id=_frame_session(frame))
                    self._native_permission_locked(frame)
                    self._native_changed_locked()
                    self._requests.put(frame)
                else:
                    self._observe_lifecycle_locked(frame)
                    if frame["method"] == "serverRequest/resolved":
                        key = typed_id(frame["params"]["requestId"])
                        request = self._incoming.get(key)
                        if request is not None:
                            request.state = "resolved"
                    self._native_changed_locked()
                    with self._notif_cond:
                        self._notif_inflight += 1
                        session = _frame_session(frame)
                        self._notif_sessions[session] = self._notif_sessions.get(session,0)+1
                    self._notifications.put(frame)
                return
            key = typed_id(frame["id"])
            if self._outgoing_states.get(key) == "received":
                raise ProtocolError("duplicate response id")
            waiter = self._pending.pop(key, None)
            if waiter is None:
                # A timeout has unknown outcome; late/unsolicited replies cannot
                # revive it or be used by another caller, including string IDs.
                return
            self._outgoing_states[key] = "received"
            if "error" in frame:
                waiter.error = RemoteError(frame["error"]["code"])
            else:
                waiter.result = frame["result"]
                request = self._outgoing_frames[key]
                if request['method'] == 'turn/start':
                    params = json.loads(request['params_json'])
                    result = frame['result']
                    turn = result.get('turn') if isinstance(result, dict) else None
                    scope = self._native_scope('codex', params.get('threadId'),
                        turn.get('id') if isinstance(turn, dict) else None)
                    if scope is not None:
                        self._native_turns[scope] = key
                        self._lifecycle_locked(scope)
                    else:
                        self._unknown_lifecycle_locked('codex', params.get('threadId'))
                self._completions[key] = NativeRequestCompletion(_canonical({'type':key[0],'value':key[1]}),
                    request['method'],request['params_json'],_canonical(frame['result']))
            self._native_changed_locked()
            waiter.ready.set()

    def _read(self):
        failure = ProtocolClosedError("transport reached EOF")
        try:
            while not self._stopped.is_set():
                line = self.reader.readline(self.max_bytes + 1)
                if not line:
                    break
                self._route(self._decode(line))
        except ProtocolError as exc:
            failure = exc
        except Exception:
            failure = ProtocolClosedError("transport read failed")
        finally:
            self._shutdown(failure)

    def _dispatch(self, messages, callback):
        is_notif = messages is self._notifications
        while True:
            frame = messages.get()
            if frame is None:
                return
            notif_session = _frame_session(frame) if is_notif else None
            try:
                # Retain transport identity independently of a mutable callback dict.
                wire_id = frame.get("id")
                key = typed_id(wire_id) if "id" in frame else None
                if key is not None:
                    with self._state_lock:
                        if self._stopped.is_set() or self._incoming[key].state != "pending":
                            continue
                # A valid notification received before EOF/shutdown is still an
                # observed lifecycle event; drain it through the queued sentinel.
                try:
                    callback(frame)
                except Exception as exc:
                    if key is not None:
                        with self._state_lock:
                            request = self._incoming[key]
                            if request.state == "pending":
                                request.state = "unhandled"
                    self.callback_errors.put({"request_id": wire_id,
                                              "exception_type": type(exc).__name__})
            finally:
                if is_notif:
                    with self._notif_cond:
                        self._notif_inflight = max(0, self._notif_inflight - 1)
                        self._notif_sessions[notif_session] = max(0,self._notif_sessions.get(notif_session,0)-1)
                        self._notif_cond.notify_all()

    def drain_notifications(self, *, timeout=1.0, session_id=None):
        deadline = time.monotonic() + max(0.0, float(timeout))
        with self._notif_cond:
            while (self._notif_inflight if session_id is None else self._notif_sessions.get(session_id,0)) > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._notif_cond.wait(remaining)
            return True

    def _shutdown(self, failure=None):
        with self._state_lock:
            if self._stopped.is_set():
                return
            self._stopped.set()
            pending = list(self._pending.items())
            self._pending.clear()
            for request in self._incoming.values():
                if request.state in {"pending", "responded"}:
                    request.state = "unknown"
            for key, waiter in pending:
                self._outgoing_states[key] = "unknown"
                waiter.error = failure or ProtocolClosedError("transport closed")
                waiter.ready.set()
            for job in self._pending_writes:
                job.error = failure or ProtocolClosedError("transport closed")
                job.ready.set()
            self._pending_writes.clear()
            self._native_changed_locked()
        self._requests.put(None)
        self._notifications.put(None)
        try:
            self._writes.put_nowait(None)
        except queue.Full:
            # A full queue means the writer has a wakeup already; after its
            # current IO returns it sees stopped without draining stale frames.
            pass

    def close(self):
        self._shutdown()
        self.wait_closed(timeout=0.25)

    def wait_closed(self, *, timeout):
        """Wait within one total join budget; never close streams or a child."""
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout < 0:
            raise ValueError("finite nonnegative timeout required")
        deadline = time.monotonic() + timeout
        for thread in self._threads:
            if thread.ident is not None and thread is not threading.current_thread():
                thread.join(max(0, deadline - time.monotonic()))
        return not any(thread.is_alive() for thread in self._threads)
