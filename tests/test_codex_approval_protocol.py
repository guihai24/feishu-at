"""Exercise the transport through controlled child processes, never a live host."""

from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
import importlib
import json
import queue
import subprocess
import sys
import textwrap
import threading
import time

import pytest


CHILD_PRELUDE = """
import json, sys
def send(frame):
    print(json.dumps(frame), flush=True)
def receive():
    return json.loads(sys.stdin.readline())
"""


def protocol_class():
    # A missing implementation is an explicit RED assertion, not collection failure.
    spec = importlib.util.find_spec("collab_probe.codex_approval_protocol")
    assert spec is not None, "ApprovalProtocol transport has not been implemented"
    return importlib.import_module(spec.name).ApprovalProtocol


@contextmanager
def child_protocol(script, *, on_request=lambda frame: None,
                   on_notification=lambda frame: None, **options):
    process = subprocess.Popen(
        [sys.executable, "-u", "-c", CHILD_PRELUDE + textwrap.dedent(script)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    protocol = None
    try:
        protocol = protocol_class()(process.stdout, process.stdin,
                                    on_request, on_notification, **options)
        protocol.start()
        yield protocol, process
    finally:
        if protocol is not None:
            protocol.close()
        if process.poll() is None:
            process.terminate()
        process.communicate(timeout=3)


def test_human_wait_does_not_block_resolved_notification_or_other_response():
    # Moving either callback onto the reader, or sharing a callback dispatcher,
    # would prevent status/resolved from arriving until the human releases it.
    pending = threading.Event()
    release = threading.Event()
    resolved = threading.Event()
    received = queue.Queue()

    def on_request(frame):
        received.put(frame)
        pending.set()
        release.wait(3)

    def on_notification(frame):
        received.put(frame)
        resolved.set()

    with child_protocol('''
        send({"id": "approval-7", "method": "item/commandExecution/requestApproval",
              "params": {"startedAtMs": 1700000000000, "threadId": "thread-1",
                         "turnId": "turn-1", "itemId": "item-1", "kind": "command",
                         "approvalId": None, "command": "pwd", "cwd": "/tmp"}})
        status = receive()
        send({"method": "serverRequest/resolved", "params": {
              "requestId": "approval-7", "threadId": "thread-1"}})
        send({"id": status["id"], "result": {"alive": True}})
        receive()
    ''', on_request=on_request, on_notification=on_notification) as (protocol, _):
        try:
            assert pending.wait(1)
            assert protocol.request("probe/status", {}, timeout=1) == {"alive": True}
            assert resolved.wait(1)
            assert not release.is_set()
            approval = received.get(timeout=1)
            assert approval == {
                "id": "approval-7", "method": "item/commandExecution/requestApproval",
                "params": {"startedAtMs": 1700000000000, "threadId": "thread-1",
                           "turnId": "turn-1", "itemId": "item-1", "kind": "command",
                           "approvalId": None, "command": "pwd", "cwd": "/tmp"},
            }
            assert received.get(timeout=1) == {
                "method": "serverRequest/resolved",
                "params": {"requestId": "approval-7", "threadId": "thread-1"},
            }
        finally:
            release.set()


def protocol_module():
    return importlib.import_module("collab_probe.codex_approval_protocol")


def test_integer_and_string_server_ids_keep_distinct_wire_responses():
    # Coercing IDs to str (or reusing params instead of the frame) misroutes replies.
    requests = queue.Queue()
    with child_protocol('''
        send({"id": 1, "method": "approval", "params": {"command": "pwd"}})
        send({"id": "1", "method": "approval", "params": {"command": "whoami"}})
        replies = [receive(), receive()]
        status = receive()
        send({"id": status["id"], "result": replies})
        receive()
    ''', on_request=requests.put) as (protocol, _):
        assert requests.get(timeout=1)["id"] == 1
        assert requests.get(timeout=1)["id"] == "1"
        protocol.respond("1", {"decision": "decline"})
        protocol.respond(1, {"decision": "cancel"})
        assert protocol.request("probe/status", {}, timeout=1) == [
            {"id": "1", "result": {"decision": "decline"}},
            {"id": 1, "result": {"decision": "cancel"}},
        ]


def test_concurrent_requests_are_jsonl_atomic_and_match_out_of_order_responses():
    # Interleaved writes or FIFO matching lose the association with each caller.
    with child_protocol('''
        frames = [receive() for _ in range(12)]
        assert len({frame["id"] for frame in frames}) == 12
        for frame in reversed(frames):
            send({"id": frame["id"], "result": frame["params"]})
        receive()
    ''') as (protocol, _):
        with ThreadPoolExecutor(max_workers=12) as pool:
            futures = [pool.submit(protocol.request, "probe/status", {
                "index": index, "payload": "中文\n" * 1000,
            }, timeout=2) for index in range(12)]
            for index, future in enumerate(futures):
                assert future.result(timeout=3) == {
                    "index": index, "payload": "中文\n" * 1000,
                }


def test_response_string_id_cannot_satisfy_integer_client_waiter():
    with child_protocol('''
        request = receive()
        send({"id": str(request["id"]), "result": "wrong"})
        send({"id": request["id"], "result": "right"})
        receive()
    ''') as (protocol, _):
        assert protocol.request("probe/status", {}, timeout=1) == "right"


def test_timeout_discards_late_response_without_reusing_it_for_next_waiter():
    with child_protocol('''
        first = receive()
        second = receive()
        send({"id": first["id"], "result": "late"})
        send({"id": second["id"], "result": "current"})
        receive()
    ''') as (protocol, _):
        with pytest.raises(TimeoutError):
            protocol.request("slow", {}, timeout=0.05)
        assert protocol.request("probe/status", {}, timeout=1) == "current"


def test_eof_releases_every_concurrent_waiter():
    with child_protocol('''
        receive()
        receive()
    ''') as (protocol, _):
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(protocol.request, "probe/status", {}, timeout=3)
                       for _ in range(2)]
            for future in futures:
                with pytest.raises(protocol_module().ProtocolClosedError):
                    future.result(timeout=1)
        with pytest.raises(protocol_module().ProtocolClosedError):
            protocol.request("probe/status", {}, timeout=1)


def test_close_is_bounded_and_releases_waiter_while_human_callback_is_blocked():
    pending = threading.Event()
    release = threading.Event()
    request_received = threading.Event()

    def on_request(frame):
        pending.set()
        release.wait(3)

    with child_protocol('''
        send({"id": "human", "method": "approval", "params": {}})
        receive()
        send({"method": "probe/received", "params": {}})
        receive()
    ''', on_request=on_request,
        on_notification=lambda frame: request_received.set()) as (protocol, _):
        try:
            assert pending.wait(1)
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(protocol.request, "probe/status", {}, timeout=3)
                assert request_received.wait(1)
                started = time.monotonic()
                protocol.close()
                assert time.monotonic() - started < 0.6
                with pytest.raises(protocol_module().ProtocolClosedError):
                    future.result(timeout=1)
            with pytest.raises(protocol_module().ProtocolClosedError):
                protocol.respond("human", {"decision": "accept"})
            protocol.close()
        finally:
            release.set()


INVALID_FRAMES = [
    b'[]\n', b'null\n', b'{}\n', b'not-json\n', b'\xff\n',
    b'{"id":true,"result":1}\n', b'{"id":null,"result":1}\n',
    b'{"id":1.5,"result":1}\n', b'{"id":[],"result":1}\n',
    b'{"id":{},"result":1}\n',
    b'{"id":1,"id":2,"result":1}\n',
    b'{"id":1,"result":{"decision":1,"decision":2}}\n',
    b'{"id":1,"result":NaN}\n', b'{"id":1,"result":Infinity}\n',
    b'{"id":1,"method":"","params":{}}\n',
    b'{"id":1,"method":"  ","params":{}}\n',
    b'{"id":1,"method":false,"params":{}}\n',
    b'{"id":1,"method":[],"params":{}}\n',
    b'{"id":1,"method":"approval","params":[]}\n',
    b'{"id":1,"method":"approval","result":{}}\n',
    b'{"id":1,"result":1,"error":{"code":1,"message":"bad"}}\n',
    b'{"id":1}\n', b'{"result":1}\n',
    b'{"id":1,"error":"bad"}\n',
    b'{"id":1,"error":{"code":true,"message":"bad"}}\n',
    b'{"id":1,"error":{"code":1,"message":2}}\n',
    b'{"jsonrpc":"1.0","id":1,"result":1}\n',
    b'{"method":"serverRequest/resolved","params":{"requestId":true,"threadId":"t"}}\n',
    b'{"method":"serverRequest/resolved","params":{"requestId":1}}\n',
    b'{"method":"serverRequest/resolved","params":{"requestId":1,"threadId":false}}\n',
]


@pytest.mark.parametrize("wire", INVALID_FRAMES)
def test_invalid_wire_fails_closed_and_releases_pending_request(wire):
    # Accepting an ambiguous ID/key or malformed frame could route a decision
    # to the wrong approval; the pending call must get a protocol failure.
    with child_protocol(f'''
        receive()
        sys.stdout.buffer.write({wire!r})
        sys.stdout.buffer.flush()
        receive()
    ''') as (protocol, _):
        with pytest.raises(protocol_module().ProtocolError):
            protocol.request("probe/status", {}, timeout=1)


@pytest.mark.parametrize("wire", [
    b'{"id":1,"result":"' + b'x' * 80 + b'"}\n',
    b'{"id":1,"result":1}',
])
def test_oversized_or_unterminated_wire_fails_closed(wire):
    with child_protocol(f'''
        receive()
        sys.stdout.buffer.write({wire!r})
        sys.stdout.buffer.flush()
    ''', max_bytes=64) as (protocol, _):
        with pytest.raises(protocol_module().ProtocolError):
            protocol.request("probe/status", {}, timeout=1)


def test_exact_byte_limit_accepts_a_complete_utf8_frame():
    wire = '{"id":1,"result":"中文"}\n'.encode()
    with child_protocol(f'''
        receive()
        sys.stdout.buffer.write({wire!r})
        sys.stdout.buffer.flush()
        receive()
    ''', max_bytes=len(wire)) as (protocol, _):
        assert protocol.request("x", {}, timeout=1) == "中文"


def test_duplicate_server_id_cannot_replace_a_waiting_human_request():
    pending = threading.Event()
    release = threading.Event()
    requests = queue.Queue()

    def on_request(frame):
        requests.put(frame)
        pending.set()
        release.wait(3)

    with child_protocol('''
        send({"id": "duplicate", "method": "approval", "params": {"command":"pwd"}})
        receive()
        send({"id": "duplicate", "method": "approval", "params": {"command":"whoami"}})
        receive()
    ''', on_request=on_request) as (protocol, _):
        try:
            assert pending.wait(1)
            with pytest.raises(protocol_module().ProtocolError):
                protocol.request("probe/status", {}, timeout=1)
            assert requests.get(timeout=1)["params"] == {"command": "pwd"}
            assert requests.empty()
        finally:
            release.set()


def test_duplicate_client_response_releases_other_waiters_as_protocol_error():
    with child_protocol('''
        first, second = receive(), receive()
        send({"id": first["id"], "result": "first"})
        send({"id": first["id"], "result": "duplicate"})
        receive()
    ''') as (protocol, _):
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(protocol.request, "probe/status", {}, timeout=2)
                       for _ in range(2)]
            outcomes = []
            for future in futures:
                try:
                    outcomes.append(future.result(timeout=3))
                except protocol_module().ProtocolError:
                    outcomes.append("protocol-error")
            assert sorted(outcomes) == ["first", "protocol-error"]


def test_remote_error_is_reported_without_poisoning_next_request():
    with child_protocol('''
        first = receive()
        send({"id": first["id"], "error": {"code": -32000, "message": "remote failure"}})
        second = receive()
        send({"id": second["id"], "result": None})
        receive()
    ''') as (protocol, _):
        with pytest.raises(protocol_module().RemoteError) as error:
            protocol.request("probe/status", {}, timeout=1)
        assert error.value.code == -32000
        assert protocol.request("probe/status", {}, timeout=1) is None


def test_callback_exception_records_only_safe_identity_and_forbids_response():
    def on_request(frame):
        raise RuntimeError("sensitive command and params must not enter error records")

    with child_protocol('''
        send({"id":"broken", "method":"approval", "params":{"command":"secret"}})
        status = receive()
        send({"id":status["id"], "result":status["method"]})
        receive()
    ''', on_request=on_request) as (protocol, _):
        assert protocol.callback_errors.get(timeout=1) == {
            "request_id": "broken", "exception_type": "RuntimeError",
        }
        with pytest.raises(protocol_module().ProtocolError):
            protocol.respond("broken", {"decision": "accept"})
        # The child receives the next client request, never an implicit decision.
        assert protocol.request("probe/status", {}, timeout=1) == "probe/status"


def test_notification_callback_error_does_not_block_other_responses():
    def on_notification(frame):
        raise LookupError("sensitive lifecycle payload")

    with child_protocol('''
        send({"method":"probe/lifecycle", "params":{}})
        status = receive()
        send({"id":status["id"], "result":"alive"})
        receive()
    ''', on_notification=on_notification) as (protocol, _):
        assert protocol.callback_errors.get(timeout=1) == {
            "request_id": None, "exception_type": "LookupError",
        }
        assert protocol.request("probe/status", {}, timeout=1) == "alive"


def test_reader_marks_resolved_before_blocked_notification_callback_can_finish():
    requests = queue.Queue()
    lifecycle = threading.Event()
    release = threading.Event()

    def on_notification(frame):
        lifecycle.set()
        release.wait(3)

    with child_protocol('''
        send({"id":1,"method":"approval", "params":{"threadId":"thread-1"}})
        send({"id":"1","method":"approval", "params":{"threadId":"thread-1"}})
        trigger = receive()
        send({"method":"serverRequest/resolved", "params":{"requestId":1,"threadId":"thread-1"}})
        send({"id":trigger["id"],"result":"resolved"})
        reply = receive()
        status = receive()
        send({"id":status["id"], "result":reply})
        receive()
    ''', on_request=requests.put, on_notification=on_notification) as (protocol, _):
        try:
            assert requests.get(timeout=1)["id"] == 1
            assert requests.get(timeout=1)["id"] == "1"
            assert protocol.request("trigger", {}, timeout=1) == "resolved"
            assert lifecycle.wait(1)
            with pytest.raises(protocol_module().ProtocolError):
                protocol.respond(1, {"decision": "accept"})
            protocol.respond("1", {"decision": "decline"})
            with pytest.raises(protocol_module().ProtocolError):
                protocol.respond("1", {"decision": "accept"})
            assert protocol.request("probe/status", {}, timeout=1) == {
                "id":"1", "result":{"decision":"decline"},
            }
        finally:
            release.set()


@pytest.mark.parametrize("request_id", [True, False, None, 1.0, [], {}])
def test_respond_rejects_non_wire_ids_without_writing(request_id):
    requests = queue.Queue()
    with child_protocol('''
        send({"id":1,"method":"approval","params":{}})
        status = receive()
        send({"id":status["id"], "result":status["method"]})
        receive()
    ''', on_request=requests.put) as (protocol, _):
        requests.get(timeout=1)
        with pytest.raises(ValueError):
            protocol.respond(request_id, {"decision":"accept"})
        assert protocol.request("probe/status", {}, timeout=1) == "probe/status"


@pytest.mark.parametrize("max_bytes", [0, -1, True, 1.5])
def test_invalid_byte_limit_cannot_disable_bounded_read(max_bytes):
    # Negative limits let readline read an unbounded frame.
    with pytest.raises(ValueError):
        with child_protocol('receive()', max_bytes=max_bytes):
            pass


@pytest.mark.parametrize("method,params,timeout", [
    ("", {}, 1), (" ", {}, 1), (False, {}, 1), ([], {}, 1),
    ("probe/status", None, 1), ("probe/status", [], 1),
    ("probe/status", {}, -1), ("probe/status", {}, 0),
    ("probe/status", {}, True), ("probe/status", {}, float("inf")),
    ("probe/status", {}, float("nan")),
])
def test_invalid_local_request_cannot_write_or_register_a_waiter(method, params, timeout):
    with child_protocol('''
        status = receive()
        send({"id":status["id"], "result":status["method"]})
        receive()
    ''') as (protocol, _):
        with pytest.raises(ValueError):
            protocol.request(method, params, timeout=timeout)
        assert protocol.request("probe/status", {}, timeout=1) == "probe/status"


def test_start_is_idempotent_but_cannot_restart_after_close():
    with child_protocol('''
        status = receive()
        send({"id":status["id"], "result":"alive"})
        receive()
    ''') as (protocol, _):
        protocol.start()
        assert protocol.request("probe/status", {}, timeout=1) == "alive"
        protocol.close()
        with pytest.raises(protocol_module().ProtocolClosedError):
            protocol.start()


def test_normal_callback_return_does_not_write_an_implicit_approval():
    handled = threading.Event()

    def on_request(frame):
        handled.set()
        return {"decision":"accept"}

    with child_protocol('''
        send({"id":"approval", "method":"approval", "params":{}})
        status = receive()
        send({"id":status["id"], "result":status["method"]})
        receive()
    ''', on_request=on_request) as (protocol, _):
        assert handled.wait(1)
        assert protocol.request("probe/status", {}, timeout=1) == "probe/status"


def test_mutating_callback_cannot_replace_wire_identity_or_leak_exception_text():
    def on_request(frame):
        frame["id"] = ["malformed sensitive id"]
        raise RuntimeError("sensitive text")

    with child_protocol('''
        send({"id":"original", "method":"approval", "params":{}})
        status = receive()
        send({"id":status["id"], "result":"alive"})
        receive()
    ''', on_request=on_request) as (protocol, _):
        assert protocol.callback_errors.get(timeout=1) == {
            "request_id":"original", "exception_type":"RuntimeError",
        }
        with pytest.raises(protocol_module().ProtocolError):
            protocol.respond("original", {"decision":"accept"})
        assert protocol.request("probe/status", {}, timeout=1) == "alive"


def test_resolved_is_a_notification_not_an_inbound_request():
    with child_protocol('''
        receive()
        send({"id":9, "method":"serverRequest/resolved",
              "params":{"requestId":1, "threadId":"thread-1"}})
        receive()
    ''') as (protocol, _):
        with pytest.raises(protocol_module().ProtocolError):
            protocol.request("probe/status", {}, timeout=1)


def test_write_failure_releases_every_waiter_even_if_stdout_stays_open():
    closed_stdin = threading.Event()
    with child_protocol('''
        receive()
        sys.stdin.close()
        import os
        os.close(0)
        send({"method":"probe/stdin-closed", "params":{}})
        import time
        time.sleep(3)
    ''', on_notification=lambda frame: closed_stdin.set()) as (protocol, _):
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(protocol.request, "waiting", {}, timeout=2)
            assert closed_stdin.wait(1)
            with pytest.raises(protocol_module().ProtocolClosedError):
                protocol.request("cannot-write", {}, timeout=1)
            with pytest.raises(protocol_module().ProtocolClosedError):
                future.result(timeout=1)


def test_already_resolved_queued_request_never_reaches_human_callback():
    pending = threading.Event()
    release = threading.Event()
    third = threading.Event()
    received = queue.Queue()

    def on_request(frame):
        received.put(frame["id"])
        if frame["id"] == "blocked":
            pending.set()
            release.wait(3)
        elif frame["id"] == "third":
            third.set()

    with child_protocol('''
        send({"id":"blocked", "method":"approval", "params":{}})
        receive()
        send({"id":"expired", "method":"approval", "params":{"threadId":"thread-1"}})
        send({"method":"serverRequest/resolved", "params":{
              "requestId":"expired", "threadId":"thread-1"}})
        send({"id":"third", "method":"approval", "params":{}})
        send({"id":1,"result":"queued"})
        receive()
    ''', on_request=on_request) as (protocol, _):
        try:
            assert pending.wait(1)
            assert protocol.request("probe/status", {}, timeout=1) == "queued"
            release.set()
            assert third.wait(1)
            assert received.get(timeout=1) == "blocked"
            assert received.get(timeout=1) == "third"
            assert received.empty()
        finally:
            release.set()


def capture_call_error(call, *args, **kwargs):
    try:
        return call(*args, **kwargs)
    except Exception as exc:
        return exc


def test_request_timeout_bounds_real_child_stdin_backpressure():
    ready = threading.Event()
    with child_protocol('''
        send({"method":"probe/ready", "params":{}})
        import time
        time.sleep(3)
    ''', on_notification=lambda frame: ready.set()) as (protocol, _):
        assert ready.wait(1)
        with ThreadPoolExecutor(max_workers=1) as pool:
            started = time.monotonic()
            future = pool.submit(capture_call_error, protocol.request, "bulk", {
                "payload":"x" * (3 * 1024 * 1024),
            }, timeout=0.05)
            # A Future wait timeout cannot masquerade as the protocol's error:
            # capture_call_error returns the real call exception as a value.
            error = future.result(timeout=0.7)
            assert isinstance(error, TimeoutError)
            assert time.monotonic() - started < 0.7


def test_close_releases_callers_blocked_on_child_stdin_and_writer_queue():
    ready = threading.Event()
    started = [threading.Event(), threading.Event()]

    def call(index, protocol, params):
        started[index].set()
        return capture_call_error(protocol.request, "bulk", params, timeout=3)

    with child_protocol('''
        send({"method":"probe/ready", "params":{}})
        import time
        time.sleep(3)
    ''', on_notification=lambda frame: ready.set()) as (protocol, _):
        assert ready.wait(1)
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(call, index, protocol, {
                "payload":"x" * (3 * 1024 * 1024),
            }) for index in range(2)]
            assert all(event.wait(1) for event in started)
            protocol.close()
            for future in futures:
                assert isinstance(future.result(timeout=0.7),
                                  protocol_module().ProtocolClosedError)


def test_timed_out_queued_write_is_not_replayed_when_child_resumes(tmp_path):
    ready = threading.Event()
    release_file = tmp_path / "drain-stdin"
    with child_protocol(f'''
        send({{"method":"probe/ready", "params":{{}}}})
        from pathlib import Path
        import time
        while not Path({str(release_file)!r}).exists():
            time.sleep(0.01)
        first = receive()
        send({{"id":first["id"], "result":"late"}})
        current = receive()
        send({{"id":current["id"], "result":current["method"]}})
        receive()
    ''', on_notification=lambda frame: ready.set()) as (protocol, _):
        assert ready.wait(1)
        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(capture_call_error, protocol.request, "bulk", {
                "payload":"x" * (3 * 1024 * 1024),
            }, timeout=0.05)
            try:
                assert isinstance(first.result(timeout=0.7), TimeoutError)
                with pytest.raises(TimeoutError):
                    protocol.request("must-not-replay", {}, timeout=0.05)
            finally:
                release_file.touch()
        assert protocol.request("current", {}, timeout=2) == "current"


def test_close_releases_respond_caller_queued_behind_blocked_child_write():
    requests = queue.Queue()
    with child_protocol('''
        send({"id":"approval", "method":"approval", "params":{}})
        import time
        time.sleep(3)
    ''', on_request=requests.put) as (protocol, _):
        assert requests.get(timeout=1)["id"] == "approval"
        with pytest.raises(TimeoutError):
            protocol.request("bulk", {"payload":"x" * (3 * 1024 * 1024)}, timeout=0.05)
        outcome = queue.Queue()
        caller = threading.Thread(target=lambda: outcome.put(capture_call_error(
            protocol.respond, "approval", {"decision":"decline"})), daemon=True)
        caller.start()
        # The child is holding the first write, so no response can complete.
        with pytest.raises(queue.Empty):
            outcome.get(timeout=0.05)
        protocol.close()
        assert isinstance(outcome.get(timeout=0.7), protocol_module().ProtocolClosedError)
        caller.join(timeout=0.1)


def test_eof_drains_already_parsed_notification_backlog_in_fifo_order():
    # A stopped check shared with requests drops complete final lifecycle frames
    # when the reader reaches EOF while the first notification callback waits.
    pending = threading.Event()
    release = threading.Event()
    drained = threading.Event()
    received = queue.Queue()

    def on_notification(frame):
        received.put(frame)
        if frame["method"] == "probe/gate":
            pending.set()
            release.wait(3)
        elif frame["params"]["requestId"] == "1":
            drained.set()

    with child_protocol('''
        send({"method":"probe/gate", "params":{}})
        receive()
        send({"method":"serverRequest/resolved", "params":{
              "requestId":1, "threadId":"thread-1"}})
        send({"method":"serverRequest/resolved", "params":{
              "requestId":"1", "threadId":"thread-1"}})
    ''', on_notification=on_notification) as (protocol, process):
        try:
            assert pending.wait(1)
            # EOF releases this pending waiter after the preceding complete
            # notifications have been parsed and queued by the real reader.
            with pytest.raises(protocol_module().ProtocolClosedError):
                protocol.request("trigger/eof", {}, timeout=1)
            assert process.wait(timeout=1) == 0
            protocol.close()
            assert not drained.is_set()
            release.set()
            assert drained.wait(1)
            protocol.close()
            assert [received.get(timeout=1) for _ in range(3)] == [
                {"method":"probe/gate", "params":{}},
                {"method":"serverRequest/resolved", "params":{
                    "requestId":1, "threadId":"thread-1"}},
                {"method":"serverRequest/resolved", "params":{
                    "requestId":"1", "threadId":"thread-1"}},
            ]
            assert received.empty()
        finally:
            release.set()


def test_eof_keeps_queued_approvals_invalid_while_notification_backlog_drains():
    # Draining valid notifications must not revive human approval callbacks or
    # allow accept after EOF made both the active and queued requests unknown.
    human_pending = threading.Event()
    lifecycle_pending = threading.Event()
    release = threading.Event()
    drained = threading.Event()
    requests = queue.Queue()

    def on_request(frame):
        requests.put(frame["id"])
        human_pending.set()
        release.wait(3)

    def on_notification(frame):
        if frame["method"] == "probe/gate":
            lifecycle_pending.set()
            release.wait(3)
        else:
            drained.set()

    with child_protocol('''
        send({"id":"active", "method":"approval", "params":{}})
        send({"method":"probe/gate", "params":{}})
        receive()
        send({"id":"queued", "method":"approval", "params":{}})
        send({"method":"serverRequest/resolved", "params":{
              "requestId":9, "threadId":"thread-1"}})
    ''', on_request=on_request, on_notification=on_notification) as (protocol, _):
        try:
            assert human_pending.wait(1)
            assert lifecycle_pending.wait(1)
            with pytest.raises(protocol_module().ProtocolClosedError):
                protocol.request("trigger/eof", {}, timeout=1)
            for request_id in ("active", "queued"):
                with pytest.raises(protocol_module().ProtocolClosedError):
                    protocol.respond(request_id, {"decision":"accept"})
            release.set()
            assert drained.wait(1)
            protocol.close()
            assert requests.get(timeout=1) == "active"
            assert requests.empty()
        finally:
            release.set()


def test_initialized_notification_has_no_id_and_shares_actual_writer_fifo():
    with child_protocol('''
        init = receive()
        send({"id":init["id"], "result":{"userAgent":"fixture"}})
        initialized = receive()
        status = receive()
        send({"id":status["id"], "result":[init, initialized, status]})
        receive()
    ''') as (protocol, _):
        assert hasattr(protocol, 'notify'), 'client notifications are missing'
        assert protocol.request('initialize', {'clientInfo':{'name':'pilot', 'version':'1'}}, timeout=1)
        assert protocol.notify('initialized', {}, timeout=1) is None
        frames = protocol.request('status', {}, timeout=1)
        assert frames[1] == {'method':'initialized', 'params':{}}
        assert frames[0]['id'] == 1 and frames[2]['id'] == 2


@pytest.mark.parametrize('timeout', [0, -1, True, float('inf'), float('nan')])
def test_notify_requires_finite_positive_timeout(timeout):
    with child_protocol('receive()') as (protocol, _):
        assert hasattr(protocol, 'notify'), 'client notifications are missing'
        with pytest.raises(ValueError):
            protocol.notify('initialized', {}, timeout=timeout)


def test_notify_timeout_skips_queued_frame_and_never_replays(tmp_path):
    ready = threading.Event()
    release = tmp_path / 'resume'
    with child_protocol(f'''
        from pathlib import Path
        import time
        send({{"method":"ready", "params":{{}}}})
        while not Path({str(release)!r}).exists(): time.sleep(.01)
        first = receive()
        current = receive()
        send({{"id":current["id"], "result":[first["method"], current["method"]]}})
        receive()
    ''', on_notification=lambda frame: ready.set()) as (protocol, _):
        assert hasattr(protocol, 'notify'), 'client notifications are missing'
        assert ready.wait(1)
        with pytest.raises(TimeoutError):
            protocol.notify('bulk', {'payload':'x' * (3 * 1024 * 1024)}, timeout=.05)
        with pytest.raises(TimeoutError):
            protocol.notify('must-not-replay', {}, timeout=.05)
        release.touch()
        assert protocol.request('current', {}, timeout=2) == ['bulk', 'current']


def test_close_wakes_notification_caller_under_actual_pipe_backpressure():
    ready = threading.Event()
    with child_protocol('''
        import time
        send({"method":"ready", "params":{}})
        time.sleep(3)
    ''', on_notification=lambda frame: ready.set()) as (protocol, _):
        assert hasattr(protocol, 'notify'), 'client notifications are missing'
        assert ready.wait(1)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(capture_call_error, protocol.notify, 'bulk', {
                'payload':'x' * (3 * 1024 * 1024)}, timeout=3)
            with pytest.raises(TimeoutError): future.result(timeout=.05)
            protocol.close()
            assert isinstance(future.result(timeout=.7), protocol_module().ProtocolClosedError)


def test_wait_closed_uses_shared_budget_and_never_owns_child_or_streams():
    gate = threading.Event()
    release = threading.Event()
    def on_notification(frame):
        gate.set()
        release.wait(3)
    with child_protocol('''
        send({"method":"gate", "params":{}})
        receive()
    ''', on_notification=on_notification) as (protocol, process):
        try:
            assert hasattr(protocol, 'wait_closed'), 'bounded drain interface is missing'
            assert gate.wait(1)
            before = time.monotonic()
            assert protocol.wait_closed(timeout=.05) is False
            assert time.monotonic() - before < .2
            assert process.poll() is None
            with pytest.raises(protocol_module().ProtocolClosedError):
                protocol.request('exit', {}, timeout=1)
            assert process.wait(timeout=1) == 0
            assert protocol.wait_closed(timeout=.05) is False
            assert not protocol.reader.closed and not protocol.writer.closed
            release.set()
            assert protocol.wait_closed(timeout=1) is True
            for invalid in (-1, True, float('inf'), float('nan')):
                with pytest.raises(ValueError): protocol.wait_closed(timeout=invalid)
        finally:
            release.set()


def test_resolved_invalidates_response_queued_behind_actual_child_backpressure(tmp_path):
    requests = queue.Queue()
    resolved = threading.Event()
    release = tmp_path / 'resolve'
    with child_protocol(f'''
        from pathlib import Path
        import time
        send({{"id":"approval", "method":"approval", "params":{{}}}})
        while not Path({str(release)!r}).exists(): time.sleep(.01)
        send({{"method":"serverRequest/resolved", "params":{{
              "requestId":"approval", "threadId":"thread-1"}}}})
        first = receive()
        current = receive()
        send({{"id":current["id"], "result":current["method"]}})
        receive()
    ''', on_request=requests.put, on_notification=lambda frame: resolved.set()) as (protocol, _):
        assert requests.get(timeout=1)['id'] == 'approval'
        with pytest.raises(TimeoutError):
            protocol.request('bulk', {'payload':'x' * (3 * 1024 * 1024)}, timeout=.05)
        with ThreadPoolExecutor(max_workers=1) as pool:
            response = pool.submit(capture_call_error, protocol.respond, 'approval', {'decision':'accept'})
            with pytest.raises(TimeoutError): response.result(timeout=.05)
            release.touch()
            assert resolved.wait(1)
            assert isinstance(response.result(timeout=1), protocol_module().ProtocolError)
        assert protocol.request('current', {}, timeout=1) == 'current'
