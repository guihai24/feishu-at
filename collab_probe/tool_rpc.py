"""Private local tool RPC with host-issued capabilities, no ingress methods."""
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import socket
import socketserver
from threading import Thread, RLock

from .task_tools import TOOL_SCHEMAS, TaskContext

MAX_PACKET = 256 * 1024


def digest(token):
    if not isinstance(token, str) or not token:
        raise ValueError("missing capability")
    return sha256(token.encode()).hexdigest()


class _Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(35)
        try:
            line = self.rfile.readline(MAX_PACKET + 1)
            if len(line) > MAX_PACKET or not line.endswith(b"\n"):
                raise ValueError("invalid packet size")
            request = json.loads(line)
            if set(request) != {"token", "name", "arguments"}:
                raise ValueError("invalid tool request")
            rpc = self.server.rpc
            cap = digest(request['token'])
            context = TaskContext(**rpc.tools.ledger.capability(cap))
            if request['name'] == '_host_wait_flushed':
                output = {'result': rpc.acknowledge_wait(cap, context, request['arguments'])}
            else:
                if request["name"] not in {t["name"] for t in TOOL_SCHEMAS}:
                    raise ValueError("unknown tool")
                result = rpc.tools.call(request["name"], request["arguments"], context)
                output = {'result': result}
                if request['name'] == 'collab_results' and result.get('state') == 'pending':
                    wait = rpc.tools.wait_candidate(context, result['generation'])
                    if wait is not None:
                        output['_host'] = {'wait_nonce': rpc.reserve_wait(cap, wait)}
        except Exception as exc:
            output = {"error": type(exc).__name__}
        try:
            self.wfile.write(json.dumps(output, ensure_ascii=False).encode() + b"\n")
        except OSError:
            pass


class _Server(socketserver.ThreadingUnixStreamServer):
    daemon_threads = False
    block_on_close = True


class ToolRPC:
    def __init__(self, path, tools):
        self.path, self.tools = Path(path), tools
        self._wait_lock = RLock()
        self._wait_nonces = {}
        if len(os.fsencode(self.path)) >= 104:
            raise ValueError("Unix socket path is too long")
        # The enclosing Runtime must own its state-directory lease.
        self.path.unlink(missing_ok=True)
        self._server = _Server(str(self.path), _Handler)
        self._server.rpc = self
        os.chmod(self.path, 0o600)
        self._thread = Thread(target=self._server.serve_forever, daemon=True, name="collab-rpc")
        self._thread.start()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def reserve_wait(self, capability, wait):
        with self._wait_lock:
            # Repeated pending replaces old unacknowledged nonce for this binding.
            self._wait_nonces = {n: v for n, v in self._wait_nonces.items() if v != (capability, wait)}
            nonce = secrets.token_urlsafe(32)
            self._wait_nonces[nonce] = (capability, wait)
            return nonce

    def acknowledge_wait(self, capability, context, arguments):
        if not isinstance(arguments, dict) or set(arguments) != {'wait_nonce'}:
            raise ValueError('invalid host acknowledgment')
        with self._wait_lock:
            value = self._wait_nonces.get(arguments['wait_nonce'])
            if value is None or value[0] != capability or (value[1].task, value[1].session) != (context.task, context.session):
                raise ValueError('invalid or consumed wait nonce')
            self.tools.confirm_wait_flushed(value[1])
            del self._wait_nonces[arguments['wait_nonce']]
            return {'accepted': True}

    def reserve(self):
        # Use hex (never starts with '-') so CLI `--token <value>` never trips argparse.
        token = secrets.token_hex(32)
        self.tools.ledger.reserve_capability(digest(token))
        return token

    def bind(self, token, context):
        self.tools._bound(context)
        self.tools.ledger.bind_capability(digest(token), context)

    def issue(self, context):
        token = self.reserve()
        self.bind(token, context)
        return token

    def revoke(self, token):
        self.tools.ledger.revoke_capability(digest(token))

    def close(self):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()
        self.path.unlink(missing_ok=True)


def rpc_exchange(path, token, name, arguments):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(35)
        client.connect(str(path))
        packet = json.dumps({"token": token, "name": name, "arguments": arguments}).encode() + b"\n"
        if len(packet) > MAX_PACKET:
            raise ValueError("request too large")
        client.sendall(packet)
        with client.makefile("rb") as source:
            line = source.readline(MAX_PACKET + 1)
        if len(line) > MAX_PACKET or not line.endswith(b"\n"):
            raise RuntimeError("invalid RPC response")
        value = json.loads(line)
        if "error" in value:
            raise RuntimeError("collaboration tool rejected: " + value["error"])
        return value


def rpc_call(path, token, name, arguments):
    return rpc_exchange(path, token, name, arguments)['result']
