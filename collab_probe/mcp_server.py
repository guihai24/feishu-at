"""Stable newline-framed stdio MCP facade over task-bound local tool RPC."""
import argparse
import json
import os
import sys

from .task_tools import TOOL_SCHEMAS
from .tool_rpc import MAX_PACKET, rpc_call, rpc_exchange


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--socket", required=True)
    parser.add_argument("--token", default=None)
    parser.add_argument("--token-file", default=None)
    args = parser.parse_args()
    static_token = args.token or os.environ.get("COLLAB_CAPABILITY", "")
    initialized = False
    for line in sys.stdin.buffer:
        if len(line) > MAX_PACKET:
            return 2
        ident = None
        pending_ack = None
        try:
            request = json.loads(line)
            ident = request.get("id")
            method = request["method"]
            if ident is None:
                continue
            if method == "initialize":
                version = request.get("params", {}).get("protocolVersion", "2024-11-05")
                if version not in {"2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"}:
                    version = "2024-11-05"
                result = {"protocolVersion": version, "capabilities": {"tools": {}},
                          "serverInfo": {"name": "feishu-collaboration", "version": "0.1.0"}}
                initialized = True
            elif method == "ping":
                result = {}
            elif method not in {"tools/list", "tools/call"}:
                print(json.dumps({"jsonrpc": "2.0", "id": ident, "error": {"code": -32601, "message": "Method not found"}}), flush=True)
                continue
            elif not initialized:
                raise ValueError("not initialized")
            elif method == "tools/list":
                result = {"tools": TOOL_SCHEMAS}
            elif method == "tools/call":
                params = request["params"]
                token = static_token
                if args.token_file:
                    try:
                        with open(args.token_file, encoding="utf-8") as tf:
                            file_token = tf.read().strip()
                            if file_token:
                                token = file_token
                    except OSError:
                        pass
                try:
                    if params['name'] not in {tool['name'] for tool in TOOL_SCHEMAS}:
                        raise ValueError('unknown public collaboration tool')
                    frame = rpc_exchange(args.socket, token, params["name"], params.get("arguments", {}))
                    output = frame['result']
                    nonce = (frame.get('_host') or {}).get('wait_nonce')
                    if nonce:
                        pending_ack = (token, nonce)
                    result = {"content": [{"type": "text", "text": json.dumps(output, ensure_ascii=False)}]}
                except Exception as exc:
                    result = {"isError": True, "content": [{"type": "text", "text": "tool rejected: " + type(exc).__name__}]}
            response = {"jsonrpc": "2.0", "id": ident, "result": result}
        except Exception:
            response = {"jsonrpc": "2.0", "id": ident, "error": {"code": -32600, "message": "Invalid request"}}
        print(json.dumps(response, ensure_ascii=False), flush=True)
        # An exception or broken output pipe must never acknowledge the boundary.
        if pending_ack is not None:
            try:
                rpc_call(args.socket, pending_ack[0], '_host_wait_flushed', {'wait_nonce': pending_ack[1]})
            except Exception:
                pass  # Pending remains a model result, without a host safe-yield claim.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
