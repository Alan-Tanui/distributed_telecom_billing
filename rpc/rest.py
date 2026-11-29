"""REST/HTTP front for the same services (Week 11): POST /rpc/<Service>/<method>  {"args": [...]}.

Used to compare an HTTP/JSON interface with the binary RPC transport on identical operations.
HTTP/1.1 keep-alive is supported on both sides so the comparison can include or exclude connection reuse.
"""
import http.client
import json
import socket
import struct
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from rpc.interface import RpcConnectionError, RpcRemoteError


class _QuietServer(ThreadingHTTPServer):
    """A client that closes abortively (RST, used on Windows to avoid TIME_WAIT port exhaustion) makes the handler see
    ConnectionResetError. That is an expected end of a connection, not an error worth a traceback per request."""
    daemon_threads = True

    def handle_error(self, request, client_address):
        if isinstance(sys.exc_info()[1], (ConnectionError, TimeoutError)):
            return
        super().handle_error(request, client_address)


class RestServer:
    def __init__(self, rpc_server, host, port):
        outer = rpc_server

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            disable_nagle_algorithm = True      # headers and body are two writes: without this Nagle + delayed ACK add ~40 ms

            def log_message(self, *a):
                pass

            def do_GET(self):
                self._reply(200, {"ok": True})

            def do_POST(self):
                parts = self.path.strip("/").split("/")
                length = int(self.headers.get("Content-Length", 0))
                body = json.loads(self.rfile.read(length) or b"{}")
                if len(parts) != 3 or parts[0] != "rpc":
                    return self._reply(404, {"error": "use /rpc/<Service>/<method>"})
                reply = outer.dispatch({"i": 0, "m": f"{parts[1]}.{parts[2]}", "a": body.get("args", []), "s": "alo"})
                if "e" in reply:
                    return self._reply(500, {"error": reply["e"]})
                self._reply(200, {"result": reply["r"]})

            def _reply(self, status, obj):
                data = json.dumps(obj, default=lambda b: b.hex()).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.httpd = _QuietServer((host, port), Handler)
        self.httpd.daemon_threads = True
        self.port = self.httpd.server_address[1]

    def start(self):
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        return self

    def stop(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class RestClient:
    def __init__(self, addr, keepalive=True, timeout=5.0):
        self.addr, self.keepalive, self.timeout = addr, keepalive, timeout
        self._local = threading.local()

    def _conn(self):
        c = getattr(self._local, "c", None)
        if c is None or not self.keepalive:
            c = http.client.HTTPConnection(self.addr[0], self.addr[1], timeout=self.timeout)
            if not self.keepalive and sys.platform == "win32":
                c.connect()          # one connection per call: avoid TIME_WAIT port exhaustion on Windows
                c.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            self._local.c = c
        return c

    def call(self, method, *args):
        service, name = method.split(".", 1)
        c = self._conn()
        try:
            c.request("POST", f"/rpc/{service}/{name}", json.dumps({"args": list(args)}),
                      {"Content-Type": "application/json"})
            resp = c.getresponse()
            body = json.loads(resp.read())
        except OSError as exc:
            self._local.c = None
            raise RpcConnectionError(str(exc))
        finally:
            if not self.keepalive:
                c.close()
        if resp.status != 200:
            raise RpcRemoteError("HTTP", str(body))
        return body["result"]
