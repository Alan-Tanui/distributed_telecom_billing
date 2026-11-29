"""Stand-alone benchmark server (Week 11): ONE process that serves the same operations over three protocols so the
transports can be compared on identical work, outside the billing cluster:

    RPC (frames, json|bin)   System.echo, Counter.*, Chaos.*
    REST (HTTP/1.1)          POST /rpc/System/echo ...
    legacy line protocol     {"type": "ECHO", "payload": ...}\\n  -> reply, close   (the Weeks 1-10 wire format)
Prints one JSON line with the ports, then runs until stdin closes.
"""
import json
import os
import socket
import sys
import threading

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from rpc.interface import Interface
from rpc.rest import RestServer
from rpc.server import RpcServer
from rpc.services import CounterImpl, CounterService, SystemImpl, SystemService

ChaosService = Interface("Chaos", {"set": ["drop_request", "drop_reply"], "reset": []})


class ChaosImpl:
    def __init__(self, server, counter):
        self.server, self.counter = server, counter

    def set(self, drop_request, drop_reply):
        self.server.set_chaos(drop_request, drop_reply)
        return True

    def reset(self):
        self.server.set_chaos(0.0, 0.0)
        self.counter.values.clear()
        self.counter.applied.clear()
        with self.server._seen_lock:
            self.server._seen.clear()
        self.server.snapshot(reset=True)
        return True


def legacy_server(host):
    srv = socket.socket()
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, 0))
    srv.listen(512)

    def handle(conn):
        try:
            buf = b""
            while b"\n" not in buf:
                chunk = conn.recv(65536)
                if not chunk:
                    return
                buf += chunk
            req = json.loads(buf.split(b"\n", 1)[0])
            conn.sendall((json.dumps({"echo": req.get("payload")}) + "\n").encode())
        except OSError:
            pass                       # the client closed abortively (RST): an expected end of a connection
        finally:
            conn.close()

    def loop():
        while True:
            conn, _ = srv.accept()
            threading.Thread(target=handle, args=(conn,), daemon=True).start()
    threading.Thread(target=loop, daemon=True).start()
    return srv.getsockname()[1]


def main():
    host = "127.0.0.1"
    server = RpcServer(host, 0, name="bench")
    counter = CounterImpl()
    server.register(SystemService, SystemImpl(server, "BENCH"))
    server.register(CounterService, counter)
    server.register(ChaosService, ChaosImpl(server, counter))
    server.start()
    rest = RestServer(server, host, 0).start()
    ports = {"rpc": server.port, "rest": rest.port, "legacy": legacy_server(host), "pid": os.getpid()}
    print(json.dumps(ports), flush=True)
    sys.stdin.read()


if __name__ == "__main__":
    main()
