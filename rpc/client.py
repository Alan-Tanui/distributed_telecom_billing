"""RPC client transport (Week 11).

conn="per_call"     a new TCP connection for every call, text JSON: exactly how every message of Weeks 1-10
                    travelled (common/communication.send_json). This is the BASELINE transport.
conn="persistent"   a small pool of long-lived connections, reused (TCP slow start, handshake and
                    connection set-up are paid once). Combined with codec="bin" and call_batch() this is the
                    PROPOSED transport.
Retries reuse the SAME call id, so with semantics "amo" the server can recognise the repeat.
"""
import itertools
import queue
import select
import socket
import struct
import sys
import threading
import time
import uuid

from rpc import codec as C
from rpc.framing import FrameError, recv_frame, send_frame, tune
from rpc.interface import RpcConnectionError, RpcRemoteError, RpcTimeout, make_stub


class RpcClient:
    def __init__(self, addr, codec="bin", conn="persistent", pool=2, timeout=2.0, retries=0, sem="amo",
                 link=None, client_id=None, backoff=0.0):
        self.addr, self.codec, self.conn_mode = tuple(addr), C.codec_id(codec), conn
        self.timeout, self.retries, self.sem, self.link, self.backoff = timeout, retries, sem, link, backoff
        self.client_id = client_id or uuid.uuid4().hex[:10]
        self._ids = itertools.count(1)
        self._pool = queue.LifoQueue()
        self._pool_size, self._open = pool, 0
        self._lock = threading.Lock()
        self.stats = {"calls": 0, "retries": 0, "timeouts": 0, "connects": 0, "bytes_out": 0, "bytes_in": 0}

    # ------------------------------------------------------------------ connections
    def _connect(self):
        s = tune(socket.create_connection(self.addr, timeout=self.timeout))
        if self.conn_mode == "per_call" and sys.platform == "win32":
            # one connection per call exhausts Windows' ephemeral ports (TIME_WAIT, 4 min): close abortively instead
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        with self._lock:
            self.stats["connects"] += 1
        return s

    def _acquire(self):
        """-> (socket, reused). A reused socket may have been closed by a peer that restarted."""
        if self.conn_mode == "per_call":
            return self._connect(), False
        try:
            return self._pool.get_nowait(), True
        except queue.Empty:
            pass
        with self._lock:
            if self._open < self._pool_size:
                self._open += 1
                make = True
            else:
                make = False
        if make:
            try:
                return self._connect(), False
            except Exception:
                with self._lock:
                    self._open -= 1
                raise
        return self._pool.get(timeout=self.timeout), True

    def _release(self, sock, ok):
        if self.conn_mode == "per_call":
            sock.close()
        elif ok:
            self._pool.put(sock)
        else:
            sock.close()
            with self._lock:
                self._open -= 1

    def close(self):
        while True:
            try:
                self._pool.get_nowait().close()
            except queue.Empty:
                break
        with self._lock:
            self._open = 0

    # ------------------------------------------------------------------ round trip
    @staticmethod
    def _is_dead(sock):
        """True if an idle pooled socket was closed by the peer (peer restarted, idle timeout). An idle connection must
        not be readable: readable means EOF or garbage. Checked BEFORE anything is sent, so no request can be repeated."""
        try:
            readable, _, _ = select.select([sock], [], [], 0)
            return bool(readable)          # nothing may be waiting on an idle connection: EOF (peer closed) or stray data
        except (OSError, ValueError):
            return True

    def _roundtrip(self, message, timeout):
        """One request/reply. Dead pooled connections are discarded before use. Once the request has been written the
        client NEVER resends it by itself: after that a failure is ambiguous (the server may have executed the call and
        lost the reply), and only the caller's retry policy and the call semantics may decide what happens next."""
        for _ in range(self._pool_size + 1):
            sock, reused = self._acquire()
            if reused and self._is_dead(sock):
                self._release(sock, False)
                continue
            return self._exchange(sock, message, timeout)
        return self._exchange(*self._acquire()[:1], message, timeout)

    def _exchange(self, sock, message, timeout):
        ok = False
        try:
            sock.settimeout(timeout)
            codec = C.pick(message) if self.codec == C.AUTO else self.codec
            payload = C.ENCODERS[codec](message)
            if self.link is not None:
                self.link.transfer(len(payload))
            n = send_frame(sock, codec, payload)
            codec, data, nread = recv_frame(sock)
            reply = C.DECODERS[codec](data)
            ok = True
            with self._lock:
                self.stats["bytes_out"] += n
                self.stats["bytes_in"] += nread
            return reply
        finally:
            self._release(sock, ok)

    def _attempt_loop(self, message, timeout):
        last = None
        for attempt in range(self.retries + 1):
            if attempt:
                with self._lock:
                    self.stats["retries"] += 1
                if self.backoff:
                    time.sleep(self.backoff * attempt)
            try:
                return self._roundtrip(message, timeout)
            except socket.timeout as exc:
                with self._lock:
                    self.stats["timeouts"] += 1
                last = RpcTimeout(f"timeout calling {self.addr}")
                last.__cause__ = exc
            except (FrameError, OSError) as exc:
                last = RpcConnectionError(f"{self.addr}: {exc}")
        raise last

    # ------------------------------------------------------------------ public API
    def call(self, method, *args, _sem=None, _timeout=None):
        with self._lock:
            self.stats["calls"] += 1
        req = {"i": next(self._ids), "c": self.client_id, "m": method, "a": list(args), "s": _sem or self.sem}
        reply = self._attempt_loop(req, _timeout or self.timeout)
        if "e" in reply:
            raise RpcRemoteError(*reply["e"])
        return reply["r"]

    def call_batch(self, calls, _timeout=None):
        """calls = [(method, args), ...] -> list of results (an RpcRemoteError instance in place of a failed one)."""
        reqs = [{"i": next(self._ids), "c": self.client_id, "m": m, "a": list(a), "s": self.sem} for m, a in calls]
        with self._lock:
            self.stats["calls"] += len(reqs)
        reply = self._attempt_loop({"batch": reqs}, _timeout or self.timeout)
        return [RpcRemoteError(*r["e"]) if "e" in r else r["r"] for r in reply["batch"]]

    def stub(self, interface):
        return make_stub(interface, self)

    def snapshot(self):
        with self._lock:
            return dict(self.stats)
