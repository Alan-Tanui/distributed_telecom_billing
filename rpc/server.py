"""RPC server (Week 11): persistent connections, any codec per frame, batching, call semantics.

Request   {"i": call id, "c": client id, "m": "Service.method", "a": [args], "s": "alo" | "amo"}
Reply     {"i": call id, "r": result}   or   {"i": call id, "e": [error type, message]}
Batch     {"batch": [request, ...]}  ->  {"batch": [reply, ...]}   (one frame, one round trip)

Call semantics (what a caller may assume after a timeout and a retry):
  alo   at-least-once: every arriving copy is executed; a retry after a lost reply runs the call TWICE
  amo   at-most-once: replies are remembered per (client id, call id); a retry gets the stored reply and
        the operation runs ONCE. The table is bounded (TTL and size), which is the price of the guarantee.
Chaos knobs for the semantics experiment (deterministic with `seed`):
  drop_request_p   close the connection before executing (the call never happened)
  drop_reply_p     execute, then close without answering (the call happened, the caller cannot know)
A node-level `fault_hook(request) -> None | ("drop",) | ("omit", s) | ("error", msg)` plugs the Week 7
fault injection into the same server.
"""
import random
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor  # noqa: F401  (kept for subclasses)

from rpc import codec as C
from rpc.framing import FrameError, recv_frame, send_frame, tune
from rpc.interface import make_skeleton


# Control plane: never affected by injected faults, so a node can always be inspected and repaired remotely
# (the same rule as FAULT_INJECT / FAULT_CLEAR on the legacy port).
CONTROL_PREFIXES = ("Fault.", "System.", "Edge.stats", "Edge.configure", "Edge.drain", "Edge.flush")


class RpcServer:
    def __init__(self, host, port, name="rpc", fault_hook=None, link=None, dedupe_ttl=60.0,
                 dedupe_max=200000, seed=0):
        self.host, self.port, self.name = host, port, name
        self.fault_hook, self.link = fault_hook, link
        self.methods = {}
        self.dedupe_ttl, self.dedupe_max = dedupe_ttl, dedupe_max
        self._seen = {}            # (client, call id) -> (reply, stored at) | threading.Event while running
        self._seen_lock = threading.Lock()
        self.drop_request_p = self.drop_reply_p = 0.0
        self._rng = random.Random(seed)
        self._rng_lock = threading.Lock()
        self._sock = None
        self._conns = set()
        self._running = False
        self._lock = threading.Lock()
        self.stats = self._zero()

    @staticmethod
    def _zero():
        return {"frames": 0, "calls": 0, "bytes_in": 0, "bytes_out": 0, "connections": 0, "dedupe_hits": 0,
                "errors": 0, "executions": 0, "dropped_requests": 0, "dropped_replies": 0, "batches": 0}

    def _bump(self, **kv):
        with self._lock:
            for k, v in kv.items():
                self.stats[k] += v

    def snapshot(self, reset=False):
        with self._lock:
            out = dict(self.stats)
            if reset:
                self.stats = self._zero()
        out["dedupe_table"] = len(self._seen)
        return out

    def register(self, interface, impl):
        self.methods.update(make_skeleton(interface, impl))

    def set_chaos(self, drop_request_p=0.0, drop_reply_p=0.0):
        self.drop_request_p, self.drop_reply_p = drop_request_p, drop_reply_p

    def _chance(self, p):
        if p <= 0:
            return False
        with self._rng_lock:
            return self._rng.random() < p

    # ------------------------------------------------------------------ execution
    def _execute(self, req):
        method, args = req["m"], req.get("a", [])
        fn = self.methods.get(method)
        if fn is None:
            return {"i": req["i"], "e": ["NoSuchMethod", method]}
        try:
            self._bump(executions=1)
            return {"i": req["i"], "r": fn(args)}
        except Exception as exc:  # the implementation raised: return it to the caller
            self._bump(errors=1)
            return {"i": req["i"], "e": [type(exc).__name__, str(exc)]}

    def dispatch(self, req):
        """Execute one request honouring its semantics. Used by every transport (TCP frames and REST)."""
        self._bump(calls=1)
        if req.get("s") != "amo":
            return self._execute(req)
        key = (req.get("c", ""), req["i"])
        while True:
            with self._seen_lock:
                entry = self._seen.get(key)
                if entry is None:
                    marker = threading.Event()
                    self._seen[key] = marker
                    break
            if isinstance(entry, threading.Event):      # the first copy is still running: wait for it
                entry.wait(30)
                continue
            self._bump(dedupe_hits=1)
            return entry[0]
        reply = self._execute(req)
        with self._seen_lock:
            self._seen[key] = (reply, time.time())
            if len(self._seen) > self.dedupe_max:
                self._purge_locked()
        marker.set()
        return reply

    def _purge_locked(self):
        cutoff = time.time() - self.dedupe_ttl
        for k in [k for k, v in self._seen.items() if not isinstance(v, threading.Event) and v[1] < cutoff]:
            del self._seen[k]
        if len(self._seen) > self.dedupe_max:     # still too big: drop the oldest half
            for k in sorted((k for k, v in self._seen.items() if not isinstance(v, threading.Event)),
                            key=lambda k: self._seen[k][1])[: self.dedupe_max // 2]:
                del self._seen[k]

    # ------------------------------------------------------------------ transport
    def _serve(self, conn):
        with self._lock:
            self._conns.add(conn)
        tune(conn)
        conn.settimeout(120)
        self._bump(connections=1)
        try:
            while True:
                codec, payload, nread = recv_frame(conn)
                self._bump(frames=1, bytes_in=nread)
                if self.link is not None:
                    self.link.transfer(nread)
                req = C.DECODERS[codec](payload)
                head = req["batch"][0] if "batch" in req else req
                if self.fault_hook is not None and not str(head.get("m", "")).startswith(CONTROL_PREFIXES):
                    action = self.fault_hook(head)
                    if action:
                        if action[0] == "drop":
                            return
                        if action[0] == "omit":
                            time.sleep(action[1])
                            return
                        if action[0] == "error":
                            reply = {"i": head.get("i", 0), "e": ["InjectedFault", action[1]]}
                            self._send(conn, codec, reply)
                            continue
                chaos_on = not head.get("m", "").startswith(("Chaos.", "System."))
                if chaos_on and self._chance(self.drop_request_p):
                    self._bump(dropped_requests=1)
                    return
                if "batch" in req:
                    self._bump(batches=1)
                    reply = {"batch": [self.dispatch(r) for r in req["batch"]]}
                else:
                    reply = self.dispatch(req)
                if chaos_on and self._chance(self.drop_reply_p):
                    self._bump(dropped_replies=1)
                    return
                self._send(conn, codec, reply)
        except (FrameError, OSError):
            pass
        finally:
            with self._lock:
                self._conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass

    def _send(self, conn, codec, reply):
        if codec == C.JSON and C.has_bytes(reply):        # never base64 a block: answer in binary
            codec = C.BIN
        n = send_frame(conn, codec, C.ENCODERS[codec](reply))
        self._bump(bytes_out=n)
        if self.link is not None:
            self.link.transfer(n)

    def start(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        self.port = self._sock.getsockname()[1]
        self._sock.listen(512)
        self._running = True
        threading.Thread(target=self._accept, daemon=True, name=f"{self.name}-accept").start()
        return self

    def _accept(self):
        while self._running:
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def stop(self):
        """Stop listening AND drop live connections, like a process exit would."""
        self._running = False
        try:
            self._sock.shutdown(socket.SHUT_RDWR)      # wakes the blocked accept()
        except OSError:
            pass
        try:
            self._sock.close()
        except Exception:
            pass
        with self._lock:
            conns, self._conns = list(self._conns), set()
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
                c.close()
            except OSError:
                pass
