"""Peer transport shared by the DSM, the DFS and the edge service (Weeks 11-12).

transport.call(node, "Service.method", *args) -> RpcClient to that node's RPC port.
mode "rpc"     persistent connections + adaptive codec (json, or bin when bulk bytes are present)   (PROPOSED)
mode "legacy"  new TCP connection per call + JSON text (BASELINE: how Weeks 1-10 talked)
The mode can be switched at run time so one deployment serves both sides of a comparison.
"""
import threading

from rpc.client import RpcClient


class PeerTransport:
    def __init__(self, addrs, mode="rpc", timeout=2.0, pool=4, link=None):
        self.addrs, self.mode, self.timeout, self.pool, self.link = dict(addrs), mode, timeout, pool, link
        self._clients = {}
        self._lock = threading.Lock()

    def client(self, node):
        key = (node, self.mode)
        with self._lock:
            c = self._clients.get(key)
            if c is None:
                if node not in self.addrs:
                    raise KeyError(f"unknown node {node}")
                if self.mode == "rpc":
                    c = RpcClient(self.addrs[node], codec="auto", conn="persistent", pool=self.pool,
                                  timeout=self.timeout, sem="amo", link=self.link)
                else:
                    c = RpcClient(self.addrs[node], codec="json", conn="per_call", timeout=self.timeout,
                                  sem="alo", link=self.link)
                self._clients[key] = c
            return c

    def call(self, node, method, *args):
        # exactly-once matters for DSM mutations (fetch_add); DFS block calls are idempotent and their replies are
        # large, so they must not be remembered by the at-most-once table
        return self.client(node).call(method, *args, _sem="amo" if method.startswith("Dsm.") else "alo")

    def set_mode(self, mode):
        self.mode = mode

    def totals(self):
        out = {"calls": 0, "bytes_out": 0, "bytes_in": 0, "connects": 0}
        with self._lock:
            for c in self._clients.values():
                s = c.snapshot()
                for k in out:
                    out[k] += s[k]
        return out


class SingleTarget:
    """Adapter: an object with .call(method, *args) bound to one node (used for the NameNode)."""

    def __init__(self, transport, node):
        self.transport, self.node = transport, node

    def call(self, method, *args):
        return self.transport.call(self.node, method, *args)
