"""Client-side helpers for the capstone experiments: publish names, configure every node, read statistics."""
import time

from common.config import (ACTIVE_RATING_NODES, DSM_PARTITIONS, NAMENODE_ADDR, RPC_NODES, RPC_TIMEOUT)
from common.communication import send_json
from common.config import RATING_NODES
from naming.resolvers import NamingAdmin
from rpc.client import RpcClient
from rpc.interface import RpcError
from rpc.services import SystemService  # noqa: F401
from capstone.edge import EdgeInterface  # noqa: F401


class Cluster:
    def __init__(self, nodes=None, timeout=RPC_TIMEOUT):
        self.nodes = list(nodes or ACTIVE_RATING_NODES)
        self.timeout = timeout
        self.rpc = {n: RpcClient(RPC_NODES[n], codec="auto", conn="persistent", pool=8, timeout=timeout, sem="alo")
                    for n in self.nodes}
        self.nn = RpcClient(NAMENODE_ADDR, codec="auto", conn="persistent", pool=8, timeout=max(timeout, 5.0), sem="alo")

    # ------------------------------------------------------------------ naming
    def publish_state_names(self, partitions=DSM_PARTITIONS):
        """dsm.p0..pN-1 -> a home node each (round robin), svc.namenode -> NAMENODE."""
        admin = NamingAdmin()
        records = [{"name": f"dsm.p{i}", "kind": "prefix", "is_prefix": True, "ttl": 60.0,
                    "locations": [self.nodes[i % len(self.nodes)]]} for i in range(partitions)]
        records.append({"name": "svc.namenode", "kind": "service", "locations": ["NAMENODE"], "ttl": 60.0})
        for r in records:
            admin.register_one(r)
        return {r["name"]: r["locations"][0] for r in records}

    # ------------------------------------------------------------------ calls
    def call(self, node, method, *args):
        return self.rpc[node].call(method, *args)

    def all(self, method, *args):
        out = {}
        for n in self.nodes:
            out[n] = self.call(n, method, *args)
        return out

    def configure(self, **settings):
        return self.all("Edge.configure", settings)

    def nn_call(self, method, *args):
        return self.nn.call(f"NameNode.{method}", *args)

    def stats(self, reset=False):
        return {n: self.call(n, "Edge.stats", reset) for n in self.nodes}

    def wait_ready(self, timeout=40.0):
        end = time.time() + timeout
        while time.time() < end:
            try:
                for n in self.nodes:
                    self.call(n, "System.ping")
                self.nn.call("System.ping")
                return True
            except (RpcError, OSError):
                time.sleep(0.5)
        raise RuntimeError("cluster did not become ready")

    def fault(self, node, mode, duration_s=None, **kw):
        msg = {"type": "FAULT_INJECT", "mode": mode, **kw}
        if duration_s:
            msg["duration_s"] = duration_s
        return send_json(*RATING_NODES[node], msg, timeout=2.0)

    def clear_faults(self):
        for n in self.nodes:
            try:
                send_json(*RATING_NODES[n], {"type": "FAULT_CLEAR"}, timeout=2.0)
            except Exception:
                pass
