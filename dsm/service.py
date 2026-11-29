"""RPC interface of the distributed shared state: one set of methods for applications (read, write, ...)
and one for peers (home_*, invalidate)."""
from rpc.interface import Interface

DsmInterface = Interface("Dsm", {
    "read": ["key"], "write": ["key", "value"], "fetch_add": ["key", "delta"], "cas": ["key", "expected", "value"],
    "home_read": ["key", "reader"], "home_mutate": ["key", "op", "value", "expected", "writer"],
    "invalidate": ["key", "version"], "configure": ["protocol", "lease_s", "capacity"],
    "stats": ["reset"], "clear_cache": [], "dump": ["prefix"],
})


class DsmImpl:
    def __init__(self, node):
        self.n = node

    def read(self, key): return self.n.read(key)
    def write(self, key, value): return self.n.write(key, value)
    def fetch_add(self, key, delta): return self.n.fetch_add(key, delta)
    def cas(self, key, expected, value): return self.n.cas(key, expected, value)
    def home_read(self, key, reader): return self.n.home_read(key, reader)
    def home_mutate(self, key, op, value, expected, writer): return self.n.home_mutate(key, op, value, expected, writer)
    def invalidate(self, key, version): return self.n.invalidate(key, version)
    def configure(self, protocol, lease_s, capacity): return self.n.configure(protocol, lease_s, capacity)
    def stats(self, reset): return self.n.snapshot(reset=bool(reset))
    def clear_cache(self): return self.n.clear_cache()
    def dump(self, prefix): return self.n.dump(prefix)
