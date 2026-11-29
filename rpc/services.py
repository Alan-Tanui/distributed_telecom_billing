"""Service interfaces that are always available on a node's RPC port (Week 11)."""
from rpc.interface import Interface

SystemService = Interface("System", {"echo": ["payload"], "ping": [], "stats": ["reset"]})
RatingService = Interface("Rating", {"rate": ["service", "usage", "work_ms"],
                                     "rate_batch": ["items"]})
CounterService = Interface("Counter", {"increment": ["key", "delta"], "value": ["key"],
                                       "record": ["key", "op_id"]})


class SystemImpl:
    def __init__(self, server, node_id):
        self.server, self.node_id = server, node_id

    def echo(self, payload):
        return payload

    def ping(self):
        return self.node_id

    def stats(self, reset):
        return self.server.snapshot(reset=bool(reset))


class RatingImpl:
    """The Week 3 rating step behind an RPC interface (same engine, same service capacity)."""

    def __init__(self, engine, capacity=None):
        self.engine, self.capacity = engine, capacity

    def rate(self, service, usage, work_ms):
        wait = self.capacity.execute(work_ms) if (self.capacity and work_ms) else 0.0
        return {"charge": self.engine.calculate_charge(service, usage), "queue_wait_ms": round(wait, 3)}

    def rate_batch(self, items):
        return [self.engine.calculate_charge(s, u) for s, u in items]


class CounterImpl:
    """Deliberately NON-idempotent state, used to show what each call semantics does after a retry."""

    def __init__(self):
        import threading
        self._lock = threading.Lock()
        self.values, self.applied = {}, {}

    def increment(self, key, delta):
        with self._lock:
            self.values[key] = self.values.get(key, 0) + delta
            return self.values[key]

    def value(self, key):
        return self.values.get(key, 0)

    def record(self, key, op_id):
        """Idempotent variant: the application deduplicates by operation id (the Week 5/9 technique)."""
        with self._lock:
            seen = self.applied.setdefault(key, set())
            if op_id not in seen:
                seen.add(op_id)
                self.values[key] = self.values.get(key, 0) + 1
            return self.values[key]
