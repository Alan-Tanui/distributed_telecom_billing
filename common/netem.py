"""Emulated network link (Week 12): bandwidth, one-way latency and jitter on a single machine.

Everything in the project talks over loopback, which has effectively unlimited bandwidth and no
propagation delay, so "network bandwidth" could never be a variable of the capstone experiment.
A LinkEmulator models ONE shared link: transfers queue behind each other (the link serialises
bytes), and every transfer also pays a fixed latency plus optional jitter. It is applied where bulk
data crosses a node boundary (RPC frames, DFS block transfers), never to control traffic.

    link = LinkEmulator(bandwidth_mbps=50, latency_ms=2)
    link.transfer(len(block))      # blocks the caller for the emulated time, returns seconds waited

This is an emulation: the numbers are reproducible, but they are a model of a link, not a measurement
of one (stated as a limitation in the report).
"""
import random
import threading
import time


class LinkEmulator:
    def __init__(self, bandwidth_mbps=None, latency_ms=0.0, jitter_ms=0.0, seed=1):
        self.bandwidth_mbps = bandwidth_mbps
        self.latency_ms = latency_ms
        self.jitter_ms = jitter_ms
        self._rng = random.Random(seed)
        self._lock = threading.Lock()
        self._free_at = 0.0
        self.bytes = 0
        self.transfers = 0
        self.wait_s = 0.0

    @property
    def enabled(self):
        return bool(self.bandwidth_mbps) or self.latency_ms > 0 or self.jitter_ms > 0

    def configure(self, bandwidth_mbps=None, latency_ms=0.0, jitter_ms=0.0):
        with self._lock:
            self.bandwidth_mbps = bandwidth_mbps or None
            self.latency_ms = latency_ms
            self.jitter_ms = jitter_ms
            self._free_at = 0.0

    def transfer(self, nbytes):
        """Block for the emulated time of sending `nbytes` over the link."""
        if not self.enabled:
            with self._lock:
                self.bytes += nbytes
                self.transfers += 1
            return 0.0
        now = time.perf_counter()
        with self._lock:
            tx = (nbytes * 8.0) / (self.bandwidth_mbps * 1e6) if self.bandwidth_mbps else 0.0
            start = max(now, self._free_at)
            self._free_at = start + tx
            jitter = self._rng.uniform(0, self.jitter_ms) / 1000.0 if self.jitter_ms else 0.0
            done = self._free_at + self.latency_ms / 1000.0 + jitter
            self.bytes += nbytes
            self.transfers += 1
        wait = max(0.0, done - now)
        if wait:
            time.sleep(wait)
        with self._lock:
            self.wait_s += wait
        return wait

    def snapshot(self):
        with self._lock:
            return {"bandwidth_mbps": self.bandwidth_mbps, "latency_ms": self.latency_ms,
                    "bytes": self.bytes, "transfers": self.transfers, "wait_s": round(self.wait_s, 4)}
