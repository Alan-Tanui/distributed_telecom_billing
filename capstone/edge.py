"""Edge rating service of the capstone (Week 12): the integrated billing pipeline on one node.

For every usage event:
  1. read the TARIFF and the customer's PLAN (discount) from the distributed shared state     Week 11
  2. compute the charge, queueing on the node's emulated service capacity                   Week 8
  3. optionally add the usage to the customer's shared QUOTA counter (DSM fetch_add)       Week 11
  4. append a call detail record (CDR) to a local write-ahead log                          durability
  5. when a batch is complete, a background flusher writes it as a file in the DFS         Week 12
     (pipeline replication, zone-aware placement), then deletes the log segment
The client is answered after step 4, so a DFS or NameNode outage never blocks rating, and a crash never
loses an acknowledged event: on restart every leftover log segment is flushed again. File names carry the
node's incarnation and the segment number, and DfsClient.write_file is idempotent for identical content,
so replays cannot duplicate or overwrite data.
"""
import json
import os
import threading
import time
import zlib
from collections import OrderedDict

from rpc.interface import Interface

EdgeInterface = Interface("Edge", {
    "rate_event": ["customer", "service", "usage", "event_id", "work_ms", "quota"],
    "configure": ["settings"], "stats": ["reset"], "drain": ["timeout_s"], "flush": [], "set_tariff": ["service", "rate"],
})


def tariff_key(service, partitions):
    return f"dsm.p{zlib.crc32(service.encode()) % partitions}.tariff.{service}"


def plan_key(customer, partitions):
    return f"dsm.p{zlib.crc32(customer.encode()) % partitions}.plan.{customer}"


def quota_key(customer, partitions):
    return f"dsm.p{zlib.crc32(customer.encode()) % partitions}.quota.{customer}"


class EdgeService:
    def __init__(self, node_id, engine, capacity, dsm, dfs, wal_dir, incarnation, partitions=8, batch_size=100,
                 fsync=False):
        self.node_id, self.engine, self.capacity, self.dsm, self.dfs = node_id, engine, capacity, dsm, dfs
        self.partitions, self.batch_size, self.fsync, self.incarnation = partitions, batch_size, fsync, incarnation
        self.wal_dir = wal_dir
        os.makedirs(wal_dir, exist_ok=True)
        self._lock = threading.Lock()
        self._flush_lock = threading.Lock()    # one flusher at a time: the background thread and drain() must not write the same segment
        self._seq = 0
        self._records = []
        self._wal = None
        self.pending = OrderedDict()           # segment name -> records not yet in the DFS
        self.stats = self._zero()
        self.running = True
        self._replay()
        self._open_segment()
        threading.Thread(target=self._flusher, daemon=True, name="cdr-flusher").start()

    @staticmethod
    def _zero():
        return {"events": 0, "flushed_files": 0, "flushed_records": 0, "flush_failures": 0, "replayed_segments": 0,
                "tariff_fallbacks": 0, "plan_fallbacks": 0, "quota_skipped": 0, "wal_bytes": 0,
                "last_flush_error": ""}

    # ------------------------------------------------------------------ write-ahead log
    def _seg_path(self, name):
        return os.path.join(self.wal_dir, name + ".log")

    def _replay(self):
        for fname in sorted(os.listdir(self.wal_dir)):
            if not fname.endswith(".log"):
                continue
            name = fname[:-4]
            recs = []
            with open(os.path.join(self.wal_dir, fname)) as f:
                for line in f:
                    try:
                        recs.append(json.loads(line))
                    except ValueError:
                        pass                    # a torn last line from the crash
            if recs:
                self.pending[name] = recs
                self.stats["replayed_segments"] += 1
            else:
                os.remove(os.path.join(self.wal_dir, fname))

    def _open_segment(self):
        self.segment = f"i{self.incarnation:04d}-{self._seq:06d}"
        self._seq += 1
        self._wal = open(self._seg_path(self.segment), "ab", buffering=0)
        self._records = []

    def _close_segment(self):
        self._wal.close()
        if self._records:
            self.pending[self.segment] = self._records
        else:
            os.remove(self._seg_path(self.segment))
        self._open_segment()

    # ------------------------------------------------------------------ the pipeline
    def rate_event(self, customer, service, usage, event_id, work_ms, quota):
        # Graceful degradation: if the shared state cannot be reached (its home is down and no valid copy is
        # cached) the edge keeps rating with the built-in default tariff and no discount, and marks the CDR with
        # tariff version 0. Availability is chosen over freshness; the CDR says so.
        try:
            t = self.dsm.read(tariff_key(service, self.partitions))
        except Exception:
            t = {"value": None, "version": 0, "source": "fallback"}
        if t["value"] is None:
            rate, version = self.engine.rates[service], 0
            self.stats["tariff_fallbacks"] += 1
        else:
            rate, version = t["value"]["rate"], t["version"]
        try:
            plan = self.dsm.read(plan_key(customer, self.partitions))["value"]
            discount = plan["discount"] if plan else 0.0
        except Exception:
            discount = 0.0
            self.stats["plan_fallbacks"] += 1
        if work_ms:
            self.capacity.execute(work_ms)
        charge = rate * usage * (1.0 - discount)
        used = None
        if quota:
            try:
                used = self.dsm.fetch_add(quota_key(customer, self.partitions), usage)["value"]
            except Exception:
                self.stats["quota_skipped"] += 1
        rec = {"e": event_id, "c": customer, "s": service, "u": usage, "ch": round(charge, 6), "tv": version,
               "n": self.node_id, "t": round(time.time(), 4)}
        line = (json.dumps(rec, separators=(",", ":")) + "\n").encode()
        with self._lock:
            self._wal.write(line)
            if self.fsync:
                os.fsync(self._wal.fileno())
            self._records.append(rec)
            self.stats["events"] += 1
            self.stats["wal_bytes"] += len(line)
            if len(self._records) >= self.batch_size:
                self._close_segment()
        return {"charge": charge, "tv": version, "node": self.node_id, "quota_used": used,
                "source": t["source"]}

    # ------------------------------------------------------------------ DFS flushing
    def _flusher(self):
        while self.running:
            time.sleep(0.2)
            self._flush_pending()

    def _flush_pending(self):
        with self._flush_lock:
            return self._flush_locked()

    def _flush_locked(self):
        for name in list(self.pending):
            recs = self.pending.get(name)
            if recs is None:
                continue
            data = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in recs).encode()
            try:
                self.dfs.write_file(f"/cdr/{self.node_id}/{name}.cdr", data)
            except Exception as exc:
                self.stats["flush_failures"] += 1
                self.stats["last_flush_error"] = str(exc)[:120]
                return False                      # keep the segment (and its WAL file); retry later
            with self._lock:
                self.pending.pop(name, None)
                self.stats["flushed_files"] += 1
                self.stats["flushed_records"] += len(recs)
            try:
                os.remove(self._seg_path(name))
            except FileNotFoundError:
                pass
        return True

    def flush(self):
        with self._lock:
            if self._records:
                self._close_segment()
        return self._flush_pending()

    def drain(self, timeout_s):
        end = time.time() + timeout_s
        self.flush()
        while time.time() < end:
            with self._lock:
                if not self.pending:
                    return {"drained": True, "pending": 0}
            time.sleep(0.2)
            self._flush_pending()
        return {"drained": False, "pending": len(self.pending)}

    def set_tariff(self, service, rate):
        return self.dsm.write(tariff_key(service, self.partitions), {"rate": rate})

    def snapshot(self, reset=False):
        with self._lock:
            out = dict(self.stats)
            out["pending_segments"] = len(self.pending)
            out["pending_records"] = sum(len(v) for v in self.pending.values()) + len(self._records)
            out["incarnation"] = self.incarnation
            if reset:
                self.stats = self._zero()
        out["dfs"] = dict(self.dfs.stats)
        return out


class EdgeImpl:
    """RPC-facing wrapper; `configure` applies run-time switches used by the experiments."""

    def __init__(self, edge, runtime):
        self.edge, self.runtime = edge, runtime

    def rate_event(self, customer, service, usage, event_id, work_ms, quota):
        return self.edge.rate_event(customer, service, usage, event_id, work_ms, quota)

    def configure(self, settings):
        return self.runtime.configure(settings)

    def stats(self, reset):
        return self.runtime.stats(bool(reset))

    def drain(self, timeout_s):
        return self.edge.drain(timeout_s)

    def flush(self):
        return self.edge.flush()

    def set_tariff(self, service, rate):
        return self.edge.set_tariff(service, rate)
