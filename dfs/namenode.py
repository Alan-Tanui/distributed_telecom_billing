"""NameNode (Week 12): the metadata server of the distributed file system.

Persistent (SQLite): the namespace  path -> file -> blocks (id, length, sha-256).
Volatile: block -> replica locations, rebuilt from the DataNodes' block reports (as in HDFS), so a restarted
NameNode needs no replica journal and cannot disagree with the disks.

Repair:  mode "detector" (proposed)  liveness comes from the Week 7 failure detector, repair runs every
                                     `repair_interval` (0.5 s) and handles the blocks with the FEWEST live
                                     replicas first
         mode "report"   (baseline)  a node is dead only after `dead_timeout` seconds without a block report;
                                     repair runs every `repair_interval` (5 s)
The NameNode is a single instance: a failure stops creation and lookup (but not data already cached by
clients); the namespace survives a restart. That limitation is stated in the report.
"""
import hashlib
import os
import random
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from dfs import placement as P
from rpc.interface import Interface

NameNodeInterface = Interface("NameNode", {
    "create": ["path", "replication", "overwrite", "sha"], "add_block": ["path", "idx", "length", "sha", "writer", "exclude"],
    "complete": ["path", "size", "stored"], "get_locations": ["path"], "list": ["prefix"], "stat": ["path"],
    "delete": ["path"], "report_bad_block": ["block_id", "node"], "status": [], "fsck": [],
    "configure": ["settings"], "reset": [], "ping": [], "crash": [], "repair_now": [],
})


class NameNode:
    def __init__(self, db_path, datanodes, transport, zones, liveness=None, placement="zone_aware",
                 repair_mode="detector", replication=2, block_size=256 * 1024, report_interval=1.0,
                 repair_interval=0.5, dead_timeout=10.0, seed=1):
        self.datanodes, self.transport, self.zones = list(datanodes), transport, dict(zones)
        self.liveness = liveness                 # callable(node) -> bool, from the failure detector
        self.placement, self.repair_mode, self.replication = placement, repair_mode, replication
        self.block_size, self.report_interval = block_size, report_interval
        self.repair_interval, self.dead_timeout = repair_interval, dead_timeout
        self._rng = random.Random(seed)
        self._lock = threading.RLock()
        if db_path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._db = sqlite3.connect(db_path, check_same_thread=False, timeout=15)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.executescript("""
            CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY, replication INTEGER, size INTEGER,
                                             state TEXT, sha TEXT, mtime REAL);
            CREATE TABLE IF NOT EXISTS blocks(block_id TEXT PRIMARY KEY, path TEXT, idx INTEGER, length INTEGER, sha TEXT);
            CREATE INDEX IF NOT EXISTS blocks_path ON blocks(path);
            CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v INTEGER);""")
        row = self._db.execute("SELECT v FROM meta WHERE k='next'").fetchone()
        self._next = row[0] if row else 1
        self.loc = {}                            # block_id -> set(nodes)
        self.bad = {}                            # block_id -> nodes whose copy was found corrupt
        self.last_report = {n: time.time() for n in self.datanodes}
        self.used = {n: 0 for n in self.datanodes}
        self.stats = {"creates": 0, "blocks_allocated": 0, "repairs": 0, "repair_failures": 0, "trimmed": 0,
                      "bad_blocks": 0, "reports": 0, "report_failures": 0, "replication_restored_s": None}
        self.events = []
        self.running = True
        self._pool = ThreadPoolExecutor(max_workers=8)
        threading.Thread(target=self._report_loop, daemon=True).start()
        threading.Thread(target=self._repair_loop, daemon=True).start()

    # ------------------------------------------------------------------ liveness
    def alive(self, node):
        if self.repair_mode == "detector" and self.liveness is not None:
            return bool(self.liveness(node))
        return time.time() - self.last_report.get(node, 0) < self.dead_timeout

    def live_nodes(self):
        return [n for n in self.datanodes if self.alive(n)]

    def _event(self, kind, detail=""):
        self.events.append({"t": round(time.time(), 4), "event": kind, "detail": detail})
        del self.events[:-500]

    # ------------------------------------------------------------------ namespace
    def _alloc_id(self):
        with self._lock:
            n = self._next
            self._next += 1
            with self._db:
                self._db.execute("INSERT OR REPLACE INTO meta VALUES('next', ?)", (self._next,))
        return f"blk_{n:08d}"

    def create(self, path, replication, overwrite, sha):
        with self._lock:
            self.stats["creates"] += 1
            row = self._db.execute("SELECT state, sha, size FROM files WHERE path=?", (path,)).fetchone()
            if row and row[0] == "COMPLETE" and not overwrite:
                same = bool(sha) and row[1] == sha
                return {"ok": same, "exists": True, "same": same, "size": row[2], "error": None if same else "EXISTS"}
            if row:
                self._drop_blocks(path)
            self._db.execute("INSERT OR REPLACE INTO files VALUES(?,?,?,?,?,?)",
                             (path, replication or self.replication, 0, "OPEN", sha or "", time.time()))
            self._db.commit()
            return {"ok": True, "exists": False}

    def _drop_blocks(self, path):
        ids = [r[0] for r in self._db.execute("SELECT block_id FROM blocks WHERE path=?", (path,))]
        self._db.execute("DELETE FROM blocks WHERE path=?", (path,))
        for b in ids:
            for node in self.loc.pop(b, set()):
                self._pool.submit(self._delete_on, node, b)

    def _delete_on(self, node, block_id):
        try:
            self.transport.call(node, "DfsData.delete_block", block_id)
        except Exception:
            pass

    def add_block(self, path, idx, length, sha, writer, exclude):
        with self._lock:
            row = self._db.execute("SELECT replication, state FROM files WHERE path=?", (path,)).fetchone()
            if not row:
                return {"error": "NO_SUCH_FILE"}
            live = self.live_nodes()
            targets = P.choose(self.placement, row[0], live, self.zones, self.used, writer=writer,
                               exclude=set(exclude or []), rng=self._rng)
            if not targets:
                return {"error": "NO_LIVE_DATANODES"}
            block_id = self._alloc_id()
            self._db.execute("INSERT INTO blocks VALUES(?,?,?,?,?)", (block_id, path, idx, length, sha))
            self._db.commit()
            self.stats["blocks_allocated"] += 1
            for n in targets:
                self.used[n] = self.used.get(n, 0) + length      # reserve, corrected by the next report
            return {"block_id": block_id, "targets": targets}

    def complete(self, path, size, stored):
        """Seal the file. Blocks that were allocated but never stored (a write attempt that failed and was placed
        again on other nodes) are dropped from the file, otherwise the file would keep a block no node holds."""
        with self._lock:
            for (block_id,) in self._db.execute("SELECT block_id FROM blocks WHERE path=?", (path,)).fetchall():
                if block_id not in stored:
                    self._db.execute("DELETE FROM blocks WHERE block_id=?", (block_id,))
                    self.loc.pop(block_id, None)
            for block_id, nodes in stored.items():
                self.loc.setdefault(block_id, set()).update(nodes)
            self._db.execute("UPDATE files SET state='COMPLETE', size=?, mtime=? WHERE path=?", (size, time.time(), path))
            self._db.commit()
            return {"ok": True}

    def get_locations(self, path):
        with self._lock:
            f = self._db.execute("SELECT replication, size, state, sha FROM files WHERE path=?", (path,)).fetchone()
            if not f or f[2] != "COMPLETE":
                return {"error": "NO_SUCH_FILE"}
            blocks = []
            for b, idx, length, sha in self._db.execute(
                    "SELECT block_id, idx, length, sha FROM blocks WHERE path=? ORDER BY idx", (path,)):
                nodes = sorted(self.loc.get(b, ()), key=lambda n: (not self.alive(n), self.used.get(n, 0)))
                blocks.append({"block_id": b, "idx": idx, "length": length, "sha": sha, "nodes": nodes})
            return {"path": path, "size": f[1], "replication": f[0], "sha": f[3], "blocks": blocks}

    def list(self, prefix):
        with self._lock:
            return [{"path": p, "size": s, "replication": r} for p, s, r in self._db.execute(
                "SELECT path, size, replication FROM files WHERE path LIKE ? AND state='COMPLETE' ORDER BY path", (prefix + "%",))]

    def stat(self, path):
        with self._lock:
            f = self._db.execute("SELECT replication, size, state, mtime FROM files WHERE path=?", (path,)).fetchone()
            return {"error": "NO_SUCH_FILE"} if not f else {"replication": f[0], "size": f[1], "state": f[2], "mtime": f[3]}

    def delete(self, path):
        with self._lock:
            self._drop_blocks(path)
            n = self._db.execute("DELETE FROM files WHERE path=?", (path,)).rowcount
            self._db.commit()
            return {"deleted": n}

    def report_bad_block(self, block_id, node):
        with self._lock:
            self.stats["bad_blocks"] += 1
            self.loc.get(block_id, set()).discard(node)
            self.bad.setdefault(block_id, set()).add(node)       # never re-replicate onto the node that held the bad copy
            self._event("BAD_BLOCK", f"{block_id}@{node}")
        self._delete_on(node, block_id)                          # synchronous: a late delete must not kill a new good copy
        return True

    def reset(self):
        with self._lock:
            for path in [r[0] for r in self._db.execute("SELECT path FROM files")]:
                self._drop_blocks(path)
            self._db.execute("DELETE FROM files")
            self._db.commit()
            self.loc.clear()
            self.stats.update({"creates": 0, "blocks_allocated": 0, "repairs": 0, "repair_failures": 0,
                               "trimmed": 0, "bad_blocks": 0, "replication_restored_s": None})
            self.events.clear()
        for n in self.datanodes:
            try:
                self.transport.call(n, "DfsData.wipe")
            except Exception:
                pass
        self.used = {n: 0 for n in self.datanodes}
        return True

    def configure(self, settings):
        for k in ("placement", "repair_mode", "replication", "block_size", "repair_interval", "dead_timeout",
                  "report_interval"):
            if k in settings:
                setattr(self, k, settings[k])
        return {k: getattr(self, k) for k in ("placement", "repair_mode", "replication", "block_size",
                                             "repair_interval", "dead_timeout", "report_interval")}

    # ------------------------------------------------------------------ reports and repair
    def _report_loop(self):
        while self.running:
            time.sleep(self.report_interval)
            try:
                for node in self.datanodes:
                    self._pool.submit(self.report_from, node)
            except RuntimeError:          # the pool was shut down (interpreter exit or close()): stop quietly
                return

    def report_from(self, node):
        try:
            rep = self.transport.call(node, "DfsData.block_report")
        except Exception:
            with self._lock:
                self.stats["report_failures"] += 1
            return False
        with self._lock:
            self.stats["reports"] += 1
            self.last_report[node] = time.time()
            self.used[node] = sum(rep.values())
            known = {b for (b,) in self._db.execute("SELECT block_id FROM blocks")}
            for b in rep:
                if b in known:
                    self.loc.setdefault(b, set()).add(node)
            for b, nodes in self.loc.items():
                if node in nodes and b not in rep:
                    nodes.discard(node)
        return True

    def close(self):
        """Stop the background loops (used by tests and a clean shutdown)."""
        self.running = False
        self._pool.shutdown(wait=False)

    def _repair_loop(self):
        while self.running:
            time.sleep(self.repair_interval)
            try:
                self.repair_now()
            except Exception as exc:
                self._event("REPAIR_ERROR", str(exc))

    def _target_replication(self):
        return {p: r for p, r in self._db.execute("SELECT path, replication FROM files WHERE state='COMPLETE'")}

    def repair_now(self):
        with self._lock:
            repl = self._target_replication()
            blocks = [(b, p) for b, p in self._db.execute(
                "SELECT block_id, path FROM blocks") if p in repl]
            live = self.live_nodes()
            work, excess, all_ok = [], [], True
            for b, path in blocks:
                have = [n for n in self.loc.get(b, ()) if n in live]
                want = repl[path]
                if len(have) < want:
                    all_ok = False
                    if have:
                        work.append((len(have), b, have, want))
                elif len(have) > want:
                    excess.append((b, have, want))
            work.sort()                                         # fewest live replicas first
            batch = work[:16]
            plans = []
            for _, b, have, want in batch:
                tgt = P.choose(self.placement, want, live, self.zones, self.used, existing=have,
                               exclude=self.bad.get(b, ()), rng=self._rng)
                if tgt:
                    plans.append((b, have[0], tgt[0]))
            if all_ok and self.stats["replication_restored_s"] is None and self._repair_started:
                self.stats["replication_restored_s"] = round(time.time(), 4)
        if work and not self._repair_started:
            self._repair_started = True
            self._event("REPAIR_START", f"{len(work)} block(s) under-replicated")
        if all_ok and self._repair_started:
            self._repair_started = False
            self._event("REPLICATION_RESTORED", "every block at its target replication")
        list(self._pool.map(lambda p: self._copy(*p), plans))
        for b, have, want in excess[:8]:                        # a node returned: trim the extras
            victim = max(have, key=lambda n: self.used.get(n, 0))
            with self._lock:
                self.loc[b].discard(victim)
                self.stats["trimmed"] += 1
            self._delete_on(victim, b)
        return {"repaired": len(plans), "under_replicated": len(work)}

    _repair_started = False

    def _copy(self, block_id, source, target):
        try:
            self.transport.call(source, "DfsData.copy_block", block_id, target)
            with self._lock:
                self.loc.setdefault(block_id, set()).add(target)
                self.stats["repairs"] += 1
            self._event("COPIED", f"{block_id} {source}->{target}")
        except Exception as exc:
            with self._lock:
                self.stats["repair_failures"] += 1
            self._event("COPY_FAILED", f"{block_id} {source}->{target}: {exc}")

    # ------------------------------------------------------------------ inspection
    def fsck(self):
        with self._lock:
            repl = self._target_replication()
            live = set(self.live_nodes())
            rows = {"files": len(repl), "blocks": 0, "missing": 0, "under_replicated": 0, "over_replicated": 0,
                    "healthy": 0, "corrupt_files": [], "replicas": 0}
            lost_files = set()
            for b, p in self._db.execute("SELECT block_id, path FROM blocks"):
                if p not in repl:
                    continue
                have = [n for n in self.loc.get(b, ()) if n in live]
                rows["blocks"] += 1
                rows["replicas"] += len(have)
                if not have:
                    rows["missing"] += 1
                    lost_files.add(p)
                elif len(have) < repl[p]:
                    rows["under_replicated"] += 1
                elif len(have) > repl[p]:
                    rows["over_replicated"] += 1
                else:
                    rows["healthy"] += 1
            rows["corrupt_files"] = sorted(lost_files)[:20]
            rows["unavailable_files"] = len(lost_files)
            return rows

    def status(self):
        with self._lock:
            files = self._db.execute("SELECT COUNT(*), COALESCE(SUM(size),0) FROM files WHERE state='COMPLETE'").fetchone()
            return {"pid": os.getpid(), "files": files[0], "bytes": files[1], "live": self.live_nodes(), "used": dict(self.used),
                    "placement": self.placement, "repair_mode": self.repair_mode, "replication": self.replication,
                    "stats": dict(self.stats), "events": self.events[-20:], "now": time.time()}

    def ping(self):
        return True

    def crash(self):
        threading.Timer(0.1, lambda: os._exit(137)).start()
        return True
