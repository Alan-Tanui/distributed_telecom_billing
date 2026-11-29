"""Distributed shared state (Week 11): a home-based, versioned object store with node-local caches.

Every object (key) has ONE home node, found through the naming service (Week 10) by longest prefix:
the record  dsm.p3  -> [NODE-5]  makes NODE-5 the home of  dsm.p3.tariff.voice. The home serialises the
writes of its keys, so every object has a single total order of versions. Applications on any node call
read / write / fetch_add / cas on their local DsmNode; the node talks to the home over RPC.

Coherence protocols (one is active cluster-wide):
  nocache     every access goes to the home. Always fresh, no state to maintain, most messages.
  lease       a reader keeps a copy for `lease_s` seconds and nothing is ever invalidated. Cheapest writes;
              a reader may see a value up to `lease_s` old. (Gray & Cheriton leases.)
  invalidate  copies are ALSO leased, but before a write commits the home invalidates every copy it
              granted. A write returns only when every holder has acknowledged or its lease has expired, so
              after a write completes no node can read the old value: per-object linearizable.
              The lease is what makes this fault tolerant: an unreachable holder delays a write by at most
              the remaining lease instead of blocking it forever, and a restarted home (which forgot its
              copy set) simply refuses writes for one lease period.
Races handled: an invalidation that overtakes the reply of a read in flight leaves a tombstone, so the
late reply is not cached; holder expiry is computed from the time the request was SENT and shortened by a
skew margin, so a holder never believes in a copy longer than the home does.
"""
import collections
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from dsm.store import HomeStore

PROTOCOLS = ("nocache", "lease", "invalidate")
SKEW_MARGIN_S = 0.05


class DsmUnavailable(Exception):
    pass


class DsmNode:
    def __init__(self, node_id, transport, resolver, store, protocol="invalidate", lease_s=2.0,
                 cache_capacity=1024, invalidate_timeout=0.6):
        self.node_id, self.transport, self.resolver, self.store = node_id, transport, resolver, store
        self.protocol, self.lease_s, self.capacity = protocol, lease_s, cache_capacity
        saved_lease, saved_proto = store.get_meta("lease_ms"), store.get_meta("protocol")
        if saved_lease:                       # a restarted node rejoins with the settings the cluster is running
            self.lease_s = saved_lease / 1000.0
        if saved_proto is not None and 0 <= saved_proto < len(PROTOCOLS):
            self.protocol = PROTOCOLS[saved_proto]
        lease_s = self.lease_s
        self.invalidate_timeout = invalidate_timeout
        self.cache = collections.OrderedDict()     # key -> (value, version, expires_at)
        self.min_version = {}                      # key -> highest invalidated version (tombstones)
        self._clock_lock = threading.Lock()
        self._klocks, self._klocks_guard = {}, threading.Lock()
        self.copyset = {}                          # key -> {node: lease expiry}   (home side, volatile)
        self.leased = store.leased_keys()          # keys that EVER had a copy handed out (durable)
        self.quiet_until = time.time() + (lease_s if store.incarnation > 1 else 0.0)
        self._pool = ThreadPoolExecutor(max_workers=8)
        self.stats = self._zero()

    @staticmethod
    def _zero():
        return {"reads": 0, "hits": 0, "misses": 0, "writes": 0, "remote_calls": 0, "home_reads": 0,
                "home_writes": 0, "invalidations_sent": 0, "invalidations_received": 0, "lease_waits": 0,
                "lease_wait_s": 0.0, "stale_fills_blocked": 0, "evictions": 0, "cas_failed": 0,
                "fetch_adds": 0, "quiet_waits": 0, "reads_during_write": 0}

    def _bump(self, k, n=1):
        with self._clock_lock:
            self.stats[k] += n

    def snapshot(self, reset=False):
        with self._clock_lock:
            out = dict(self.stats)
            out["protocol"], out["lease_s"], out["cache_size"] = self.protocol, self.lease_s, len(self.cache)
            out["cache_capacity"], out["incarnation"] = self.capacity, self.store.incarnation
            if reset:
                self.stats = self._zero()
        out["hit_ratio"] = round(out["hits"] / out["reads"], 4) if out["reads"] else 0.0
        return out

    def configure(self, protocol=None, lease_s=None, capacity=None):
        if protocol:
            if protocol not in PROTOCOLS:
                raise ValueError(f"protocol must be one of {PROTOCOLS}")
            self.protocol = protocol
        if lease_s:
            self.lease_s = float(lease_s)
        if capacity:
            self.capacity = int(capacity)
        self.store.set_meta("lease_ms", round(self.lease_s * 1000))
        self.store.set_meta("protocol", PROTOCOLS.index(self.protocol))
        self.cache.clear()
        self.min_version.clear()
        self.copyset.clear()
        self.quiet_until = 0.0
        return self.snapshot()

    # ------------------------------------------------------------------ helpers
    def _home_of(self, key):
        rec = self.resolver.resolve(key)
        if not rec or not rec.get("locations"):
            raise DsmUnavailable(f"no home for {key}")
        return rec["locations"][0]

    def _note_lease(self, key):
        if key not in self.leased:
            self.leased.add(key)
            self.store.mark_leased(key)

    def _klock(self, key):
        with self._klocks_guard:
            return self._klocks.setdefault(key, threading.Lock())

    def _remote(self, node, method, *args):
        self._bump("remote_calls")
        try:
            return self.transport.call(node, f"Dsm.{method}", *args)
        except Exception:
            self.resolver.invalidate()      # the home may have moved: look it up again next time
            raise

    # ------------------------------------------------------------------ application API (any node)
    def read(self, key):
        """-> {"value", "version", "source": "cache" | "home" | "local"}"""
        self._bump("reads")
        if self.protocol != "nocache":
            entry = self.cache.get(key)
            if entry and entry[2] > time.time():
                self._bump("hits")
                self.cache.move_to_end(key)
                return {"value": entry[0], "version": entry[1], "source": "cache"}
            if entry:
                self.cache.pop(key, None)
        self._bump("misses")
        home = self._home_of(key)
        if home == self.node_id:
            value, version = self.store.get(key)
            return {"value": value, "version": version, "source": "local"}
        sent = time.time()
        r = self._remote(home, "home_read", key, self.node_id)
        if self.protocol != "nocache" and "lease_s" in r:      # no lease granted (write in progress): do not cache
            self._install(key, r["value"], r["version"], sent, r["lease_s"])
        return {"value": r["value"], "version": r["version"], "source": "home"}

    def write(self, key, value):
        return self._mutate(key, "write", value, None)

    def fetch_add(self, key, delta):
        self._bump("fetch_adds")
        return self._mutate(key, "fetch_add", delta, None)

    def cas(self, key, expected_version, value):
        return self._mutate(key, "cas", value, expected_version)

    def _mutate(self, key, op, value, expected):
        self._bump("writes")
        home = self._home_of(key)
        if home == self.node_id:
            r = self.home_mutate(key, op, value, expected, self.node_id)
            return r
        sent = time.time()
        r = self._remote(home, "home_mutate", key, op, value, expected, self.node_id)
        if r.get("ok") and self.protocol != "nocache" and "lease_s" in r:
            self._install(key, r["value"], r["version"], sent, r["lease_s"])
        elif not r.get("ok"):
            self._bump("cas_failed")
        return r

    # ------------------------------------------------------------------ cache (holder side)
    def _install(self, key, value, version, sent, lease_s):
        if version < self.min_version.get(key, 0):
            self._bump("stale_fills_blocked")       # an invalidation overtook this reply
            return
        self.cache[key] = (value, version, sent + lease_s - SKEW_MARGIN_S)
        self.cache.move_to_end(key)
        while len(self.cache) > self.capacity:
            self.cache.popitem(last=False)
            self._bump("evictions")

    def invalidate(self, key, version):
        self._bump("invalidations_received")
        self.min_version[key] = max(self.min_version.get(key, 0), version)
        entry = self.cache.get(key)
        if entry and entry[1] < version:
            self.cache.pop(key, None)
        return True

    def clear_cache(self):
        self.cache.clear()
        self.min_version.clear()
        return True

    # ------------------------------------------------------------------ home side
    def home_read(self, key, reader):
        self._bump("home_reads")
        lock = self._klock(key)
        if lock.acquire(timeout=0.005):
            try:
                value, version = self.store.get(key)
                r = {"value": value, "version": version}
                if self.protocol != "nocache":
                    self._note_lease(key)
                    self.copyset.setdefault(key, {})[reader] = time.time() + self.lease_s
                    r["lease_s"] = self.lease_s
                return r
            finally:
                lock.release()
        # A write to this key is in progress and may be waiting for an unreachable holder's lease. Until it commits
        # the committed value is still the old one, so the read is serialised before the write and may return it, but
        # WITHOUT a lease: a copy granted now would not be covered by the invalidations the write already sent.
        # (Blocking here made every reader of a hot key stall behind one dead holder: found in experiment D4.)
        self._bump("reads_during_write")
        value, version = self.store.get(key)
        return {"value": value, "version": version}

    def home_mutate(self, key, op, value, expected, writer):
        self._bump("home_writes")
        with self._klock(key):
            wait = self.quiet_until - time.time()
            if self.protocol == "invalidate" and wait > 0 and key in self.leased:
                self._bump("quiet_waits")           # a restarted home does not know who holds copies of THIS key
                time.sleep(wait)
            current, version = self.store.get(key)
            if op == "cas":
                if version != expected:
                    return {"ok": False, "value": current, "version": version}
                new = value
            elif op == "fetch_add":
                new = (current or 0) + value
            else:
                new = value
            if self.protocol == "invalidate":
                self._invalidate_holders(key, version + 1, writer)
            self.store.put(key, new, version + 1)
            r = {"ok": True, "value": new, "version": version + 1}
            if self.protocol != "nocache" and op == "write":
                # only a plain write hands the writer a cached copy (read-your-writes). Counters (fetch_add) and
                # CAS results are not cached: a write-hot key with copies would make every later write wait for
                # the lease of any holder that has failed.
                self._note_lease(key)
                self.copyset.setdefault(key, {})[writer] = time.time() + self.lease_s
                r["lease_s"] = self.lease_s
            return r

    def _invalidate_holders(self, key, new_version, writer):
        now = time.time()
        holders = {n: exp for n, exp in self.copyset.pop(key, {}).items() if exp > now}

        def one(item):
            node, exp = item
            self._bump("invalidations_sent")
            try:
                if node == self.node_id:
                    return node, exp, self.invalidate(key, new_version)
                self._bump("remote_calls")
                return node, exp, self.transport.call(node, "Dsm.invalidate", key, new_version)
            except Exception:
                return node, exp, False

        latest_unacked = 0.0
        results = [one(next(iter(holders.items())))] if len(holders) == 1 else list(self._pool.map(one, holders.items()))
        for node, exp, ok in results:
            if not ok:
                latest_unacked = max(latest_unacked, exp)
        wait = latest_unacked - time.time()
        if wait > 0:                                  # an unreachable holder: its lease bounds the wait
            self._bump("lease_waits")
            with self._clock_lock:
                self.stats["lease_wait_s"] += wait
            time.sleep(wait)

    def dump(self, prefix):
        return self.store.dump(prefix)
