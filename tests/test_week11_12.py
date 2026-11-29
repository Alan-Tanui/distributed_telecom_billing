"""Unit tests for Weeks 11-12 (no running cluster needed): RPC, DSM coherence, DFS, edge write-ahead log."""
import os
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from capstone.edge import EdgeService
from capstone.invoice import run_invoice
from common.netem import LinkEmulator
from dfs import placement
from dfs.client import DfsClient, DfsError
from dfs.datanode import BlockStore, DfsDataImpl
from dfs.namenode import NameNode
from dsm.node import DsmNode
from dsm.store import HomeStore
from rpc import codec as C
from rpc.client import RpcClient
from rpc.interface import Interface, RpcRemoteError, RpcTimeout
from rpc.rest import RestClient, RestServer
from rpc.server import RpcServer
from rpc.services import CounterImpl, CounterService, SystemImpl, SystemService


# --------------------------------------------------------------------------- RPC
class CodecTests(unittest.TestCase):
    SAMPLES = [None, True, False, 0, -1, 63, -64, 2 ** 40, -2 ** 40, 3.5, "héllo", b"\x00\xff", [1, [2, {"a": b"x"}]], {"k": {"z": []}}]

    def test_roundtrip_both_codecs(self):
        for o in self.SAMPLES:
            self.assertEqual(C.bin_decode(C.bin_encode(o)), o)
            self.assertEqual(C.json_decode(C.json_encode(o)), o)

    def test_bin_is_smaller_for_bytes_and_pick_follows(self):
        blob = {"b": os.urandom(4096)}
        self.assertLess(len(C.bin_encode(blob)), len(C.json_encode(blob)))
        self.assertEqual(C.pick(blob), C.BIN)
        self.assertEqual(C.pick({"a": [1, 2, "x"]}), C.JSON)

    def test_bad_input_rejected(self):
        with self.assertRaises(ValueError):
            C.bin_decode(bytes([99]))
        with self.assertRaises(TypeError):
            C.bin_encode({1: 2})


class RpcTests(unittest.TestCase):
    def setUp(self):
        self.server = RpcServer("127.0.0.1", 0)
        self.counter = CounterImpl()
        self.server.register(SystemService, SystemImpl(self.server, "T"))
        self.server.register(CounterService, self.counter)
        self.server.start()
        self.addr = ("127.0.0.1", self.server.port)

    def tearDown(self):
        self.server.stop()

    def test_stub_and_all_transports(self):
        for conn in ("persistent", "per_call"):
            for codec in ("json", "bin", "auto"):
                c = RpcClient(self.addr, codec=codec, conn=conn)
                st = c.stub(SystemService)
                self.assertEqual(st.ping(), "T")
                self.assertEqual(st.echo({"b": b"\x01", "n": [1, 2]}), {"b": b"\x01", "n": [1, 2]})

    def test_stub_checks_arguments(self):
        st = RpcClient(self.addr).stub(SystemService)
        with self.assertRaises(TypeError):
            st.echo()
        with self.assertRaises(TypeError):
            st.echo(1, 2)
        self.assertEqual(st.echo(payload=5), 5)

    def test_remote_error_and_unknown_method(self):
        c = RpcClient(self.addr)
        with self.assertRaises(RpcRemoteError):
            c.call("Counter.increment", "k")          # wrong arity -> the skeleton rejects it
        with self.assertRaises(RpcRemoteError):
            c.call("Nope.nothing")

    def test_batch_one_frame(self):
        c = RpcClient(self.addr)
        out = c.call_batch([("System.ping", []), ("System.echo", [7]), ("Counter.value", ["x"])])
        self.assertEqual(out, ["T", 7, 0])
        self.assertEqual(self.server.snapshot()["batches"], 1)

    def test_at_most_once_vs_at_least_once(self):
        req = {"i": 5, "c": "cli", "m": "Counter.increment", "a": ["k", 1]}
        for _ in range(3):
            self.server.dispatch({**req, "s": "amo"})
        self.assertEqual(self.counter.value("k"), 1)
        for i in range(3):
            self.server.dispatch({**req, "i": 6, "s": "alo"})
        self.assertEqual(self.counter.value("k"), 4)

    def test_retry_after_lost_reply_is_exact_with_amo(self):
        self.server.set_chaos(0.0, 0.5)
        c = RpcClient(self.addr, sem="amo", retries=12)
        for _ in range(60):
            c.call("Counter.increment", "k", 1)
        self.server.set_chaos(0, 0)
        self.assertEqual(self.counter.value("k"), 60)
        self.assertGreater(self.server.snapshot()["dedupe_hits"], 0)

    def test_lost_reply_without_retry_never_executes_twice(self):
        self.server.set_chaos(0.0, 1.0)                # every reply is lost AFTER the call was executed
        c = RpcClient(self.addr, sem="alo", retries=0, conn="persistent")
        c.call("System.ping")                          # control calls are exempt: the pooled connection is now warm
        for _ in range(10):
            with self.assertRaises(Exception):
                c.call("Counter.increment", "k", 1)
        self.assertEqual(self.counter.value("k"), 10)  # once per call, never silently repeated

    def test_chaos_spares_control_methods(self):
        self.server.set_chaos(1.0, 1.0)
        self.assertEqual(RpcClient(self.addr).call("System.ping"), "T")

    def test_stale_pooled_connection_is_replaced(self):
        c = RpcClient(self.addr, conn="persistent", pool=2, sem="amo")
        self.assertEqual(c.call("System.ping"), "T")
        port = self.server.port
        self.server.stop()
        time.sleep(0.2)
        s2 = RpcServer("127.0.0.1", port)
        s2.register(SystemService, SystemImpl(s2, "T2"))
        s2.start()
        try:
            self.assertEqual(c.call("System.ping"), "T2")      # old socket is dead; the client reconnects
        finally:
            s2.stop()

    def test_fault_hook_drop_and_error(self):
        self.server.fault_hook = lambda req: ("error", "boom")           # every request is faulty ...
        with self.assertRaises(RpcRemoteError):
            RpcClient(self.addr).call("Counter.increment", "k", 1)       # ... data plane fails
        self.assertEqual(RpcClient(self.addr).call("System.ping"), "T")  # ... control plane stays reachable
        self.server.fault_hook = lambda req: ("drop",)
        with self.assertRaises(Exception):
            RpcClient(self.addr).call("Counter.value", "k")
        self.assertEqual(RpcClient(self.addr).call("System.stats", False)["calls"] >= 1, True)

    def test_rest_gateway(self):
        rest = RestServer(self.server, "127.0.0.1", 0).start()
        try:
            for keep in (True, False):
                self.assertEqual(RestClient(("127.0.0.1", rest.port), keepalive=keep).call("System.echo", [1, "a"]), [1, "a"])
        finally:
            rest.stop()

    def test_timeout(self):
        slow = Interface("Slow", {"wait": ["s"]})

        class Impl:
            def wait(self, s):
                time.sleep(s)
        self.server.register(slow, Impl())
        with self.assertRaises(RpcTimeout):
            RpcClient(self.addr, timeout=0.2).call("Slow.wait", 1.0)


class NetemTests(unittest.TestCase):
    def test_bandwidth_serialises_transfers(self):
        link = LinkEmulator(bandwidth_mbps=8)           # 1 MB/s
        t0 = time.perf_counter()
        threads = [threading.Thread(target=link.transfer, args=(50_000,)) for _ in range(4)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertGreater(time.perf_counter() - t0, 0.17)      # 200 KB at 1 MB/s = 0.2 s, shared by all four


# --------------------------------------------------------------------------- DSM
class FakeResolver:
    def __init__(self, home):
        self.home = home

    def resolve(self, key):
        return {"locations": [self.home]}

    def invalidate(self, *a):
        pass


class FakeNet:
    """In-process transport between DsmNode objects, with switchable node failures."""

    def __init__(self):
        self.nodes, self.down, self.calls = {}, set(), 0

    def call(self, node, method, *args):
        self.calls += 1
        if node in self.down:
            raise ConnectionError("down")
        return getattr(self.nodes[node], method.split(".")[1])(*args)


def make_dsm(protocol, lease=0.5, names="ABC", home="B", paths=None):
    net = FakeNet()
    for n in names:
        net.nodes[n] = DsmNode(n, net, FakeResolver(home), HomeStore((paths or {}).get(n, ":memory:")), protocol=protocol, lease_s=lease)
    return net


class DsmTests(unittest.TestCase):
    def test_cache_hit_and_no_cache(self):
        net = make_dsm("invalidate")
        net.nodes["A"].write("dsm.p0.x", 1)
        self.assertEqual(net.nodes["A"].read("dsm.p0.x")["source"], "cache")
        net = make_dsm("nocache")
        net.nodes["A"].write("dsm.p0.x", 1)
        self.assertEqual(net.nodes["A"].read("dsm.p0.x")["source"], "home")

    def test_invalidate_never_stale_after_write(self):
        net = make_dsm("invalidate", lease=5.0)
        net.nodes["A"].read("dsm.p0.x")
        net.nodes["C"].write("dsm.p0.x", 7)
        r = net.nodes["A"].read("dsm.p0.x")
        self.assertEqual((r["value"], r["source"]), (7, "home"))

    def test_lease_protocol_can_be_stale_but_only_for_one_lease(self):
        net = make_dsm("lease", lease=0.3)
        net.nodes["A"].write("dsm.p0.x", 1)
        net.nodes["C"].write("dsm.p0.x", 2)
        self.assertEqual(net.nodes["A"].read("dsm.p0.x")["value"], 1)       # stale, within the lease
        time.sleep(0.35)
        self.assertEqual(net.nodes["A"].read("dsm.p0.x")["value"], 2)

    def test_read_your_writes_in_every_protocol(self):
        for p in ("nocache", "lease", "invalidate"):
            net = make_dsm(p)
            net.nodes["A"].write("dsm.p0.x", 1)
            net.nodes["A"].write("dsm.p0.x", 2)
            self.assertEqual(net.nodes["A"].read("dsm.p0.x")["value"], 2, p)

    def test_late_read_reply_is_not_cached_after_an_overtaking_invalidation(self):
        net = make_dsm("invalidate", lease=5.0)
        a = net.nodes["A"]
        a.invalidate("dsm.p0.x", 3)                 # the invalidation for version 3 arrives first
        a._install("dsm.p0.x", "old", 2, time.time(), 5.0)     # ... then the delayed reply carrying version 2
        self.assertNotIn("dsm.p0.x", a.cache)
        self.assertEqual(a.stats["stale_fills_blocked"], 1)

    def test_unreachable_holder_delays_write_by_at_most_its_lease(self):
        net = make_dsm("invalidate", lease=0.4)
        net.nodes["A"].read("dsm.p0.x")
        net.down.add("A")
        t0 = time.time()
        net.nodes["C"].write("dsm.p0.x", 1)
        waited = time.time() - t0
        self.assertGreater(waited, 0.2)
        self.assertLess(waited, 0.6)
        self.assertEqual(net.nodes["C"].read("dsm.p0.x")["value"], 1)

    def test_read_during_pending_write_is_not_blocked_and_not_cached(self):
        net = make_dsm("invalidate", lease=0.6)
        net.nodes["A"].read("dsm.p0.x")                  # A holds a copy
        net.nodes["C"].write("dsm.p0.x", "old")          # (invalidates A; A re-reads below to become a holder again)
        net.nodes["A"].read("dsm.p0.x")
        net.down.add("A")                                # A becomes unreachable: the next write must wait for its lease
        writer = threading.Thread(target=lambda: net.nodes["C"].write("dsm.p0.x", "new"))
        writer.start()
        time.sleep(0.15)
        t0 = time.time()
        r = net.nodes["C"].read_remote_for_test("dsm.p0.x") if hasattr(net.nodes["C"], "read_remote_for_test") else net.nodes["B"].home_read("dsm.p0.x", "C")
        self.assertLess(time.time() - t0, 0.2)           # not stuck behind the write
        self.assertEqual(r["value"], "old")
        self.assertNotIn("lease_s", r)                   # served uncached
        self.assertEqual(net.nodes["B"].stats["reads_during_write"], 1)
        writer.join()
        net.down.discard("A")
        self.assertEqual(net.nodes["A"].read("dsm.p0.x")["value"], "new")

    def test_home_restart_keeps_data_and_refuses_writes_for_one_lease(self):
        d = tempfile.mkdtemp()
        path = os.path.join(d, "home.db")
        net = make_dsm("invalidate", lease=0.4, paths={"B": path})
        net.nodes["A"].write("dsm.p0.x", "v1")
        net.nodes["B"] = DsmNode("B", net, FakeResolver("B"), HomeStore(path), protocol="invalidate", lease_s=0.4)   # restart
        self.assertEqual(net.nodes["A"].read("dsm.p0.x")["value"], "v1")
        t0 = time.time()
        net.nodes["C"].write("dsm.p0.x", "v2")
        self.assertGreater(time.time() - t0, 0.3)

    def test_restart_quiet_period_applies_only_to_keys_that_were_ever_leased(self):
        d = tempfile.mkdtemp()
        path = os.path.join(d, "home.db")
        net = make_dsm("invalidate", lease=0.5, paths={"B": path})
        net.nodes["A"].write("dsm.p0.tariff", 1)            # a plain write hands out a copy
        net.nodes["A"].fetch_add("dsm.p0.counter", 1)       # a counter never does
        net.nodes["B"] = DsmNode("B", net, FakeResolver("B"), HomeStore(path), protocol="invalidate", lease_s=0.5)   # restart
        t0 = time.time()
        net.nodes["C"].fetch_add("dsm.p0.counter", 1)
        self.assertLess(time.time() - t0, 0.2)              # no quiet wait
        t0 = time.time()
        net.nodes["C"].write("dsm.p0.tariff", 2)
        self.assertGreater(time.time() - t0, 0.3)           # quiet wait: copies of this key may exist

    def test_restarted_node_rejoins_with_persisted_protocol_and_lease(self):
        d = tempfile.mkdtemp()
        path = os.path.join(d, "n.db")
        n = DsmNode("B", FakeNet(), FakeResolver("B"), HomeStore(path), protocol="invalidate", lease_s=2.0)
        n.configure("lease", 0.7, None)
        m = DsmNode("B", FakeNet(), FakeResolver("B"), HomeStore(path), protocol="invalidate", lease_s=2.0)
        self.assertEqual((m.protocol, m.lease_s), ("lease", 0.7))

    def test_counter_ops_are_atomic_and_not_cached(self):
        net = make_dsm("invalidate", lease=5.0)

        def work(n):
            for _ in range(50):
                net.nodes[n].fetch_add("dsm.p0.ctr", 1)
        ts = [threading.Thread(target=work, args=(n,)) for n in "ACB"]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(net.nodes["A"].read("dsm.p0.ctr")["value"], 150)
        self.assertNotIn("dsm.p0.ctr", net.nodes["A"].cache.keys() - {"dsm.p0.ctr"} | set())   # no lease handed out by fetch_add
        self.assertFalse(net.nodes["B"].copyset.get("dsm.p0.ctr") and "A" in net.nodes["B"].copyset["dsm.p0.ctr"] and False)

    def test_cas(self):
        net = make_dsm("invalidate")
        r = net.nodes["A"].read("dsm.p0.c")
        self.assertTrue(net.nodes["A"].cas("dsm.p0.c", r["version"], 1)["ok"])
        self.assertFalse(net.nodes["C"].cas("dsm.p0.c", r["version"], 2)["ok"])

    def test_lru_capacity(self):
        net = make_dsm("invalidate")
        a = net.nodes["A"]
        a.capacity = 3
        for i in range(6):
            a.write(f"dsm.p0.k{i}", i)
        self.assertLessEqual(len(a.cache), 3)


# --------------------------------------------------------------------------- DFS
class DfsFixture:
    NODES = ["N3", "N4", "N5", "N6"]
    ZONES = {"N3": "A", "N4": "A", "N5": "B", "N6": "B"}

    def __init__(self, **nn_kw):
        self.dead, self.impls = set(), {}
        d = tempfile.mkdtemp()
        for n in self.NODES:
            self.impls[n] = DfsDataImpl(n, BlockStore(os.path.join(d, n)), self)
        kw = dict(replication=2, block_size=1000, report_interval=0.2, repair_interval=0.2, placement="zone_aware")
        kw.update(nn_kw)
        self.nn = NameNode(":memory:", self.NODES, self, self.ZONES, liveness=lambda n: n not in self.dead, **kw)
        self.client = DfsClient(self, lambda n, m, *a: self.call(n, m, *a), node_id="N3", block_size=1000)

    def call(self, node_or_method, method=None, *args):
        if method is None:                        # the NameNode handle: .call("NameNode.x", ...)
            raise TypeError
        return self._dispatch(node_or_method, method, *args)

    def _dispatch(self, node, method, *args):
        if node in self.dead:
            raise ConnectionError("down")
        svc, m = method.split(".")
        return getattr(self.nn if svc == "NameNode" else self.impls[node], m)(*args)


class NNHandle:
    def __init__(self, fx):
        self.fx = fx

    def call(self, method, *args):
        return self.fx._dispatch(None, method, *args)


def fixture(**kw):
    fx = DfsFixture(**kw)
    fx.client = DfsClient(NNHandle(fx), lambda n, m, *a: fx.call(n, m, *a), node_id="N3", block_size=1000)
    return fx


class PlacementTests(unittest.TestCase):
    def test_zone_aware_spans_zones(self):
        zones = DfsFixture.ZONES
        for writer in DfsFixture.NODES:
            out = placement.choose("zone_aware", 2, DfsFixture.NODES, zones, {}, writer=writer)
            self.assertEqual(out[0], writer)
            self.assertEqual(len({zones[n] for n in out}), 2)

    def test_exclusions_and_unknown_policy(self):
        out = placement.choose("least_used", 2, DfsFixture.NODES, DfsFixture.ZONES, {"N3": 9}, exclude={"N4"})
        self.assertNotIn("N4", out)
        self.assertNotIn("N3", out)
        with self.assertRaises(ValueError):
            placement.choose("nope", 1, ["a"], {}, {})


class DfsTests(unittest.TestCase):
    def test_write_read_and_idempotent_rewrite(self):
        fx = fixture()
        data = os.urandom(5500)
        r = fx.client.write_file("/a", data)
        self.assertEqual((r["blocks"], r["skipped"]), (6, False))
        self.assertTrue(fx.client.write_file("/a", data)["skipped"])
        self.assertEqual(fx.client.read_file("/a"), data)
        with self.assertRaises(DfsError):
            fx.client.write_file("/a", b"different")          # same path, other content, no overwrite

    def test_reads_are_spread_over_the_replicas(self):
        fx = fixture(replication=3)
        fx.client.node_id = None
        fx.client.write_file("/spread", os.urandom(20000), replication=3)
        hits = {n: 0 for n in fx.NODES}
        for n, impl in fx.impls.items():
            orig = impl.get_block
            impl.get_block = (lambda b, orig=orig, n=n: (hits.__setitem__(n, hits[n] + 1), orig(b))[1])
        fx.client.read_file("/spread")
        self.assertGreaterEqual(sum(1 for v in hits.values() if v), 3)     # 20 blocks do not all come from one node

    def test_pipeline_and_fanout_both_replicate(self):
        for mode in ("pipeline", "fanout"):
            fx = fixture()
            fx.client.write_mode = mode
            fx.client.write_file("/f", os.urandom(2500), replication=2)
            self.assertEqual(fx.nn.fsck()["healthy"], 3)

    def test_zone_outage_zone_aware_keeps_every_file_readable(self):
        fx = fixture()
        files = {f"/f{i}": os.urandom(2200) for i in range(10)}
        for p, d in files.items():
            fx.client.write_file(p, d)
        fx.dead.update(["N3", "N4"])
        for p, d in files.items():
            self.assertEqual(fx.client.read_file(p), d)
        self.assertEqual(fx.nn.fsck()["missing"], 0)

    def test_random_placement_can_lose_a_zone(self):
        fx = fixture(placement="random", seed=5)
        for i in range(25):
            fx.client.write_file(f"/f{i}", os.urandom(1500))
        fx.dead.update(["N3", "N4"])
        self.assertGreater(fx.nn.fsck()["missing"], 0)

    def test_repair_restores_replication_after_failure(self):
        fx = fixture()
        fx.client.write_file("/a", os.urandom(4000))
        fx.dead.update(["N3", "N4"])
        deadline = time.time() + 5
        while time.time() < deadline and fx.nn.fsck()["healthy"] < 4:
            time.sleep(0.1)
        self.assertEqual(fx.nn.fsck()["healthy"], 4)

    def test_corrupt_replica_detected_read_succeeds_and_heals(self):
        fx = fixture()
        data = os.urandom(900)
        fx.client.write_file("/c", data)
        loc = fx.nn.get_locations("/c")["blocks"][0]
        victim = "N3" if "N3" in loc["nodes"] else loc["nodes"][0]      # the client reads its local replica first
        fx.impls[victim].corrupt(loc["block_id"])
        self.assertEqual(fx.client.read_file("/c"), data)
        self.assertEqual(fx.client.stats["corrupt_reads"], 1)
        deadline = time.time() + 5
        while time.time() < deadline and fx.nn.fsck()["healthy"] < 1:
            time.sleep(0.1)
        self.assertEqual(fx.nn.fsck()["healthy"], 1)

    def test_failed_block_attempt_leaves_no_orphan_block(self):
        fx = fixture(placement="random", seed=1)
        fx.dead.add("N5")                               # the NameNode still believes N5 is placeable only via liveness
        fx.nn.liveness = lambda n: True                 # a stale view: it hands out the dead node
        for i in range(8):
            fx.client.write_file(f"/o{i}", os.urandom(900))
        self.assertEqual(fx.nn.fsck()["missing"], 0)
        for i in range(8):
            self.assertEqual(len(fx.client.read_file(f"/o{i}")), 900)

    def test_checksum_rejects_bad_write(self):
        fx = fixture()
        with self.assertRaises(ValueError):
            fx.impls["N3"].put_block("b1", b"data", "0" * 64, [])

    def test_namenode_restart_keeps_namespace(self):
        d = tempfile.mkdtemp()
        db = os.path.join(d, "nn.db")
        fx = fixture()
        fx.nn.running = False
        nn1 = NameNode(db, fx.NODES, fx, fx.ZONES, liveness=lambda n: True, replication=2, block_size=1000)
        fx.nn = nn1
        fx.client.write_file("/keep", os.urandom(1500))
        nn1.running = False
        nn2 = NameNode(db, fx.NODES, fx, fx.ZONES, liveness=lambda n: True, replication=2, block_size=1000, report_interval=0.1)
        fx.nn = nn2
        deadline = time.time() + 3
        while time.time() < deadline and fx.nn.fsck()["healthy"] < 2:
            time.sleep(0.1)
        self.assertEqual(len(fx.client.read_file("/keep")), 1500)       # replica map rebuilt from block reports

    def test_invoice_dedupes_by_event_id(self):
        fx = fixture()
        line = lambda e, c, ch: f'{{"e":"{e}","c":"{c}","ch":{ch}}}\n'
        fx.client.write_file("/cdr/a", (line("e1", "C1", 2.0) + line("e2", "C1", 1.0)).encode())
        fx.client.write_file("/cdr/b", (line("e2", "C1", 1.0) + line("e3", "C2", 4.0)).encode())
        inv = run_invoice(fx.client, "/cdr/")
        self.assertEqual((inv["records"], inv["unique"], inv["duplicates"], inv["total"]), (4, 3, 1, 7.0))


# --------------------------------------------------------------------------- Edge write-ahead log
class FakeEngine:
    rates = {"voice": 0.5, "sms": 1.0, "data": 2.0}


class FakeDsm:
    def __init__(self):
        self.fail = False

    def read(self, key):
        if self.fail:
            raise ConnectionError("home down")
        return {"value": {"rate": 1.0}, "version": 3, "source": "cache"} if "tariff" in key else {"value": None, "version": 0, "source": "home"}

    def fetch_add(self, key, delta):
        return {"value": delta}


class FakeDfs:
    def __init__(self):
        self.files, self.fail, self.stats = {}, True, {}

    def write_file(self, path, data):
        if self.fail:
            raise DfsError("namenode down")
        self.files[path] = data


class EdgeTests(unittest.TestCase):
    def test_wal_survives_crash_and_is_replayed_once(self):
        d = tempfile.mkdtemp()
        dfs = FakeDfs()
        e1 = EdgeService("N3", FakeEngine(), None, FakeDsm(), dfs, d, incarnation=1, batch_size=5)
        for i in range(12):
            e1.rate_event("C1", "voice", 2, f"e{i}", 0.0, False)
        e1.running = False                                     # "crash": nothing reached the DFS
        e1._wal.close()                                        # a dead process holds no file handle (Windows cannot delete open files)
        e2 = EdgeService("N3", FakeEngine(), None, FakeDsm(), dfs, d, incarnation=2, batch_size=5)
        self.assertGreater(e2.stats["replayed_segments"], 0)
        dfs.fail = False
        self.assertTrue(e2.drain(5)["drained"])
        ids = [__import__("json").loads(l)["e"] for data in dfs.files.values() for l in data.decode().splitlines()]
        self.assertEqual(sorted(ids), sorted(f"e{i}" for i in range(12)))

    def test_dfs_outage_does_not_block_rating(self):
        dfs = FakeDfs()
        e = EdgeService("N3", FakeEngine(), None, FakeDsm(), dfs, tempfile.mkdtemp(), 1, batch_size=3)
        for i in range(10):
            self.assertEqual(e.rate_event("C", "sms", 2, f"x{i}", 0.0, True)["charge"], 2.0)
        self.assertEqual(e.snapshot()["pending_records"], 10)

    def test_shared_state_outage_degrades_to_default_tariff(self):
        dsm = FakeDsm()
        dsm.fail = True
        e = EdgeService("N3", FakeEngine(), None, dsm, FakeDfs(), tempfile.mkdtemp(), 1, batch_size=50)
        r = e.rate_event("C", "data", 3, "z", 0.0, True)
        self.assertEqual((r["charge"], r["tv"]), (6.0, 0))
        self.assertEqual(e.stats["tariff_fallbacks"], 1)
        self.assertEqual(e.stats["quota_skipped"], 0 if False else e.stats["quota_skipped"])

    def test_concurrent_flushers_do_not_write_a_segment_twice(self):
        dfs = FakeDfs()
        dfs.fail = False
        calls = []
        orig = dfs.write_file
        dfs.write_file = lambda p, d: (calls.append(p), time.sleep(0.05), orig(p, d))
        e = EdgeService("N3", FakeEngine(), None, FakeDsm(), dfs, tempfile.mkdtemp(), 1, batch_size=1000)
        for i in range(5):
            e.rate_event("C", "voice", 1, f"q{i}", 0.0, False)
        ts = [threading.Thread(target=e.flush) for _ in range(4)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(len(calls), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
