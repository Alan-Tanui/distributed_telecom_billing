"""Week 11: RPC and distributed shared state.

Part A  RPC transport. The same operations over: the legacy line protocol of Weeks 1-10, RPC with a connection per
        call, RPC with persistent connections (json | binary), batching, and REST/HTTP.
Part B  Call semantics. What a retry does after a lost request or a lost reply: maybe, at-least-once, at-most-once,
        and at-least-once + an idempotent operation.
Part C  Distributed shared state (DSM). Three coherence protocols - nocache, lease, invalidate - compared on
        consistency (stale reads), read latency, messages and hit ratio; then synchronisation (lost update vs CAS vs
        fetch_add) and fault tolerance (unreachable holder, home restart).

Hypotheses
  H11-1  A persistent connection removes the per-call connect cost: it is faster and needs fewer server-side
         resources per call than a connection per call; the gap is largest for small messages.
  H11-2  Binary encoding is smaller on the wire for every message and much faster for bulk bytes (JSON must base64
         them); for SMALL messages the C-accelerated json module beats a pure-Python binary codec on CPU time.
  H11-3  Batching n calls into one frame raises throughput by amortising the round trip.
  H11-4  Retrying without server support over-counts (at-least-once); remembering replies (at-most-once) is exact
         at the price of a bounded table; no retries (maybe) loses calls.
  H11-5  nocache and invalidate never return a stale value after a write has completed; lease may, for at most the
         lease length.
  H11-6  For read-heavy workloads caching (lease, invalidate) cuts latency and messages by roughly the hit ratio;
         for write-heavy ones invalidation adds messages and the advantage disappears.
  H11-7  A read-modify-write through the shared state loses updates; compare-and-swap and fetch_add are exact.
  H11-8  A holder that cannot be reached delays a write by at most its remaining lease; a restarted home keeps its
         data (durable) and refuses writes for one lease period.

Parts A and B start their own benchmark server (no cluster needed). Part C needs the running system (launcher.py).

    python experiments/week11_rpc_dsm.py              python experiments/week11_rpc_dsm.py --quick
    python experiments/week11_rpc_dsm.py --parts A,B  (skip the cluster)
"""
import argparse
import json
import os
import random
import socket
import sys
import threading
import time

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from common.config import RESULTS_DIR
from experiments.exp_util import (DETAIL, add, cpu_seconds, finish, jitter_ms, percentile, rss_mb, run_clients,
                                  start_bench_server)
from rpc import codec as C
from rpc.client import RpcClient
from rpc.rest import RestClient
from rpc.services import CounterService, SystemService

HOST = "127.0.0.1"


def legacy_call(port, payload):
    s = socket.create_connection((HOST, port), timeout=5)
    if sys.platform == "win32":          # abortive close: no TIME_WAIT, so Windows does not run out of ports
        import struct
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    try:
        s.sendall((json.dumps({"type": "ECHO", "payload": payload}) + "\n").encode())
        buf = b""
        while b"\n" not in buf:
            chunk = s.recv(1 << 20)
            if not chunk:
                break
            buf += chunk
        return json.loads(buf)["echo"]
    finally:
        s.close()


def make_transports(info):
    """name -> callable(payload) performing one System.echo."""
    rp, rest = info["rpc"], info["rest"]
    pj = RpcClient((HOST, rp), codec="json", conn="persistent", pool=8, sem="alo")
    pb = RpcClient((HOST, rp), codec="bin", conn="persistent", pool=8, sem="alo")
    pa = RpcClient((HOST, rp), codec="auto", conn="persistent", pool=8, sem="alo")
    cj = RpcClient((HOST, rp), codec="json", conn="per_call", sem="alo")
    rk = RestClient((HOST, rest), keepalive=True)
    rn = RestClient((HOST, rest), keepalive=False)
    return {
        "legacy_line_json": lambda p: legacy_call(info["legacy"], p),
        "rpc_percall_json": lambda p: cj.call("System.echo", p),
        "rpc_persistent_json": lambda p: pj.call("System.echo", p),
        "rpc_persistent_bin": lambda p: pb.call("System.echo", p),
        "rpc_persistent_auto": lambda p: pa.call("System.echo", p),
        "rest_keepalive": lambda p: rk.call("System.echo", p),
        "rest_new_connection": lambda p: rn.call("System.echo", p),
    }, {"pj": pj, "pb": pb, "pa": pa, "cj": cj}


# =============================================================================== Part A
def part_a(args, info, pid):
    print("\n[A] RPC transport benchmarks")
    transports, clients = make_transports(info)
    n = args.calls
    # A1 latency and jitter versus payload size ---------------------------------------------------------
    for size in (64, 1024, 16384, 131072):
        payload = "x" * size
        for name, fn in transports.items():
            for _ in range(20):
                fn(payload)
            c0 = cpu_seconds(pid)
            lat = []
            for _ in range(n):
                t0 = time.perf_counter()
                assert fn(payload) == payload
                lat.append((time.perf_counter() - t0) * 1000)
            c1 = cpu_seconds(pid)
            add("A1_latency_vs_size", name, "p50_ms", percentile(lat, 50), "ms", name, size)
            add("A1_latency_vs_size", name, "p95_ms", percentile(lat, 95), "ms", name, size)
            add("A1_latency_vs_size", name, "jitter_ms", jitter_ms(lat), "ms", name, size)
            if c0 is not None:
                add("A1_latency_vs_size", name, "server_cpu_ms_per_call", (c1 - c0) * 1000 / n, "ms", name, size)
    # A2 bytes payload: binary against JSON+base64 --------------------------------------------------------
    for size in (1024, 65536, 262144):
        blob = os.urandom(size)
        for name, cli in (("rpc_persistent_json", clients["pj"]), ("rpc_persistent_bin", clients["pb"]), ("rpc_persistent_auto", clients["pa"])):
            for _ in range(10):
                cli.call("System.echo", blob)
            b0 = cli.snapshot()
            lat = []
            m = max(60, n // 3)
            for _ in range(m):
                t0 = time.perf_counter()
                assert cli.call("System.echo", blob) == blob
                lat.append((time.perf_counter() - t0) * 1000)
            b1 = cli.snapshot()
            add("A2_bytes_payload", name, "p50_ms", percentile(lat, 50), "ms", name, size)
            add("A2_bytes_payload", name, "wire_bytes_per_call", (b1["bytes_out"] + b1["bytes_in"] - b0["bytes_out"] - b0["bytes_in"]) / m, "B", name, size)
    # A3 throughput versus concurrent clients -------------------------------------------------------------
    small = "x" * 256
    batch_client = RpcClient((HOST, info["rpc"]), codec="bin", conn="persistent", pool=8, sem="alo")
    BATCH = 10

    def batched(i, k):
        batch_client.call_batch([("System.echo", [small])] * BATCH)
    for conc in (1, 2, 4, 8, 16):
        for name, fn in transports.items():
            if name == "rest_new_connection":
                continue
            r = run_clients(conc, lambda i, k, fn=fn: fn(small), args.window, warmup=0.3)
            add("A3_throughput", name, "ops_per_s", r["ops_per_s"], "ops/s", name, conc)
            add("A3_throughput", name, "p95_ms", r["p95"], "ms", name, conc)
        r = run_clients(conc, batched, args.window, warmup=0.3)
        add("A3_throughput", "rpc_persistent_bin_batch10", "ops_per_s", r["ops"] * BATCH / args.window, "ops/s",
            "rpc_persistent_bin_batch10", conc)
    # A4 marshalling cost: size and CPU of each codec ------------------------------------------------------
    shapes = {"rate_request": {"i": 7, "c": "abc123", "m": "Rating.rate", "a": ["voice", 12, 0.0], "s": "amo"},
              "cdr_batch_100": [{"e": f"E{i}", "c": f"C{i % 50:05d}", "s": "voice", "u": i % 9 + 1, "ch": 0.5 * (i % 9 + 1),
                                 "tv": 1, "n": "NODE-3", "t": 1700000000.123 + i} for i in range(100)],
              "block_64KB": {"b": os.urandom(65536)}}
    for shape, obj in shapes.items():
        for cname, enc, dec in (("json", C.json_encode, C.json_decode), ("bin", C.bin_encode, C.bin_decode)):
            data = enc(obj)
            reps = 3000 if shape != "block_64KB" else 300
            t0 = time.perf_counter()
            for _ in range(reps):
                dec(enc(obj))
            us = (time.perf_counter() - t0) / reps * 1e6
            add("A4_marshalling", f"{shape}/{cname}", "encoded_bytes", len(data), "B", cname, shape)
            add("A4_marshalling", f"{shape}/{cname}", "encode_decode_us", us, "us", cname, shape)
    # A5 stub overhead and resources ----------------------------------------------------------------------
    stub = clients["pb"].stub(SystemService)
    lat_stub, lat_raw = [], []
    for _ in range(n):
        t0 = time.perf_counter(); stub.ping(); lat_stub.append((time.perf_counter() - t0) * 1000)
        t0 = time.perf_counter(); clients["pb"].call("System.ping"); lat_raw.append((time.perf_counter() - t0) * 1000)
    add("A5_stub_overhead", "stub", "p50_ms", percentile(lat_stub, 50), "ms", "stub")
    add("A5_stub_overhead", "raw_call", "p50_ms", percentile(lat_raw, 50), "ms", "raw_call")
    add("A5_stub_overhead", "server", "rss_mb", rss_mb(pid) or 0.0, "MB", "server")
    st = clients["pb"].stub(SystemService).stats(False)
    add("A5_stub_overhead", "server", "connections_accepted", st["connections"], "count", "server")


# =============================================================================== Part B
def part_b(args, info, pid):
    print("\n[B] Call semantics under message loss")
    ctl = RpcClient((HOST, info["rpc"]), codec="json", conn="persistent", sem="alo")
    N = args.semantic_calls
    # no-loss cost of at-most-once bookkeeping
    for sem in ("alo", "amo"):
        cli = RpcClient((HOST, info["rpc"]), codec="bin", conn="persistent", sem=sem)
        ctl.call("Chaos.reset")
        lat = []
        for i in range(400):
            t0 = time.perf_counter(); cli.call("Counter.increment", "k", 1); lat.append((time.perf_counter() - t0) * 1000)
        add("B1_semantics_cost", sem, "p50_ms_no_loss", percentile(lat, 50), "ms", sem)
    variants = [("maybe (no retry)", "alo", 0, "increment"), ("at_least_once + retry", "alo", 5, "increment"),
                ("at_most_once + retry", "amo", 5, "increment"), ("at_least_once + idempotent op", "alo", 5, "record")]
    for label, sem, retries, op in variants:
        ctl.call("Chaos.reset")
        ctl.call("Chaos.set", 0.10, 0.20)
        server_before = RpcClient((HOST, info["rpc"]), codec="json", sem="alo").call("System.stats", True)
        cli = RpcClient((HOST, info["rpc"]), codec="bin", conn="persistent", sem=sem, retries=retries, client_id=f"sem-{label[:3]}")
        failed = 0
        for i in range(N):
            try:
                if op == "increment":
                    cli.call("Counter.increment", "x", 1)
                else:
                    cli.call("Counter.record", "x", f"op-{i}")
            except Exception:
                failed += 1
        ctl.call("Chaos.set", 0.0, 0.0)
        final = ctl.call("Counter.value", "x")
        st = ctl.call("System.stats", False)
        cs = cli.snapshot()
        key = label.replace(" ", "_")
        add("B2_semantics_loss", label, "expected_value", N, "count", label)
        add("B2_semantics_loss", label, "final_value", final, "count", label)
        add("B2_semantics_loss", label, "error_vs_expected", final - N, "count", label)
        add("B2_semantics_loss", label, "calls_failed_to_caller", failed, "count", label)
        add("B2_semantics_loss", label, "client_retries", cs["retries"], "count", label)
        add("B2_semantics_loss", label, "server_executions", st["executions"], "count", label)
        add("B2_semantics_loss", label, "dedupe_hits", st["dedupe_hits"], "count", label)
        add("B2_semantics_loss", label, "dedupe_table_entries", st["dedupe_table"], "count", label)
    ctl.call("Chaos.reset")


# =============================================================================== Part C
def home_of(key):
    from common.config import DSM_PARTITIONS
    return f"NODE-{3 + int(key.split('.')[1][1:]) % 4}"


def part_c(args):
    from capstone.cluster import Cluster
    cl = Cluster()
    cl.wait_ready()
    cl.publish_state_names()
    nodes = cl.nodes
    print("\n[C] Distributed shared state on", nodes)

    def setproto(proto, lease=args.lease):
        cl.all("Dsm.configure", proto, lease, 0)
        cl.all("Dsm.clear_cache")
        cl.all("Dsm.stats", True)

    # C1 consistency: writer on NODE-4, readers elsewhere, key homed on NODE-5 -----------------------------
    key = "dsm.p2.exp.tariff"                       # dsm.p2 -> NODE-5
    for proto in ("nocache", "lease", "invalidate"):
        setproto(proto)
        cl.call("NODE-4", "Dsm.write", key, 0)
        acks, reads, stop = [(time.time(), 1)], {}, threading.Event()
        cl.call("NODE-4", "Dsm.write", key, 1)
        acks[0] = (time.time(), cl.call("NODE-4", "Dsm.read", key)["version"])
        readers = ["NODE-3", "NODE-6"]

        def reader(n):
            out = []
            while not stop.is_set():
                t0 = time.time()
                r = cl.call(n, "Dsm.read", key)
                out.append((t0, time.time(), r["version"], r["source"]))
            reads[n] = out
        ts = [threading.Thread(target=reader, args=(n,)) for n in readers]
        for t in ts:
            t.start()
        for v in range(args.writes):
            time.sleep(args.write_gap)
            r = cl.call("NODE-4", "Dsm.write", key, v + 2)
            acks.append((time.time(), r["version"]))
        time.sleep(0.4)
        stop.set()
        for t in ts:
            t.join()
        violations = checked = 0
        max_stale, backwards = 0.0, 0
        ack_time = {ver: t for t, ver in acks}
        for n, out in reads.items():
            last = 0
            for t0, t1, ver, src in out:
                checked += 1
                newer = [t for v2, t in ack_time.items() if v2 > ver and t < t0]
                if newer:
                    violations += 1
                    max_stale = max(max_stale, t0 - min(newer))
                if ver < last:
                    backwards += 1
                last = max(last, ver)
        lat = [(t1 - t0) * 1000 for out in reads.values() for t0, t1, _, _ in out]
        st = cl.all("Dsm.stats", True)
        add("C1_consistency", proto, "reads_checked", checked, "count", proto)
        add("C1_consistency", proto, "stale_reads_after_write_acked", violations, "count", proto)
        add("C1_consistency", proto, "max_staleness_s", max_stale, "s", proto)
        add("C1_consistency", proto, "monotonic_read_violations", backwards, "count", proto)
        add("C1_consistency", proto, "read_p50_ms", percentile(lat, 50), "ms", proto)
        add("C1_consistency", proto, "remote_calls_total", sum(s["remote_calls"] for s in st.values()), "count", proto)
        add("C1_consistency", proto, "invalidations_sent", sum(s["invalidations_sent"] for s in st.values()), "count", proto)
    # C2 read ratio sweep ---------------------------------------------------------------------------------
    keys = [f"dsm.p{i % 8}.k{i}" for i in range(20)]
    for proto in ("nocache", "lease", "invalidate"):
        for rr in (0.5, 0.9, 0.99):
            setproto(proto, 2.0)
            for k in keys:
                cl.call("NODE-3", "Dsm.write", k, 0)
            cl.all("Dsm.stats", True)
            rng = [random.Random(100 + i) for i in range(len(nodes))]

            def op(i, j):
                k = keys[rng[i].randrange(len(keys))]
                if rng[i].random() < rr:
                    cl.call(nodes[i], "Dsm.read", k)
                else:
                    cl.call(nodes[i], "Dsm.write", k, j)
            r = run_clients(len(nodes), op, args.window, warmup=0.3)
            st = cl.all("Dsm.stats", False)
            reads = sum(s["reads"] for s in st.values())
            hits = sum(s["hits"] for s in st.values())
            ser = f"{proto}"
            add("C2_read_ratio", f"{proto}_read={int(rr * 100)}", "ops_per_s", r["ops_per_s"], "ops/s", ser, int(rr * 100))
            add("C2_read_ratio", f"{proto}_read={int(rr * 100)}", "mean_ms", r["mean"], "ms", ser, int(rr * 100))
            add("C2_read_ratio", f"{proto}_read={int(rr * 100)}", "p95_ms", r["p95"], "ms", ser, int(rr * 100))
            add("C2_read_ratio", f"{proto}_read={int(rr * 100)}", "messages_per_op", sum(s["remote_calls"] for s in st.values()) / max(1, r["ops"]), "msg/op", ser, int(rr * 100))
            add("C2_read_ratio", f"{proto}_read={int(rr * 100)}", "hit_ratio", hits / reads if reads else 0.0, "ratio", ser, int(rr * 100))
    # C3 synchronisation: lost update ----------------------------------------------------------------------
    setproto("invalidate", 2.0)
    per = args.increments
    for mode in ("naive_read_modify_write", "compare_and_swap", "fetch_add"):
        ckey = "dsm.p6.counter." + mode
        cl.call("NODE-3", "Dsm.write", ckey, 0)
        retries = [0] * len(nodes)

        def worker(i):
            n = nodes[i]
            for _ in range(per):
                if mode == "naive_read_modify_write":
                    v = cl.call(n, "Dsm.read", ckey)["value"]
                    cl.call(n, "Dsm.write", ckey, v + 1)
                elif mode == "compare_and_swap":
                    while True:
                        r = cl.call(n, "Dsm.read", ckey)
                        res = cl.call(n, "Dsm.cas", ckey, r["version"], r["value"] + 1)
                        if res["ok"]:
                            break
                        retries[i] += 1
                else:
                    cl.call(n, "Dsm.fetch_add", ckey, 1)
        t0 = time.perf_counter()
        ts = [threading.Thread(target=worker, args=(i,)) for i in range(len(nodes))]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        dt = time.perf_counter() - t0
        final = cl.call("NODE-3", "Dsm.read", ckey)["value"]
        expected = per * len(nodes)
        add("C3_synchronisation", mode, "expected", expected, "count", mode)
        add("C3_synchronisation", mode, "final", final, "count", mode)
        add("C3_synchronisation", mode, "lost_updates", expected - final, "count", mode)
        add("C3_synchronisation", mode, "retries", sum(retries), "count", mode)
        add("C3_synchronisation", mode, "seconds", dt, "s", mode)
    # C4 fault tolerance ------------------------------------------------------------------------------------
    setproto("invalidate", args.lease)
    fkey = "dsm.p0.fault.x"                         # dsm.p0 -> NODE-3
    cl.call("NODE-4", "Dsm.write", fkey, "v1")
    cl.call("NODE-6", "Dsm.read", fkey)             # NODE-6 now holds a leased copy
    cl.fault("NODE-6", "drop", duration_s=args.lease + 3)
    time.sleep(0.2)
    t0 = time.time()
    cl.call("NODE-4", "Dsm.write", fkey, "v2")
    wait = time.time() - t0
    add("C4_fault_tolerance", "unreachable_holder", "write_latency_s", wait, "s", "unreachable_holder")
    add("C4_fault_tolerance", "unreachable_holder", "lease_s", args.lease, "s", "unreachable_holder")
    cl.clear_faults()
    time.sleep(0.3)
    got = cl.call("NODE-6", "Dsm.read", fkey)
    add("C4_fault_tolerance", "unreachable_holder", "reader_sees_new_value_after_heal", got["value"] == "v2", "bool", "unreachable_holder")
    # home crash and restart
    cl.call("NODE-4", "Dsm.write", fkey, "v3")
    pre = cl.call("NODE-4", "Dsm.read", fkey)
    cl.call("NODE-3", "Edge.stats", False)
    cl.fault("NODE-3", "crash")
    t_crash = time.time()
    back = None
    while time.time() - t_crash < 20:
        time.sleep(0.3)
        try:
            cl.rpc["NODE-3"].call("System.ping")
            back = time.time() - t_crash
            break
        except Exception:
            pass
    r = cl.call("NODE-3", "Dsm.read", fkey)              # reads are allowed immediately: the data is durable
    add("C4_fault_tolerance", "home_restart", "restart_s", back if back else -1.0, "s", "home_restart")
    add("C4_fault_tolerance", "home_restart", "value_and_version_survived", r["value"] == "v3" and r["version"] == pre["version"], "bool", "home_restart")
    t0 = time.time()                                     # a write at once: the restarted home must wait out one lease
    cl.call("NODE-4", "Dsm.write", fkey, "v4")
    add("C4_fault_tolerance", "home_restart", "first_write_after_restart_s", time.time() - t0, "s", "home_restart")
    cnt = cl.call("NODE-4", "Dsm.fetch_add", "dsm.p0.fault.counter", 1)           # a counter was never leased: no wait
    t0 = time.time()
    cl.call("NODE-4", "Dsm.fetch_add", "dsm.p0.fault.counter", 1)
    add("C4_fault_tolerance", "home_restart", "counter_write_after_restart_s", time.time() - t0, "s", "home_restart")
    add("C4_fault_tolerance", "home_restart", "lease_s", args.lease, "s", "home_restart")
    setproto("invalidate", 2.0)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--parts", default="A,B,C")
    p.add_argument("--calls", type=int, default=300)
    p.add_argument("--window", type=float, default=1.5)
    p.add_argument("--semantic-calls", type=int, default=300)
    p.add_argument("--writes", type=int, default=25)
    p.add_argument("--write-gap", type=float, default=0.12)
    p.add_argument("--lease", type=float, default=0.6)
    p.add_argument("--increments", type=int, default=60)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--tag", default="", help="suffix for the result file names, so parts can be run (and re-run) separately")
    p.add_argument("--quick", action="store_true")
    args = p.parse_args()
    if args.quick:
        args.calls, args.window, args.semantic_calls, args.writes, args.increments = 120, 0.8, 150, 12, 30
    random.seed(args.seed)
    parts = [x.strip().upper() for x in args.parts.split(",")]
    print("=" * 78 + "\nWEEK 11 - RPC AND DISTRIBUTED SHARED STATE\n" + "=" * 78)
    if "A" in parts or "B" in parts:
        proc, info = start_bench_server()
        try:
            if "A" in parts:
                part_a(args, info, info["pid"])
            if "B" in parts:
                part_b(args, info, info["pid"])
        finally:
            proc.terminate()
    if "C" in parts:
        part_c(args)
    os.makedirs(RESULTS_DIR, exist_ok=True)
    finish("week11" + args.tag, RESULTS_DIR, args)


if __name__ == "__main__":
    main()
