"""Week 12: distributed file system and the telecom capstone.

Part D1  DFS data path   write/read throughput against replication, write mode (pipeline | fan-out) and emulated
                         bandwidth; data volume; checksum corruption and self-healing.
Part D2  Zone outage     placement (random | zone-aware) x repair (report-driven | detector-driven) x replication
                         (1 = NFS-like single copy): data availability during the outage and time to full replication.
Part D3  Capstone        the integrated billing pipeline, BASELINE against PROPOSED, with the contribution added one
                         step at a time (ablation):  baseline -> +RPC transport -> +DSM invalidation -> +DFS design.
Part D4  Failures        zone drop (communication), node crash, NameNode crash: failure -> detection -> recovery ->
                         service restoration; availability, MTTR, lost and duplicated CDRs.
Part D5  Sensitivity     one factor at a time: users, request rate, edge nodes in service, bandwidth, CPU capacity
                         (service time), memory (DSM cache), failure (message-loss) rate, data volume.

Baseline system   legacy JSON message per connection (Weeks 1-10) | no state caching | random placement, fan-out writes
                  | repair only after a block-report timeout
Proposed system   persistent adaptive RPC | lease-protected invalidation caching of shared state | zone-aware placement,
                  pipeline replication, repair driven by the Week 7 failure detector

Hypotheses
  H12-1  A replication pipeline writes faster than client fan-out once the client link is the bottleneck, and the gap
         grows with the replication factor.
  H12-2  Zone-aware placement keeps every block readable during a whole-zone outage; random placement and a single
         copy do not.
  H12-3  Detector-driven repair restores the replication factor several times faster than report-timeout repair.
  H12-4  Checksums turn silent corruption into a read that still succeeds, and the bad replica is re-created.
  H12-5  Each proposed component lowers end-to-end latency or messages (ablation), and the full system has the best
         latency and throughput of the four configurations without losing or corrupting a CDR.
  H12-6  Neither system loses an acknowledged CDR (write-ahead log), and with client fail-over both mask a zone drop, a node
         crash and a NameNode crash at the service level. The proposed system must not PAY for its stronger consistency in
         availability. (First measurement refuted the stronger form "proposed is more available": 87-96 % against 100 %; the
         causes - a read stuck behind a write waiting for a dead holder's lease, and a restart quiet period applied to
         counters - were fixed; see logs/week12_engineering_log.md.) Fail-over after a lost reply can duplicate an event
         (at-least-once); the invoice job removes duplicates.
  H12-7  The proposed advantage persists across users, rates, bandwidths, CPU capacity, cache sizes and failure rates;
         it narrows when the cache is too small for the working set.

Needs the running system (launcher.py).     python experiments/week12_capstone.py [--quick] [--parts D1,D2,D3,D4,D5]
"""
import argparse
import json
import os
import random
import sys
import threading
import time

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from capstone.cluster import Cluster
from capstone.edge import plan_key, tariff_key
from capstone.invoice import run_invoice
from common.communication import send_json
from common.config import DSM_PARTITIONS, RATING_NODES, RESULTS_DIR
from common.netem import LinkEmulator
from dfs.client import DfsClient
from experiments.exp_util import (DETAIL, add, cpu_seconds, finish, jitter_ms, percentile, rss_mb)
from experiments.ft_metrics import availability, bucketize, mttr

CONFIGS = {
    "baseline":   dict(client_path="legacy", transport="legacy", dsm_protocol="nocache", dfs_mode="fanout",
                       placement="random", repair_mode="report"),
    "P1_rpc":     dict(client_path="rpc", transport="rpc", dsm_protocol="nocache", dfs_mode="fanout",
                       placement="random", repair_mode="report"),
    "P2_rpc_dsm": dict(client_path="rpc", transport="rpc", dsm_protocol="invalidate", dfs_mode="fanout",
                       placement="random", repair_mode="report"),
    "proposed":   dict(client_path="rpc", transport="rpc", dsm_protocol="invalidate", dfs_mode="pipeline",
                       placement="zone_aware", repair_mode="detector"),
}
NN_REPAIR = {"report": dict(dead_timeout=5.0, repair_interval=1.0), "detector": dict(dead_timeout=5.0, repair_interval=0.5)}
ZONE_A = ["NODE-3", "NODE-4"]
SERVICES = {"voice": 0.5, "sms": 1.0, "data": 2.0}
CUSTOMERS = [f"C{i:05d}" for i in range(200)]
_RUN = [0]


# ------------------------------------------------------------------------------ cluster configuration
def apply(cl, cfg, link_mbps=None, batch=100, cache=1024, lease=2.0, replication=2, latency_ms=0.0):
    cl.configure(transport=cfg["transport"], dsm_protocol=cfg["dsm_protocol"], lease_s=lease, cache_capacity=cache,
                 dfs_mode=cfg["dfs_mode"], batch_size=batch, link_mbps=link_mbps or 0, link_latency_ms=latency_ms)
    cl.nn_call("configure", {"placement": cfg["placement"], "repair_mode": cfg["repair_mode"], "replication": replication,
                             **NN_REPAIR[cfg["repair_mode"]]})


def seed_state(cl):
    for svc, rate in SERVICES.items():
        cl.call(cl.nodes[0], "Dsm.write", tariff_key(svc, DSM_PARTITIONS), {"rate": rate})
    rng = random.Random(7)
    for c in CUSTOMERS:
        cl.call(cl.nodes[rng.randrange(len(cl.nodes))], "Dsm.write", plan_key(c, DSM_PARTITIONS),
                {"discount": rng.choice([0.0, 0.1, 0.2])})


class NNHandle:
    def __init__(self, cl):
        self.cl = cl

    def call(self, method, *args):
        return self.cl.nn.call(method, *args)


def dfs_client(cl, mode="pipeline", link_mbps=None, block=256 * 1024):
    link = LinkEmulator(link_mbps) if link_mbps else None
    return DfsClient(NNHandle(cl), lambda node, m, *a: cl.rpc[node].call(m, *a), node_id=None, write_mode=mode,
                     block_size=block, link=link)


def wait_healthy(cl, timeout=20.0):
    end = time.time() + timeout
    while time.time() < end:
        f = cl.nn_call("fsck")
        if f["under_replicated"] == 0 and f["missing"] == 0 and f["over_replicated"] == 0:
            return True
        time.sleep(0.25)
    return False


# ------------------------------------------------------------------------------ D1 data path
def part_d1(cl, args):
    print("\n[D1] DFS data path")
    base = CONFIGS["proposed"]
    apply(cl, base, link_mbps=args.bandwidth)
    size = args.file_mb * 1024 * 1024
    rng = random.Random(1)
    data = bytes(rng.getrandbits(8) for _ in range(4096)) * (size // 4096)
    for R in (1, 2, 3):
        for mode in ("pipeline", "fanout"):
            cl.nn_call("reset")
            cl.nn_call("configure", {"placement": "zone_aware", "replication": R})
            c = dfs_client(cl, mode, args.bandwidth)
            t0 = time.perf_counter()
            c.write_file(f"/bench/{mode}-{R}.bin", data, replication=R)
            tw = time.perf_counter() - t0
            c2 = dfs_client(cl, mode, None)
            t0 = time.perf_counter()
            back = c2.read_file(f"/bench/{mode}-{R}.bin")
            tr = time.perf_counter() - t0
            assert back == data
            v = f"{mode}_R={R}"
            add("D1_write_mode", v, "write_MBps", args.file_mb / tw, "MB/s", mode, R)
            add("D1_write_mode", v, "read_MBps", args.file_mb / tr, "MB/s", mode, R)
            add("D1_write_mode", v, "link_Mbps", args.bandwidth, "Mbps", mode, R)
    # data volume
    cl.nn_call("reset")
    cl.nn_call("configure", {"placement": "zone_aware", "replication": 2})
    c = dfs_client(cl, "pipeline", None)
    for nbytes in [1024, 16 * 1024, 256 * 1024, 2 * 1024 * 1024] + ([] if args.quick else [8 * 1024 * 1024]):
        blob = bytes(rng.getrandbits(8) for _ in range(256)) * (nbytes // 256)
        n = 40 if nbytes <= 16 * 1024 else (10 if nbytes < 2 * 1024 * 1024 else 3)
        tw = tr = 0.0
        for i in range(n):
            t0 = time.perf_counter(); c.write_file(f"/vol/{nbytes}-{i}", blob); tw += time.perf_counter() - t0
        for i in range(n):
            t0 = time.perf_counter(); c.read_file(f"/vol/{nbytes}-{i}"); tr += time.perf_counter() - t0
        add("D1_data_volume", f"size={nbytes}", "write_ms_per_file", tw / n * 1000, "ms", "write", nbytes)
        add("D1_data_volume", f"size={nbytes}", "read_ms_per_file", tr / n * 1000, "ms", "read", nbytes)
        add("D1_data_volume", f"size={nbytes}", "write_MBps", nbytes * n / tw / 1048576, "MB/s", "write_MBps", nbytes)
    # corruption and self-healing
    cl.nn_call("reset")
    cl.nn_call("configure", {"placement": "zone_aware", "replication": 2})
    c = dfs_client(cl, "pipeline", None)
    blob = os.urandom(600 * 1024)
    c.write_file("/integrity/a.bin", blob)
    loc = cl.nn_call("get_locations", "/integrity/a.bin")
    victim = loc["blocks"][0]["nodes"][0]
    cl.call(victim, "DfsData.corrupt", loc["blocks"][0]["block_id"])
    ok = c.read_file("/integrity/a.bin") == blob
    t0 = time.time()
    healed = wait_healthy(cl, 15)
    add("D1_integrity", "corrupt_one_replica", "read_still_correct", ok, "bool", "integrity")
    add("D1_integrity", "corrupt_one_replica", "corrupt_replicas_detected", c.stats["corrupt_reads"], "count", "integrity")
    add("D1_integrity", "corrupt_one_replica", "re_replicated", healed, "bool", "integrity")
    add("D1_integrity", "corrupt_one_replica", "time_to_heal_s", time.time() - t0, "s", "integrity")


# ------------------------------------------------------------------------------ D2 zone outage
def true_state(cl, dead, R_default):
    """Ground truth from the NameNode's location map and the nodes we know are silenced."""
    unavailable_files, under_blocks, blocks = set(), 0, 0
    for f in cl.nn_call("list", "/zone/"):
        loc = cl.nn_call("get_locations", f["path"])
        for b in loc["blocks"]:
            blocks += 1
            live = [n for n in b["nodes"] if n not in dead]
            if not live:
                unavailable_files.add(f["path"])
            if len(live) < min(loc["replication"], len(cl.nodes) - len(dead)):
                under_blocks += 1
    return len(unavailable_files), under_blocks, blocks


def zone_outage(cl, placement, repair, R, args):
    cl.clear_faults()
    cfg = dict(CONFIGS["proposed"], placement=placement, repair_mode=repair)
    apply(cl, cfg, replication=R)
    cl.nn_call("reset")
    time.sleep(0.5)
    c = dfs_client(cl, "pipeline", None, block=64 * 1024)
    rng = random.Random(3)
    files = []
    for i in range(args.zone_files):
        path = f"/zone/f{i:03d}"
        c.write_file(path, rng.randbytes(150 * 1024), replication=R)
        files.append(path)
    time.sleep(1.2)                                    # let block reports settle the locations
    t0 = time.time()
    for n in ZONE_A:
        cl.fault(n, "drop", duration_s=args.outage)
    restored, samples, read_done = None, [], False
    availability_pct = None
    while time.time() - t0 < args.outage + 14:
        t = time.time() - t0
        unavail, under, blocks = true_state(cl, set(ZONE_A) if t < args.outage else set(), R)
        samples.append((round(t, 2), unavail, under))
        if not read_done and t >= 2.6:
            ok = 0
            for p in files:
                try:
                    c.read_file(p)
                    ok += 1
                except Exception:
                    pass
            availability_pct = 100.0 * ok / len(files)
            read_done = True
        if restored is None and read_done and unavail == 0 and under == 0:
            restored = t
        if restored is not None and t > args.outage + 1:
            break
        time.sleep(0.25)
    cl.clear_faults()
    v = f"{placement}/{repair}/R={R}"
    add("D2_zone_outage", v, "files_readable_during_outage_pct", availability_pct if availability_pct is not None else 0.0, "%", v, R)
    add("D2_zone_outage", v, "blocks_total", blocks, "count", v, R)
    add("D2_zone_outage", v, "time_to_full_replication_s", restored if restored is not None else -1.0, "s", v, R)
    add("D2_zone_outage", v, "restored_before_outage_end", bool(restored is not None and restored < args.outage), "bool", v, R)
    DETAIL.setdefault("zone_outage_samples", {})[v] = samples
    time.sleep(2.0)


def part_d2(cl, args):
    print("\n[D2] Zone outage: placement x repair x replication")
    for placement, repair, R in [("random", "report", 1), ("random", "report", 2), ("zone_aware", "report", 2),
                                 ("zone_aware", "detector", 2), ("random", "detector", 2)]:
        zone_outage(cl, placement, repair, R, args)
        cl.wait_ready()


# ------------------------------------------------------------------------------ D3 / D5 pipeline
def send_event(cl, cfg, node, ev):
    if cfg["client_path"] == "rpc":
        return cl.rpc[node].call("Edge.rate_event", ev["c"], ev["s"], ev["u"], ev["e"], ev["w"], ev["q"]), 0
    msg = {"type": "EDGE_RATE", "customer": ev["c"], "service": ev["s"], "usage": ev["u"], "event_id": ev["e"],
           "work_ms": ev["w"], "quota": ev["q"]}
    r = send_json(*RATING_NODES[node], msg, timeout=2.0)
    if "error" in r:
        raise RuntimeError(r["error"])
    return r, len(json.dumps(msg)) + len(json.dumps(r))


def node_pids(cl):
    """PIDs of the node processes, or {} when they run in containers: a container's PID is meaningless on the host (it may
    even name an unrelated host process), so CPU and memory are then not sampled (use `docker stats` instead)."""
    st = cl.stats()
    if any(s.get("docker") for s in st.values()):
        return {}
    pids = {n: s["pid"] for n, s in st.items()}
    pids["NAMENODE"] = cl.nn_call("status")["pid"]
    return pids


def peer_totals(cl):
    tot = {"calls": 0, "bytes": 0, "connects": 0}
    for s in cl.stats().values():
        tot["calls"] += s["peer"]["calls"]
        tot["bytes"] += s["peer"]["bytes_out"] + s["peer"]["bytes_in"]
        tot["connects"] += s["peer"]["connects"]
    return tot


def run_pipeline(cl, cfg_name, users=8, window=4.0, work_ms=2.0, quota_frac=0.2, rps=None, edges=None,
                 tariff_period=1.0, inject=None, integrity=False, seed=1):
    cfg = CONFIGS[cfg_name]
    nodes = list(edges or cl.nodes)
    _RUN[0] += 1
    run = _RUN[0]
    cl.all("Edge.stats", True)
    pids = node_pids(cl)
    p0, cpu0 = peer_totals(cl), {k: cpu_seconds(v) for k, v in pids.items()}
    gen0 = time.process_time()
    events, rows, tariff_acks, lock = [], [], [], threading.Lock()
    stop = threading.Event()
    t_start = time.perf_counter()
    wall0 = time.time()
    client_bytes = [0]

    def user(i):
        rng = random.Random(seed * 1000 + i)
        interval = (users / rps) if rps else 0.0
        nxt = time.perf_counter()
        k = 0
        while not stop.is_set():
            if interval:
                nxt += interval
                sleep = nxt - time.perf_counter()
                if sleep > 0:
                    time.sleep(sleep)
            ev = {"c": rng.choice(CUSTOMERS), "s": rng.choice(list(SERVICES)), "u": rng.randint(1, 9),
                  "e": f"r{run}-u{i}-{k}", "w": work_ms, "q": rng.random() < quota_frac}
            k += 1
            t0 = time.perf_counter()
            reply, nbytes, err = None, 0, None
            for a in range(len(nodes)):
                try:
                    reply, nbytes = send_event(cl, cfg, nodes[(i + k + a) % len(nodes)], ev)
                    break
                except Exception as exc:
                    err = exc
            t1 = time.perf_counter()
            with lock:
                client_bytes[0] += nbytes
                rows.append({"t_end_s": t1 - t_start, "ok": reply is not None, "correct": reply is not None,
                             "latency_ms": (t1 - t0) * 1000})
                if reply is not None:
                    events.append({**ev, "t0": time.time() - (t1 - t0), "tv": reply["tv"], "charge": reply["charge"],
                                   "lat": (t1 - t0) * 1000, "node": reply["node"]})

    def operator():
        n = 0
        while not stop.wait(tariff_period):
            n += 1
            try:
                r = cl.call(nodes[n % len(nodes)], "Edge.set_tariff", "voice", round(0.5 + 0.01 * n, 3))
                tariff_acks.append((time.time(), r["version"]))
            except Exception:
                pass

    threads = [threading.Thread(target=user, args=(i,)) for i in range(users)] + [threading.Thread(target=operator)]
    for t in threads:
        t.start()
    inject_s = None
    if inject:
        delay, fn = inject
        time.sleep(delay)
        inject_s = time.perf_counter() - t_start
        fn()
        time.sleep(max(0.0, window - delay))
    else:
        time.sleep(window)
    stop.set()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - t_start
    cpu1 = {k: cpu_seconds(v) for k, v in pids.items()}
    p1 = peer_totals(cl)
    m = {"elapsed": elapsed}
    ok = [r for r in rows if r["ok"]]
    lat = [e["lat"] for e in events]
    n_ok = len(ok)
    m.update(events=n_ok, errors=len(rows) - n_ok, throughput=n_ok / elapsed, p50=percentile(lat, 50), p95=percentile(lat, 95),
             p99=percentile(lat, 99), jitter=jitter_ms(lat), mean=sum(lat) / len(lat) if lat else 0.0)
    m["generator_cpu_cores"] = (time.process_time() - gen0) / elapsed
    if pids and all(cpu0.get(k) is not None and cpu1.get(k) is not None for k in pids):
        node_cpu = sum(cpu1[k] - cpu0[k] for k in pids)
        m["node_cpu_cores"] = node_cpu / elapsed
        m["node_cpu_ms_per_event"] = node_cpu * 1000 / max(1, n_ok)
        m["rss_mb_nodes"] = sum(rss_mb(p) or 0.0 for p in pids.values())
    m["bytes_per_event"] = (client_bytes[0] + (p1["bytes"] - p0["bytes"])) / max(1, n_ok)
    m["peer_messages_per_event"] = (p1["calls"] - p0["calls"]) / max(1, n_ok)
    m["tcp_connects_per_event"] = (p1["connects"] - p0["connects"]) / max(1, n_ok)
    # consistency: a voice event must not use a tariff older than one whose update had been acknowledged
    acks = sorted(tariff_acks)
    viol = chk = 0
    for e in events:
        if e["s"] != "voice":
            continue
        chk += 1
        need = max([v for t, v in acks if t < e["t0"]] or [0])
        if e["tv"] < need:
            viol += 1
    m["tariff_checked"], m["stale_tariff_events"] = chk, viol
    st = cl.stats()
    reads = sum(s["dsm"]["reads"] for s in st.values())
    m["cache_hit_ratio"] = sum(s["dsm"]["hits"] for s in st.values()) / reads if reads else 0.0
    m["tariff_fallbacks"] = sum(s["edge"]["tariff_fallbacks"] for s in st.values())
    buckets = bucketize(rows, elapsed, 0.5)
    m["availability"] = availability(buckets)
    if inject_s is not None:
        m["mttr"] = mttr(buckets, inject_s)
    # durability: drain every edge, then compare the CDR files in the DFS with what clients were told
    for n in cl.nodes:
        for _ in range(3):
            try:
                cl.rpc[n].call("Edge.drain", 20.0, _timeout=25.0)
                break
            except Exception:
                time.sleep(1.0)
    st = cl.stats()
    m["cdr_pending_after_drain"] = sum(s["edge"]["pending_records"] for s in st.values())
    m["flush_failures"] = sum(s["edge"]["flush_failures"] for s in st.values())
    m["cdr_files"] = sum(s["edge"]["flushed_files"] for s in st.values())
    if integrity:
        inv = run_invoice(dfs_client(cl, "pipeline", None), "/cdr/", f"r{run}-")
        acked = {e["e"] for e in events}
        acked_total = round(sum(e["charge"] for e in events), 6)
        m["acked_events"], m["cdr_records_in_dfs"] = len(acked), inv["records"]
        m["lost_cdrs"] = len(acked - inv["ids"])
        m["duplicate_cdrs"] = inv["duplicates"]
        m["cdrs_without_ack"] = len(inv["ids"] - acked)
        m["unreadable_cdr_files"] = inv["unreadable_files"]
        m["invoice_total"], m["acked_total"] = inv["total"], acked_total
        m["invoice_error_pct"] = round(100.0 * abs(inv["total"] - acked_total) / acked_total, 4) if acked_total else 0.0
    return m


def emit(exp, variant, series, param, m, keys=None):
    units = {"throughput": "ev/s", "p50": "ms", "p95": "ms", "p99": "ms", "jitter": "ms", "mean": "ms",
             "node_cpu_cores": "cores", "node_cpu_ms_per_event": "ms", "generator_cpu_cores": "cores",
             "rss_mb_nodes": "MB", "bytes_per_event": "B", "peer_messages_per_event": "msg",
             "tcp_connects_per_event": "conn", "cache_hit_ratio": "ratio", "availability": "ratio"}
    for k in (keys or ["throughput", "p50", "p95", "p99", "jitter", "node_cpu_ms_per_event", "bytes_per_event",
                       "peer_messages_per_event", "cache_hit_ratio", "stale_tariff_events", "errors", "availability",
                       "cdr_pending_after_drain"]):
        if k in m and m[k] is not None:
            add(exp, variant, k, m[k], units.get(k, "count"), series, param)


def part_d3(cl, args):
    print("\n[D3] Capstone: baseline against proposed (ablation)")
    for name in CONFIGS:
        apply(cl, CONFIGS[name], batch=100)
        cl.nn_call("reset")
        run_pipeline(cl, name, users=4, window=1.5)                 # warm-up (connections, caches)
        cl.nn_call("reset")
        m = run_pipeline(cl, name, users=args.users, window=args.window, integrity=True)
        emit("D3_capstone", name, name, None, m)
        for k in ("node_cpu_cores", "rss_mb_nodes", "tcp_connects_per_event", "lost_cdrs", "duplicate_cdrs", "invoice_error_pct",
                  "unreadable_cdr_files",
                  "cdrs_without_ack", "acked_events", "cdr_records_in_dfs", "cdr_files", "flush_failures",
                  "generator_cpu_cores", "p99"):
            if k in m:
                add("D3_capstone", name, k, m[k], "", name)
        DETAIL.setdefault("d3", {})[name] = {k: v for k, v in m.items()}


# ------------------------------------------------------------------------------ D4 failures
def part_d4(cl, args):
    print("\n[D4] Failure -> detection -> recovery -> service restoration")

    def zone_drop():
        for n in ZONE_A:
            cl.fault(n, "drop", duration_s=args.fault_s)

    def node_crash():
        cl.fault("NODE-5", "crash")

    def nn_crash():
        try:
            cl.nn.call("NameNode.crash")
        except Exception:
            pass

    for scenario, fn, wait in (("zone_drop", zone_drop, args.fault_s), ("node_crash", node_crash, 3.0), ("namenode_crash", nn_crash, 3.0)):
        for name in ("baseline", "proposed"):
            cl.clear_faults()
            cl.wait_ready()
            apply(cl, CONFIGS[name])
            cl.nn_call("reset")
            t0 = time.time()
            m = run_pipeline(cl, name, users=args.users, window=args.fail_window, inject=(2.5, fn), integrity=True)
            cl.clear_faults()
            cl.wait_ready(60)
            healed = wait_healthy(cl, 25)
            v = f"{scenario}/{name}"
            add("D4_failure", v, "availability", m["availability"], "ratio", name, scenario)
            add("D4_failure", v, "mttr_s", m["mttr"]["mttr_s"] if m["mttr"]["mttr_s"] is not None else -1.0, "s", name, scenario)
            add("D4_failure", v, "service_outage_s", m["mttr"]["outage_s"], "s", name, scenario)
            add("D4_failure", v, "masked_by_failover", m["mttr"]["masked"], "bool", name, scenario)
            add("D4_failure", v, "client_errors", m["errors"], "count", name, scenario)
            add("D4_failure", v, "throughput", m["throughput"], "ev/s", name, scenario)
            add("D4_failure", v, "p95", m["p95"], "ms", name, scenario)
            add("D4_failure", v, "lost_cdrs", m["lost_cdrs"], "count", name, scenario)
            add("D4_failure", v, "duplicate_cdrs", m["duplicate_cdrs"], "count", name, scenario)
            add("D4_failure", v, "invoice_error_pct_after_dedupe", m["invoice_error_pct"], "%", name, scenario)
            add("D4_failure", v, "tariff_fallbacks", m["tariff_fallbacks"], "count", name, scenario)
            add("D4_failure", v, "stale_tariff_events", m["stale_tariff_events"], "count", name, scenario)
            add("D4_failure", v, "dfs_fully_replicated_afterwards", healed, "bool", name, scenario)
            DETAIL.setdefault("d4", {})[v] = {k: val for k, val in m.items()}


# ------------------------------------------------------------------------------ D5 sensitivity
def part_d5(cl, args):
    print("\n[D5] Sensitivity: one factor at a time, baseline against proposed")
    q = args.quick
    sweeps = {
        "users": ([2, 8] if q else [2, 8, 16, 32], lambda v: dict(users=v)),
        "request_rate_per_s": ([100, 400] if q else [100, 300, 600], lambda v: dict(rps=v, users=8)),
        "edge_nodes_in_service": ([2, 4] if q else [1, 2, 3, 4], lambda v: dict(edges=cl.nodes[:v], users=4 * v)),
        "bandwidth_mbps": ([10, 200] if q else [5, 20, 100], lambda v: dict(users=8)),
        "service_time_ms": ([1, 8] if q else [1, 4, 16], lambda v: dict(work_ms=float(v), users=8)),
        "dsm_cache_entries": ([4, 256] if q else [4, 32, 256], lambda v: dict(users=8)),
        "message_loss_pct": ([0, 5] if q else [0, 2, 8], lambda v: dict(users=8)),
        "cdrs_per_file": ([20, 500] if q else [20, 100, 500], lambda v: dict(users=8)),
    }
    wanted = [x.strip() for x in args.factors.split(",") if x.strip()]
    for factor, (levels, kw) in sweeps.items():
        if wanted and factor not in wanted:
            continue
        for v in levels:
            for name in ("baseline", "proposed"):
                cl.clear_faults()
                env = {}
                if factor == "bandwidth_mbps":
                    env["link_mbps"] = v
                if factor == "dsm_cache_entries":
                    env["cache"] = v
                if factor == "cdrs_per_file":
                    env["batch"] = v
                apply(cl, CONFIGS[name], **env)
                if factor == "message_loss_pct" and v:
                    for n in cl.nodes:
                        cl.fault(n, "drop", probability=v / 100.0)
                cl.nn_call("reset")
                m = run_pipeline(cl, name, window=args.sweep_window, **kw(v))
                cl.clear_faults()
                emit(f"D5_{factor}", f"{name}_{factor}={v}", name, v, m,
                     ["throughput", "p50", "p95", "node_cpu_ms_per_event", "bytes_per_event", "cache_hit_ratio", "errors",
                      "availability", "cdr_pending_after_drain"])
    apply(cl, CONFIGS["proposed"])


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--parts", default="D1,D2,D3,D4,D5")
    p.add_argument("--users", type=int, default=8)
    p.add_argument("--window", type=float, default=6.0)
    p.add_argument("--fail-window", type=float, default=11.0)
    p.add_argument("--fault-s", type=float, default=4.0)
    p.add_argument("--sweep-window", type=float, default=3.5)
    p.add_argument("--bandwidth", type=float, default=40.0, help="emulated link Mbps for D1")
    p.add_argument("--file-mb", type=int, default=2)
    p.add_argument("--zone-files", type=int, default=30)
    p.add_argument("--outage", type=float, default=14.0)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--tag", default="", help="suffix for the result file names, so parts can be run (and re-run) separately")
    p.add_argument("--factors", default="", help="D5 only: comma-separated subset of factors (default: all)")
    p.add_argument("--quick", action="store_true")
    args = p.parse_args()
    if args.quick:
        args.window, args.fail_window, args.fault_s, args.sweep_window = 3.0, 8.0, 3.0, 2.0
        args.file_mb, args.zone_files, args.outage, args.users = 1, 16, 10.0, 6
    random.seed(args.seed)
    cl = Cluster()
    cl.wait_ready()
    cl.clear_faults()
    cl.publish_state_names()
    seed_state(cl)
    print("=" * 78 + "\nWEEK 12 - DISTRIBUTED FILE SYSTEM AND TELECOM CAPSTONE\n" + "=" * 78)
    table = {"D1": part_d1, "D2": part_d2, "D3": part_d3, "D4": part_d4, "D5": part_d5}
    for name in [x.strip().upper() for x in args.parts.split(",")]:
        table[name](cl, args)
        cl.clear_faults()
    apply(cl, CONFIGS["proposed"])
    os.makedirs(RESULTS_DIR, exist_ok=True)
    finish("week12" + args.tag, RESULTS_DIR, args)


if __name__ == "__main__":
    main()
