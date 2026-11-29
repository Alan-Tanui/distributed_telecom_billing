# Reproducibility (assignment brief, section 9)

A second researcher must be able to repeat every reported experiment. This file lists everything the brief asks for.
Fill in the **bold** fields for your own machine before you submit; the *reference run* column is what the provided results used.

## 1. Environment

| Item | Reference run (`results/reference_run_week11_12/`) | Your machine |
|---|---|---|
| Hardware | 1 vCPU, ~4 GB RAM, SSD-backed container (see `week12_experiment_summary.json` -> `environment`) | **CPU model, cores, RAM, disk** |
| Operating system | Linux (Ubuntu 24 container) | **OS and version** |
| Python | 3.12 (code is tested on 3.11 and 3.12) | **`python --version`** |
| Third-party packages | none for Weeks 11-12 (standard library only); `requirements.txt` lists the earlier weeks | **`pip freeze`** |
| Containers | not used for the reference run (processes started by `launcher.py`); `docker-compose.yml` provides the same topology | **Docker version, if used** |
| Network | loopback `127.0.0.1`; DFS bandwidth and latency **emulated** by `common/netem.py` | same, or the real LAN you used |
| Clock | one clock (all processes on one host); leases assume bounded drift | **state it** |

## 2. Topology

```
experiment process (load generator, 1 process, N threads)
   |  RPC (persistent, adaptive codec)   or   legacy JSON line protocol (baseline)
   v
NODE-3  NODE-4  (zone-A)     NODE-5  NODE-6  (zone-B)        ports 5003-5006 (legacy)  6003-6006 (RPC)
   each: EdgeService + DsmNode + DataNode + RPC server
NAMENODE :5031     NODE-2 :5002 (gateway, 2PC, process manager, failure detector)
LEDGER-1 :5007  LEDGER-2 :5008     NS-CENTRAL :5021  NS-ROOT :5022  NS-ACCT :5023  NS-SVC :5024
```

## 3. Software configuration (defaults in `common/config.py`)

| Parameter | Value | Environment variable |
|---|---|---|
| Rating nodes | NODE-3..6 | `ACTIVE_RATING_NODES` |
| Service slots per node | 1 | `NODE_SERVICE_SLOTS` |
| DSM partitions / protocol / lease / cache | 8 / `invalidate` / 2.0 s / 1024 | `DSM_PARTITIONS`, `DSM_PROTOCOL`, `DSM_LEASE_S`, `DSM_CACHE_CAPACITY` |
| DFS block size / replication / placement / repair | 256 KB / 2 / `zone_aware` / `detector` | `DFS_BLOCK_SIZE`, `DFS_REPLICATION`, `DFS_PLACEMENT`, `DFS_REPAIR_MODE` |
| CDRs per file | 100 | `CDR_BATCH_SIZE` |
| Failure detector | probe 0.5 s, timeout 0.5 s, 3 misses | `FT_PROBE_INTERVAL`, `FT_PROBE_TIMEOUT`, `FT_MISS_THRESHOLD` |
| Baseline repair | `report`, dead after 5 s, repair every 1 s | set by `NN_REPAIR` in the experiment |
| Proposed repair | `detector`, repair every 0.5 s | set by `NN_REPAIR` in the experiment |
| Experiment-time switches | transport, DSM protocol, lease, cache size, DFS write mode, placement, repair mode, link bandwidth, batch size | `Edge.configure`, `NameNode.configure` (see `apply()` in `week12_capstone.py`) |

## 4. Workload and random seeds

| Item | Value |
|---|---|
| Events | per user thread `random.Random(seed*1000 + i)`; customer from 200 ids, service in {voice, sms, data}, usage 1-9, quota update on 20 % of events |
| Seed | `--seed 42` (default), user seed = `1` in `run_pipeline` |
| Service time | 2 ms per event (`work_ms`) unless a sweep changes it |
| Tariff updates | the voice tariff is rewritten every 1.0 s by an operator thread |
| Customer plans | 200 plans, discount drawn from `Random(7)` |
| DFS test data | `Random(1)`, `Random(3)`; corruption test uses `os.urandom` (content irrelevant to the result) |
| Chaos in semantics test | server RNG seeded 0; drop-request 10 %, drop-reply 20 % |
| Not seeded | thread scheduling and OS timing: repeat each experiment (the scripts take `--repeats`/windows) and report spread, not one run |

## 5. Network and experiment parameters

| Experiment | Parameters (full run) | `--quick` run |
|---|---|---|
| A (transport) | 300 calls per point; payload 64 B / 1 KB / 16 KB / 128 KB; 1.5 s windows; 1-16 clients | 120 calls, 0.8 s windows |
| B (semantics) | 300 increments, 10 % request loss, 20 % reply loss, 5 retries | 150 |
| C (DSM) | lease 0.6 s; writer period 0.12 s; 25 writes; 4 client threads; read ratios 50/90/99 % | 12 writes |
| D1 | link 40 Mbps, file 2 MB, blocks 256 KB | 1 MB |
| D2 | 30 files x 150 KB, outage 10 s on NODE-3 and NODE-4 (`drop` fault) | 16 files, 8 s |
| D3 | 8 users, 6 s, 2 ms service time, 100 CDRs per file | 6 users, 3 s |
| D4 | fault at 2.5 s of an 11 s run; zone drop 4 s; node crash; NameNode crash | 8 s run |
| D5 | 3.5 s per point; one factor varied at a time | 2 s, two levels |

## 6. Procedure (exact commands)

```bash
python -m unittest discover -s tests          # 104 tests, no cluster needed
python launcher.py                            # terminal 1: all processes (wait ~10 s)
python experiments/week11_rpc_dsm.py          # terminal 2: ~6 min    (add --quick for ~2 min)
python experiments/week12_capstone.py         # terminal 2: ~15 min   (add --quick for ~5 min)
python analytics/rpc_dfs_analytics.py results results/spark_analytics   # tables and charts-ready CSVs
```

* Do not run anything else heavy on the machine during an experiment; with one CPU the load generator and every node compete.
* Restart `launcher.py` between the Week 11 and Week 12 runs, or at least run `NameNode.reset` (the scripts do this themselves).
* `Edge.configure` settings survive a node restart (`data/edge_config_<node>.json`); delete `data/` for a clean start.
* The experiment writes `results/week11_*.csv|json` and `results/week12_*.csv|json`; the JSON carries the environment and arguments.

## 7. What can legitimately differ

Absolute throughput and latency depend on the CPU. The **directions and ratios** should reproduce: persistent connection faster than
connection per call; binary much faster than JSON for bytes but slower for small messages; at-least-once over-counts, at-most-once is
exact; `invalidate` shows zero stale reads, `lease` some; naive read-modify-write loses updates; pipeline faster than fan-out at
R >= 2; zone-aware keeps every file readable during a zone outage and random placement does not; detector-driven repair faster than
report-driven; zero lost CDRs in every failure scenario.
