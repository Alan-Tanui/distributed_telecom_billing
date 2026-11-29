# Weeks 11 and 12 - Design: RPC, Distributed Shared State, Distributed File System, Telecom Capstone

Project: **Distributed Telecom Billing** (Theme 6: usage rating, billing, accounts, fault management).
This document continues `WEEK9_10_DESIGN.md`. Nothing from Weeks 1-10 was replaced: the system is
S10 -> S11 -> S12, one system that gets more capable.

```
S10  logical resources (accounts, services, processes) found by name, moved and replicated transparently
S11  + a real RPC layer (stubs, skeletons, call semantics, REST)        + distributed shared state (DSM)
S12  + a distributed file system for CDRs                                + an integrated edge pipeline, evaluated
         against a baseline under realistic constraints
```

---------------------------------------------------------------------------------------------------

## 1. Where the new pieces sit

```
 Users / devices            load generators (experiments/week12_capstone.py, billing API)
        |  legacy JSON message  (baseline)   |   RPC Edge.rate_event  (proposed)
        v
 EDGE   NODE-3 .. NODE-6     rating nodes, now also:   EdgeService  (tariff -> charge -> quota -> WAL)
        |                                               DsmNode      (shared state, cached on the edge)
        |                                               DataNode     (block store, emulated link)
        |                                               RPC server   (legacy port + 1000)
        v
 CORE   NODE-2  (gateway, 2PC coordinator, process manager, failure detector)
        LEDGER-1/2, NS-CENTRAL/ROOT/ACCT/SVC (naming)      NAMENODE (file-system metadata)
        v
 CLOUD / STORAGE   CDR files in the DFS: blocks replicated across zone-A (NODE-3,4) and zone-B (NODE-5,6)
```

Section 10 of the brief asks for *Users -> Edge -> Processing -> Coordination -> Transactions/State -> Core -> Storage ->
Monitoring*. The mapping is: edge layer = rating nodes; processing = `EdgeService`; coordination and consensus = bully election
and failure detector (Weeks 4, 7); transaction and state management = 2PC ledger (Week 5) + DSM (Week 11); telecom core = NODE-2 +
ledgers + name servers; distributed storage = the DFS; monitoring = `results/*.csv`, Power BI, the detector event logs.

Data nodes share machines with edge nodes. In a real deployment the storage tier would be separate ("cloud"); co-location keeps
the experiment on one laptop and is stated as a limitation (section 9).

---------------------------------------------------------------------------------------------------

## 2. Week 11 - RPC

### 2.1 Architecture (`rpc/`)

```
 application --> Client stub --> RpcClient --TCP frame--> RpcServer --> Server stub (skeleton) --> implementation
   stub.rate("voice", 12)      marshal args       [codec id | length | payload]        unmarshal, check arity
```

| File | Role |
|---|---|
| `rpc/interface.py` | `Interface(name, {method: params})` is the IDL. `make_stub` builds the client object (argument checking, keyword args); `make_skeleton` builds the server dispatch table. Client and server share only the interface. |
| `rpc/codec.py` | two codecs: `json` and a compact tagged `bin` (varint integers, raw bytes); `auto` picks per message. |
| `rpc/framing.py` | `[codec 1B][length 4B][payload]` frames over TCP, `TCP_NODELAY`. |
| `rpc/server.py` | threaded server, persistent connections, **batch** frames, **call semantics**, fault hook, link emulation, statistics. |
| `rpc/client.py` | `per_call` (new connection per call = the Weeks 1-10 behaviour) or `persistent` (pool); timeouts, retries with the *same* call id; dead pooled connections are replaced transparently. |
| `rpc/rest.py` | the same services over HTTP/1.1 (`POST /rpc/<Service>/<method>`), keep-alive on or off. |
| `rpc/peers.py` | `PeerTransport`: the transport used between nodes; switchable at run time (`rpc` vs `legacy`). |
| `rpc/bench_server.py` | stand-alone server offering RPC, REST and the legacy line protocol on identical operations (fair comparison). |

gRPC was not used: it is not in `requirements.txt`, and the sandbox/lab machines may have no network. The stub/skeleton structure
(interface -> generated stub -> framing -> skeleton) is the part gRPC would generate; REST is the second interface the brief allows.

### 2.2 Wire format

```
request  {"i": call id, "c": client id, "m": "Service.method", "a": [args], "s": "alo" | "amo"}
reply    {"i": call id, "r": result}        or        {"i": call id, "e": [type, message]}
batch    {"batch": [request, ...]}  ->  {"batch": [reply, ...]}
```

### 2.3 Call semantics

| Semantics | Mechanism | After a lost request | After a lost reply |
|---|---|---|---|
| maybe | no retry | call missing | call executed, caller sees an error |
| at-least-once (`alo`) | client retries, server executes every copy | executed once | executed **twice** |
| at-most-once (`amo`) | server remembers `(client id, call id) -> reply` (bounded TTL table) | executed once | executed once, stored reply returned |
| at-least-once + idempotent operation | application deduplicates by operation id (Weeks 5, 9) | executed once | executed once |

The DSM uses `amo` (a duplicated `fetch_add` would be a bug); DFS block calls use `alo` because they are idempotent and their
replies are large (the at-most-once table must not hold megabytes).

### 2.4 Encoding policy (evidence-driven)

Experiment A4 showed the pure-Python binary codec is *slower* than CPython's C `json` for structured messages but ~50x faster for
bulk bytes, which JSON must base64 (+33 % size). So the **adaptive codec** sends JSON for ordinary messages and binary whenever a
message carries bytes; the server answers a JSON request in binary if the reply contains bytes (`get_block`).

---------------------------------------------------------------------------------------------------

## 3. Week 11 - Distributed shared state (`dsm/`)

An object store with **one home per object**, found through the naming service (Week 10) by longest prefix: the record
`dsm.p3 -> NODE-5` makes NODE-5 the home of `dsm.p3.tariff.voice`. The home serialises the writes of its keys, so each object has
one total order of versions. Applications on any node call `read / write / fetch_add / cas` on their local `DsmNode`.

| Protocol | Read | Write | Guarantee |
|---|---|---|---|
| `nocache` | always the home | at the home | always fresh; most messages |
| `lease` | cached copy valid for `lease_s` | at the home, nothing invalidated | stale for at most `lease_s` |
| `invalidate` | cached copy (lease) | home invalidates every holder, then commits | **no stale read after a write completes** (per-object linearizable) |

How `invalidate` stays correct and available:

* **Leases** bound the cost of a failed holder: if an invalidation cannot be delivered, the write waits for that holder's remaining
  lease and then commits (`lease_waits`). Without leases one dead node would block every writer.
* **A restarted home** forgot its copy set, so it refuses writes for one lease period; its objects, versions, protocol and lease
  are persisted (SQLite) and restored.
* **Overtaking invalidation:** an invalidation that arrives before the reply of a read in flight leaves a *tombstone*; the late
  reply is then not cached.
* **Clock skew:** a holder computes expiry from the time it *sent* the request, shortened by a 50 ms margin.
* **Counters are not cached:** `fetch_add` and `cas` hand out no lease; otherwise a write-hot key accumulates holders and every
  write waits for a failed one (found in experiment D4, see the engineering log).
* **Synchronisation:** `fetch_add` and `cas` are executed atomically at the home; a read-then-write loses updates (experiment C3).

---------------------------------------------------------------------------------------------------

## 4. Week 12 - Distributed file system (`dfs/`)

HDFS-style, small enough to read in an afternoon:

| Component | Where | Responsibility |
|---|---|---|
| **NameNode** (`dfs/namenode.py`, process `NAMENODE`, port 5031) | one process | namespace `path -> blocks (id, length, sha-256)` in SQLite; replica locations are *volatile* and rebuilt from block reports; placement; repair; `fsck` |
| **DataNode** (`dfs/datanode.py`) | inside every rating node | block files with checksum; checksum re-verified on every read; pipeline forwarding; `copy_block` for repair |
| **Client** (`dfs/client.py`) | any node / program | create, write (block pipeline or fan-out), read with replica fail-over and checksum check, list, delete; **idempotent** create of identical content |

*Write path:* `create` -> for each block `add_block` (NameNode chooses targets) -> `put_block` to the first target, which forwards
along the **pipeline** -> `complete` (blocks that were allocated but never stored are dropped from the file).
*Read path:* `get_locations` -> `get_block` from the first reachable replica; a corrupt copy is reported, deleted and re-created.

**Placement policies** (`dfs/placement.py`): `random` (baseline), `least_used`, `zone_aware` (writer-local first replica, other
replicas in zones not yet used). Zones are failure domains: zone-A = NODE-3, NODE-4; zone-B = NODE-5, NODE-6.

**Repair** has two modes, which is the second proposed improvement:

| Mode | Liveness source | Repair period | Order |
|---|---|---|---|
| `report` (baseline) | no successful block report for `dead_timeout` (5 s in the experiments) | 1 s | by block |
| `detector` (proposed) | the **Week 7 failure detector** (DOWN after 3 missed probes, ~1.5-2 s) | 0.5 s | fewest live replicas first |

The baseline timeout is a parameter. HDFS's real default (minutes) is far more conservative; 5 s is already generous to the
baseline. The experiments report sensitivity, not a claim that 5 s is the only possible setting.

`replication = 1` on a single node is the **NFS-like** reference point: simple, no copy cost, and no availability.

---------------------------------------------------------------------------------------------------

## 5. Week 12 - The integrated edge pipeline (`capstone/`)

For every usage event the edge node does, in order:

1. read the **tariff** and the customer's **plan** (discount) from the DSM (cached on the edge)  - Week 11
2. compute the charge on the node's emulated service capacity                                    - Week 8
3. optionally add the usage to the customer's **quota** counter (`fetch_add`)                     - Week 11
4. append the **CDR** to a local **write-ahead log** and answer the client                         - durability
5. in the background, when 100 CDRs are complete, write them as a file `/cdr/<node>/<incarnation>-<seq>.cdr` into the DFS and
   delete the log segment

Properties and why:

* **Never lose an acknowledged CDR.** The client is answered after step 4. A crash loses nothing: on restart every leftover log
  segment is flushed again; file names are unique per (node incarnation, segment) and the DFS create is idempotent, so a replay
  cannot duplicate or overwrite a file.
* **DFS and NameNode outages do not stop rating.** The flusher keeps the segment and retries.
* **Graceful degradation.** If the shared state is unreachable (home down and no valid copy) the edge rates with the built-in default
  tariff and no discount and stamps the CDR `tv = 0`. Availability is chosen over freshness, and the CDR says so.
* **At-least-once rating.** A client that times out fails over to another edge; if the first edge still finished, the event appears
  twice. The **invoice job** (`capstone/invoice.py`) reads the CDR files back from the DFS and counts each event id once.
* The 2PC billing transaction of Week 5 is untouched; it settles accounts. The capstone measures the usage-to-storage path.

---------------------------------------------------------------------------------------------------

## 6. Baseline against proposed

| Aspect | Baseline (what Weeks 1-10 effectively did) | Proposed |
|---|---|---|
| Messages | JSON text, one TCP connection per message | persistent connections, adaptive codec, batching available |
| Shared state | no caching: every tariff/plan read goes to its home | lease-protected invalidation caching |
| Storage placement | random | zone-aware |
| Replication write | client fan-out | replication pipeline |
| Re-replication | after a report timeout | driven by the failure detector, worst blocks first |

`CONFIGS` in `experiments/week12_capstone.py` also defines two intermediate points (`P1_rpc`, `P2_rpc_dsm`) so each improvement is
measured on its own (ablation). The thesis is **not** "everything proposed is better in everything": the ablation is expected to show
that the transport and caching changes move steady-state latency and CPU, while the storage design changes behaviour under failure.

---------------------------------------------------------------------------------------------------

## 7. Emulating constraints on one machine

Loopback has unlimited bandwidth and no latency, and the machine has one CPU. Three controlled substitutes (all documented as
models, not measurements of real links):

| Constraint | How it is varied |
|---|---|
| Network bandwidth / latency | `common/netem.py` `LinkEmulator`: a shared, serialising link with bandwidth, delay and jitter, applied to DFS block transfers (data node ingress/egress and the client uplink) |
| CPU capacity | `NODE_SERVICE_SLOTS` and a per-event service time (`work_ms`), Week 8 |
| Memory | DSM cache capacity (entries); process RSS is measured from `/proc` |
| Failure rate | Week 7 fault injector: `drop` with probability *p* on every node's legacy **and** RPC port |
| Nodes | the number of edge nodes that receive traffic (1-4) |

---------------------------------------------------------------------------------------------------

## 8. Requirement map (brief, sections 4.11, 4.12, 5, 6)

| Requirement | Where |
|---|---|
| RPC: Client -> Client Stub -> Network -> Server Stub -> Server | `rpc/interface.py`, `rpc/client.py`, `rpc/server.py` |
| Client-server messaging, gRPC/REST | `rpc/` (REST: `rpc/rest.py`; gRPC discussed, not used) |
| Distributed shared memory / state | `dsm/` |
| Communication latency, throughput, message overhead | experiment A1-A5 |
| Consistency, synchronisation overhead | experiment C1-C4 |
| Distributed processing / architecture / algorithms / transactions / concurrency / fault tolerance / naming / process mgmt | Weeks 2-10, reused: edge pipeline uses the naming service (`dsm.p*`), the failure detector (NameNode), fault injection (D4), the Week 8 capacity model |
| Distributed storage (HDFS/NFS-like) | `dfs/`; NFS-like = replication 1 |
| Containerised services, edge, core, cloud | `docker-compose.yml`, topology in section 1 |
| Vary nodes, users, bandwidth, CPU, memory, network load, failure rate, request rate, data volume | experiment D5 |
| Measure latency, throughput, jitter, CPU, memory, bandwidth, availability, MTTR, failure rate, consistency, scalability, coordination overhead | D3/D4/D5, C1-C3 |
| Baseline against proposed, at least one improvement | section 6; D3 ablation |
| Failure -> detection -> recovery -> service restoration | D4, `ASSIGNMENT3_WEEK11_12_STEP_BY_STEP.md` section 5 |
| Failure-driven engineering log | `logs/week11_engineering_log.md`, `logs/week12_engineering_log.md` |
| Reproducibility | `REPRODUCIBILITY.md` |
| 30-section report, paper, defence | `FINAL_TECHNICAL_REPORT_OUTLINE.md`, `RESEARCH_PAPER_OUTLINE.md`, `DEFENSE_GUIDE.md` |

---------------------------------------------------------------------------------------------------

## 9. Limitations (state these in the report)

1. One machine, one CPU: throughput numbers include the load generator and every node competing for the same core; absolute values
   are not telecom-grade, **relative** comparisons are the evidence. Concurrency curves flatten for that reason.
2. Bandwidth and latency are emulated for DFS block traffic only; control messages travel over loopback.
3. The NameNode is a single process. Its crash stops file creation and lookup (rating continues; CDRs wait in the WAL); the
   namespace survives a restart. There is no standby NameNode.
4. The at-most-once table is volatile: a server restart forgets it, so exactly-once is not guaranteed across a server crash.
5. Leases assume bounded clock drift between nodes; here all nodes share one clock.
6. The WAL is flushed to the OS but not `fsync`ed by default (a process crash is covered, a power loss is not); `wal_fsync=true`
   trades latency for that.
7. DataNodes are co-located with edge nodes and the DFS has no rebalancing, snapshots or erasure coding.
8. Block size is 256 KB (HDFS: 128 MB) so experiments finish quickly; small-file overhead is therefore understated.
9. Duplicates from client fail-over are removed at invoice time, not prevented at rating time.
