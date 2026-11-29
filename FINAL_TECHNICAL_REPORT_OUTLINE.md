# Final Technical Report - 30 sections (brief, section 11.3)

For every section: **what to write** and **where the material already is**. Do not paste code; cite the file. Every quantitative claim
points to a CSV row. Sections marked (W) draw mainly on the week named. The target is 25-40 pages.

| # | Section | What to write | Source material |
|---|---|---|---|
| 1 | Introduction | The telecom billing problem (usage -> rating -> CDR -> invoice), why it is distributed, one paragraph on the 12-week evolution S1..S12 | `README.md`, `WEEK11_12_DESIGN.md` s.1 |
| 2 | Problem statement | One precise paragraph: rate usage events from many devices with consistent tariffs, never lose a CDR, stay available through node/zone/NameNode failures | design s.5 |
| 3 | Research questions | RQ1 transport and encoding; RQ2 coherence of shared state; RQ3 placement and repair under correlated failure; RQ4 what each improvement contributes end to end | hypotheses in the experiment docstrings |
| 4 | System requirements | Functional (rate, store CDRs, invoice, transact money) and non-functional (latency, availability, durability, consistency) with targets | design s.5, brief s.5 |
| 5 | Literature review | RPC (Birrell and Nelson), call semantics; leases (Gray and Cheriton); Ivy/DSM coherence; GFS and HDFS; two-phase commit; failure detectors; NFS. One paragraph each, then a table: *method / what it guarantees / what this project took* | your reading list |
| 6 | Distributed system model | Processes, links (loopback + emulated), failure model (crash, omission, partition by `drop`), timing assumptions (bounded clock drift for leases), what is *not* assumed (no Byzantine behaviour beyond Week 7) | W7, W11, design s.3, s.9 |
| 7 | System architecture | The edge/core/storage diagram, deployment (processes, ports, containers), service decomposition, data flow of one event | design s.1, `docker-compose.yml` |
| 8 | Mathematical model | Latency = queueing + service + network + coordination; throughput bound by min(slots/service time, ...); availability = uptime/total; lease bound; replication probabilities (random placement puts both replicas in one zone with probability 1/3; zone-aware with probability 0); expected re-replication time | defence guide Part C, W2, W7 |
| 9 | Distributed algorithms | Bully election and clocks (W4), lease-protected invalidation, at-most-once table, pipeline replication, zone-aware placement, detector-driven repair; for each: purpose, steps, message complexity, correctness argument | `dsm/node.py`, `rpc/server.py`, `dfs/` |
| 10 | Communication architecture | Legacy line protocol, RPC frames, codecs, batching, REST, link emulation; wire format and cost per call | design s.2, experiments A1-A5 |
| 11 | Transaction management | 2PC with replicated ledger and recovery journal (W5); how the CDR path avoids 2PC and why; idempotent invoice | W5 docs, `capstone/invoice.py` |
| 12 | Concurrency management | Locks, resource-allocation graph and deadlock handling (W6); per-key serialisation at the DSM home; the flush lock; `fetch_add`/`cas` | W6, `dsm/node.py`, C3 |
| 13 | Fault model | Table of injected faults (crash, drop, omission, error, delay) and what each models; zone drop, node crash, NameNode crash scenarios | W7, D4 |
| 14 | Fault-tolerance mechanism | Failure detector, failover, replicated ledger, WAL replay, lease-bounded writes, replication and repair, checksum, graceful degradation | design s.3-5 |
| 15 | Naming architecture | Resolver strategies and results (W10); how `dsm.p*` homes and `svc.namenode` use it | W10 |
| 16 | Process management | Create-Locate-Schedule-Coordinate-Terminate (W10); the edge flusher and the NameNode repair loop as long-lived managed activities | W10 |
| 17 | RPC architecture | Interface -> stub -> frame -> skeleton, call semantics, retry and dedupe, stale-connection recovery | design s.2 |
| 18 | Distributed memory/state | DSM objects, homes, protocols, races handled, restart, synchronisation | design s.3, C1-C4 |
| 19 | Distributed storage | NameNode/DataNode/client, block pipeline, placement, repair, checksums, NFS-like reference | design s.4, D1-D2 |
| 20 | Implementation | Languages, modules, line counts, how to run, test strategy (104 unit tests, fake transports) | repository, `tests/` |
| 21 | Experimental methodology | Hypothesis -> design -> implementation -> measurement -> analysis -> conclusion for **each** experiment; independent / dependent / controlled variables; repetitions | docstrings, `REPRODUCIBILITY.md` |
| 22 | Performance evaluation | Latency, throughput, jitter, CPU, memory, bandwidth: A1-A5, D3, D1 | `results/week11_*`, `week12_*` |
| 23 | Reliability evaluation | Availability and MTTR (D4), durability (lost/duplicate CDRs), DFS survival (D2) | D2, D4 |
| 24 | Scalability evaluation | Users, request rate, edge nodes, data volume, cache size (D5, C2) | D5 |
| 25 | Failure analysis | The failure-driven engineering logs condensed: what failed, why, fix, alternative, lesson; include the bugs found by the experiments (orphan blocks, flush race, 44 ms REST, read-behind-write stall, restart quiet period) | `logs/` |
| 26 | Baseline comparison | Baseline vs proposed table and the ablation (D3); what is *not* better | D3, D5 |
| 27 | Proposed improvement | The contribution, stated precisely and separated from the existing method and the plain implementation | design s.6, defence Part G |
| 28 | Limitations | Honest list: one machine, emulated links, single NameNode, volatile dedupe table, clock assumption, small blocks | design s.9 |
| 29 | Future work | NameNode standby/Raft, fencing tokens instead of lease waiting, erasure coding, real network (tc/netem), gRPC, multi-host deployment, exactly-once rating via idempotency keys at the edge | design s.9 |
| 30 | Conclusion | Answer RQ1-RQ4 in one sentence each, with the number | results tables |

Appendices: A reproducibility record; B all hypothesis boxes; C engineering logs for Weeks 1-12; D result tables (`RESULTS_TABLES.md`); E how to run.

## Writing rules that the markers look for

* Each experiment: **Hypothesis / Independent variable / Dependent variables / Controlled variables / Result / Conclusion** (a small box).
* A hypothesis that was **refuted** is more valuable than one that was confirmed; say so (this project has two: H12-6 as first stated, and the first REST result).
* Never quote a number without its unit, run condition and file.
* Distinguish *measured* from *emulated* from *argued*.
