# Week 12 engineering log - distributed file system and capstone

Numbers: `results/reference_run_week11_12/RESULTS_TABLES.md`.

## What changed this week
`dfs/` (NameNode, DataNodes, client, placement, repair), `capstone/` (edge pipeline with write-ahead log, idempotent invoice, cluster helpers), `common/netem.py`,
NameNode process, experiments D1-D5, Docker services.

## Entry 1 - acknowledged CDRs lost, and the file system never healed
| | |
|---|---|
| What failed | Baseline zone-drop run: 300 acknowledged CDRs missing from the DFS; `fsck` never became healthy. |
| Why | When a block write failed and the client asked for new targets, the NameNode kept the abandoned block's metadata row. The file then contained a block no node held. |
| How fixed | `complete()` removes blocks of the file that are not in the stored set. Unit test `test_failed_block_attempt_leaves_no_orphan_block`. Afterwards 0 lost CDRs in every run. |
| Alternative | An explicit `abandon_block` call (HDFS). Kept as defence in depth, but the server-side prune also covers a client that crashes. |
| Learned | The invariant "every block listed in a file is stored somewhere" must be enforced where the metadata lives. |

## Entry 2 - intermittent loss of the last few CDRs
| | |
|---|---|
| What failed | One run lost 8 CDRs, the next 0. |
| Why | `drain()` and the background flusher could both flush the final partial segment; the second `create` dropped the blocks the first was still writing. |
| How fixed | One flusher at a time (`_flush_lock`); test with four concurrent flushes asserts one write. |
| Learned | Non-determinism in a durability test is a race until shown otherwise. |

## Entry 3 - the proposed system was LESS available than the baseline (hypothesis refuted)
| | |
|---|---|
| What failed | First D4 results: node crash 88 % availability, MTTR 3.0 s; zone drop 96 %; baseline 100 % masked. No CDR lost, but H12-6 ("proposed is more available") was wrong. |
| Why | Three mechanisms of the strong-consistency design leaked into the request path: (1) a tariff write waited for an unreachable holder's lease *while holding the key lock*, so every read of that hot key blocked; (2) `fetch_add` handed out leases, so quota counters acquired holders and every counter write could wait for a dead one; (3) a restarted home refused all writes for one lease, including counters that never had copies. |
| How fixed | (1) A read that finds a write in progress returns the still-committed value *without* a lease. (2) Only a plain `write` grants a lease. (3) A durable per-key "ever leased" flag limits the quiet period to such keys. Result: all three failure scenarios masked, availability 1.0, 0 lost CDRs. |
| Alternative | Shorter leases (more renewal traffic and the same stall, just shorter); fencing tokens issued by the failure detector so a write need not wait at all (future work). |
| Learned | Strong consistency costs availability unless the design deliberately keeps waits off the read path. Report the refuted hypothesis. |

## Entry 4 - duplicated CDRs
| | |
|---|---|
| What failed | One run showed 42 duplicated CDRs. |
| Why | A quota write stalled on a dead holder's lease (Entry 3), the client timed out and failed over, the first edge finished anyway: at-least-once rating. |
| How fixed | Root cause removed (Entry 3). The risk remains in general, so the invoice job counts each event id once (`capstone/invoice.py`); duplicates are measured, then removed at invoice time. |
| Alternative | Idempotency keys checked at the edge before rating (needs shared state on the hot path). |
| Learned | Exactly-once effect = at-least-once delivery + idempotent consumer. |

## Entry 5 - a probabilistic fault killed the experiment
| | |
|---|---|
| What failed | D5 message-loss sweep crashed at 8 % loss. |
| Why | The injected drop also hit the experiment's own `Edge.stats` calls. |
| How fixed | Control-plane exemption (see Week 11 entry 2). |

## Entry 6 - reads got slower as replication increased
| | |
|---|---|
| What failed | Read throughput 17.6 MB/s at R=1 but 6.3 MB/s at R=3. |
| Why | The NameNode lists the least-used replica first for every block, so every read used one node's link. |
| How fixed | The client rotates the replica list by block id (deterministic spread). Now 12.4 MB/s at R=2 and R=3. |
| Learned | More replicas only help reads if reads use them. |

## Entry 7 - a flaky test hid a real race
| | |
|---|---|
| What failed | `test_corrupt_replica...` failed 3 times in 6 runs. |
| Why | The test: the client reads its local replica first, so corrupting the remote one was never read. A real race was found while investigating: the delete of a corrupt replica was asynchronous and could remove a freshly re-created good copy. |
| How fixed | Test corrupts the replica that is read; the NameNode deletes synchronously and never re-replicates onto the node that held the bad copy. |

## Entry 8 - the baseline could not finish repairing in the outage window
| | |
|---|---|
| What failed | D2: with a 10 s outage, report-driven repair had not finished, so the comparison was truncated. |
| How fixed | Outage 14 s. Result: zone-aware + report 9.9 s; zone-aware + detector 4.1 s (2.4x faster); random placement never restored during the outage. |
| Learned | Size the observation window for the slowest system under test. |

## Entry 9 - the sandbox was suspended during the long run
| | |
|---|---|
| What failed | A 15-minute run lost all processes when the session was paused. |
| How fixed | Experiments take `--tag` and D5 takes `--factors`; each part writes its own files and runs in a fresh cluster. |

## Capstone results
| | baseline | proposed | change |
|---|---|---|---|
| throughput (ev/s) | 1,138 | 1,766 | +55 % |
| p50 / p95 (ms) | 6.66 / 11.03 | 4.09 / 7.24 | -38 % / -34 % |
| node CPU per event (ms) | 0.76 | 0.23 | -70 % |
| bytes per event | 723 | 254 | -65 % |
| lost / duplicated CDRs; invoice error | 0 / 0; 0 % | 0 / 0; 0 % | - |

Ablation: the RPC transport gives most of the throughput (1,765 ev/s); DSM caching gives the CPU, bytes and message reduction (messages per event 1.70 -> 0.34); the DFS design adds nothing in steady state
(1,766 ev/s) - its value is in D2 (100 % of files readable in a zone outage against 43-50 %, repair 4.1 s against 9.9 s).
Where the advantage disappears: service time 16 ms (246 ev/s for both; CPU-bound).

## Limits of this evidence
One CPU; emulated links for DFS blocks only; message loss modelled as a fast connection drop (fail-over hides it); single runs vary about +-10-15 %; single NameNode.
