# Week 11 engineering log - RPC and distributed shared state

Format required by the brief (section 7): what changed, what failed, why, how fixed, alternative considered, what was learned.
Numbers: `results/reference_run_week11_12/RESULTS_TABLES.md`.

## What changed this week
`rpc/` (interfaces, stubs, skeletons, frames, JSON/binary/adaptive codecs, persistent connections, batching, call semantics, REST),
`dsm/` (home-based shared state with `nocache` / `lease` / `invalidate`, `fetch_add`, `cas`, durable homes), RPC port (legacy port + 1000) on every rating node.

## Entry 1 - REST keep-alive was 44 ms per call
| | |
|---|---|
| What failed | First transport benchmark: REST with keep-alive took ~44 ms p50, 100x slower than every other transport. |
| Why | `http.server` writes headers and body as two segments; Nagle's algorithm holds the second until the delayed ACK (~40 ms). |
| How fixed | `disable_nagle_algorithm = True` on the handler. Now 0.12 ms p50 at 64 B. |
| Alternative | Build headers and body into one `write`. Rejected: the stdlib handler writes them separately by design; the socket option is one line. |
| Learned | Suspicious numbers are a bug until proven otherwise. The RPC layer already sets `TCP_NODELAY`; the result also explained why. |

## Entry 2 - the chaos knob dropped the experiment's own control calls
| | |
|---|---|
| What failed | Semantics experiment: `System.stats` and `Chaos.reset` were dropped while loss was switched on. |
| Why | Loss injection applied to every method. |
| How fixed | Control methods (`Chaos.`, `System.`, later `Edge.stats/configure/drain/flush`) are exempt in `RpcServer`, same rule as `FAULT_INJECT` on the legacy port. |
| Alternative | A second "control" port. Rejected: more ports to document and secure. |
| Learned | A fault injector must never be able to blind the observer. |

## Entry 3 - binary encoding is not always faster
| | |
|---|---|
| What changed | Added a compact binary codec expecting it to beat JSON everywhere. |
| What failed | For a 70-byte request binary costs 8.1 us against 4.7 us for JSON; for a 100-record CDR batch 1,040 us against 163 us. For a 64 KB block it costs 6.7 us against 351 us and is 25 % smaller. |
| Why | CPython's `json` is C code; the binary codec is pure Python. JSON must base64 bytes (+33 %). |
| How fixed | Adaptive policy: JSON for ordinary messages, binary whenever a message carries bytes; the server also answers in binary when a reply contains bytes (`get_block`). |
| Alternative | msgpack or protobuf (C implementations). Not available offline; named as future work. |
| Learned | Choose an encoding from a measured crossover, not from folklore. This is the evidence-driven part of the contribution. |

## Entry 4 - what a retry does (call semantics), and a bug the experiment found
| | |
|---|---|
| What changed | `maybe`, at-least-once (`alo`), at-most-once (`amo`) with a reply table, at-least-once + idempotent operation. |
| What failed | First run of the semantics test: "maybe (no retry)" ended at 326 of an expected 300 - more than the number of calls. |
| Why | To survive a peer restart I had made the client resend silently when a pooled connection failed. A lost *reply* looks identical (EOF on a reused socket), so executed calls were repeated. |
| How fixed | Check whether an idle pooled socket is dead (`select`) before sending; after a request has been written the client never resends by itself. Unit test `test_lost_reply_without_retry_never_executes_twice`. Result: maybe 258 (loses 42), alo 379 (over-counts 79), amo 300 (62 dedupe hits), alo + idempotent 300. |
| Alternative | Always `amo`. Rejected: the reply table holds results; DFS block replies are megabytes. DSM uses `amo`, DFS block calls `alo` (idempotent). |
| Learned | A transport that is "helpful" can silently change the semantics. Retry policy belongs to the caller. |

## Entry 5 - the server did not release its port
| | |
|---|---|
| What failed | Unit test for dead pooled connections: "address already in use" when a replacement server bound the same port. |
| Why | `stop()` closed the listening socket while `accept()` was blocked and left live connections open. |
| How fixed | `shutdown()` wakes `accept()`; live connections are closed, as a process exit would. |
| Learned | A test that simulates a restart needs a stop that behaves like a death. |

## Entry 6 - shared state: lost updates, as predicted, and a restart that used the wrong lease
| | |
|---|---|
| What failed | (a) Read-then-write through the shared state: 4 nodes x 60 increments ended at 84 of 240 (156 lost), although every read was fresh. (b) A restarted home refused writes for 2.0 s although the cluster ran a 0.6 s lease. |
| Why | (a) Freshness is not atomicity; two readers see the same value. (b) A restarted node rebuilt its lease from the environment default instead of the cluster's run-time setting. |
| How fixed | (a) `fetch_add` and `cas` execute atomically at the home: both exact (240); `fetch_add` 0.05 s, CAS 0.28 s with 380 retries. (b) Protocol and lease are persisted in the home store and restored. |
| Alternative | Distributed locks around read-modify-write: more messages and a new failure mode (lock holder dies). |
| Learned | Coherence and synchronisation are different problems. |

## Entry 7 - the experiment could not see what it claimed to test
| | |
|---|---|
| What failed | `first_write_after_restart_s` read 0.00 s although the home refuses writes for one lease. |
| Why | The experiment slept 0.5 s after the restart before writing; the 0.6 s quiet period had passed. |
| How fixed | Write immediately after the node answers: 0.48 s (quiet period); a counter write 0.2 ms. |
| Learned | A measurement that cannot fail does not test anything. |

## Results in one place
Persistent connection 0.03 ms against 0.083 ms (legacy) at 64 B; throughput 26-28 k ops/s against 11.8 k; batching 10 calls 57-61 k calls/s.
`invalidate`: 0 stale reads of 71,239 with 155 remote calls; `lease`: 57,506 stale of 69,213 (max 0.52 s, lease 0.6 s); `nocache`: 0 stale, 25,780 remote calls.
Unreachable holder delays a write 0.40 s of a 0.6 s lease.
