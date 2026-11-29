# Conference-style research paper (brief, section 12)

6-8 pages, two columns, IEEE/ACM style. The abstract and the contribution list must make the three-way distinction explicit:

> **Existing method != your implementation != your proposed contribution.**

## Suggested title
*Evidence-driven RPC encoding, lease-protected shared state and zone-aware, detector-driven replication for a distributed telecom billing pipeline*

## Structure

| Section | Content | Length |
|---|---|---|
| Abstract | Problem; approach; three results with numbers (throughput/latency/CPU per event; stale reads and messages; zone-outage availability and repair time); one sentence of limits | 150-200 words |
| 1 Introduction | Billing as a distributed pipeline; failure types that matter (node, zone, metadata server); research questions; **contributions** (3 bullets, each tagged *existing / implemented / new*) | 0.75 page |
| 2 Background and related work | RPC and call semantics; leases and cache coherence; GFS/HDFS replication and rack awareness; failure detectors; two-phase commit as context | 0.75 page |
| 3 System model and design | Fault model; architecture figure; RPC layer; DSM protocols; DFS; edge pipeline with write-ahead log and idempotent invoice | 1.5 pages |
| 4 Proposed improvements | (a) adaptive codec chosen from a measured crossover; (b) lease-protected invalidation with uncached reads during a pending write, counters not cached, per-key restart quiet period; (c) zone-aware placement + detector-driven prioritised repair | 1 page |
| 5 Experimental methodology | Hardware, software, workload, emulation of links, variables, repetitions, how to reproduce | 0.75 page |
| 6 Results | Transport table; consistency/messages table; zone-outage table; ablation table; failure table; sensitivity figure | 1.5 pages |
| 7 Discussion | Which improvement helps which metric; the refuted hypothesis and what it taught; threats to validity | 0.5 page |
| 8 Conclusion and future work | RQ answers; standby NameNode, fencing tokens, real network, multi-host | 0.25 page |
| References | 12-20 | |

## Figures (all generated from `results/`)
1. Architecture (design s.1). 2. Latency against payload size by transport (A1). 3. Stale reads and remote calls by protocol (C1).
4. Files readable and time to full replication in a zone outage (D2). 5. Ablation bars (D3). 6. Sensitivity small multiples (D5).

## Contribution paragraph pattern (use for each of the three)
"**Existing:** [method, source]. **Implemented here:** [what the code does]. **New:** [what differs from the existing method, why, and the measurement that shows it matters]."

## Honesty checklist
- Every claim has a figure or table. - Emulated components are labelled. - The ablation says which proposed part does *not* help in steady state.
- The refuted hypothesis (availability) is reported with the fix. - Limitations are in the body, not only in the conclusion.
