# Assignment 3, Weeks 11 and 12 - Step by step

Follow in order. Every step says what to run, what you should see, and what to keep as evidence.
Concepts and design are in `WEEK11_12_DESIGN.md`; this file is the procedure.

## 0. Prepare

```bash
cd distributed_telecom_billing
python -m unittest discover -s tests          # expect: 104 tests, OK   (58 from Weeks 9-10 and earlier, 43 new)
rm -rf data/dsm_* data/dfs_* data/wal_* data/namenode.db* data/edge_config_*      # clean start (optional)
python launcher.py                            # terminal 1; wait ~10 s for "System up"
```

You should see a `[2b/4] NameNode` line. Nodes now print nothing extra; each also listens on its RPC port (legacy port + 1000).
Quick check in terminal 2:

```bash
python - <<'EOF'
import sys; sys.path.insert(0, '.')
from capstone.cluster import Cluster
c = Cluster(); c.wait_ready(); print(c.publish_state_names())
print(c.call("NODE-3", "System.echo", {"hello": b"bytes"}))
EOF
```

Evidence: terminal screenshot of the NameNode line and the echo reply.

## 1. Week 11 - RPC (about 10 minutes of experiments)

1. Read `rpc/interface.py`: the `Interface` objects are your IDL. Find `SystemService`, `RatingService`, `DsmInterface`, `DfsDataInterface`.
2. Run the transport and semantics experiments (they start their own benchmark server; no cluster needed):

   ```bash
   python experiments/week11_rpc_dsm.py --parts A,B          # add --quick for a 1-minute version
   ```

3. Open `results/week11_summary.csv` and answer, with numbers, in your report:
   * **A1** - at 64 B, what is the p50 latency of the legacy line protocol, RPC per call, RPC persistent, REST? What does a persistent connection remove?
   * **A2/A4** - for a 64 KB block, how much smaller and faster is binary than JSON? For a 70-byte request, which codec is faster, and why?
   * **A3** - what limits throughput at 16 clients on one CPU? Why does batching help (`rpc_persistent_bin_batch10`)?
   * **B2** - for each call semantics, how far is the final counter from the expected value? Which one needs server memory?
4. Distributed shared state (needs the cluster from step 0):

   ```bash
   python experiments/week11_rpc_dsm.py --parts C
   ```

   * **C1** - stale reads after an acknowledged write: `nocache`, `lease`, `invalidate`. Compare remote calls for the same number of reads.
   * **C2** - at 50 %, 90 %, 99 % reads: which protocol wins where? When does invalidation cost more than no cache?
   * **C3** - naive read-modify-write, CAS, `fetch_add`: lost updates, retries, time.
   * **C4** - write latency with an unreachable holder against the lease; value and version after a home restart.

Evidence: `week11_summary.csv`, one chart per experiment (`analytics/rpc_dfs_analytics.py` prepares them), the filled
`logs/week11_engineering_log.md`.

**Friday progress report (Week 11):** the stub/skeleton diagram, call-semantics table (B2), the C1 table and one sentence on what failed.

## 2. Week 12 - Distributed file system

```bash
python experiments/week12_capstone.py --parts D1,D2
```

* **D1** - write MB/s for pipeline against fan-out at R = 1, 2, 3 (at 40 Mbps). Where do they differ and why? Data volume: how does cost per file change from 1 KB to 2 MB?
  Integrity: a replica is corrupted; the read must still succeed and the block be re-created.
* **D2** - a whole-zone outage: which files remain readable for each placement and replication? How long until full replication for report-driven and detector-driven repair?

Inspect the file system yourself:

```bash
python - <<'EOF'
import sys; sys.path.insert(0, '.')
from capstone.cluster import Cluster
c = Cluster(); c.wait_ready()
print(c.nn_call("status")); print(c.nn_call("fsck")); print(c.nn_call("list", "/"))
EOF
```

Evidence: D1/D2 tables, a screenshot of `fsck` before, during and after an outage.

## 3. Week 12 - The capstone

```bash
python experiments/week12_capstone.py --parts D3          # baseline vs proposed, ablation, ~1.5 min
python experiments/week12_capstone.py --parts D4          # failures, ~4 min
python experiments/week12_capstone.py --parts D5          # sensitivity, ~6 min
```

* **D3** - four rows: `baseline`, `P1_rpc`, `P2_rpc_dsm`, `proposed`. For each metric say which step caused the change. Check `lost_cdrs = 0` and `invoice_error_pct = 0`.
* **D4** - for zone drop, node crash and NameNode crash: availability, MTTR, lost and duplicated CDRs, fully replicated afterwards.
* **D5** - one chart per factor (users, request rate, edge nodes, bandwidth, service time, cache size, message loss, CDRs per file) with baseline and proposed lines.
  State the factor where the advantage shrinks or disappears and explain it.

For each experiment write the five lines the brief requires: **hypothesis, independent variable, dependent variables, controlled variables, conclusion**
(the hypotheses are in the docstring of each script; the template is in `ASSIGNMENT3_WEEK11_12_REPORT_TEMPLATE.md`).

## 4. Analytics and dashboard

```bash
python analytics/rpc_dfs_analytics.py results results/spark_analytics
```

It writes tidy CSVs (`rpc_transport.csv`, `dsm_protocols.csv`, `dfs_placement.csv`, `capstone_ablation.csv`, `capstone_failures.csv`, `capstone_sensitivity.csv`) and `RESULTS_TABLES.md`.
It uses Apache Spark when `pyspark` is installed and pandas-free plain Python otherwise (`docker compose --profile analytics1112 up` runs the Spark version).
Import the CSVs into Power BI as described in `powerbi/week11_12_dashboard.md`.

## 5. The live failure demonstration (required in the defence)

See `DEFENSE_GUIDE.md`, Part E. Practise it until it takes under four minutes: inject, show detection, show recovery, show service restored.

## 6. Docker (optional)

```bash
docker compose up --build -d                   # now includes `namenode` and the RPC ports 6003-6006
docker compose --profile week11 run --rm week11-rpc-dsm
docker compose --profile week12 run --rm week12-capstone
docker compose --profile analytics1112 run --rm spark-analytics-week11-12
```

Data (DSM stores, DFS blocks, CDR logs) live in the node volumes (`DATA_DIR=/data`), so they survive `docker compose restart`.

## 7. Final submission checklist (Week 12)

- [ ] `python -m unittest discover -s tests` passes
- [ ] reference results in `results/` (or your own run) and the environment filled in `REPRODUCIBILITY.md`
- [ ] engineering logs for **both** weeks answer the six required questions (`logs/`)
- [ ] technical report with the 30 sections (`FINAL_TECHNICAL_REPORT_OUTLINE.md`)
- [ ] conference-style paper (`RESEARCH_PAPER_OUTLINE.md`)
- [ ] baseline against proposed shown with evidence; contribution distinguished from existing method and implementation
- [ ] failure demonstration rehearsed (`DEFENSE_GUIDE.md`)
- [ ] source code documented; no secrets; `data/` cleaned
