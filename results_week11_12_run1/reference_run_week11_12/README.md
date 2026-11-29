# Reference run - Weeks 11 and 12

Produced by the commands in `REPRODUCIBILITY.md` on 1 vCPU / ~4 GB, loopback network (DFS bandwidth emulated), Python 3.12.
Each part was run in a fresh cluster and wrote its own tagged files:

| Files | Experiment |
|---|---|
| `week11_AB_*` | A transport benchmarks, B call semantics |
| `week11_C_*` | C distributed shared state |
| `week12_D1D2_*` | D1 DFS data path, D2 zone outage |
| `week12_D3_*` | D3 capstone: baseline vs proposed, ablation |
| `week12_D4_*` | D4 failure scenarios |
| `week12_D5a_*`, `week12_D5b_*` | D5 sensitivity (four factors each) |
| `week12_namenode_detector_events.csv` | the NameNode's failure-detector event log |
| `RESULTS_TABLES.md`, `analytics_output/` | tables and Power BI CSVs from `analytics/rpc_dfs_analytics.py` (plain-Python path) |

`*_summary.csv` = one row per measurement; `*_experiment_summary.json` = the same plus environment and arguments.
Single windows on one CPU vary by roughly +-10-15 %: compare ratios and directions, not the last digit.
Your own run will give different absolute numbers; see `REPRODUCIBILITY.md` section 7 for what must still reproduce.
