# Power BI dashboard - Weeks 11 and 12

Build one report with four pages. Data: the CSVs written by `python analytics/rpc_dfs_analytics.py results results/spark_analytics`.
All files share the tidy columns `experiment, variant, series, param_num, metric, value, value_num, unit`; import each as its own table and
use **`value_num`** for numbers (`value` keeps booleans and text).

| Table (file) | Page |
|---|---|
| `rpc_transport.csv`, `rpc_semantics.csv` | 1 RPC |
| `dsm_protocols.csv` | 2 Shared state |
| `dfs_datapath.csv`, `dfs_placement.csv` | 3 File system |
| `capstone_ablation.csv`, `capstone_failures.csv`, `capstone_sensitivity.csv` | 4 Capstone |

Create a slicer on `metric` for every visual (each visual shows exactly one metric) and set `param_num` to *Don't summarize*.

## Page 1 - RPC
| Visual | Fields |
|---|---|
| Line chart: latency against payload size | X `param_num`, Y `value_num`, legend `series`; filter `experiment = A1_latency_vs_size`, `metric = p50_ms`; log scale on X |
| Clustered column: throughput by clients | X `param_num`, Y `value_num`, legend `series`; `experiment = A3_throughput`, `metric = ops_per_s` |
| Bar: encode+decode cost | axis `variant`, `value_num`; `experiment = A4_marshalling`, `metric = encode_decode_us` (explains the adaptive codec) |
| Table: semantics | rows `variant`, columns `metric` (final_value, error_vs_expected, dedupe_hits, client_retries); `experiment = B2_semantics_loss` |
| Cards | wire bytes per call (A2), stub p50 (A5) |

## Page 2 - Shared state
| Visual | Fields |
|---|---|
| Clustered column: stale reads per protocol | axis `series`, `value_num`; `C1_consistency`, `stale_reads_after_write_acked` |
| Clustered column: remote calls per protocol | `C1_consistency`, `remote_calls_total` |
| Line: messages per operation against read ratio | X `param_num`, legend `series`; `C2_read_ratio`, `messages_per_op` |
| Line: throughput against read ratio | `C2_read_ratio`, `ops_per_s` |
| Table: lost updates | `C3_synchronisation`, metrics `final`, `lost_updates`, `retries`, `seconds` |
| Cards | `C4_fault_tolerance`: write latency with unreachable holder, first write after restart |

## Page 3 - File system
| Visual | Fields |
|---|---|
| Clustered column: write MB/s, pipeline vs fan-out | X `param_num` (replication), legend `series`; `D1_write_mode`, `write_MBps` |
| Clustered column: files readable during outage | axis `variant`; `D2_zone_outage`, `files_readable_during_outage_pct` |
| Bar: time to full replication | axis `variant`; `D2_zone_outage`, `time_to_full_replication_s` (-1 = not restored within the run) |
| Line: ms per file against file size | `D1_data_volume`, `write_ms_per_file`, `read_ms_per_file` |
| Cards | `D1_integrity`: read still correct, time to heal |

## Page 4 - Capstone
| Visual | Fields |
|---|---|
| Clustered column: ablation | axis `variant` (baseline, P1_rpc, P2_rpc_dsm, proposed); one visual each for `throughput`, `p50`, `p95`, `node_cpu_ms_per_event`, `bytes_per_event`; `D3_capstone` |
| Line charts (small multiples): sensitivity | X `param_num`, legend `series` (baseline / proposed); filter `experiment` to a `D5_*` value and `metric = throughput` or `p95`; one chart per factor |
| Clustered column: availability and MTTR | axis `param_num` (scenario), legend `series`; `D4_failure`, `availability` and `mttr_s` |
| Table: durability | `variant` x `lost_cdrs`, `duplicate_cdrs`, `invoice_error_pct_after_dedupe` |

Suggested measures (DAX), if you prefer named measures over slicers:

```
Throughput = CALCULATE(AVERAGE(capstone_ablation[value_num]), capstone_ablation[metric] = "throughput")
P95 ms     = CALCULATE(AVERAGE(capstone_ablation[value_num]), capstone_ablation[metric] = "p95")
Speed-up   = DIVIDE(CALCULATE([Throughput], capstone_ablation[variant]="proposed"), CALCULATE([Throughput], capstone_ablation[variant]="baseline"))
```

Colour convention for every page: baseline = grey, proposed = blue, any failure/violation count > 0 = red.
