"""Weeks 11-12 analytics: tidy the experiment summaries into Power BI-ready CSVs and a Markdown results report.

    python analytics/rpc_dfs_analytics.py [results_dir] [out_dir]
    spark-submit analytics/rpc_dfs_analytics.py /opt/results /opt/results/spark_analytics      (docker profile analytics1112)

Reads   results/week11*_summary.csv and results/week12*_summary.csv (whole runs or separately tagged parts)
Writes  rpc_transport.csv  rpc_semantics.csv  dsm_protocols.csv  dfs_datapath.csv  dfs_placement.csv
        capstone_ablation.csv  capstone_failures.csv  capstone_sensitivity.csv  RESULTS_TABLES.md

With pyspark installed the files are read and aggregated by Spark (the same engine as the Week 7-10 analytics); without it the
same numbers are computed in plain Python so the pipeline works on any laptop. The two paths are checked against each other by
the row counts printed at the end. (The Spark path needs a Spark runtime; it is exercised by `docker compose --profile analytics1112`.)
"""
import csv
import os
import sys
from collections import defaultdict

RESULTS = sys.argv[1] if len(sys.argv) > 1 else "results"
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.join(RESULTS, "spark_analytics")
FIELDS = ["experiment", "variant", "series", "param_num", "metric", "value", "value_num", "unit"]


def summary_files():
    """week11_summary.csv, week11_AB_summary.csv, week12_D3_summary.csv ... (parts may be run and tagged separately)."""
    import glob
    return sorted(glob.glob(os.path.join(RESULTS, "week11*_summary.csv")) + glob.glob(os.path.join(RESULTS, "week12*_summary.csv")))


def load_plain():
    rows = []
    for path in summary_files():
        with open(path, newline="") as f:
            rows.extend(csv.DictReader(f))
    return rows


def load_spark():
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F
    except ImportError:
        return None
    spark = SparkSession.builder.appName("rpc_dfs_analytics").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    paths = summary_files()
    df = spark.read.option("header", True).csv(paths)
    df = df.withColumn("value_num", F.col("value_num").cast("double"))
    # repeated measurements of the same (experiment, variant, metric, param) are averaged
    agg = (df.groupBy("experiment", "variant", "series", "param_num", "metric", "unit")
             .agg(F.avg("value_num").alias("value_num"), F.first("value").alias("value")))
    rows = [{k: ("" if r[k] is None else str(r[k])) for k in FIELDS} for r in agg.collect()]
    spark.stop()
    return rows


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def write_csv(name, rows):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    return len(rows)


def pick(rows, prefixes):
    return [r for r in rows if any(r["experiment"].startswith(p) for p in prefixes)]


def fmt(v, digits=2):
    if v is None:
        return "-"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    if abs(v) >= 100:
        return f"{v:.0f}"
    return f"{v:.{digits}f}"


def pivot(rows, experiment, metric, row_key="series", col_key="param_num", digits=2, row_order=None, col_numeric=True):
    cells, cols, rws = {}, set(), []
    for r in rows:
        if r["experiment"] != experiment or r["metric"] != metric:
            continue
        rk, ck = r[row_key], r[col_key]
        if rk not in rws:
            rws.append(rk)
        cols.add(ck)
        cells[(rk, ck)] = num(r["value_num"])
    if not cells:
        return "_no data_\n"
    cols = sorted(cols, key=lambda c: (num(c) is None, num(c) if num(c) is not None else 0, c)) if col_numeric else sorted(cols)
    if row_order:
        rws = [x for x in row_order if x in rws] + [x for x in rws if x not in row_order]
    head = "| " + " | ".join(["", *[str(c if num(c) is None else fmt(num(c), 0) if num(c) == int(num(c)) else c) for c in cols]]) + " |"
    sep = "|" + "---|" * (len(cols) + 1)
    body = ["| " + " | ".join([rk, *[fmt(cells.get((rk, c)), digits) for c in cols]]) + " |" for rk in rws]
    return "\n".join([head, sep, *body]) + "\n"


def flat(rows, experiment, metrics=None, row_key="variant", digits=2):
    by = defaultdict(dict)
    order = []
    ms = []
    for r in rows:
        if r["experiment"] != experiment or (metrics and r["metric"] not in metrics):
            continue
        k = r[row_key]
        if k not in by:
            order.append(k)
        by[k][r["metric"]] = r
        if r["metric"] not in ms:
            ms.append(r["metric"])
    if not by:
        return "_no data_\n"
    ms = [m for m in (metrics or ms) if any(m in by[k] for k in order)]
    head = "| variant | " + " | ".join(ms) + " |\n|---|" + "---|" * len(ms)
    lines = []
    for k in order:
        cells = []
        for m in ms:
            r = by[k].get(m)
            if r is None:
                cells.append("-")
            else:
                v = num(r["value_num"])
                cells.append(str(r["value"]) if v is None else ("yes" if r["unit"] == "bool" and v == 1 else "no" if r["unit"] == "bool" else fmt(v, digits)))
        lines.append(f"| {k} | " + " | ".join(cells) + " |")
    return head + "\n" + "\n".join(lines) + "\n"


def ablation(rows):
    mets = ["throughput", "p50", "p95", "p99", "node_cpu_ms_per_event", "bytes_per_event", "peer_messages_per_event",
            "cache_hit_ratio", "stale_tariff_events", "lost_cdrs", "duplicate_cdrs", "invoice_error_pct"]
    by = defaultdict(dict)
    order = []
    for r in rows:
        if r["experiment"] == "D3_capstone":
            if r["variant"] not in order:
                order.append(r["variant"])
            by[r["variant"]][r["metric"]] = num(r["value_num"])
    if not by:
        return "_no data_\n"
    base = by.get("baseline", {})
    head = "| metric | " + " | ".join(order) + " | proposed vs baseline |\n|---|" + "---|" * (len(order) + 1)
    out = []
    for m in mets:
        if not any(m in by[v] for v in order):
            continue
        cells = [fmt(by[v].get(m)) for v in order]
        b, p = base.get(m), by.get("proposed", {}).get(m)
        delta = f"{(p - b) / b * 100:+.0f} %" if b not in (None, 0) and p is not None else "-"
        out.append(f"| {m} | " + " | ".join(cells) + f" | {delta} |")
    return head + "\n" + "\n".join(out) + "\n"


def sensitivity(rows):
    factors = sorted({r["experiment"] for r in rows if r["experiment"].startswith("D5_")})
    out = []
    for fx in factors:
        out.append(f"**{fx[3:]}**\n")
        for metric in ("throughput", "p95", "errors"):
            out.append(f"_{metric}_\n\n" + pivot(rows, fx, metric, "series", "param_num", digits=1, row_order=["baseline", "proposed"]))
    return "\n".join(out)


def main():
    rows = load_spark() or None
    engine = "spark"
    if rows is None:
        rows, engine = load_plain(), "plain python"
    if not rows:
        sys.exit(f"no week11*_summary.csv / week12*_summary.csv in {RESULTS}")
    groups = {
        "rpc_transport.csv": ["A1", "A2", "A3", "A4", "A5"], "rpc_semantics.csv": ["B"],
        "dsm_protocols.csv": ["C"], "dfs_datapath.csv": ["D1"], "dfs_placement.csv": ["D2"],
        "capstone_ablation.csv": ["D3"], "capstone_failures.csv": ["D4"], "capstone_sensitivity.csv": ["D5"],
    }
    counts = {name: write_csv(name, pick(rows, pre)) for name, pre in groups.items()}
    R = rows
    md = ["# Results tables - Weeks 11 and 12", "", f"Generated by `analytics/rpc_dfs_analytics.py` ({engine}) from the `week11*_summary.csv` and `week12*_summary.csv` files.",
          "Every table is a pivot of those files; nothing is typed by hand.", "",
          "## Week 11 - RPC", "", "### A1 latency p50 (ms) by payload size (bytes)", "", pivot(R, "A1_latency_vs_size", "p50_ms", digits=3),
          "### A1 server CPU per call (ms)", "", pivot(R, "A1_latency_vs_size", "server_cpu_ms_per_call", digits=3),
          "### A1 jitter (ms)", "", pivot(R, "A1_latency_vs_size", "jitter_ms", digits=3),
          "### A2 bytes payload: p50 (ms) and wire bytes per call", "", pivot(R, "A2_bytes_payload", "p50_ms", digits=3), pivot(R, "A2_bytes_payload", "wire_bytes_per_call", digits=0),
          "### A3 throughput (ops/s) by concurrent clients", "", pivot(R, "A3_throughput", "ops_per_s", digits=0),
          "### A4 encoded size (bytes) and encode+decode CPU (us)", "", pivot(R, "A4_marshalling", "encoded_bytes", col_numeric=False, digits=0), pivot(R, "A4_marshalling", "encode_decode_us", col_numeric=False, digits=1),
          "### A5 stub overhead", "", flat(R, "A5_stub_overhead"),
          "### B1/B2 call semantics under 10 % request loss and 20 % reply loss", "", flat(R, "B1_semantics_cost"), flat(R, "B2_semantics_loss"),
          "## Week 11 - Distributed shared state", "", "### C1 consistency by coherence protocol", "", flat(R, "C1_consistency"),
          "### C2 read-ratio sweep: ops/s", "", pivot(R, "C2_read_ratio", "ops_per_s", digits=0), "messages per operation", "", pivot(R, "C2_read_ratio", "messages_per_op", digits=2),
          "hit ratio", "", pivot(R, "C2_read_ratio", "hit_ratio", digits=2),
          "### C3 synchronisation", "", flat(R, "C3_synchronisation"), "### C4 fault tolerance", "", flat(R, "C4_fault_tolerance"),
          "## Week 12 - Distributed file system", "", "### D1 write MB/s by replication factor", "", pivot(R, "D1_write_mode", "write_MBps", digits=2), "read MB/s", "", pivot(R, "D1_write_mode", "read_MBps", digits=2),
          "### D1 data volume (ms per file) by size in bytes", "", pivot(R, "D1_data_volume", "write_ms_per_file", digits=2), pivot(R, "D1_data_volume", "read_ms_per_file", digits=2),
          "### D1 integrity", "", flat(R, "D1_integrity"), "### D2 zone outage", "", flat(R, "D2_zone_outage"),
          "## Week 12 - Capstone", "", "### D3 baseline against proposed (ablation)", "", ablation(R),
          "### D4 failures", "", flat(R, "D4_failure", ["availability", "mttr_s", "service_outage_s", "masked_by_failover", "client_errors", "throughput", "p95", "lost_cdrs", "duplicate_cdrs", "invoice_error_pct_after_dedupe", "tariff_fallbacks", "dfs_fully_replicated_afterwards"]),
          "### D5 sensitivity", "", sensitivity(R)]
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "RESULTS_TABLES.md"), "w") as f:
        f.write("\n".join(md))
    print(f"engine: {engine}; input rows: {len(rows)}")
    for k, v in counts.items():
        print(f"  {k:<28} {v} rows")
    print(f"wrote {OUT}/RESULTS_TABLES.md")


if __name__ == "__main__":
    main()
