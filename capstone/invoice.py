"""Invoice job (Week 12): read every CDR file back from the distributed file system and bill from it.

It is IDEMPOTENT by event id. The rating path is at-least-once (a client that times out fails over to another
edge, and the first edge may still finish), so the same event can appear in two CDRs; the invoice counts it once.
Exactly-once *effect* on top of at-least-once delivery: the same technique as the Week 5/9 operation ids.
"""
import json
from collections import defaultdict


def run_invoice(dfs, prefix="/cdr/", event_prefix=None):
    seen, lines, unreadable = {}, 0, 0
    for f in dfs.list(prefix):
        try:
            data = dfs.read_file(f["path"]).decode()
        except Exception:
            unreadable += 1
            continue
        for ln in data.splitlines():
            r = json.loads(ln)
            if event_prefix and not r["e"].startswith(event_prefix):
                continue
            lines += 1
            seen.setdefault(r["e"], r)
    per_customer = defaultdict(float)
    for r in seen.values():
        per_customer[r["c"]] += r["ch"]
    return {"records": lines, "unique": len(seen), "duplicates": lines - len(seen), "unreadable_files": unreadable,
            "customers": len(per_customer), "total": round(sum(per_customer.values()), 6), "ids": set(seen)}
