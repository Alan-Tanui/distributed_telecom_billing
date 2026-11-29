"""Replica placement policies (Week 12). Each returns an ordered list of DataNodes for ONE block.

random       any live nodes, uniformly (the baseline: ignores topology and load)
least_used   the live nodes that hold the fewest bytes (balances storage, still ignores topology)
zone_aware   writer-local first replica, then replicas in zones not yet used (HDFS rack awareness, here
             with zones = failure domains such as a site or a power feed). With R >= 2 and two or more zones
             a whole-zone outage can never remove every replica of a block.
"""
import random

POLICIES = ("random", "least_used", "zone_aware")


def choose(policy, replication, live, zones, used, writer=None, exclude=(), existing=(), rng=None):
    """live: candidate node names; zones: node -> zone; used: node -> bytes stored."""
    rng = rng or random
    pool = [n for n in live if n not in exclude and n not in existing]
    chosen = list(existing)
    need = max(0, replication - len(chosen))
    out = []
    if policy == "random":
        out = rng.sample(pool, min(need, len(pool)))
    elif policy == "least_used":
        out = sorted(pool, key=lambda n: (used.get(n, 0), n))[:need]
    elif policy == "zone_aware":
        pool = sorted(pool, key=lambda n: (used.get(n, 0), n))
        if not chosen and writer in pool:
            pool.remove(writer)
            out.append(writer)
        while len(out) < need and pool:
            taken = {zones.get(n) for n in chosen + out}
            fresh = [n for n in pool if zones.get(n) not in taken]
            pick = (fresh or pool)[0]
            pool.remove(pick)
            out.append(pick)
    else:
        raise ValueError(f"unknown placement {policy!r}")
    return out
