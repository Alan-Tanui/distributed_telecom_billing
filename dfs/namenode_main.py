"""NameNode process (Week 12): metadata server of the distributed file system.   python dfs/namenode_main.py"""
import os
import sys

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PROJECT_ROOT)

from common.config import (ACTIVE_RATING_NODES, BIND_HOST, DATA_DIR, DFS_BLOCK_SIZE, DFS_PLACEMENT, DFS_REPAIR_MODE,
                           DFS_REPLICATION, DFS_ZONES, FT_MISS_THRESHOLD, FT_PROBE_INTERVAL, FT_PROBE_TIMEOUT,
                           NAMENODE_ADDR, RATING_NODES, RESULTS_DIR, RPC_NODES, RPC_TIMEOUT)
from dfs.namenode import NameNode, NameNodeInterface
from fault_tolerance.failure_detector import DOWN, FailureDetector
from rpc.peers import PeerTransport
from rpc.server import RpcServer
from rpc.services import SystemImpl, SystemService


class NameNodeImpl:
    def __init__(self, nn):
        self.nn = nn

    def __getattr__(self, name):
        return getattr(self.nn, name)


def main():
    nodes = [n for n in ACTIVE_RATING_NODES]
    detector = FailureDetector({n: RATING_NODES[n] for n in nodes}, interval=FT_PROBE_INTERVAL,
                               timeout=FT_PROBE_TIMEOUT, miss_threshold=FT_MISS_THRESHOLD,
                               csv_path=os.path.join(RESULTS_DIR, "week12_namenode_detector_events.csv"))
    detector.start()
    transport = PeerTransport({n: RPC_NODES[n] for n in nodes}, mode="rpc", timeout=RPC_TIMEOUT)
    nn = NameNode(f"{DATA_DIR}/namenode.db", nodes, transport, DFS_ZONES, liveness=lambda n: detector.status(n) != DOWN,
                  placement=DFS_PLACEMENT, repair_mode=DFS_REPAIR_MODE, replication=DFS_REPLICATION,
                  block_size=DFS_BLOCK_SIZE)
    server = RpcServer(BIND_HOST, NAMENODE_ADDR[1], name="namenode")
    server.register(NameNodeInterface, NameNodeImpl(nn))
    server.register(SystemService, SystemImpl(server, "NAMENODE"))
    server.start()
    print(f"[NAMENODE] listening on {BIND_HOST}:{NAMENODE_ADDR[1]}  datanodes={nodes}  "
          f"placement={DFS_PLACEMENT} repair={DFS_REPAIR_MODE}", flush=True)
    import time
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
