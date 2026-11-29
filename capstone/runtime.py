"""Everything Weeks 11-12 add to a rating node, assembled in one place (started by NodeExtensions):

    RPC server on  legacy port + RPC_PORT_OFFSET   System, Rating, Dsm, DfsData, Edge
    DSM node       durable home store data/dsm_<node>.db, naming-service resolver, run-time protocol switch
    DataNode       block store data/dfs_<node>/ with an emulated network link
    Edge service   the integrated billing pipeline (tariff -> charge -> quota -> WAL -> DFS)
The Week 7 fault injector guards the RPC port too, so a "drop" fault silences a node on BOTH ports.
"""
import json
import os
import sys

from common.config import (BIND_HOST, CDR_BATCH_SIZE, DATA_DIR, DSM_CACHE_CAPACITY, DSM_LEASE_S, DSM_PARTITIONS,
                           DSM_PROTOCOL, NAMENODE_ADDR, NAMING_MODE, RPC_NODES, RPC_TIMEOUT, DFS_BLOCK_SIZE)
from common.netem import LinkEmulator
from dfs.client import DfsClient
from dfs.datanode import BlockStore, DfsDataImpl, DfsDataInterface
from dsm.node import DsmNode
from dsm.service import DsmImpl, DsmInterface
from dsm.store import HomeStore
from naming.resolvers import make_resolver
from rating.rating_engine import RatingEngine
from rpc.peers import PeerTransport, SingleTarget
from rpc.server import RpcServer
from rpc.services import RatingImpl, RatingService, SystemImpl, SystemService
from capstone.edge import EdgeImpl, EdgeInterface, EdgeService


class EdgeRuntime:
    def __init__(self, node_id, capacity, faults=None):
        self.node_id = node_id
        slug = node_id.lower().replace("-", "")
        self.link = LinkEmulator()
        self.uplink = LinkEmulator()
        peers = {n: a for n, a in RPC_NODES.items()}
        peers["NAMENODE"] = NAMENODE_ADDR
        self.transport = PeerTransport(peers, mode="rpc", timeout=RPC_TIMEOUT)
        self.resolver = make_resolver(NAMING_MODE if NAMING_MODE in ("prefix", "central", "dns") else "prefix")
        self.dsm = DsmNode(node_id, self.transport, self.resolver, HomeStore(f"{DATA_DIR}/dsm_{slug}.db"),
                           protocol=DSM_PROTOCOL, lease_s=DSM_LEASE_S, cache_capacity=DSM_CACHE_CAPACITY)
        self.store = BlockStore(f"{DATA_DIR}/dfs_{slug}")
        self.dfs = DfsClient(SingleTarget(self.transport, "NAMENODE"), self.transport.call, node_id=node_id,
                             write_mode="pipeline", block_size=DFS_BLOCK_SIZE, link=self.uplink)
        self.edge = EdgeService(node_id, RatingEngine(), capacity, self.dsm, self.dfs, f"{DATA_DIR}/wal_{slug}",
                                self.dsm.store.incarnation, DSM_PARTITIONS, CDR_BATCH_SIZE)
        self.server = RpcServer(BIND_HOST, RPC_NODES[node_id][1], name=f"rpc-{node_id}", link=None,
                                fault_hook=faults.intercept if faults else None)
        self.server.register(SystemService, SystemImpl(self.server, node_id))
        self.server.register(RatingService, RatingImpl(RatingEngine(), capacity))
        self.server.register(DsmInterface, DsmImpl(self.dsm))
        self.server.register(DfsDataInterface, DfsDataImpl(node_id, self.store, self.transport, self.link))
        self.server.register(EdgeInterface, EdgeImpl(self.edge, self))
        try:
            self.server.start()
        except OSError as exc:
            print(f"[{node_id}] RPC port {RPC_NODES[node_id][1]} unavailable: {exc}", file=sys.stderr)
        # a restarted node must come back with the run-time settings the cluster is using, not the defaults
        self._cfg_path = f"{DATA_DIR}/edge_config_{slug}.json"
        try:
            with open(self._cfg_path) as f:
                saved = json.load(f)
            self.configure({k: v for k, v in saved.items() if k not in ("dsm_protocol", "lease_s", "cache_capacity")},
                           persist=False)       # the DSM restores its own protocol and lease from its store
        except (OSError, ValueError):
            pass

    def configure(self, s, persist=True):
        if persist:
            try:
                saved = {}
                if os.path.exists(self._cfg_path):
                    with open(self._cfg_path) as f:
                        saved = json.load(f)
                saved.update(s)
                with open(self._cfg_path, "w") as f:
                    json.dump(saved, f)
            except (OSError, ValueError):
                pass
        if "transport" in s:
            self.transport.set_mode(s["transport"])
        if "dsm_protocol" in s or "lease_s" in s or "cache_capacity" in s:
            self.dsm.configure(s.get("dsm_protocol"), s.get("lease_s"), s.get("cache_capacity"))
        if "batch_size" in s:
            self.edge.batch_size = int(s["batch_size"])
        if "dfs_mode" in s:
            self.dfs.write_mode = s["dfs_mode"]
        if "dfs_block_size" in s:
            self.dfs.block_size = int(s["dfs_block_size"])
        if "link_mbps" in s or "link_latency_ms" in s:
            for link in (self.link, self.uplink):
                link.configure(s.get("link_mbps") or None, s.get("link_latency_ms") or 0.0)
        if "wal_fsync" in s:
            self.edge.fsync = bool(s["wal_fsync"])
        return {"node": self.node_id, "transport": self.transport.mode, "dsm": self.dsm.snapshot(),
                "dfs_mode": self.dfs.write_mode, "link": self.link.snapshot()}

    def stats(self, reset=False):
        return {"node": self.node_id, "edge": self.edge.snapshot(reset), "dsm": self.dsm.snapshot(reset),
                "rpc_server": self.server.snapshot(reset), "peer": self.transport.totals(),
                "link": self.link.snapshot(), "datanode_bytes": self.store.stats, "pid": os.getpid(),
                "docker": os.path.exists("/.dockerenv")}
