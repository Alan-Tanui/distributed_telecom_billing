"""DataNode side of the distributed file system (Week 12): stores blocks as files with a checksum.

put_block   verifies the sha-256 sent by the writer, stores the block atomically (temp file + rename), then
            forwards it to the next node of the PIPELINE (HDFS-style chain replication): each byte crosses
            each link once, instead of the writer sending R copies over its own uplink
get_block   re-verifies the checksum on every read, so silent corruption is detected and the reader falls
            back to another replica (the NameNode is told and re-replicates from a good copy)
block_report / copy_block / delete_block  support the NameNode's repair loop
"""
import hashlib
import os
import threading

from rpc.interface import Interface

DfsDataInterface = Interface("DfsData", {
    "put_block": ["block_id", "data", "sha", "pipeline"], "get_block": ["block_id"], "has_block": ["block_id"],
    "delete_block": ["block_id"], "block_report": [], "copy_block": ["block_id", "target"],
    "corrupt": ["block_id"], "usage": [], "wipe": [], "set_link": ["bandwidth_mbps", "latency_ms"],
})


def sha256(data):
    return hashlib.sha256(data).hexdigest()


class BlockStore:
    def __init__(self, root):
        self.root = root
        os.makedirs(root, exist_ok=True)
        self._lock = threading.Lock()
        self.stats = {"blocks_written": 0, "blocks_read": 0, "bytes_written": 0, "bytes_read": 0, "corrupt_detected": 0}

    def _path(self, block_id):
        return os.path.join(self.root, block_id)

    def put(self, block_id, data, sha):
        if sha256(data) != sha:
            raise ValueError("CHECKSUM_MISMATCH on write")
        tmp = self._path(block_id) + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, self._path(block_id))
        with open(self._path(block_id) + ".sha", "w") as f:
            f.write(sha)
        with self._lock:
            self.stats["blocks_written"] += 1
            self.stats["bytes_written"] += len(data)

    def get(self, block_id):
        try:
            with open(self._path(block_id), "rb") as f:
                data = f.read()
            with open(self._path(block_id) + ".sha") as f:
                sha = f.read().strip()
        except FileNotFoundError:
            raise FileNotFoundError(f"NO_SUCH_BLOCK {block_id}")
        if sha256(data) != sha:
            with self._lock:
                self.stats["corrupt_detected"] += 1
            raise ValueError(f"CORRUPT {block_id}")
        with self._lock:
            self.stats["blocks_read"] += 1
            self.stats["bytes_read"] += len(data)
        return data, sha

    def has(self, block_id):
        return os.path.exists(self._path(block_id)) and os.path.exists(self._path(block_id) + ".sha")

    def delete(self, block_id):
        for suffix in ("", ".sha", ".tmp"):
            try:
                os.remove(self._path(block_id) + suffix)
            except FileNotFoundError:
                pass
        return True

    def report(self):
        out = {}
        for name in os.listdir(self.root):
            if name.endswith((".sha", ".tmp")):
                continue
            try:
                out[name] = os.path.getsize(self._path(name))
            except OSError:
                pass
        return out

    def used(self):
        return sum(self.report().values())

    def wipe(self):
        for name in os.listdir(self.root):
            try:
                os.remove(os.path.join(self.root, name))
            except OSError:
                pass

    def corrupt(self, block_id):
        with open(self._path(block_id), "r+b") as f:
            first = f.read(1)
            f.seek(0)
            f.write(bytes([(first[0] ^ 0xFF) if first else 0xFF]))
        return True


class DfsDataImpl:
    """transport.call(node, "DfsData.method", *args) reaches the other DataNodes (pipeline, copy)."""

    def __init__(self, node_id, store, transport, link=None):
        self.node_id, self.store, self.transport, self.link = node_id, store, transport, link

    def put_block(self, block_id, data, sha, pipeline):
        if self.link is not None:
            self.link.transfer(len(data))               # emulated ingress link of this node
        self.store.put(block_id, data, sha)
        stored, failed = [self.node_id], []
        if pipeline:
            nxt, rest = pipeline[0], pipeline[1:]
            try:
                r = self.transport.call(nxt, "DfsData.put_block", block_id, data, sha, rest)
                stored += r["stored"]
                failed += r["failed"]
            except Exception:
                failed += list(pipeline)
        return {"stored": stored, "failed": failed}

    def get_block(self, block_id):
        data, sha = self.store.get(block_id)
        if self.link is not None:
            self.link.transfer(len(data))               # emulated egress
        return {"data": data, "sha": sha}

    def has_block(self, block_id):
        return self.store.has(block_id)

    def delete_block(self, block_id):
        return self.store.delete(block_id)

    def block_report(self):
        return self.store.report()

    def copy_block(self, block_id, target):
        data, sha = self.store.get(block_id)
        self.transport.call(target, "DfsData.put_block", block_id, data, sha, [])
        return True

    def corrupt(self, block_id):
        return self.store.corrupt(block_id)

    def usage(self):
        return {"used_bytes": self.store.used(), **self.store.stats, "link": self.link.snapshot() if self.link else None}

    def wipe(self):
        self.store.wipe()
        return True

    def set_link(self, bandwidth_mbps, latency_ms):
        if self.link is not None:
            self.link.configure(bandwidth_mbps or None, latency_ms or 0.0)
        return True
