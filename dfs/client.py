"""DFS client library (Week 12): create / read / list / delete files through the NameNode and DataNodes.

write_file  split into blocks, ask the NameNode where each block goes, send it (mode "pipeline": one transfer
            into the chain, the DataNodes forward it; mode "fanout": the client sends every replica itself),
            then complete the file. If a DataNode fails, the block is placed again excluding it.
            Creating a path that already holds IDENTICAL content succeeds without writing (idempotent), so a
            writer that crashed after the write and retries (the CDR write-ahead log) never duplicates a file.
read_file   fetch each block from the replica list, verify the checksum, fall back to the next replica on any
            failure and tell the NameNode about a corrupt copy.
"""
import hashlib
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor

from dfs.datanode import sha256


class DfsError(Exception):
    pass


class DfsClient:
    def __init__(self, namenode, datanode_call, node_id=None, write_mode="pipeline", block_size=256 * 1024,
                 link=None, retries=3):
        """namenode: object with .call(method, *args); datanode_call(node, method, *args)."""
        self.nn, self.dn_call, self.node_id = namenode, datanode_call, node_id
        self.write_mode, self.block_size, self.link, self.retries = write_mode, block_size, link, retries
        self._pool = ThreadPoolExecutor(max_workers=8)
        self._block_pool = ThreadPoolExecutor(max_workers=4)      # separate pool: _write_block itself uses _pool
        self.stats = {"bytes_written": 0, "bytes_read": 0, "read_failovers": 0, "write_retries": 0, "corrupt_reads": 0}
        self._lock = threading.Lock()

    def _n(self, method, *args):
        return self.nn.call(f"NameNode.{method}", *args)

    def _bump(self, k, n=1):
        with self._lock:
            self.stats[k] += n

    # ------------------------------------------------------------------ write
    def write_file(self, path, data, replication=None, overwrite=False):
        whole = hashlib.sha256(data).hexdigest()
        c = self._n("create", path, replication or 0, overwrite, whole)
        if c.get("exists") and c.get("same"):
            return {"path": path, "size": len(data), "skipped": True}
        if not c.get("ok"):
            raise DfsError(c.get("error", "create failed"))
        stored = {}
        chunks = [(idx, data[off:off + self.block_size]) for idx, off in enumerate(range(0, max(len(data), 1), self.block_size))]
        for part in self._block_pool.map(lambda c: self._write_block(path, c[0], c[1]), chunks):   # blocks in flight together
            stored.update(part)
        self._n("complete", path, len(data), stored)
        self._bump("bytes_written", len(data))
        return {"path": path, "size": len(data), "blocks": len(stored), "skipped": False}

    def _write_block(self, path, idx, chunk):
        sha, exclude, last = sha256(chunk), [], "unknown"
        for attempt in range(self.retries + 1):
            if attempt:
                self._bump("write_retries")
            a = self._n("add_block", path, idx, len(chunk), sha, self.node_id, exclude)
            if "error" in a:
                raise DfsError(a["error"])
            targets, block_id = a["targets"], a["block_id"]
            stored, failed = self._send(block_id, chunk, sha, targets)
            if stored:
                return {block_id: stored}
            exclude = list(set(exclude) | set(failed or targets))
            last = f"no replica stored {block_id} (tried {targets})"
        raise DfsError(last)

    def _send(self, block_id, chunk, sha, targets):
        if self.write_mode == "pipeline":
            if self.link is not None:
                self.link.transfer(len(chunk))                       # the client uplink carries ONE copy
            for i, head in enumerate(targets):                        # a dead head: try the next as head
                try:
                    r = self.dn_call(head, "DfsData.put_block", block_id, chunk, sha, [t for t in targets if t != head])
                    return r["stored"], r["failed"] + targets[:i]
                except Exception:
                    continue
            return [], list(targets)

        def one(node):                                               # fan-out: the client sends every replica
            if self.link is not None:
                self.link.transfer(len(chunk))
            try:
                return node, self.dn_call(node, "DfsData.put_block", block_id, chunk, sha, [])
            except Exception:
                return node, None
        out = list(self._pool.map(one, targets))
        return [n for n, r in out if r], [n for n, r in out if not r]

    # ------------------------------------------------------------------ read
    def read_file(self, path):
        loc = self._n("get_locations", path)
        if "error" in loc:
            raise DfsError(f"{loc['error']}: {path}")
        parts = list(self._pool.map(self._read_block, loc["blocks"]))
        data = b"".join(parts)
        self._bump("bytes_read", len(data))
        return data

    def _read_block(self, b):
        nodes = list(b["nodes"])
        if len(nodes) > 1:                                           # spread reads over the replicas: the NameNode lists the
            k = zlib.crc32(b["block_id"].encode()) % len(nodes)      # least-used node first for every block, which would put
            nodes = nodes[k:] + nodes[:k]                            # all reads on one link (found in experiment D1)
        if self.node_id in nodes:                                    # prefer the local replica
            nodes.remove(self.node_id)
            nodes.insert(0, self.node_id)
        last = "no replicas known"
        for i, node in enumerate(nodes):
            try:
                r = self.dn_call(node, "DfsData.get_block", b["block_id"])
                if sha256(r["data"]) != b["sha"]:
                    raise ValueError("client-side checksum mismatch")
                if self.link is not None:
                    self.link.transfer(len(r["data"]))
                if i:
                    self._bump("read_failovers", i)
                return r["data"]
            except Exception as exc:
                last = f"{node}: {exc}"
                if "CORRUPT" in str(exc) or "checksum" in str(exc):
                    self._bump("corrupt_reads")
                    try:
                        self._n("report_bad_block", b["block_id"], node)
                    except Exception:
                        pass
        raise DfsError(f"block {b['block_id']} unavailable ({last})")

    # ------------------------------------------------------------------ namespace
    def list(self, prefix="/"):
        return self._n("list", prefix)

    def stat(self, path):
        return self._n("stat", path)

    def delete(self, path):
        return self._n("delete", path)

    def exists(self, path):
        return "error" not in self._n("stat", path)
