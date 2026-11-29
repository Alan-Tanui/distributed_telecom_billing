"""Durable home storage for distributed shared state (Week 11): versioned objects in SQLite."""
import json
import os
import sqlite3
import threading
import time


class HomeStore:
    def __init__(self, path):
        self.path = path
        if path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._lock = threading.Lock()
        self._db = sqlite3.connect(path, check_same_thread=False, timeout=15)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.execute("CREATE TABLE IF NOT EXISTS objects(key TEXT PRIMARY KEY, value TEXT, version INTEGER)")
        self._db.execute("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v INTEGER)")
        self._db.execute("CREATE TABLE IF NOT EXISTS leased(key TEXT PRIMARY KEY)")
        with self._lock, self._db:
            row = self._db.execute("SELECT v FROM meta WHERE k='incarnation'").fetchone()
            self.incarnation = (row[0] if row else 0) + 1      # one more life of this home
            self._db.execute("INSERT OR REPLACE INTO meta VALUES('incarnation', ?)", (self.incarnation,))
        self.started_at = time.time()

    def mark_leased(self, key):
        """Remember that a copy of `key` was once handed out: after a restart only such keys need the quiet period."""
        with self._lock, self._db:
            self._db.execute("INSERT OR IGNORE INTO leased VALUES(?)", (key,))

    def leased_keys(self):
        with self._lock:
            return {r[0] for r in self._db.execute("SELECT key FROM leased")}

    def get_meta(self, k, default=None):
        with self._lock:
            row = self._db.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
        return row[0] if row else default

    def set_meta(self, k, v):
        with self._lock, self._db:
            self._db.execute("INSERT OR REPLACE INTO meta VALUES(?, ?)", (k, int(v)))

    def get(self, key):
        with self._lock:
            row = self._db.execute("SELECT value, version FROM objects WHERE key=?", (key,)).fetchone()
        return (json.loads(row[0]), row[1]) if row else (None, 0)

    def put(self, key, value, version):
        with self._lock, self._db:
            self._db.execute("INSERT OR REPLACE INTO objects VALUES(?,?,?)", (key, json.dumps(value), version))

    def dump(self, prefix=""):
        with self._lock:
            rows = self._db.execute("SELECT key, value, version FROM objects WHERE key LIKE ?",
                                    (prefix + "%",)).fetchall()
        return {k: [json.loads(v), ver] for k, v, ver in rows}

    def clear(self):
        with self._lock, self._db:
            self._db.execute("DELETE FROM objects")
