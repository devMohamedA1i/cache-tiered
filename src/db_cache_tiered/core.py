"""Two-tier cache: L1 memory LRU + L2 SQLite/disk with singleflight loads."""

from __future__ import annotations

import json
import sqlite3
import threading
from collections import OrderedDict


class TieredCache:
    def __init__(self, l2_path=":memory:", l1_max=128, ttl_seconds=None):
        self.l1_max = int(l1_max)
        self.l1 = OrderedDict()
        self.ttl = ttl_seconds
        self.conn = sqlite3.connect(str(l2_path), check_same_thread=False)
        self.conn.execute("CREATE TABLE IF NOT EXISTS cache_kv (key TEXT PRIMARY KEY, value TEXT)")
        self.conn.commit()
        self._lock = threading.RLock()
        self._inflight = {}
        self.stats = {"l1_hits": 0, "l2_hits": 0, "misses": 0, "loads": 0}

    def _l1_get(self, key):
        with self._lock:
            if key in self.l1:
                self.l1.move_to_end(key)
                return self.l1[key]
            return None

    def _l1_put(self, key, value):
        with self._lock:
            self.l1[key] = value
            self.l1.move_to_end(key)
            while len(self.l1) > self.l1_max:
                self.l1.popitem(last=False)

    def _l2_get(self, key):
        with self._lock:
            row = self.conn.execute("SELECT value FROM cache_kv WHERE key = ?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def _l2_put(self, key, value):
        payload = json.dumps(value)
        with self._lock:
            with self.conn:
                self.conn.execute("INSERT OR REPLACE INTO cache_kv VALUES (?, ?)", (key, payload))

    def get(self, key, default=None):
        key = str(key)
        with self._lock:
            value = self._l1_get(key)
            if value is not None:
                self.stats["l1_hits"] += 1
                return value
            value = self._l2_get(key)
            if value is not None:
                self.stats["l2_hits"] += 1
                self._l1_put(key, value)
                return value
            self.stats["misses"] += 1
            return default

    def set(self, key, value):
        key = str(key)
        with self._lock:
            self._l1_put(key, value)
            self._l2_put(key, value)

    def delete(self, key):
        key = str(key)
        with self._lock:
            self.l1.pop(key, None)
            with self.conn:
                self.conn.execute("DELETE FROM cache_kv WHERE key = ?", (key,))

    def get_or_load(self, key, loader):
        """Singleflight: concurrent misses for one key share one loader call."""
        key = str(key)
        hit = self.get(key)
        if hit is not None:
            return hit
        with self._lock:
            if key in self._inflight:
                event, box = self._inflight[key]
                leader = False
            else:
                value = self._l1_get(key)
                if value is not None:
                    self.stats["l1_hits"] += 1
                    return value
                value = self._l2_get(key)
                if value is not None:
                    self.stats["l2_hits"] += 1
                    self._l1_put(key, value)
                    return value
                event = threading.Event()
                box = {}
                self._inflight[key] = (event, box)
                self.stats["loads"] += 1
                leader = True
        if not leader:
            event.wait()
            if "error" in box:
                raise box["error"]
            return box["value"]
        try:
            value = loader()
            self.set(key, value)
            box["value"] = value
            return value
        except BaseException as exc:  # noqa: B036 - propagate to waiters
            box["error"] = exc
            raise
        finally:
            with self._lock:
                self._inflight.pop(key, None)
            event.set()

    def clear(self):
        with self._lock:
            self.l1.clear()
            with self.conn:
                self.conn.execute("DELETE FROM cache_kv")

    def snapshot(self):
        with self._lock:
            return {"l1_size": len(self.l1), "l1_max": self.l1_max, "stats": dict(self.stats)}