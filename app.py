from collections import OrderedDict
from dataclasses import dataclass
from threading import RLock
from time import time
from flask import Flask, request, jsonify, abort
import os

app = Flask(__name__)

# ---------------- Cache Core ----------------

@dataclass
class _Entry:
    value: any
    expires_at: float | None  # unix timestamp; None = no TTL

class LRUCache:
    def __init__(self, capacity: int = 1000):
        if capacity <= 0:
            raise ValueError("capacity must be > 0")
        self.capacity = capacity
        self._data: OrderedDict[str, _Entry] = OrderedDict()
        self._lock = RLock()
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.expired = 0

    def _is_expired(self, entry: _Entry) -> bool:
        return entry.expires_at is not None and time() >= entry.expires_at

    def _purge_if_expired(self, key: str, entry: _Entry) -> bool:
        """Return True if expired and removed."""
        if self._is_expired(entry):
            del self._data[key]
            self.expired += 1
            return True
        return False

    def get(self, key: str):
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                self.misses += 1
                return None
            if self._purge_if_expired(key, entry):
                self.misses += 1
                return None
            self._data.move_to_end(key, last=True)  # mark as MRU
            self.hits += 1
            return entry.value

    def put(self, key: str, value, ttl_seconds: float | None = None):
        expires_at = (time() + ttl_seconds) if ttl_seconds and ttl_seconds > 0 else None
        with self._lock:
            self._data[key] = _Entry(value=value, expires_at=expires_at)
            self._data.move_to_end(key, last=True)
            while len(self._data) > self.capacity:
                self._data.popitem(last=False)  # evict LRU
                self.evictions += 1

    def delete(self, key: str) -> bool:
        """Delete key if present and not expired. Returns True if deleted."""
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return False
            if self._purge_if_expired(key, entry):
                # treat expired as not-found for deletes
                return False
            del self._data[key]
            return True

    def stats(self) -> dict:
        with self._lock:
            return {
                "capacity": self.capacity,
                "size": len(self._data),
                "hits": self.hits,
                "misses": self.misses,
                "evictions": self.evictions,
                "expired": self.expired,
            }

# Single cache instance (capacity via env var)
CACHE = LRUCache(capacity=int(os.environ.get("CACHE_CAPACITY") or 1000))

# ---------------- API ----------------

@app.put("/cache")
def put_item():
    """
    Body (JSON):
      {
        "key": "some_key",
        "value": any_json_value,
        "ttl_seconds": 60   // optional
      }
    """
    payload = request.get_json(silent=True)
    if not payload or "key" not in payload or "value" not in payload:
        abort(400, description="Provide JSON with 'key' and 'value'. Optional 'ttl_seconds'.")
    key = str(payload["key"])
    value = payload["value"]
    ttl = payload.get("ttl_seconds")
    try:
        ttl = float(ttl) if ttl is not None else None
    except (TypeError, ValueError):
        abort(400, description="'ttl_seconds' must be a number if provided.")
    CACHE.put(key, value, ttl_seconds=ttl)
    return jsonify({"status": "ok", "key": key, "ttl_seconds": ttl}), 200

@app.get("/cache/<key>")
def get_item(key: str):
    val = CACHE.get(key)
    if val is None:
        abort(404, description="Key not found or expired.")
    return jsonify({"key": key, "value": val}), 200

@app.delete("/cache/<key>")
def delete_item(key: str):
    deleted = CACHE.delete(key)
    if not deleted:
        abort(404, description="Key not found or expired.")
    # 204 No Content on successful delete
    return ("", 204)

@app.get("/metrics")
def metrics():
    return jsonify(CACHE.stats()), 200

@app.get("/health")
def health():
    return jsonify({"status": "up"}), 200

# ---------------- Main ----------------

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT") or 8000), debug=False)
