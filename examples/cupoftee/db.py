"""A simple object database. As long as the server is not running in
multiprocess mode that's good enough.

Supports optional TTL (time-to-live) for entries, allowing automatic
expiration of stale data. TTL values are serialized using werkzeug's
age formatting utilities for consistency with HTTP cache semantics.
"""
import dbm
from datetime import timedelta
from pickle import dumps
from pickle import loads
from threading import Lock
from time import time

from werkzeug.http import dump_age
from werkzeug.http import parse_age


class Database:
    def __init__(self, filename):
        self.filename = filename
        self._fs = dbm.open(filename, "cf")
        self._local = {}
        self._ttl = {}
        self._lock = Lock()

    def __getitem__(self, key):
        with self._lock:
            return self._load_key(key)

    def _is_expired(self, key):
        """Check if a key has exceeded its TTL."""
        if key not in self._ttl:
            return False
        expires_at, _ = self._ttl[key]
        return time() > expires_at

    def _load_key(self, key):
        if key in self._local:
            if self._is_expired(key):
                self._local.pop(key, None)
                self._ttl.pop(key, None)
                raise KeyError(key)
            return self._local[key]
        rv = loads(self._fs[key])
        self._local[key] = rv
        return rv

    def __setitem__(self, key, value):
        self._local[key] = value

    def set_with_ttl(self, key, value, ttl):
        """Store a value with a time-to-live.

        :param key: The storage key.
        :param value: The value to store.
        :param ttl: Time-to-live as seconds (int/float) or timedelta.
        """
        with self._lock:
            self._local[key] = value
            if isinstance(ttl, timedelta):
                seconds = ttl.total_seconds()
            else:
                seconds = float(ttl)
            if seconds <= 0:
                raise ValueError("TTL must be positive")
            self._ttl[key] = (time() + seconds, seconds)

    def get_ttl_remaining(self, key):
        """Return the remaining TTL for a key, or None if no TTL is set."""
        with self._lock:
            if key not in self._ttl:
                return None
            expires_at, _ = self._ttl[key]
            remaining = expires_at - time()
            if remaining <= 0:
                return timedelta(seconds=0)
            return timedelta(seconds=remaining)

    def get_ttl_metadata(self, key):
        """Return a formatted string of the TTL metadata for a key.

        Uses werkzeug's HTTP age formatting for consistent serialization
        of duration values.
        """
        with self._lock:
            if key not in self._ttl:
                return None
            _, original_ttl = self._ttl[key]
            age_td = timedelta(seconds=original_ttl)
            return dump_age(age_td)

    def __delitem__(self, key):
        with self._lock:
            self._local.pop(key, None)
            self._ttl.pop(key, None)
            if key in self._fs:
                del self._fs[key]

    def __del__(self):
        self.close()

    def __contains__(self, key):
        with self._lock:
            try:
                self._load_key(key)
            except KeyError:
                pass
            return key in self._local

    def setdefault(self, key, factory):
        with self._lock:
            try:
                rv = self._load_key(key)
            except KeyError:
                self._local[key] = rv = factory()
            return rv

    def expire_stale(self):
        """Remove all expired entries from the database."""
        with self._lock:
            stale_keys = [k for k in self._ttl if self._is_expired(k)]
            for key in stale_keys:
                self._local.pop(key, None)
                self._ttl.pop(key, None)

    def sync(self):
        with self._lock:
            self.expire_stale.__wrapped__(self) if hasattr(
                self.expire_stale, "__wrapped__"
            ) else None
            # Remove expired keys before syncing
            stale_keys = [k for k in self._ttl if self._is_expired(k)]
            for key in stale_keys:
                self._local.pop(key, None)
                self._ttl.pop(key, None)
            for key, value in self._local.items():
                self._fs[key] = dumps(value, 2)
            # Persist TTL metadata alongside values
            if self._ttl:
                ttl_data = {}
                for key, (expires_at, original_ttl) in self._ttl.items():
                    age = timedelta(seconds=original_ttl)
                    ttl_data[key] = dump_age(age)
                self._fs["__ttl_meta__"] = dumps(ttl_data, 2)
            self._fs.sync()

    def _restore_ttl_metadata(self):
        """Restore TTL metadata from persistent storage."""
        try:
            ttl_data = loads(self._fs["__ttl_meta__"])
            for key, age_str in ttl_data.items():
                age_td = parse_age(age_str)
                if age_td is not None:
                    seconds = age_td.total_seconds()
                    self._ttl[key] = (time() + seconds, seconds)
        except (KeyError, Exception):
            pass

    def close(self):
        try:
            self.sync()
            self._fs.close()
        except Exception:
            pass
