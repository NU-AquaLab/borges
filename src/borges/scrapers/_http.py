"""Helpers shared by the scrapers: request spacing, pooled sessions, failure cache."""

import json
import logging
import threading
import time
from pathlib import Path
from typing import Optional

import requests
from requests.adapters import HTTPAdapter

logger = logging.getLogger(__name__)


class RequestRateLimiter:
    """Space request starts at least ``min_interval`` seconds apart.

    One limiter is shared by all worker threads of a scraper, so the interval
    applies to the whole scraper, not to each thread. An interval of 0 (the
    default) turns it off.
    """

    def __init__(self, min_interval: float = 0.0):
        self.min_interval = max(0.0, float(min_interval or 0.0))
        self._lock = threading.Lock()
        self._next_start = 0.0

    def wait(self) -> None:
        """Block until the caller may start its next request."""
        if self.min_interval <= 0:
            return
        with self._lock:
            now = time.monotonic()
            start = max(now, self._next_start)
            self._next_start = start + self.min_interval
        delay = start - now
        if delay > 0:
            time.sleep(delay)


def mount_connection_pool(session: requests.Session, pool_size: int) -> None:
    """Size the session's connection pools for ``pool_size`` worker threads.

    The default adapter keeps 10 connections per host and 10 host pools, so
    with more workers connections are discarded and reopened.
    """
    pool_size = max(1, int(pool_size))
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    session.mount("http://", adapter)
    session.mount("https://", adapter)


class FailureCache:
    """Remember failed lookups on disk so a rerun does not repeat them.

    Each failure is a small JSON file with the error message and a Unix
    timestamp. Entries older than ``max_age_days`` are ignored and fetched
    again; ``max_age_days <= 0`` ignores every entry (failures are still
    recorded). Delete the files to forget them.
    """

    def __init__(self, max_age_days: float):
        self.max_age_seconds = float(max_age_days) * 86400.0

    def load(self, path: Path) -> Optional[str]:
        """Return the cached error for ``path``, or None if absent or expired."""
        if self.max_age_seconds <= 0:
            return None
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
            error = str(record["error"])
            timestamp = float(record["timestamp"])
        except OSError:
            # Missing, or unreadable (e.g. file name too long): nothing cached
            return None
        except (ValueError, KeyError, TypeError):
            # Corrupt record: drop it and fetch again
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass
            return None
        if time.time() - timestamp > self.max_age_seconds:
            return None
        return error

    def save(self, path: Path, url: str, error: str) -> None:
        """Record that ``url`` failed with ``error``. Never raises."""
        record = {"url": url, "error": error, "timestamp": time.time()}
        try:
            path.write_text(json.dumps(record), encoding="utf-8")
        except OSError as e:
            logger.debug("Could not record failure of %s: %s", url, e)

    @staticmethod
    def clear(path: Path) -> None:
        """Forget a recorded failure (after a later success). Never raises."""
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass
