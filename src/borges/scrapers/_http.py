"""Helpers shared by the scrapers: request spacing, pooled sessions, failure cache."""

import errno
import http.client
import json
import logging
import socket
import ssl
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

import requests
from requests.adapters import HTTPAdapter
from tenacity import Retrying, retry_if_exception, stop_after_attempt
from urllib3.exceptions import NameResolutionError, ProtocolError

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


def _exception_chain(exc: BaseException) -> Iterator[BaseException]:
    """Yield ``exc`` and every exception it wraps (requests and urllib3 nest them)."""
    seen = set()
    stack = [exc]
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        wrapped = [
            current.__cause__,
            current.__context__,
            getattr(current, "reason", None),
        ]
        wrapped.extend(current.args)
        stack.extend(e for e in wrapped if isinstance(e, BaseException))


# Errors that will fail the same way on a retry
_PERMANENT_CAUSES = (
    socket.gaierror,  # DNS resolution failed
    NameResolutionError,
    ConnectionRefusedError,
    ssl.SSLError,  # includes certificate errors
    ssl.CertificateError,
)
# A connection that broke mid-request; worth another try
_TRANSIENT_CAUSES = (
    ConnectionResetError,
    ConnectionAbortedError,
    BrokenPipeError,
    http.client.RemoteDisconnected,
    ProtocolError,
)


def is_transient(exc: BaseException) -> bool:
    """Return True if a failed request is worth retrying.

    Retried: connection reset or aborted, read timeout, HTTP 429 and 5xx.
    Not retried: DNS failure, connection refused, connect timeout, TLS errors,
    other HTTP 4xx and anything else.
    """
    if isinstance(exc, requests.HTTPError):
        status = exc.response.status_code if exc.response is not None else None
        return status is not None and (status == 429 or 500 <= status <= 599)
    if isinstance(
        exc, (requests.ReadTimeout, requests.exceptions.ChunkedEncodingError)
    ):
        return True
    if isinstance(exc, (requests.ConnectTimeout, requests.exceptions.SSLError)):
        return False
    if isinstance(exc, requests.ConnectionError):
        chain = list(_exception_chain(exc))
        if any(isinstance(e, _PERMANENT_CAUSES) for e in chain):
            return False
        return any(isinstance(e, _TRANSIENT_CAUSES) for e in chain)
    return False


def is_out_of_file_descriptors(exc: BaseException) -> bool:
    """Return True if ``exc`` comes from this machine running out of file
    descriptors (EMFILE/ENFILE), not from the remote site."""
    return any(
        isinstance(e, OSError) and e.errno in (errno.EMFILE, errno.ENFILE)
        for e in _exception_chain(exc)
    )


def call_with_retries(
    func: Callable[..., Any], *args: Any, attempts: int, wait: Any
) -> Any:
    """Call ``func`` up to ``attempts`` times, retrying only transient errors.

    The last error is re-raised unchanged.
    """
    retrying = Retrying(
        stop=stop_after_attempt(max(1, int(attempts))),
        wait=wait,
        retry=retry_if_exception(is_transient),
        reraise=True,
    )
    return retrying(func, *args)


class FailureCache:
    """Remember failed lookups on disk so a rerun does not repeat them.

    Each failure is a small JSON file with the error message and a Unix
    timestamp. Entries older than ``max_age_days`` are ignored and fetched
    again; ``max_age_days <= 0`` ignores every entry (failures are still
    recorded). Delete the files to forget them.
    """

    def __init__(self, max_age_days: float):
        self.max_age_seconds = float(max_age_days) * 86400.0
        self._warned_lock = threading.Lock()
        self._warned_fd = False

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

    def save_exception(self, path: Path, url: str, exc: BaseException) -> None:
        """Record that ``url`` failed with ``exc``, unless the failure is local.

        Running out of file descriptors says nothing about the site, so it is
        never cached; one warning per scraper tells the user what to change.
        """
        if is_out_of_file_descriptors(exc):
            with self._warned_lock:
                warn, self._warned_fd = not self._warned_fd, True
            if warn:
                logger.warning(
                    "Out of file descriptors (%s). Requests are failing locally; "
                    "these failures are not cached. Lower scraping.*.max_workers "
                    "or raise the limit with `ulimit -n`.",
                    exc,
                )
            return
        self.save(path, url, str(exc))

    @staticmethod
    def clear(path: Path) -> None:
        """Forget a recorded failure (after a later success). Never raises."""
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass
