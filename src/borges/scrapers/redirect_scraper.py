"""Redirect-only scraping functionality."""

import pickle
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import requests
from tenacity import wait_exponential

from ..config import get_config
from ..models import WebsiteInfo
from requests.adapters import HTTPAdapter

from ._http import FailureCache, RequestRateLimiter, call_with_retries


class RedirectScraper:
    """Scrape only redirect information from websites (no HTML content)."""

    def __init__(self, cache_dir: Optional[Path] = None):
        """Initialize redirect scraper.

        Args:
            cache_dir: Directory to cache redirect data
        """
        config = get_config()
        self.config = config.scraping.html
        self.cache_dir = cache_dir or config.paths.html_cache_dir
        self.cache_dir.mkdir(parents=True, exist_ok=True)

        # One session per worker thread, so no cookie jar or connection pool
        # is shared and mutated across threads. Each URL starts with an empty
        # jar (see _fetch_redirects): a jar holding cookies from thousands of
        # sites makes every request slower.
        self._local = threading.local()
        self._sessions: List[requests.Session] = []
        self._sessions_lock = threading.Lock()

        # Spacing of request starts across all worker threads (0 = off)
        self._rate_limiter = RequestRateLimiter(self.config.delay_between_requests)
        # Failed lookups, so reruns do not wait for dead hosts again
        self._failures = FailureCache(self.config.failure_cache_max_age_days)
        # (connect, read) timeouts: an unreachable host fails after the first
        self._timeout = (self.config.connect_timeout, self.config.timeout)
        # Wait between attempts after a transient error
        self._retry_wait = wait_exponential(multiplier=1, min=4, max=10)

    @property
    def session(self) -> requests.Session:
        """The calling thread's HTTP session, created on first use."""
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update({"User-Agent": self.config.user_agent})
            # A worker fetches one website at a time: a redirect chain rarely
            # needs more than two hosts, and one connection per host suffices
            adapter = HTTPAdapter(pool_connections=2, pool_maxsize=1)
            session.mount("http://", adapter)
            session.mount("https://", adapter)
            self._local.session = session
            with self._sessions_lock:
                self._sessions.append(session)
        return session

    def _get_cache_path(self, url: str) -> Path:
        """Get cache file path for URL.

        Args:
            url: URL to cache

        Returns:
            Path to cache file
        """
        # Replace slashes to create valid filename
        filename = url.replace("/", "_").replace(":", "_") + ".redirect"
        return self.cache_dir / filename

    def _get_failure_path(self, url: str) -> Path:
        """Get the path that records a failed lookup of URL."""
        return self._get_cache_path(url).with_suffix(".redirect-failed")

    def _is_cached(self, url: str) -> bool:
        """Check if URL is already cached.

        Args:
            url: URL to check

        Returns:
            True if cached
        """
        return (
            self._get_cache_path(url).exists()
            or self._failures.load(self._get_failure_path(url)) is not None
        )

    def _load_from_cache(self, url: str) -> Optional[Tuple[str, List[str], str]]:
        """Load URL data from cache.

        Args:
            url: URL to load

        Returns:
            Cached data or None
        """
        cache_path = self._get_cache_path(url)
        try:
            with open(cache_path, "rb") as f:
                return pickle.load(f)
        except OSError:
            # Missing, or unreadable (e.g. file name too long): not cached
            return None
        except Exception:
            # Corrupted cache file
            try:
                cache_path.unlink(missing_ok=True)
            except OSError:
                pass
        return None

    def _save_to_cache(self, url: str, data: Tuple[str, List[str], str]) -> None:
        """Save URL data to cache.

        Args:
            url: Original URL
            data: Tuple of (original_url, redirects, final_url)
        """
        cache_path = self._get_cache_path(url)
        with open(cache_path, "wb") as f:
            pickle.dump(data, f)

    def _fetch_redirects(self, url: str) -> Tuple[str, List[str], str]:
        """Fetch URL redirects without downloading content.

        Transient errors (connection reset, read timeout, HTTP 429 and 5xx)
        are retried up to ``retry_attempts`` attempts in total; others fail
        at once.

        Args:
            url: URL to fetch

        Returns:
            Tuple of (original_url, redirects, final_url)
        """
        # Start every website with an empty cookie jar. Cookies set along this
        # URL's own redirect chain (and by the HEAD before a GET fallback or a
        # retry) are still sent on the following requests.
        session = self.session
        session.cookies.clear()
        try:
            return call_with_retries(
                self._fetch_redirects_once,
                url,
                attempts=self.config.retry_attempts,
                wait=self._retry_wait,
            )
        finally:
            # The next website is another host: keep-alive connections would
            # only hold file descriptors open
            for adapter in session.adapters.values():
                adapter.close()

    def _fetch_redirects_once(self, url: str) -> Tuple[str, List[str], str]:
        """Make one attempt at fetching the redirects of URL."""
        # Use HEAD request to avoid downloading content
        self._rate_limiter.wait()
        response = self.session.head(url, timeout=self._timeout, allow_redirects=True)

        # If HEAD fails, fall back to GET with stream=True
        if response.status_code >= 400:
            response.close()
            self._rate_limiter.wait()
            response = self.session.get(
                url,
                timeout=self._timeout,
                allow_redirects=True,
                stream=True,  # Don't download the body
            )

        try:
            response.raise_for_status()

            # Extract redirect chain
            redirects = [hist.url for hist in response.history]
            final_url = response.url
        finally:
            # Release the connection; the body is never read
            response.close()

        return (url, redirects, final_url)

    def _load_cached(self, url: str) -> Optional[WebsiteInfo]:
        """Return the cached result for URL (success or failure), if any."""
        cached_data = self._load_from_cache(url)
        if cached_data:
            orig_url, redirects, final_url = cached_data
            return WebsiteInfo(
                original_url=orig_url,
                redirects=redirects,
                final_url=final_url,
                html_content=None,  # No HTML content
            )
        error = self._failures.load(self._get_failure_path(url))
        if error is not None:
            # Same shape as a live failure
            return WebsiteInfo(original_url=url, error=error)
        return None

    def _fetch_and_cache(self, url: str, use_cache: bool) -> WebsiteInfo:
        """Fetch URL without consulting the cache, then cache the outcome."""
        try:
            data = self._fetch_redirects(url)
        except Exception as e:
            if use_cache:
                self._failures.save_exception(self._get_failure_path(url), url, e)
            return WebsiteInfo(original_url=url, error=str(e))

        # As before, a failing cache write (e.g. a URL too long for a file
        # name) turns the result into an error instead of stopping the batch.
        try:
            orig_url, redirects, final_url = data
            if use_cache:
                self._save_to_cache(url, data)
                self._failures.clear(self._get_failure_path(url))

            return WebsiteInfo(
                original_url=orig_url,
                redirects=redirects,
                final_url=final_url,
                html_content=None,  # No HTML content
            )
        except Exception as e:
            return WebsiteInfo(original_url=url, error=str(e))

    def scrape_url(self, url: str, use_cache: bool = True) -> WebsiteInfo:
        """Scrape redirect information for a single URL.

        Args:
            url: URL to scrape
            use_cache: Whether to use cache

        Returns:
            Website information (without HTML content)
        """
        # Check cache first (successes, then recorded failures)
        if use_cache:
            cached = self._load_cached(url)
            if cached is not None:
                return cached

        return self._fetch_and_cache(url, use_cache)

    def scrape_urls(
        self,
        urls: List[str],
        max_workers: Optional[int] = None,
        use_cache: bool = True,
        progress_callback: Optional[callable] = None,
    ) -> List[WebsiteInfo]:
        """Scrape redirect information for multiple URLs in parallel.

        Args:
            urls: List of URLs to scrape
            max_workers: Maximum parallel workers
            use_cache: Whether to use cache
            progress_callback: Callback for progress updates

        Returns:
            List of website information
        """
        if max_workers is None:
            max_workers = self.config.max_workers

        results = []

        # Load cached results (one read per URL); the rest is fetched
        if use_cache:
            urls_to_fetch = []
            for url in urls:
                cached = self._load_cached(url)
                if cached is None:
                    urls_to_fetch.append(url)
                    continue
                results.append(cached)
                if progress_callback:
                    progress_callback(1)
        else:
            urls_to_fetch = urls

        # Fetch remaining URLs in parallel. Request spacing, if configured, is
        # done by the shared rate limiter inside the workers.
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = [
                executor.submit(self._fetch_and_cache, url, use_cache)
                for url in urls_to_fetch
            ]

            for future in as_completed(futures):
                results.append(future.result())

                if progress_callback:
                    progress_callback(1)

        return results

    def scrape_from_dataframe(
        self, df, url_column: str = "website", max_workers: Optional[int] = None
    ) -> Dict[str, WebsiteInfo]:
        """Scrape URLs from a DataFrame.

        Args:
            df: DataFrame containing URLs
            url_column: Column name with URLs
            max_workers: Maximum parallel workers

        Returns:
            Dictionary mapping URL to website info
        """
        # Get unique URLs
        urls = df[url_column].dropna().unique().tolist()

        # Scrape URLs
        results = self.scrape_urls(urls, max_workers=max_workers)

        # Create mapping
        url_to_info = {}
        for info in results:
            url_to_info[str(info.original_url)] = info

        return url_to_info

    def close(self):
        """Close the HTTP sessions of all worker threads."""
        with self._sessions_lock:
            sessions, self._sessions = self._sessions, []
        for session in sessions:
            session.close()
        self._local = threading.local()
