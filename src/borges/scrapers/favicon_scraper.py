"""Favicon scraping functionality."""

import pickle
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import requests
from PIL import Image
from io import BytesIO
from tenacity import wait_exponential

from ..config import get_config
from ._http import (
    FailureCache,
    RequestRateLimiter,
    call_with_retries,
    mount_connection_pool,
)


class FaviconScraper:
    """Scrape favicons from websites."""

    def __init__(self, cache_dir: Optional[Path] = None):
        """Initialize favicon scraper.

        Args:
            cache_dir: Directory to cache favicons
        """
        config = get_config()
        self.config = config.scraping.favicon
        self.cache_dir = cache_dir or config.paths.favicon_cache_dir
        self.cache_dir.mkdir(parents=True, exist_ok=True)

        # Session for connection pooling, one pooled connection per worker
        self.session = requests.Session()
        self._pool_size = 0
        self._ensure_pool(self.config.max_workers)

        # All requests go to one host: optional spacing of request starts
        self._rate_limiter = RequestRateLimiter(self.config.delay_between_requests)
        # Favicons that failed or were not valid images
        self._failures = FailureCache(self.config.failure_cache_max_age_days)
        self._timeout = (self.config.connect_timeout, self.config.timeout)
        # Wait between attempts after a transient error
        self._retry_wait = wait_exponential(multiplier=1, min=4, max=10)

    def _ensure_pool(self, max_workers: int) -> None:
        """Make the connection pool at least as large as the worker count."""
        if max_workers > self._pool_size:
            mount_connection_pool(self.session, max_workers)
            self._pool_size = max_workers

    def _get_cache_path(self, url: str) -> Path:
        """Get cache file path for URL.

        Args:
            url: URL to cache

        Returns:
            Path to cache file
        """
        import hashlib

        # Create a hash-based filename to avoid filesystem length limits
        url_hash = hashlib.md5(url.encode("utf-8")).hexdigest()

        # Extract domain for readability (but keep it short)
        try:
            from urllib.parse import urlparse

            domain = urlparse(url).netloc
            # Limit domain length and make it filesystem-safe
            if domain:
                domain = domain.replace(".", "_")[:50]  # Limit to 50 chars
                filename = f"{domain}_{url_hash}.favicon"
            else:
                filename = f"{url_hash}.favicon"
        except:
            filename = f"{url_hash}.favicon"

        return self.cache_dir / filename

    def _get_failure_path(self, url: str) -> Path:
        """Get the path that records a failed favicon download for URL.

        The suffix differs from ``.favicon`` so that code reading
        ``*.favicon`` never sees these records.
        """
        return self._get_cache_path(url).with_suffix(".favicon-failed")

    def _is_cached(self, url: str) -> bool:
        """Check if favicon is already cached.

        Args:
            url: URL to check

        Returns:
            True if cached
        """
        return (
            self._get_cache_path(url).exists()
            or self._failures.load(self._get_failure_path(url)) is not None
        )

    def _load_from_cache(self, url: str) -> Optional[Tuple[str, bytes]]:
        """Load favicon data from cache.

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

    def _save_to_cache(self, url: str, data: Tuple[str, bytes]) -> None:
        """Save favicon data to cache.

        Args:
            url: Original URL
            data: Tuple of (url, favicon_bytes)
        """
        cache_path = self._get_cache_path(url)
        with open(cache_path, "wb") as f:
            pickle.dump(data, f)

    def _get_favicon_url(self, url: str) -> str:
        """Get Google favicon service URL.

        Args:
            url: Website URL

        Returns:
            Favicon service URL
        """
        params = self.config.api_params.copy()
        params["url"] = url

        # Build query string
        query_parts = []
        for key, value in params.items():
            if key == "url":
                query_parts.append(f"{key}={value}")
            else:
                query_parts.append(f"{key}={value}")

        query_string = "&".join(query_parts)
        return f"{self.config.google_favicon_api}?{query_string}"

    def _fetch_favicon(self, url: str) -> bytes:
        """Fetch favicon, retrying transient errors only.

        Args:
            url: Website URL

        Returns:
            Favicon bytes
        """
        return call_with_retries(
            self._fetch_favicon_once,
            url,
            attempts=self.config.retry_attempts,
            wait=self._retry_wait,
        )

    def _fetch_favicon_once(self, url: str) -> bytes:
        """Make one attempt at downloading the favicon of URL."""
        favicon_url = self._get_favicon_url(url)
        self._rate_limiter.wait()
        response = self.session.get(favicon_url, timeout=self._timeout)
        response.raise_for_status()
        return response.content

    def scrape_favicon(self, url: str, use_cache: bool = True) -> Optional[bytes]:
        """Scrape favicon for a single URL.

        Args:
            url: Website URL
            use_cache: Whether to use cache

        Returns:
            Favicon bytes or None
        """
        # Check cache first (favicons, then recorded failures)
        if use_cache:
            found, favicon_data = self._load_cached(url)
            if found:
                return favicon_data

        return self._fetch_and_cache(url, use_cache)

    def _load_cached(self, url: str) -> Tuple[bool, Optional[bytes]]:
        """Look URL up in the cache.

        Returns:
            (True, bytes) for a cached favicon, (True, None) for a recorded
            failure, and (False, None) when URL has to be fetched.
        """
        cached_data = self._load_from_cache(url)
        if cached_data:
            return True, cached_data[1]
        if self._failures.load(self._get_failure_path(url)) is not None:
            return True, None
        return False, None

    def _fetch_and_cache(self, url: str, use_cache: bool) -> Optional[bytes]:
        """Download the favicon for URL without consulting the cache.

        Returns:
            Favicon bytes, or None if the download failed or was not an image
        """
        failure_path = self._get_failure_path(url)
        try:
            favicon_data = self._fetch_favicon(url)
        except Exception as e:
            if use_cache:
                self._failures.save_exception(failure_path, url, e)
            return None

        # Validate it's an image
        try:
            img = Image.open(BytesIO(favicon_data))
            img.verify()
        except Exception as e:
            if use_cache:
                self._failures.save(failure_path, url, f"not a valid image: {e}")
            return None

        # Save to cache (only if favicon data is non-empty). As before, a
        # failing cache write yields None instead of stopping the batch.
        if use_cache and favicon_data and len(favicon_data) > 0:
            try:
                self._save_to_cache(url, (url, favicon_data))
                self._failures.clear(failure_path)
            except Exception:
                return None

        return favicon_data

    def scrape_favicons(
        self,
        urls: List[str],
        max_workers: Optional[int] = None,
        use_cache: bool = True,
        force_fresh: bool = False,
        progress_callback: Optional[callable] = None,
    ) -> Dict[str, bytes]:
        """Scrape favicons for multiple URLs in parallel.

        Args:
            urls: List of URLs
            max_workers: Maximum parallel workers
            use_cache: Whether to use cache
            force_fresh: Force fresh download even if cached
            progress_callback: Callback for progress updates

        Returns:
            Dictionary mapping URL to favicon bytes
        """
        if max_workers is None:
            max_workers = self.config.max_workers

        self._ensure_pool(max_workers)
        results = {}

        # Load cached results (one read per URL) if using cache and not
        # forcing fresh; the rest is fetched
        if use_cache and not force_fresh:
            urls_to_fetch = []
            for url in urls:
                found, favicon_data = self._load_cached(url)
                if not found:
                    urls_to_fetch.append(url)
                    continue
                if favicon_data:
                    results[url] = favicon_data
                if progress_callback:
                    progress_callback(1)
        else:
            urls_to_fetch = urls

        # Fetch remaining favicons in parallel. Request spacing, if configured,
        # is done by the shared rate limiter inside the workers.
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit all tasks (disable cache if force_fresh is True)
            effective_use_cache = use_cache and not force_fresh
            future_to_url = {
                executor.submit(self._fetch_and_cache, url, effective_use_cache): url
                for url in urls_to_fetch
            }

            # Process completed tasks
            for future in as_completed(future_to_url):
                url = future_to_url[future]
                try:
                    favicon_data = future.result()
                    if favicon_data:
                        results[url] = favicon_data
                except Exception:
                    pass

                if progress_callback:
                    progress_callback(1)

        return results

    def scrape_from_dataframe(
        self, df, url_column: str = "final_url", max_workers: Optional[int] = None
    ) -> Dict[str, bytes]:
        """Scrape favicons from URLs in a DataFrame.

        Args:
            df: DataFrame containing URLs
            url_column: Column name with URLs
            max_workers: Maximum parallel workers

        Returns:
            Dictionary mapping URL to favicon bytes
        """
        # Get unique URLs
        urls = df[url_column].dropna().unique().tolist()

        # Scrape favicons
        return self.scrape_favicons(urls, max_workers=max_workers)

    def close(self):
        """Close the scraper session."""
        self.session.close()
