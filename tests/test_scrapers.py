"""Tests for the redirect and favicon scrapers against a local fake HTTP server.

No test reaches the network: every request goes to 127.0.0.1.
"""

import errno
import json
import logging
import os
import socket
import ssl
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from unittest import mock

import pytest
import requests
import yaml
from PIL import Image
from tenacity import wait_none
from urllib3.exceptions import (
    MaxRetryError,
    NameResolutionError,
    NewConnectionError,
    ProtocolError,
)

import borges.config as config_module
from borges.config import load_config, set_config
from borges.resources import default_config_path
from borges.scrapers import FaviconScraper, RedirectScraper
from borges.scrapers._http import (
    RequestRateLimiter,
    is_out_of_file_descriptors,
    is_transient,
)


def _png() -> bytes:
    buf = BytesIO()
    Image.new("RGB", (4, 4), (255, 0, 0)).save(buf, format="PNG")
    return buf.getvalue()


PNG = _png()


class FakeServer:
    """Threaded HTTP server on 127.0.0.1 that counts requests.

    Paths:
        /ok/<x>          200
        /redirect/<x>    301 to /ok/<x>
        /status/<code>   that status code
        /flaky/<x>       HEAD always 503; GET 503 the first time, then 200
        /slow/<x>        200 after 0.5 s
        /setcookie/<x>   302 to /needcookie/<x>, setting cookie token_<x>=1
        /needcookie/<x>  200 if the request carries token_<x>=1, else 403
        /echo/<x>        200; records the Cookie header it received
        /favicon?...     PNG, or garbage if the url parameter contains "bad"
    """

    def __init__(self, keep_alive=False):
        self.counts = Counter()
        self.cookies_seen = {}
        self.lock = threading.Lock()
        server = self

        class Handler(BaseHTTPRequestHandler):
            # HTTP/1.1 keeps connections open between requests, as real sites do
            protocol_version = "HTTP/1.1" if keep_alive else "HTTP/1.0"

            def log_message(self, *args):
                pass

            def _respond(self, send_body):
                path = self.path
                with server.lock:
                    server.counts[(self.command, path)] += 1
                status, headers, body = 200, {}, b"ok"
                cookie = self.headers.get("Cookie", "")
                if path.startswith("/setcookie/"):
                    key = path.split("/", 2)[2]
                    status = 302
                    headers["Location"] = "/needcookie/" + key
                    headers["Set-Cookie"] = f"token_{key}=1; Path=/"
                elif path.startswith("/needcookie/"):
                    key = path.split("/", 2)[2]
                    status = 200 if f"token_{key}=1" in cookie else 403
                elif path.startswith("/echo/"):
                    with server.lock:
                        server.cookies_seen[path] = cookie
                elif path.startswith("/redirect/"):
                    status = 301
                    headers["Location"] = "/ok/" + path.split("/", 2)[2]
                elif path.startswith("/status/"):
                    status = int(path.split("/")[2])
                elif path.startswith("/flaky/"):
                    gets = server.counts[("GET", path)]
                    status = 200 if self.command == "GET" and gets > 1 else 503
                elif path.startswith("/slow/"):
                    time.sleep(0.5)
                elif path.startswith("/favicon"):
                    if "missing" in path:
                        status = 404
                    elif "unavailable" in path:
                        status = 503
                    body = b"not an image" if "bad" in path else PNG
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if send_body:
                    self.wfile.write(body)

            def do_HEAD(self):
                self._respond(send_body=False)

            def do_GET(self):
                self._respond(send_body=True)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.httpd.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, args=(0.05,), daemon=True
        )
        self.thread.start()

    def requests_for(self, path):
        with self.lock:
            return sum(n for (_, p), n in self.counts.items() if p == path)

    def total(self):
        with self.lock:
            return sum(self.counts.values())

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


@pytest.fixture
def server():
    fake = FakeServer()
    yield fake
    fake.close()


@pytest.fixture
def configure(tmp_path, server, monkeypatch):
    """Load the default config with data under tmp_path and scraping overrides."""
    previous = config_module._config
    # Never send the requests to 127.0.0.1 through a proxy from the environment
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.lower(), raising=False)
    monkeypatch.setenv("NO_PROXY", "*")

    def apply(html=None, favicon=None):
        data = yaml.safe_load(default_config_path().read_text())
        data["paths"]["base_dir"] = str(tmp_path / "data")
        data["logging"]["log_dir"] = str(tmp_path / "logs")
        data["scraping"]["html"].update(html or {})
        data["scraping"]["favicon"].update(
            {"google_favicon_api": server.url + "/favicon", **(favicon or {})}
        )
        path = tmp_path / "config.yaml"
        path.write_text(yaml.safe_dump(data))
        set_config(load_config(path))

    apply()
    yield apply
    config_module._config = previous


def _redirect_scraper(cache_dir):
    scraper = RedirectScraper(cache_dir=cache_dir)
    scraper._retry_wait = wait_none()  # no 4-10 s pauses between attempts
    return scraper


def _favicon_scraper(cache_dir):
    scraper = FaviconScraper(cache_dir=cache_dir)
    scraper._retry_wait = wait_none()
    return scraper


# --- rate limiter -----------------------------------------------------------


def test_rate_limiter_off_by_default():
    limiter = RequestRateLimiter()
    start = time.monotonic()
    for _ in range(1000):
        limiter.wait()
    assert time.monotonic() - start < 0.5


def test_rate_limiter_spaces_starts_across_threads():
    limiter = RequestRateLimiter(0.03)
    starts = []
    lock = threading.Lock()

    def worker():
        for _ in range(5):
            limiter.wait()
            with lock:
                starts.append(time.monotonic())

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    starts.sort()
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    assert len(starts) == 20
    assert min(gaps) >= 0.025


# --- redirect scraper ---------------------------------------------------------


def test_many_fast_urls_have_no_sleep_floor(configure, server, tmp_path):
    # The old collector slept 0.1 s per result: 200 URLs took at least 20 s.
    configure(html={"max_workers": 20})
    scraper = _redirect_scraper(tmp_path / "cache")
    urls = [f"{server.url}/ok/{i}" for i in range(200)]

    start = time.monotonic()
    results = scraper.scrape_urls(urls)
    elapsed = time.monotonic() - start

    assert len(results) == 200
    assert all(r.error is None for r in results)
    assert elapsed < 5


def test_delay_between_requests_spaces_redirect_requests(configure, server, tmp_path):
    configure(html={"max_workers": 10, "delay_between_requests": 0.05})
    scraper = _redirect_scraper(tmp_path / "cache")
    urls = [f"{server.url}/ok/{i}" for i in range(10)]

    start = time.monotonic()
    scraper.scrape_urls(urls)
    elapsed = time.monotonic() - start

    # 10 request starts 0.05 s apart need at least 0.45 s
    assert elapsed >= 0.44


def test_favicon_connection_pool_sized_to_workers(configure, tmp_path):
    # All favicon requests go to one host through one shared session
    configure(favicon={"max_workers": 64})
    scraper = _favicon_scraper(tmp_path / "favicons")
    adapter = scraper.session.get_adapter("https://example.org")
    assert adapter._pool_maxsize == 64
    assert adapter._pool_connections == 64

    scraper._ensure_pool(128)
    assert scraper.session.get_adapter("http://x")._pool_maxsize == 128


def test_cookie_set_in_redirect_chain_is_sent_on_next_hop(configure, server, tmp_path):
    scraper = _redirect_scraper(tmp_path / "cache")
    result = scraper.scrape_url(f"{server.url}/setcookie/abc", use_cache=False)
    assert result.error is None
    assert str(result.final_url) == f"{server.url}/needcookie/abc"


def test_cookies_do_not_leak_between_websites(configure, server, tmp_path):
    # One worker: site A is fetched before site B, in the same thread
    configure(html={"max_workers": 1})
    scraper = _redirect_scraper(tmp_path / "cache")
    results = scraper.scrape_urls(
        [f"{server.url}/setcookie/a", f"{server.url}/echo/b"], use_cache=False
    )
    assert all(r.error is None for r in results)
    assert server.counts[("HEAD", "/needcookie/a")] == 1  # A got its cookie
    assert server.cookies_seen["/echo/b"] == ""  # B did not


def test_cookie_jar_does_not_grow_with_urls(configure, server, tmp_path):
    configure(html={"max_workers": 4})
    scraper = _redirect_scraper(tmp_path / "cache")
    urls = [f"{server.url}/setcookie/k{i}" for i in range(60)]
    results = scraper.scrape_urls(urls, use_cache=False)
    assert all(r.error is None for r in results)
    assert 1 <= len(scraper._sessions) <= 4
    # Each jar holds at most the cookie of the last website it fetched
    assert all(len(session.cookies) <= 1 for session in scraper._sessions)

    scraper.close()
    assert scraper._sessions == []


def test_cached_success_round_trips(configure, server, tmp_path):
    scraper = _redirect_scraper(tmp_path / "cache")
    url = f"{server.url}/redirect/a"

    first = scraper.scrape_urls([url])[0]
    assert first.error is None
    assert str(first.final_url) == f"{server.url}/ok/a"
    assert [str(u) for u in first.redirects] == [url]
    requests_after_first = server.total()

    second = _redirect_scraper(tmp_path / "cache").scrape_urls([url])[0]
    assert server.total() == requests_after_first  # served from cache
    assert second.final_url == first.final_url
    assert second.redirects == first.redirects
    assert second.original_url == first.original_url
    assert second.error is None


def test_failure_is_cached_with_live_shape(configure, tmp_path):
    cache_dir = tmp_path / "cache"
    url = "http://dead.invalid/"
    scraper = _redirect_scraper(cache_dir)
    with mock.patch.object(
        scraper, "_fetch_redirects", side_effect=OSError("host is down")
    ) as fetch:
        live = scraper.scrape_urls([url])[0]
    assert fetch.call_count == 1
    assert live.error == "host is down"
    assert list(cache_dir.glob("*.redirect-failed"))

    rerun = _redirect_scraper(cache_dir)
    with mock.patch.object(rerun, "_fetch_redirects") as fetch:
        cached = rerun.scrape_urls([url])[0]
        single = rerun.scrape_url(url)
    fetch.assert_not_called()

    for result in (cached, single):
        assert result.original_url == live.original_url
        assert result.error == live.error
        assert result.final_url is None
        assert result.redirects == []
        assert result.html_content is None


def _age_failures(cache_dir, pattern, days):
    for path in cache_dir.glob(pattern):
        record = json.loads(path.read_text())
        record["timestamp"] -= days * 86400
        path.write_text(json.dumps(record))


def test_failure_cache_expires(configure, tmp_path):
    configure(html={"failure_cache_max_age_days": 7})
    cache_dir = tmp_path / "cache"
    url = "http://dead.invalid/"
    scraper = _redirect_scraper(cache_dir)
    with mock.patch.object(scraper, "_fetch_redirects", side_effect=OSError("down")):
        scraper.scrape_urls([url])

    _age_failures(cache_dir, "*.redirect-failed", days=8)

    rerun = _redirect_scraper(cache_dir)
    with mock.patch.object(
        rerun, "_fetch_redirects", return_value=(url, [], "http://alive.invalid/")
    ) as fetch:
        result = rerun.scrape_urls([url])[0]
    assert fetch.call_count == 1
    assert result.error is None
    assert str(result.final_url) == "http://alive.invalid/"
    # the success replaces the recorded failure
    assert not list(cache_dir.glob("*.redirect-failed"))


def test_failure_cache_can_be_ignored(configure, tmp_path):
    cache_dir = tmp_path / "cache"
    url = "http://dead.invalid/"
    scraper = _redirect_scraper(cache_dir)
    with mock.patch.object(scraper, "_fetch_redirects", side_effect=OSError("down")):
        scraper.scrape_urls([url])

    configure(html={"failure_cache_max_age_days": 0})
    rerun = _redirect_scraper(cache_dir)
    with mock.patch.object(
        rerun, "_fetch_redirects", side_effect=OSError("down")
    ) as fetch:
        rerun.scrape_urls([url])
    assert fetch.call_count == 1


def test_corrupt_failure_record_is_refetched(configure, tmp_path):
    cache_dir = tmp_path / "cache"
    url = "http://dead.invalid/"
    scraper = _redirect_scraper(cache_dir)
    scraper._get_failure_path(url).write_text("{not json")
    with mock.patch.object(
        scraper, "_fetch_redirects", side_effect=OSError("down")
    ) as fetch:
        scraper.scrape_urls([url])
    assert fetch.call_count == 1


def test_use_cache_false_writes_nothing(configure, tmp_path):
    cache_dir = tmp_path / "cache"
    scraper = _redirect_scraper(cache_dir)
    with mock.patch.object(scraper, "_fetch_redirects", side_effect=OSError("down")):
        scraper.scrape_urls(["http://dead.invalid/"], use_cache=False)
    assert not list(cache_dir.iterdir())


LONG = "x" * 300  # longer than a file name may be


def test_long_urls_do_not_stop_the_batch(configure, tmp_path):
    long_ok = f"http://ok.invalid/{LONG}"
    long_bad = f"http://bad.invalid/{LONG}"
    normal = [f"http://site{i}.invalid/" for i in range(5)]
    dead = "http://dead.invalid/"

    def fetch(url):
        if "bad" in url or "dead" in url:
            raise OSError("host is down")
        return (url, [], url)

    scraper = _redirect_scraper(tmp_path / "cache")
    with mock.patch.object(scraper, "_fetch_redirects", side_effect=fetch):
        results = scraper.scrape_urls(normal + [long_ok, long_bad, dead])
    by_url = {str(r.original_url): r for r in results}

    assert len(results) == 8
    for url in normal:
        assert by_url[url].error is None
        assert str(by_url[url].final_url) == url
    assert by_url[dead].error == "host is down"
    assert by_url[long_bad].error == "host is down"
    # The success cannot be cached; as before, it is reported as an error
    assert by_url[long_ok].error

    # A rerun reads the caches without tripping over the long names
    rerun = _redirect_scraper(tmp_path / "cache")
    with mock.patch.object(rerun, "_fetch_redirects", side_effect=fetch) as f:
        again = rerun.scrape_urls(normal + [long_ok, long_bad, dead])
    assert len(again) == 8
    assert f.call_count == 2  # only the two long URLs are fetched again

    # Without the cache the long URL simply succeeds
    with mock.patch.object(rerun, "_fetch_redirects", side_effect=fetch):
        result = rerun.scrape_urls([long_ok], use_cache=False)[0]
    assert result.error is None


def test_failing_favicon_cache_writes_do_not_stop_the_batch(
    configure, server, tmp_path
):
    cache_dir = tmp_path / "favicons"
    scraper = _favicon_scraper(cache_dir)
    good = "https://good.example/"
    unwritable = "https://unwritable.example/"
    bad = "https://bad.example/"  # not an image: a failure record is written
    real_save = scraper._save_to_cache
    real_failure_path = scraper._get_failure_path

    def save(url, data):
        if url == unwritable:
            raise OSError("File name too long")
        real_save(url, data)

    def failure_path(url):
        if url == bad:  # a directory that does not exist: the write fails
            return tmp_path / "missing" / "x.favicon-failed"
        return real_failure_path(url)

    with (
        mock.patch.object(scraper, "_save_to_cache", side_effect=save),
        mock.patch.object(scraper, "_get_failure_path", side_effect=failure_path),
    ):
        results = scraper.scrape_favicons([good, unwritable, bad])

    # As before, a favicon that cannot be cached is reported as missing
    assert results == {good: PNG}
    assert len(list(cache_dir.glob("*.favicon"))) == 1


# --- favicon scraper ----------------------------------------------------------


def test_many_favicons_have_no_sleep_floor(configure, server, tmp_path):
    # The old collector slept 0.1 s per result: 100 URLs took at least 10 s.
    configure(favicon={"max_workers": 20})
    scraper = _favicon_scraper(tmp_path / "favicons")
    urls = [f"https://site{i}.example/" for i in range(100)]

    start = time.monotonic()
    results = scraper.scrape_favicons(urls)
    elapsed = time.monotonic() - start

    assert len(results) == 100
    assert all(data == PNG for data in results.values())
    assert elapsed < 4


def test_delay_between_requests_spaces_favicon_requests(configure, server, tmp_path):
    configure(favicon={"max_workers": 10, "delay_between_requests": 0.05})
    scraper = _favicon_scraper(tmp_path / "favicons")
    urls = [f"https://site{i}.example/" for i in range(10)]

    start = time.monotonic()
    scraper.scrape_favicons(urls)
    assert time.monotonic() - start >= 0.44


def test_invalid_favicon_is_cached_as_failure(configure, server, tmp_path):
    cache_dir = tmp_path / "favicons"
    good, bad = "https://good.example/", "https://bad.example/"

    first = _favicon_scraper(cache_dir).scrape_favicons([good, bad])
    assert set(first) == {good}
    requests_after_first = server.total()

    # Pipeline code reads *.favicon; failure records must not match it
    assert len(list(cache_dir.glob("*.favicon"))) == 1
    assert len(list(cache_dir.glob("*.favicon-failed"))) == 1

    second = _favicon_scraper(cache_dir).scrape_favicons([good, bad])
    assert second == first
    assert server.total() == requests_after_first


def test_favicon_failure_cache_expires_and_force_fresh_ignores_it(
    configure, server, tmp_path
):
    cache_dir = tmp_path / "favicons"
    bad = "https://bad.example/"
    _favicon_scraper(cache_dir).scrape_favicons([bad])
    n = server.total()

    _favicon_scraper(cache_dir).scrape_favicons([bad], force_fresh=True)
    assert server.total() == n + 1

    _age_failures(cache_dir, "*.favicon-failed", days=8)
    _favicon_scraper(cache_dir).scrape_favicons([bad])
    assert server.total() == n + 2


# --- timeouts and retries -----------------------------------------------------


def test_timeout_is_split_into_connect_and_read(configure, tmp_path):
    configure(html={"timeout": 30, "connect_timeout": 10})
    scraper = _redirect_scraper(tmp_path / "cache")
    response = mock.Mock(status_code=200, history=[], url="https://example.org/")
    with mock.patch.object(scraper.session, "head", return_value=response) as head:
        scraper._fetch_redirects("https://example.org/")
    assert head.call_args.kwargs["timeout"] == (10, 30)

    favicons = _favicon_scraper(tmp_path / "favicons")
    assert favicons._timeout == (10, 30)


def test_404_is_fetched_once(configure, server, tmp_path):
    scraper = _redirect_scraper(tmp_path / "cache")
    result = scraper.scrape_url(f"{server.url}/status/404")
    assert "404" in result.error
    # HEAD, then the GET fallback, and no retry
    assert server.counts[("HEAD", "/status/404")] == 1
    assert server.counts[("GET", "/status/404")] == 1


def test_503_is_retried(configure, server, tmp_path):
    scraper = _redirect_scraper(tmp_path / "cache")
    result = scraper.scrape_url(f"{server.url}/flaky/x")
    assert result.error is None
    assert str(result.final_url) == f"{server.url}/flaky/x"
    # attempt 1: HEAD 503, GET 503; attempt 2: HEAD 503, GET 200
    assert server.counts[("GET", "/flaky/x")] == 2


def test_persistent_503_honors_retry_attempts(configure, server, tmp_path):
    configure(html={"retry_attempts": 2})
    scraper = _redirect_scraper(tmp_path / "cache")
    result = scraper.scrape_url(f"{server.url}/status/503")
    assert "503" in result.error
    assert server.counts[("GET", "/status/503")] == 2


def test_429_is_retried(configure, server, tmp_path):
    configure(html={"retry_attempts": 3})
    scraper = _redirect_scraper(tmp_path / "cache")
    scraper.scrape_url(f"{server.url}/status/429")
    assert server.counts[("GET", "/status/429")] == 3


def test_connection_refused_is_not_retried(configure, tmp_path):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()  # nothing listens on this port now

    scraper = _redirect_scraper(tmp_path / "cache")
    calls = []
    original = scraper._fetch_redirects_once

    def counting(url):
        calls.append(url)
        return original(url)

    with mock.patch.object(scraper, "_fetch_redirects_once", side_effect=counting):
        result = scraper.scrape_url(f"http://127.0.0.1:{port}/")
    assert result.error
    assert len(calls) == 1


def test_read_timeout_is_retried(configure, server, tmp_path):
    configure(html={"timeout": 0.1, "retry_attempts": 2})
    scraper = _redirect_scraper(tmp_path / "cache")
    result = scraper.scrape_url(f"{server.url}/slow/a")
    assert result.error
    assert server.counts[("HEAD", "/slow/a")] == 2


def test_favicon_404_is_fetched_once_and_503_retried(configure, server, tmp_path):
    configure(favicon={"retry_attempts": 3})
    scraper = _favicon_scraper(tmp_path / "favicons")
    assert scraper.scrape_favicons(["https://missing.example/"]) == {}
    assert server.total() == 1
    assert scraper.scrape_favicons(["https://unavailable.example/"]) == {}
    assert server.total() == 1 + 3


def _connection_error(cause):
    return requests.ConnectionError(MaxRetryError(None, "http://x/", cause))


@pytest.mark.parametrize(
    "exc",
    [
        _connection_error(
            NameResolutionError("x", None, socket.gaierror(-2, "Name unknown"))
        ),
        _connection_error(ConnectionRefusedError(111, "Connection refused")),
        requests.exceptions.SSLError(ssl.SSLCertVerificationError("bad cert")),
        requests.ConnectTimeout("connect timed out"),
        requests.HTTPError(response=mock.Mock(status_code=404)),
        requests.HTTPError(response=mock.Mock(status_code=403)),
        requests.exceptions.InvalidURL("nope"),
        ValueError("other"),
    ],
    ids=["dns", "refused", "tls", "connect-timeout", "404", "403", "invalid", "other"],
)
def test_permanent_errors_are_not_transient(exc):
    assert not is_transient(exc)


@pytest.mark.parametrize(
    "exc",
    [
        requests.ConnectionError(
            ProtocolError("Connection aborted.", ConnectionResetError(104, "reset"))
        ),
        requests.ReadTimeout("read timed out"),
        requests.HTTPError(response=mock.Mock(status_code=429)),
        requests.HTTPError(response=mock.Mock(status_code=500)),
        requests.HTTPError(response=mock.Mock(status_code=503)),
    ],
    ids=["reset", "read-timeout", "429", "500", "503"],
)
def test_transient_errors_are_retried(exc):
    assert is_transient(exc)


# --- file descriptors ---------------------------------------------------------


def _open_fds():
    return len(os.listdir("/proc/self/fd"))


@pytest.mark.skipif(not os.path.isdir("/proc/self/fd"), reason="needs /proc")
def test_open_sockets_stay_bounded(configure, tmp_path):
    # Keep-alive servers on several ports: each port is its own host pool
    servers = [FakeServer(keep_alive=True) for _ in range(6)]
    workers = 50
    try:
        configure(html={"max_workers": workers})
        scraper = _redirect_scraper(tmp_path / "cache")
        urls = [f"{servers[i % 6].url}/ok/{i}" for i in range(300)]

        baseline = _open_fds()
        peak = baseline
        done = threading.Event()

        def sample():
            nonlocal peak
            while not done.is_set():
                peak = max(peak, _open_fds())
                time.sleep(0.002)

        sampler = threading.Thread(target=sample)
        sampler.start()
        try:
            results = scraper.scrape_urls(urls, use_cache=False)
        finally:
            done.set()
            sampler.join()

        assert all(r.error is None for r in results)
        # Each worker holds about one connection (two descriptors, since the
        # server is in this process). Idle keep-alive pools would hold one per
        # port per worker: 6 x 50 x 2 = 600.
        assert peak - baseline <= 3 * workers

        # Once the server threads notice the closed connections, we are back
        deadline = time.monotonic() + 3
        while _open_fds() > baseline + 10 and time.monotonic() < deadline:
            time.sleep(0.05)
        assert _open_fds() <= baseline + 10
        scraper.close()
    finally:
        for server in servers:
            server.close()


def _emfile():
    return OSError(errno.EMFILE, "Too many open files")


def _new_connection_emfile():
    cause = NewConnectionError(None, "Failed to establish a new connection")
    cause.__cause__ = _emfile()
    return requests.ConnectionError(MaxRetryError(None, "http://x/", cause))


def test_out_of_file_descriptors_is_detected():
    assert is_out_of_file_descriptors(requests.exceptions.SSLError(_emfile()))
    assert is_out_of_file_descriptors(_new_connection_emfile())
    assert is_out_of_file_descriptors(OSError(errno.ENFILE, "file table full"))
    assert not is_out_of_file_descriptors(OSError(errno.ECONNREFUSED, "refused"))
    assert not is_out_of_file_descriptors(ValueError("other"))


def test_out_of_file_descriptors_is_not_cached(configure, tmp_path, caplog):
    cache_dir = tmp_path / "cache"
    errors = [requests.exceptions.SSLError(_emfile()), _new_connection_emfile()]
    urls = [f"http://site{i}.invalid/" for i in range(6)]
    scraper = _redirect_scraper(cache_dir)

    def fetch(url):
        raise errors[int(url[11]) % 2]

    with (
        caplog.at_level(logging.WARNING),
        mock.patch.object(scraper, "_fetch_redirects", side_effect=fetch),
    ):
        results = scraper.scrape_urls(urls)

    assert all(r.error for r in results)  # still an error for this run
    assert not list(cache_dir.glob("*.redirect-failed"))
    warnings = [r for r in caplog.records if "file descriptors" in r.getMessage()]
    assert len(warnings) == 1
    assert "max_workers" in warnings[0].getMessage()

    # An ordinary failure is still recorded
    with mock.patch.object(scraper, "_fetch_redirects", side_effect=OSError("down")):
        scraper.scrape_urls(["http://dead.invalid/"])
    assert len(list(cache_dir.glob("*.redirect-failed"))) == 1


def test_favicon_out_of_file_descriptors_is_not_cached(configure, tmp_path):
    cache_dir = tmp_path / "favicons"
    scraper = _favicon_scraper(cache_dir)
    with mock.patch.object(
        scraper, "_fetch_favicon", side_effect=requests.exceptions.SSLError(_emfile())
    ):
        assert (
            scraper.scrape_favicons(["https://a.example/", "https://b.example/"]) == {}
        )
    assert not list(cache_dir.glob("*.favicon-failed"))
