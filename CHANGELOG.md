# Changelog

All notable changes to this project are documented in this file.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning: [SemVer](https://semver.org).
Changes that alter the inferred mappings are listed separately under *Changed (results)*.

## [Unreleased]

### Changed

- Faster `redirect_scraping` and `favicon_download`. Both scrapers slept 0.1 s per
  collected result, which never throttled the workers but put a floor of 0.1 s per
  website on each stage (about 43 and 32 minutes on a full run); the sleep is gone.
  `scraping.html.delay_between_requests` now spaces request starts across all workers
  and defaults to `0`, the request rate the workers already had; the favicon scraper
  gets the same setting. HTTP connection pools are sized for the number of workers.
  **Check your `config.yaml`:** a config that still sets `delay_between_requests: 0.1`
  (the old default, and what `borges init` wrote) now really limits the redirect scraper
  to 10 requests per second, which makes `redirect_scraping` far slower than before. Set
  it to `0` to keep the previous request rate.
- Failed lookups are cached: unreachable websites and failed or invalid favicons are
  recorded on disk (`*.redirect-failed`, `*.favicon-failed`) and a rerun reports the
  same error without contacting the host again. New setting
  `scraping.{html,favicon}.failure_cache_max_age_days` (default `7`; `0` refetches every
  failure). The first run gives the same results as before; a rerun within that window
  no longer retries hosts that failed. Running out of file descriptors (`EMFILE`,
  `ENFILE`) is a local problem and is never cached; the scraper logs one warning to
  lower `max_workers` or raise `ulimit -n`.
- Scraper errors are reported as the underlying exception (for example
  `404 Client Error: ...`) instead of tenacity's `RetryError[...]` wrapper.

### Changed (results)

- The scraper timeout is split into connect and read. New setting
  `scraping.{html,favicon}.connect_timeout`, default `10` s; `timeout` (read) stays
  `30` s. A website that does not accept a connection within 10 s is now recorded as
  failed, so it gets no final URL and no favicon and cannot group its AS with others
  through redirects or favicons; before, it had 30 s on each of three attempts. Set
  `connect_timeout: 30` to give such hosts 30 s again (on one attempt, see below).
- Only transient errors are retried: connection reset, read timeout, HTTP 429 and 5xx.
  DNS failures, refused connections, connect timeouts, TLS certificate errors and other
  HTTP 4xx fail on the first attempt (they used to be retried three times with 4-10 s
  waits, which cost about 98 s per dead host). `retry_attempts` is now honored as the
  total number of attempts instead of a hard-coded 3. A host that failed on the first
  attempt but would have answered a few seconds later is now recorded as failed.
- The redirect scraper no longer keeps cookies from one website to the next. All workers
  shared one HTTP session whose cookie jar collected the cookies of every site visited;
  `http.cookiejar` walks the whole jar on every request, so requests got slower as the
  run went on (from 0.8 ms to about 400 ms per request at 20,000 domains), and most of
  the stage's 2 h 13 min was spent there. Each worker thread now has its own session
  and each website starts with an empty jar. Its connections are closed when the
  website is done, so open sockets stay at about one per worker. Cookies set along a site's own redirect
  chain, and between its HEAD and GET requests, are still sent, so redirects that need
  a cookie resolve as before. The difference: a host reached again from another
  website's URL no longer sees cookies from the earlier visit, so a redirect that
  depended on them can end at a different final URL. Listed here because the final
  URL feeds the redirect and favicon groupings; which earlier visits happened to share
  a jar used to depend on thread timing, so those results were not reproducible
  anyway.

## [1.2.0] - 2026-11-03

### Added

- Open-weight models on your own GPU (vLLM, SGLang, llama.cpp, Ollama), documented in
  `docs/local-llm.md` with example profiles for Qwen3, GLM and Kimi in
  `docs/llm-backends/`. New `api.llm` settings, all off by default so the paper's
  `gpt-4o-mini` run is unchanged: `structured_output` (constrain `as_detection` to its
  JSON schema), `max_concurrency` (parallel requests in both LLM stages), `seed`,
  `max_tokens`, `extra_body` (server-specific options such as turning off thinking) and
  `cache_dir` (store every answer on disk; reruns send no requests).
- Documentation site built with MkDocs from `docs/`, at
  <https://nu-aqualab.github.io/borges/>. It replaces the previous website; the old URL
  redirects there and keeps hosting the artifacts and the paper.
- `docs/open-weight-evaluation.md`: a full run with Qwen3 on Ollama compared with the
  published September 2025 artifacts.
- `<think>` blocks of reasoning models are removed before an answer is parsed.
- `as_detection` logs how many LLM answers failed or could not be parsed; the error is
  kept on each `ASRelationship`.

### Changed

- The LLM settings moved from `api.openai` to `api.llm`. `api.openai` is still accepted
  as an alias. `api_key` is optional when `base_url` is set.

### Fixed

- `as_detection` failed with `TypeError` under pandas 3: the cleared `notes`/`aka` of
  blocklisted ASNs are NaN there, not None.
- `api.openai.request_delay` and `retry_delay` were silently ignored (the delay between
  requests was always 0 and the wait after a 429 error 60 s). They are now read; the
  default `config.yaml` sets `request_delay: 0`, so runs keep their speed.

## [1.1.0] - 2026-10-01

First release on PyPI (`pip install borges`).

### Added

- The default configuration (the paper's prompts, blocklists and PeeringDB exclusions)
  and the reference favicons now ship inside the package. `borges init` writes the full
  configuration, so a pip install behaves like a repository checkout.
- `borges download`: fetch PeeringDB and AS2Org snapshots from CAIDA (previously only
  `scripts/download_data.py`, which still works).
- Release workflow: a `vX.Y.Z` tag publishes to PyPI (trusted publishing) and creates the
  GitHub release. CI builds the package and smoke-tests the wheel in a clean environment.

- Merge guard for network consolidation (`processing.merge_guard`, **off by default**):
  favicon groups must share a website brand; websites of lookup services (RIR RDAP,
  bgp.tools, …) are dropped; an unverified weak link cannot join two established
  organizations on its own; one extracted relationship cannot join two large
  organizations; and the PeeringDB pass ignores single-ASN ties where WHOIS disagrees
  (the AS4004 pattern, optional and off by default). WHOIS and PeeringDB organizations
  count as corroborating links. Decisions go to `merge_guard_review_*.json`. On the
  2025-09-29 run, groups combining ≥ 20 WHOIS organizations drop from 6 to 0, and
  wrong-merge pairs in the changed groups drop by 96% while 92% of correct pairs are
  kept. On the 2025-08 replays, Level3 and Orange stay apart without hand blocklists
  (see `docs/merge-guard-evaluation.md`).
- `scripts/evaluate_merge_guard.py`: replay consolidation offline from a finished run
  (no scraping, no LLM calls), compare it with the original output, and sweep guard
  settings with `--set key=value`.

- `api.openai.base_url`: run the LLM stages against any OpenAI-compatible server (e.g.
  a local Ollama), so no paid API key is required.
- `CITATION.cff` (with the paper's DOI), `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`,
  `SECURITY.md`, `AGENTS.md`, issue and pull request templates, `CODEOWNERS` and
  Dependabot.
- `.git-blame-ignore-revs` for the bulk `black` reformat.

### Changed

- Python 3.10+ is required (3.9 is end-of-life). CI tests 3.10–3.13.
- README restructured. It now documents running without a paid key and the stage list
  (including `network_consolidation`).
- Code formatted with `black` 26, pinned to `<27` in the dev extras.

### Fixed

- `borges init` crashed when no `config.yaml` existed yet.
- `--config` / `BORGES_CONFIG` was ignored by the LLM client and analyzers, which
  re-read `./config.yaml`.
- CI had never passed: it called `flake8`, which was not installed; replaced by `ruff`.

### Changed (results)

- `DataCleaner.clean_url` now rejects website URLs whose host has no dot (e.g.
  `https://short`). Such URLs cannot resolve, so they could not produce redirects or
  favicons before either.

## [1.0] - 2025-08-20

Restructured from research scripts into a Python package with the `borges` CLI
(tagged `v1.0` on GitHub; `pyproject.toml` said 0.2.0 at the time).
