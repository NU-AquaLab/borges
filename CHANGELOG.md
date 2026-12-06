# Changelog

All notable changes to this project are documented in this file.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning: [SemVer](https://semver.org).
Changes that alter the inferred mappings are listed separately under *Changed (results)*.

## [Unreleased]

### Added

- `api.llm.max_tokens_field` selects the request field that carries `max_tokens`. The
  default, `max_completion_tokens`, keeps every request unchanged. Set `max_tokens` for
  Ollama, whose OpenAI-compatible endpoint ignores `max_completion_tokens`, so
  `max_tokens` had no effect there. `docs/llm-backends/ollama.yaml` sets it.

### Changed (results)

- On Ollama with `max_tokens` and `max_tokens_field: max_tokens` set, answers are now cut
  at the limit. A truncated `favicon_analysis` answer can lose the words its keyword
  check looks for (or a rambling one stops before reaching them), so some favicon
  groups can appear or disappear. Runs with the default settings, and every run against
  the OpenAI API, are unchanged.

### Changed

- `favicon_analysis` sends its per-group vision requests `api.llm.max_concurrency` at a
  time instead of one by one, and logs its progress and, at the end, its LLM request
  count and request time. The requests, their order with `max_concurrency: 1`, and the
  resulting groups are unchanged.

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
