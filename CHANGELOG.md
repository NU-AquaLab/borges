# Changelog

All notable changes to this project are documented in this file.
Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning: [SemVer](https://semver.org).
Changes that alter the inferred mappings are listed separately under *Changed (results)*.

## [Unreleased]

## [1.4.0] - 2026-12-19

### Added

- The outputs of two full runs are archived on Hugging Face as
  [`estcarisimo/borges`](https://huggingface.co/datasets/estcarisimo/borges): the September 2025 run and a
  December 2026 run made with this code and open-weight models. The README has a badge
  and the documentation links the archive instead of the September 2025 zip file.
- `borges --model NAME` (or `BORGES_MODEL`) replaces `api.llm.model` for one command,
  after any `--llm` profile. `scripts/check_llm_backend.py --model NAME` tries a model
  before a full run.
- `api.llm.input_price_per_mtok` and `output_price_per_mtok` set the price used for
  the `as_detection` cost estimate. Without them only `gpt-4o-mini` has an estimate;
  other models report 0 instead of `gpt-4o-mini`'s price.
- `api.llm.max_tokens_field` selects the request field that carries `max_tokens`. The
  default, `max_completion_tokens`, keeps every request unchanged. Set `max_tokens` for
  Ollama, whose OpenAI-compatible endpoint ignores `max_completion_tokens`, so
  `max_tokens` had no effect there. `docs/llm-backends/ollama.yaml` sets it.

### Changed

- Documentation: new page `docs/consolidation-investigation.md` records the audit of
  false merges in consolidation: the Orange chain, the root causes, what was changed,
  what was tried and rejected, and what is still open.
- Shorter README and documentation site. Each fact now has one page: the new
  `docs/reference.md` holds stages, commands, settings and output files, and
  `docs/local-llm.md` covers every LLM backend. Three errors are fixed: the mapping is
  in `consolidated_groups_*`, not `network_groups_*`; `export_results` writes Parquet and
  JSON, not CSV; and `borges report generate`, which is not implemented, is no longer listed.
- OpenAI shuts down `gpt-4o-mini`, the paper's model, on 14 January 2027. The README
  and documentation say so and explain how to choose another model. The default model
  is still `gpt-4o-mini`.
- `api.llm.vision_model` defaults to `api.llm.model`, so changing the model is one
  setting. The shipped `config.yaml` no longer sets it; set it only when the text model
  does not accept images.
- When the provider does not serve the model (HTTP 404, `model_not_found`, a retired
  model) or the model rejects a setting such as `temperature`, the pipeline stops at
  once with a message that names the model and how to change it, instead of recording
  an empty answer for every AS. Like a used-up quota, the stage is not checkpointed.
- `favicon_analysis` sends its per-group vision requests `api.llm.max_concurrency` at a
  time instead of one by one, and logs its progress and, at the end, its LLM request
  count and request time. The requests, their order with `max_concurrency: 1`, and the
  resulting groups are unchanged.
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
- Faster `network_consolidation`: about 4.5 times faster on the 2025-09-29 inputs
  (3.9 s to 0.8 s with the merge guard off, 4.6 s to 1.0 s with it on). The stage
  consolidated twice, once per exported DataFrame, and now consolidates once; Python's
  cyclic garbage collector is paused while it runs (it spent more than half the time
  traversing the loaded AS network); and several per-merge rebuilds are gone. The
  consolidated groups, their names and sources, both exported tables and
  `merge_guard_review` are unchanged.
- Faster loading: on the 2025-09-29 inputs `load_data` takes 1.1 s instead of 7.3 s and
  `whois_processing` 0.5 s instead of 5.5 s, with a lower peak memory. Each input file
  is now parsed once per run (the PeeringDB dump was parsed twice and the AS2Org file
  three times), the loaders no longer build a pandas Series per row, PeeringDB columns
  that are not used are not built, WHOIS ASNs are grouped by organization in one pass,
  and the cyclic garbage collector is paused while both stages run. The loaded AS
  network, the PeeringDB DataFrame and the WHOIS groups are unchanged.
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
- `website` group ids are derived with SHA-256 of the website (`website_<16 hex>`)
  instead of Python's `hash()`, which is salted per process, so the same website gets
  the same id in every run and `merge_guard_review` files can be compared between runs.
- `scripts/evaluate_merge_guard.py` replays a configuration the way a new run would: it
  rebuilds `website` groups from the replayed PeeringDB data (so
  `peeringdb_asn_exclusions` and the blocklists apply to them) and drops the notes
  groups of ASNs in `asn_blocklist`. Before, stored groups were replayed as they were,
  which made new exclusions look ineffective on old runs.
- `scripts/evaluate_merge_guard.py` gives stored notes groups their source ASN (from the
  group id), which `merge_guard.trim_to_source` needs, so replays match a new run.

### Changed (results)

- The transit-context filter (`processing.notes_transit_context`) now also drops ASNs
  that the LLM reports, not only those found by the regex alone. A note that lists
  "Upstream transit providers" made the model report the upstreams as siblings: in a
  full run of 2026-12-18 the note of AS274294 (Cable Vision Majes) joined Lumen AS3356,
  Telefónica del Perú AS6147 and Fiberlux AS262253. Replay of that run's consolidation,
  merge guard on: 28 of 1,126 LLM-reported pairs are dropped; 24 cross WHOIS
  organizations, of which 21 are upstreams or RPSL lines and 3 are true (AllPoints
  Fibre, which stays one group through its PeeringDB and WHOIS organizations). Groups go
  from 97,393 to 97,412 and groups spanning 10 or more WHOIS organizations from 12 to
  11. Examples: "Level 3 Parent" 138 ASNs / 6 organizations becomes 134 / 3; "WIMAXNET"
  24 / 12 becomes Ufinet Brasil 15 / 7 and Algar 6 / 2; "EDGOO NETWORKS" 16 becomes
  EDGOO 8 and HostRoyale 8. The 2025-09-29 run was not replayed with this change. See
  `docs/consolidation-investigation.md`.
- The merge guard (`processing.merge_guard`) is now **on by default**. Set
  `enabled: false` to reproduce the published 2025-09-29 mappings. New setting
  `merge_guard.trim_to_source` (on): when the large-organization rule stops a notes
  relationship and the note's own network is in one of the large organizations, the
  other large organizations are left out and the rest of the relationship still merges,
  instead of the whole relationship being dropped. Offline replay of the preserved
  2025-09-29 run with the current notes rules: groups go from 93,628 to 94,058; groups
  spanning 20 or more WHOIS organizations from 5 (216 ASNs) to 0, 10 or more from 31
  (1,004 ASNs) to 12 (318 ASNs). The five largest-span groups are favicon groups of
  unrelated websites and fall apart: "Deepnet" (34 ASNs, 31 organizations), "Ydio LLC"
  (36 / 25), "United SA" (100 / 23), "Tim Kevin" (25 / 22), "ROS Telecom" (21 / 20).
  Of 369 cross-organization pairs named in PeeringDB notes and labeled by hand, the
  non-sibling pairs grouped together go from 40 to 31 and 8 of the 275 sibling pairs
  end up apart (17 without `trim_to_source`). Kept by trimming: Deutsche Telekom
  (AS3320) with T-Systems, T-Mobile CZ, Slovak Telekom, OTE, T-Mobile Austria and
  Poland, Open Telekom Cloud (39 ASNs); Telekom Slovenije, which AS3320's note also
  lists, joins as it does without the guard. Still apart: Deutsche Telekom from
  Hrvatski Telekom and Magyar Telekom, Astound from Wave, Interoute/GTT from Griffin and
  Vtesse, Internetworking Atlantic from AS29988 (each one note joining two organizations
  of 10 or more ASNs), and AS8404/AS6830 (Liberty Global) and aixit/IAG (regex-only
  ASNs between organizations of 2 or more ASNs). In the 2025-08-05 and 2025-08-07
  replays without hand fixes, Level3 and Orange stay apart. See
  `docs/merge-guard-evaluation.md`.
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
  website is done, so open sockets stay at about one per worker. Cookies set along a
  site's own redirect chain, and between its HEAD and GET requests, are still sent, so
  redirects that need a cookie resolve as before. The difference: a host reached again
  from another website's URL no longer sees cookies from the earlier visit, so a
  redirect that depended on them can end at a different final URL. Listed here because
  the final URL feeds the redirect and favicon groupings; which earlier visits happened
  to share a jar used to depend on thread timing, so those results were not
  reproducible anyway.
- On Ollama with `max_tokens` and `max_tokens_field: max_tokens` set, answers are now cut
  at the limit. A truncated `favicon_analysis` answer can lose the words its keyword
  check looks for (or a rambling one stops before reaching them), so some favicon
  groups can appear or disappear. Runs with the default settings, and every run against
  the OpenAI API, are unchanged.
- Special-purpose and placeholder ASNs are no longer read from PeeringDB `notes` and
  `aka`, neither by the regex nor from the LLM answer. Rejected: IANA special-purpose
  and reserved numbers (0, 23456, 64496-131071, 4200000000-4294967295), the ASNs in the
  new setting `processing.shared_asns` (default `[112]`, the AS112 anycast project,
  which many unrelated IXPs host), and route-server placeholders written as
  `PEER-AS1&AS2`, `PEER-AS1/AS2` or `PEER-AS1, AS2` (only `PEER-AS1` was masked, so the
  regex read `AS2`). None of these numbers can name a sibling. Examples on the inputs of
  the published 2025-09-29 run: "University of Delaware" (7 ASNs, 2 WHOIS organizations)
  was KACST (Saudi Arabia) plus the University of Delaware, joined by AS211764's note
  "except PEER-AS1&AS2"; it is now KACST (5 ASNs) and the University of Delaware
  (2 ASNs). "DNS-OARC" (51 ASNs, 13 organizations: NIX.CZ, TorIX, Ninja-IX, United-IX,
  Hivane and other IXPs that each host an AS112 node) splits back into its members:
  DNS-OARC is 2 ASNs, Ninja-IX 30, NIX.CZ 4, TorIX 3, ... AS65000 (private use) leaves
  "Xfiber Internet" (17 to 16 ASNs). In all, 11 ASNs leave 11 of the 766 notes
  relationships (8 of them AS112) and 8 relationships become empty. Groups spanning 10
  or more WHOIS organizations: 33 to 32 with the merge guard off, 15 to 14 with it on
  (offline replay of the stored relationships, see `scripts/evaluate_merge_guard.py`).
- ASNs that only the regex finds in `notes`/`aka` are kept apart from the LLM's answer.
  The regex reads every `AS<n>` in the text, so upstream and peer lists ("Peering with:
  Datacamp AS60068; Lumen AS3356") became siblings whatever the LLM said; in the
  published 2025-09-29 run 190 of 766 notes relationships existed only because of it
  (the stored confidence shows where the LLM returned nothing).
  `ASRelationship` records `llm_asns` and `regex_only_asns` (also written to the
  `relationships` output), and each relationship now gives an `llm_detected` group with
  the LLM's ASNs and a new `regex_detected` group with the regex-only ones. WHOIS
  relationships give `sibling_as` groups instead of being labeled `llm_detected`, so
  `llm_detected` counts only notes relationships again. `regex_detected` is a weak
  signal of the merge guard (`merge_guard.weak_signals`): it can still attach a lone
  ASN to an organization but, with the guard on, cannot join two organizations of 2 or
  more ASNs unless another kind of evidence connects them. The guard counts
  `llm_detected` and `regex_detected` as one kind of evidence, since both come from the
  same notes, so one never corroborates the other. **With the guard off (the default)
  the groups are the same as before** (verified on the 2025-09-29 inputs); only
  `sources` (`notes_regex`) and group ids change. With the guard on, on the 2025-09-29
  inputs (after the change above), 9 regex-only groups are blocked and groups spanning
  10 or more WHOIS organizations go from 14 to 12. Blocked and false: Quad9's note
  listing its hosts (PCH AS42, i3D, EdgeUno, ...) and QIX's transit donors (the group of
  Netnod, PCH, Quad9, RIPE NCC and others, 24 ASNs / 14 organizations with the guard on,
  61 / 21 off, becomes Quad9 3 ASNs and PCH 4), iFog's "infrastructure from either
  AS34927 or AS58299", IT Prosteer's and AS203020's upstreams. Blocked and true (lost):
  AS8404 and AS6830 (both Liberty Global, "part of AS-AORTA"), AS29551 and AS31025
  (aixit, part of IAG); AS4770 and AS55736 is unverified.
- Regex-only notes ASNs are dropped when the notes name them only as transit providers
  or peers. New setting `processing.notes_transit_context` (on by default): an ASN that
  the regex finds in `notes`/`aka` and the LLM does not report is left out when every
  `AS<n>` mention of it is in a sentence with a transit phrase ("upstream(s)" but not
  "upstream for", "transit provider", "transit from", "receives/donates IP transit",
  "full BGP table", RPSL `import:`/`export:` lines), or in a list under a header line
  with such a phrase or "peering with" ("Peering with:", "Please see our upstreams'
  PeeringDB pages:"). Phrases are regular expressions in `config.yaml`; no ASN is
  listed. ASNs the LLM reports were not dropped at first (see the entry above). Bare "transit", "peering via" and
  "peer with" are not phrases: notes of true siblings use them ("AS9156 is the transit
  AS", "Peerings via AS16265", "Please peer with AS34854 instead"). Offline replay of
  the preserved 2025-09-29 run, merge guard off: 27 regex-only pairs in 13 of the 190
  regex-only relationships are dropped, 12 relationships become empty; 25 pairs cross
  WHOIS organizations and, read one by one, none is a sibling (Quad9's upstreams, QIX's
  transit donor Beanfield, PLDT and Infinivan as St. Joseph Cable's full-table
  providers, IT Prosteer's "upstream ISPs", Netia as SARNET's transit provider,
  HostRoyale's "Global Partner Upstream", RPSL `export: to AS…` lines of five Brazilian
  ISPs). The other 2 (Vocus, WIIT: "our upstream AS24961") are in the source's own
  WHOIS organization and change no group. Groups go from 93,604 to 93,628; groups
  spanning 10 or more WHOIS organizations from 32 to 31, 20 or more from 6 to 5.
  Examples: "Netnod AB" (61 ASNs, 21 organizations: Netnod, PCH, Quad9, RIPE NCC,
  i3D, EdgeUno, Beanfield, KanREN, ...) becomes "Netnod AB" 30 / 8, Beanfield 11,
  i3D.net 7, EdgeUno 5, Quad9 3; "BBIX, Inc" (56 / 12) becomes PLDT 29, BBIX 26 and
  St. Joseph Cable 1; "EDGOO NETWORKS" (15) becomes EDGOO 8 and HostRoyale 7. Unchanged:
  the F-root nodes with ISC AS3557 ("This ASN is used for peering with you" is another
  sentence), GTT AS3257, Deutsche Telekom AS3320, DigitalOcean AS14061. Still merged:
  QIX's "provide connectivity to PCH AS42/AS3856, Netnod I-ROOT AS8674, RIPE K-ROOT
  AS25152" and iFog's "infrastructure from either AS34927 or AS58299" (no transit
  phrase), and the RPSL lines of Xfiber and WIMAXNET, whose ASNs the LLM reported.
- The favicon stage reads the vision model's verdict instead of looking for phrases.
  It kept a favicon group whenever the answer contained "same organization", "related",
  "belong to", "claro", "telmex" or similar, so "REJECT — NOT THE SAME ORGANIZATION"
  kept the group: 1,904 of the 1,915 cached `qwen3-vl:8b-instruct` answers of the
  2026-11-04 open-weight run passed. The `favicon_analysis` prompt now ends by asking
  for one line, `VERDICT: SAME` or `VERDICT: DIFFERENT`, and only a final
  `VERDICT: SAME` keeps the group. Answers without that line (models that ignore it)
  are rejected when they use rejection wording ("reject", "not the same", "do not
  belong", "unrelated", "different organizations", ...) that is not itself negated
  ("not one of the rejected icons"), and otherwise accepted only with one of the
  phrases "same organization", "same company", "same brand", "belong to",
  "subsidiary"; the company names and the bare word "related" are gone. Failed
  requests (`Error: ...`) are rejections. `FaviconAnalysis.same_organization` holds the
  decision. On the 1,915 cached answers (no verdict line, so the fallback decides):
  843 accepted and 1,072 rejected, against 1,904 and 11 before; where the answer ends
  with an explicit yes or no (1,446 answers) the rule agrees with it 1,436 times
  (6 yes read as reject, 4 no read as accept). Expected effect: favicon groups of
  unrelated websites with a template icon ("Deepnet" 34 ASNs / 31 WHOIS organizations,
  "Ydio LLC" 36 / 26, "ROS Telecom" 21 / 20 on the 2025-09-29 inputs) are dropped at the
  source instead of only by the merge guard's brand check. Measured with
  `qwen3-vl:8b-instruct` on the 2026-11-04 run (the gpt-4o-mini answers of the published
  run were not kept): 674 of 1,567 groups get `VERDICT: SAME`, 886 `DIFFERENT` and 7 no
  verdict. On 229 hand-labeled groups the verdict keeps 74 of 129 true groups and 2 of
  100 false ones; the old phrase check kept all of both.
- A favicon shared by websites on two or more registrable domains with the same name
  (`sewan.be`, `sewan.fr`, `sewan.nl`; `orange.jo`, `wholesale.orange.com`) now keeps
  its group without asking the vision model. With the verdict prompt,
  `qwen3-vl:8b-instruct` rejected many such groups as "generic" logos. Measured offline
  on the 2026-11-04 run's 1,567 favicon groups, re-asked with the verdict prompt: the
  rule fires on 48 groups. The model had accepted 31 of them, and the other 17 are all
  true brands (Axians, IONOS, Orange Jordan/Madagascar, Proximus, Sewan, Yas, ...). Of
  229 hand-labeled groups, true groups kept go from 74 to 91 of 129, and false groups
  kept stay at 2 of 100. After consolidation with the merge guard, labeled
  cross-organization true groups joined go from 62 to 68 of 87, and groups spanning 2 or
  more WHOIS organizations go from 1,071 to 1,078. Subdomains of one registrable domain
  and private suffixes (`blogspot.com`) do not count. See
  `docs/consolidation-investigation.md`.
- Merge guard (when enabled): in a `favicon_match` group, ASNs whose website matches
  `merge_guard.third_party_website_patterns` (`bgp.tools`, `rdap.`, ...) are dropped and
  the rest of the group is split by brand, as was already done for `website` groups. A
  lookup service's favicon says nothing about the networks listed there. On the
  2025-09-29 inputs with the guard on, 4 favicon groups change: "Vedege SAS", 8
  unrelated personal networks whose websites are `bgp.tools` pages, and 4 LACNIC
  networks whose websites are `rdap.lacnic.net` pages fall apart into their members;
  "ARIN Operations" (91 ASNs) was ARIN plus the Navy Network Information Center, whose
  AS1988 and AS1989 list `rdap.arin.net` as website, and is now NNIC (85 ASNs) and ARIN
  (6 ASNs); a `bgp.he.net` page leaves a Hurricane Electric group. No change with the
  guard off.
- The final pass that merges groups sharing a PeeringDB organization is now transitive.
  When a PeeringDB organization touched two groups that were each already being merged
  with others, it was added to the first cluster only: the two clusters stayed apart
  and the shared group was written twice, so its ASNs appeared in two final groups.
  It now uses a union-find over the groups. No preserved run triggers it (no ASN is in
  two final groups on the 2025-09-29 inputs); listed here because it can change groups.

## [1.3.0] - 2026-11-18

### Added

- Cloudflare Workers AI as an LLM backend, with no GPU: profile
  `docs/llm-backends/workers-ai.yaml` (GLM-4.7-Flash for `as_detection`, Llama 4 Scout
  for `favicon_analysis`) and a section in `docs/local-llm.md`. The account ID and API
  token come from `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN`.
- `borges --llm PROFILE` (or `BORGES_LLM`) replaces `api.llm` with a profile for that
  command: a shipped one by name (`workers-ai`, `ollama`, `vllm-qwen3`, ...) or a YAML
  file. No need to copy a profile into `config.yaml` by hand. The shipped profiles are
  now included in the wheel.
- `scripts/check_llm_backend.py` sends a few real requests to the configured backend
  (or a profile given with `--llm`) and shows the answers, before a full run. It fails
  only when the backend does not work; siblings that differ from the expected ones are
  a warning about the model.
- `.env.template` and the `.env` written by `borges init` list the Workers AI
  variables.
- The README and getting-started guide list every LLM backend (OpenAI, Ollama, vLLM,
  Cloudflare Workers AI, other OpenAI-compatible servers, or skipping the LLM stages),
  with where each runs, how to select it and what it costs.

### Changed

- When the provider's daily quota is used up (Workers AI error 3036), the pipeline stops
  at once with a clear message instead of recording empty answers. The stage is not
  checkpointed; a rerun after the reset requests only the answers missing from
  `cache_dir`.
- A setting that uses an unset `${VAR}` in `api.llm.base_url`, or a missing Workers AI
  token, fails early and names the variable.

### Changed (results)

- `as_detection` accepts a bare list of ASNs (`[64497, 64498]`) or `null` as the
  model's answer, besides `{"ASs": [...]}`. The prompt's own examples show bare lists,
  and GLM-4.7-Flash on Workers AI answers that way. A bare list used to fail
  (`'list' object has no attribute 'get'`) and record no LLM siblings for that ASN; it
  now records them, after the usual check that each number appears in the text. A
  `null` answer was already read as no siblings. Answers in the requested format are
  read as before.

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
