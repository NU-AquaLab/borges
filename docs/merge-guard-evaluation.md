# Merge guard: evaluation

The merge guard (`processing.merge_guard` in `config.yaml`) stops individual links from
joining unrelated organizations during consolidation. It is deterministic and **on by
default** (set `enabled: false` to reproduce the published 2025-09-29 mappings). This page
records how it was evaluated and how its defaults were chosen, so the numbers can be
reproduced and challenged.

## Why it exists

`NetworkGroupConsolidator` merges every organization that a link touches, and merges
chain. One wrong link anywhere in a chain therefore joins two companies. Each case used to
be fixed by hand, with an ASN blocklist, a PeeringDB exclusion or a favicon hash. These
are three traced examples:

| Run | Result | Chain |
|---|---|---|
| 2025-08-05 | Level3 (AS3356) and Orange (AS5511) inside a 1,294-ASN group | Lumen → Arelion → Orange, through two networks' PeeringDB notes that list their **upstream providers** |
| 2025-08-07 | Level3 and Orange inside "Sprint" (341 ASNs) | notes listing upstreams (Cherry Servers → Lumen, → Cogent) → `cogentco.com` → Sprint → **AS4004** (Sprint in WHOIS, Orange Business Services in PeeringDB) → Orange |
| 2025-09-29 | "Power Media" (54 ASNs), "United SA" (105 ASNs) | one favicon shared by unrelated websites; the same favicons came back under new hashes in later runs |

## Rules

| Link | Rule (default) |
|---|---|
| `favicon_match` spanning ≥ 3 WHOIS organizations | Split by **brand**, the first 5 letters of the registrable domain name, or the full name when it starts with a generic word (`inter`, `telec`, …). This is the paper's "same favicon and same domain" rule. |
| `website` | Dropped if it is a lookup service (`rdap.`, `whois.`, `bgp.tools`, …). In a `favicon_match` group, members whose website is a lookup service are dropped and the rest is split by brand |
| Unverified weak link (redirect, multi-brand favicon pair, ASNs in notes that only the regex found: `regex_detected`) | May not join two **established** organizations (≥ 2 ASNs) alone |
| Relationship the LLM extracted from notes (`llm_detected`) | May not join two **large** organizations (≥ 10 ASNs) alone. When the note's own network belongs to one of them, the other large organizations are left out and the rest of the note still merges (`trim_to_source`, on) |
| PeeringDB-organization pass | Optional (`peeringdb_tie_guard`, **off**): ignore single-ASN ties where WHOIS disagrees (the AS4004 pattern) |

"Alone" means no link of a *different* type connects the same organizations
(`llm_detected` and `regex_detected` come from the same notes and count as one type). WHOIS
organizations and PeeringDB organizations (the paper's OID_W and OID_P) count as such
links (`corroborate_with_peeringdb`, on). Every decision is written to
`data/output/merge_guard_review_<timestamp>.json`. The extraction step itself is
unchanged; only how its output is merged is constrained.

## Method

All runs are offline, without scraping or LLM calls. `scripts/evaluate_merge_guard.py`
replays `load_data` on a run's input snapshots, attaches the run's exported
`network_groups`, and consolidates with the guard off or on. `--set key=value` overrides
any `merge_guard` setting for threshold sweeps.

Replay fidelity:

- **2025-09-29 run** (PeeringDB 2025-08-01, AS2Org 2025-09-01): with the guard off, 88,297 groups are identical to the original output. All differences come from input drift (5,253 ASNs only in the local snapshots, 250 only in the original run).
- **2025-08-05 and 2025-08-07 runs** (July snapshots): the replays reproduce the original Level3+Orange groups exactly (1,294 and 341 ASNs).

**Labels.** Every group of the 2025-09-29 result that the strictest setting changes (131
groups, 574 pieces) was labeled: which pieces belong to the same company. Settings are
scored on ASN pairs inside these groups:

- **wrong merges:** pairs kept together that belong to different companies;
- **lost merges:** pairs separated that belong to the same company.

The labels are a **draft pending maintainer confirmation**. The sweep only uses looser
settings, so every change is inside the labeled groups.

## Choosing the defaults

| Setting | Wrong merges (pairs / groups) | Lost merges (pairs / groups) |
|---|---|---|
| Guard off | 16,543 / 94 | 0 / 0 |
| All rules, PeeringDB tie rule on | 0 / 0 | 7,196 / 42 |
| + PeeringDB organizations corroborate | 0 / 0 | 5,333 / 41 |
| **+ PeeringDB tie rule off (default)** | **598 / 2** | **2,788 / 34** |

- **The notes rule (large organizations) is kept.** Measured with the tie rule on, removing it lets 4,735 wrong-merge pairs back in to recover 1,799 lost ones. It alone keeps Level3 and Orange apart in the August replays.
- **PeeringDB organizations count as corroboration.** This loses fewer merges and adds no wrong ones.
- **The PeeringDB tie rule is off by default.** On the September run it costs 2,545 real pairs (for example Equinix, HP, Telefônica Brasil) to prevent 598 wrong ones (Vocus + Servers Australia, Lanet + Pitline). It no longer changes the August outcome.
- **The thresholds stay strict.** Setting `brand_check_min_orgs` to 5 or 10, or `established_org_size` to 3 or 5, recovers few real merges and lets wrong ones back in.

## Results with the defaults (first evaluation)

**2025-09-29 run** (same inputs, guard off → on, current hand blocklists kept):

| Final groups combining… | Off | On |
|---|---|---|
| ≥ 20 WHOIS organizations | 6 groups, 277 ASNs | 0 |
| ≥ 10 | 33 groups, 1,147 ASNs | 15 groups, 430 ASNs |
| ≥ 5 | 90 groups, 2,188 ASNs | 55 groups, 1,334 ASNs |
| ≥ 2 | 1,227 groups, 9,118 ASNs | 1,184 groups, 8,240 ASNs |

- **Labeled groups:** wrong-merge pairs fall by 96% (16,543 → 598), and 92% of correct pairs are kept.
- **Stay together:** Claro (América Móvil), Leaseweb, Orange, Telstra, Lumen, Verizon, AT&T, Cogent + Sprint wireline.
- **Still lost:**
  - Deutsche Telekom subsidiaries, linked only by AS3320's notes;
  - multi-brand companies linked by one favicon pair: Claranet FR/UK, Rackspace/Datapipe.

**August runs with all hand fixes removed** (no ASN blocklist, no PeeringDB exclusions):
Level3 and Orange stay separate in both. The 1,294-ASN group disappears.

**Remaining gaps:**

- **Sprint + Orange** still merge through AS4004's website (`orange-business.com`). A shared website looks the same whether it's real (Sprint's AS3646 lists `cogentco.com`) or comes from a stale WHOIS record. Keep `peeringdb_asn_exclusions` (AS4004).
- **Lumen absorbed by a large hosting group** in the 2025-08-05 replay: large organizations can still grow by absorbing small ones one at a time.

## Enabling it by default

Measured offline on the preserved 2025-09-29 run, rebuilt from its stored notes
relationships with the current extraction rules (regex-only ASNs kept apart,
`notes_transit_context` on), current hand blocklists kept:

| | Guard off | Guard on, whole notes dropped | **Guard on (default)** |
|---|---|---|---|
| Groups | 93,628 | 94,066 | **94,058** |
| ≥ 20 WHOIS organizations | 5 groups, 216 ASNs | 0 | **0** |
| ≥ 10 | 31 groups, 1,004 ASNs | 12 groups, 318 ASNs | **12 groups, 318 ASNs** |
| ≥ 5 | 87 groups, 2,049 ASNs | 50 groups, 1,219 ASNs | **51 groups, 1,258 ASNs** |
| ≥ 2 | 1,225 groups, 9,009 ASNs | 1,181 groups, 8,060 ASNs | **1,182 groups, 8,099 ASNs** |

The five groups of 20 or more organizations without the guard are favicon groups of
unrelated websites: "Deepnet" (34 ASNs, 31 organizations), "Ydio LLC" (36 / 25),
"United SA" (100 / 23), "Tim Kevin" (25 / 22), "ROS Telecom" (21 / 20). With the guard,
their largest pieces have 2, 3, 11, 11 and 1 organizations. The largest groups overall
(DoD NIC, VeriSign, Renater, ...) span one or two organizations and do not change.

Guard decisions on that run: 110 favicon groups split or rejected by brand, 4 by a
lookup-service website, 7 lookup-service `website` groups rejected; 20 favicon pairs,
1 redirect and 7 regex-only notes groups blocked as single weak links between
established organizations; 4 notes groups blocked as joining two large organizations
and 3 trimmed.

**Notes pairs.** Every cross-organization pair named in a PeeringDB note of that run
(369 pairs) was labeled by reading the note: 275 siblings, 65 not (transit, peering,
hosted services, RPSL), 29 unclear. Without the guard, 40 non-sibling pairs end up in
the same group; with it, 31. With notes dropped whole, 17 sibling pairs end up in
different groups; trimming keeps 9 of them:

| Note | Pairs | Before trimming | Default |
|---|---|---|---|
| AS3320 Deutsche Telekom: "Related networks: AS48951 T-Systems, AS5483 Magyar Telekom, AS5391 Croatian Telecom, ..." | 11 | all split (Hrvatski Telekom has 14 ASNs) | T-Systems, T-Mobile CZ, Slovak Telekom, OTE, T-Mobile Austria and Poland, Open Telekom Cloud, Telekom Slovenije join Deutsche Telekom (39 ASNs); Croatian Telecom and Magyar Telekom stay apart. Telekom Slovenije is not a Deutsche Telekom company; it joins because the note lists it, as it does without the guard |
| AS6079 Astound: "see AS11404 and AS7459" | 1 | split | Wave (17 ASNs) stays apart |
| AS8928 (AKA "50173 (Vtesse Networks)"), AS20500 Griffin ("seen behind AS8190") | 2 | split | Interoute/GTT (49 ASNs) and Griffin/Vtesse (11) stay apart |
| AS11468 Internetworking Atlantic: "also manages AS29988" | 1 | split | stays apart (20 and 18 ASNs) |
| AS8404 cablecom: "part of AS-AORTA" (AS6830), AS29551 aixit: "included in IAG" (AS31025) | 2 | split (regex only) | unchanged: weak-signal rule |

Trimming applies only when the note's network is itself in one of the large
organizations. Notes of small networks that name two large organizations are still
dropped whole: in the August replays below, trimming them would let QIX's list of
hosted services (PCH, Netnod, RIPE NCC) join a 50-ASN, 20-organization group.

The 8 pairs still lost each join two organizations of 10 or more ASNs (or 2 or more for
regex-only ASNs) on one note alone. Keeping them means dropping the rule: without the
large-organization rule only 2 labeled siblings are lost on the 2025-09-29 run, but
Level3 and Orange merge again in both August replays.

**August replays** (all hand fixes removed, notes stored without provenance): Level3 and
Orange stay apart with and without trimming. Trimming changes 14 groups on 2025-08-05
(Deutsche Telekom, Astound + Grande, Telstra, Akamai + Linode, and a smaller "Sprint"
group: 186 ASNs / 33 organizations instead of 207 / 46) and 2 on 2025-08-07; groups of
20 or more organizations stay at 4 and 0.

Reproduce: `scripts/evaluate_merge_guard.py --guard on` and `--set trim_to_source=false`.
