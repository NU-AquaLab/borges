# False merges in consolidation: investigation notes

In December 2026 the consolidation stage was audited to answer one question: why did
Orange (AS3215) once end up in the same group as a Saudi research network and a U.S.
university, and can it still happen? This page records what was found, what was changed,
what was tried and rejected, and what is still wrong. It is meant as project knowledge:
read it before changing how notes, favicons or consolidation work.

All measurements are offline replays of preserved runs with
`scripts/evaluate_merge_guard.py` (see [Merge guard evaluation](merge-guard-evaluation.md)
for the method). No pipeline was rerun and no LLM was called. Unless stated otherwise the
numbers are for the inputs of the published 2025-09-29 run and are written as
*groups / groups spanning ≥ 10 WHOIS organizations / groups spanning ≥ 20*.

## Summary

- The Orange case was real. In the runs of 2025-08-07 and 2025-08-08 the group "Sprint"
  had 341 ASNs from 34 WHOIS organizations: Orange, Sprint, Cogent, Level3/Lumen, King
  Abdul Aziz City for Science and Technology (KACST, AS8895 and AS20759) and the
  University of Delaware (AS2, AS34). Runs of 2025-08-05 were worse (1,294 and 3,632
  ASNs).
- It was a chain of five independent wrong or stale links, welded together because
  consolidation merges everything a link touches.
- Orange had been separated only by hand entries in `config.yaml`. KACST and the
  University of Delaware were **still merged** in the published 2025-09-29 result and in
  the 2026-11-04 open-weight run.
- Three root causes explain almost all large false groups: a regular expression that
  overrode the LLM, a favicon check that accepted rejections, and unconditional
  transitive merging.
- Five pull requests fix the causes rather than the cases
  ([#22](https://github.com/NU-AquaLab/borges/pull/22),
  [#23](https://github.com/NU-AquaLab/borges/pull/23),
  [#24](https://github.com/NU-AquaLab/borges/pull/24),
  [#25](https://github.com/NU-AquaLab/borges/pull/25),
  [#26](https://github.com/NU-AquaLab/borges/pull/26)).

| Code | Guard off | Guard on |
|---|---|---|
| Before the audit | 93,595 / 33 / 6 | 94,021 / 15 / 0 |
| Extraction, favicon and bookkeeping fixes (#22) | 93,604 / 32 / 6 | 94,056 / 12 / 0 |
| Plus the transit-context filter (#25) | 93,628 / 31 / 5 | 94,066 / 12 / 0 |
| Plus `trim_to_source`; guard on by default (#26) | not affected | 94,058 / 12 / 0 |

## How evidence becomes a merge

| Evidence | Group type | Remark |
|---|---|---|
| AS2Org (WHOIS) organization | base organization, `sibling_as` | One base organization per WHOIS `org_id` |
| LLM answer on `notes`/`aka` | `llm_detected` | The paper's information extraction |
| `AS<number>` found in `notes`/`aka` by a regular expression | `regex_detected` (since #22) | Before #22 it was silently added to the LLM answer |
| Same normalized website | `website` | |
| Same final URL after redirects | `redirect_target` | |
| Same favicon, accepted by the vision model | `favicon_match` | |
| PeeringDB organization | none; applied in a last pass | Merges final groups that share a PeeringDB organization |

With the merge guard off, the result is exactly the connected components of all these
links. The size of the clusters does not matter: one link with two ASNs joined Sprint
(66 ASNs) to Lumen (more than 130).

## The Orange chain

Reconstructed from the run of 2025-08-07 (PeeringDB 2025-07-17, AS2Org 2025-07-01).
Replaying the code of the time without the hand fixes reproduces the 341-ASN group
exactly.

| # | Link | Evidence | Verdict |
|---|---|---|---|
| 1 | AS3215 Orange → AS5583 Orange Business Services | WHOIS organization | true |
| 2 | AS5583 → AS4004 | PeeringDB organization "Orange Business Services" | true in PeeringDB |
| 3 | AS4004 → AS3646 Sprint | WHOIS organization `SPRN-ARIN` | stale WHOIS record: AS4004 is Sprint in WHOIS and Orange in PeeringDB |
| 4 | AS3646 → AS174 Cogent | both list `cogentco.com` as website | true (Cogent bought Sprint's wireline business) |
| 5 | AS174 → Cherry Servers (AS59642, AS216444) | notes: "Peering with: RETN AS9002; Cogent Communications Inc. AS174." | **false**: providers listed in notes |
| 6 | Cherry Servers → AS3356 Lumen | notes: "Peering with: Datacamp Limited AS60068; Lumen technologies inc. AS3356." | **false**: same cause |
| 7 | AS3356 → AS1 | WHOIS organization (Level 3) | true |
| 8 | AS1, AS2 → AS20759 SAIX route servers | notes documenting BGP communities: `(0:PEER-AS1) (0:PEER-AS2)` | **false**: placeholders read as AS1 (Level3) and AS2 (University of Delaware) |
| 9 | AS20759 → AS8895 KACST; AS2 → AS34 | WHOIS organizations | true |

What was done at the time, and whether it fixed anything:

| Bridge | Hand fix in 2025 | Effect |
|---|---|---|
| AS4004 | `peeringdb_asn_exclusions: [4004]` | Works, and is still needed. No general rule separates this case without losing more true merges than it prevents |
| Cherry Servers notes | Cherry Servers ASNs added to `asn_blocklist` | Worked for those ASNs only; any other network listing its providers produced the same link |
| SAIX placeholders | BGP-community patterns masked; AS34 and AS8895 added to `asn_blocklist` | The masking worked for AS20759. The blocklist entries never had any effect: the link came from another network's notes. A second SAIX record (AS211764, "except PEER-AS1&AS2") kept KACST and the University of Delaware merged |

## Root causes

### The regular expression overrode the LLM

`ASRelationshipAnalyzer` asked the LLM which ASNs in `notes`/`aka` are siblings and then
added every `AS<number>` a regular expression found in the same text, whatever the LLM
had answered. An upstream the model correctly ignored became a sibling anyway. The prompt
was fine; the code bypassed it.

- In the published run, 189 of 766 notes relationships exist only because of the regular
  expression (the LLM returned nothing).
- In the 2026-11-04 open-weight run, 200 of 1,250 sibling pairs are regex-only; for 100
  networks the model returned nothing and the regular expression created the whole group.
- The regex-only links are **not all wrong**. In a hand-read sample of 60 regex-only,
  cross-organization networks about three quarters are true siblings the model missed
  (27 F-root nodes pointing at AS3557, "acquired by GTT / AS3257", DigitalOcean AS14061)
  and one quarter are false. Deleting the regular expression would trade false merges for
  lost true ones.

### The favicon check accepted rejections

The favicon stage accepted a vision answer if it contained a substring such as
`same organization`, `related` or `belong to`. "REJECT — NOT THE SAME ORGANIZATION"
contains "same organization" and was accepted. On the cached answers of the 2026-11-04
run, 1,904 of 1,915 answers were accepted, 930 of them with explicit rejection wording.
In practice every favicon shared by two or more ASNs became a sibling group. This is why
blocklisting favicon hashes never converged: the same template favicons returned under
new hashes in every run.

### Unconditional transitive merging

Any link whose members sit in two clusters joins the clusters completely. The merge guard
addresses this but was off by default.

### Bookkeeping errors found on the way

| Finding | Status |
|---|---|
| WHOIS relationships were labeled `llm_detected`: 9,267 of the 10,033 "LLM" groups of the published run were WHOIS organizations | fixed in #22 (`sibling_as`) |
| The PeeringDB pass was not transitive: a cluster touching two existing clusters merged into the first only, and could emit a group twice. Not triggered in preserved runs | fixed in #22 |
| `website` group ids used Python's salted `hash()` and differed between runs | fixed in #22 (SHA-256) |
| The evaluation script replayed stored groups verbatim, so new exclusions looked ineffective on old runs | fixed in #22 |
| Consolidation ran twice per stage | fixed in #23 |
| `asn_blocklist` is applied inconsistently: on the 2025-09-29 inputs 5 blocklisted ASNs are back in final groups and 12 are missing from the output altogether | **open** |
| PeeringDB ASNs with no AS2Org record are dropped: 203 ASNs are in no final group and 6 multi-ASN PeeringDB organizations lose members | **open** |

## What an ASN in a PeeringDB note can mean

The central finding for anyone touching extraction: an ASN written in `notes` is a
sibling in most cases, but not in these, all seen in the published result.

| Pattern | Example | Effect before the fixes |
|---|---|---|
| Upstream or transit list | "currently receives full BGP table from: PLDT (AS9299), Infinivan (AS135607)" | St. Joseph Cable, PLDT, Infinivan and BBIX in one group of 56 ASNs / 12 organizations |
| Transit donors and hosts | QIX: "through AS21949 who generously donate IP transit"; Quad9 listing PCH, i3D.net, EdgeUno | "Netnod AB", 61 ASNs / 21 organizations: Netnod, PCH, Quad9, RIPE NCC, Ubisoft, EdgeUno |
| AS112, the anycast project many IXPs host | "hosting … ccTLD DNS servers and AS112 node" | "DNS-OARC", 51 ASNs / 13 organizations: unrelated IXPs joined through AS112 |
| Documentation placeholders | "except PEER-AS1&AS2" | KACST and the University of Delaware |
| RPSL policy pasted in notes | `import: from AS65000 accept ANY` | "Xfiber Internet" 17 / 10, "WIMAXNET" 20 / 13 |
| Private or made-up ASNs in community documentation | RTIX: `64111`, `64222`, `64333` | An Estonian state IXP joined to Megaport |
| Partner infrastructure | "over infrastructure from either AS34927 or AS58299" | "iFog GmbH" 19 / 11 |

Two observations that rule out simple filters:

- **The word is not the role.** "Peerings via AS16265", "See AS… for peering" and "All
  peering done through AS…" look like peering statements, but in PeeringDB they almost
  always mean that a **sibling** network handles peering (LeaseWeb, KPN, STRATO/IONOS).
  The bare words "peer", "transit" and "upstream" also appear in notes of true siblings.
  Only directional phrases are safe: "our upstreams", "receives transit from".
- **Popularity is not the role.** Networks rarely list their upstreams in notes. Cogent,
  Hurricane Electric and PCH are each named by only 2 other organizations, while GTT is
  named by 8 and Leaseweb by 9, nearly all of them their own acquisitions.

## What was changed

| Change | Pull request | Result |
|---|---|---|
| IANA special-purpose ASNs, placeholders (`PEER-AS1&AS2`) and shared-service ASNs (`processing.shared_asns`, default `[112]`) are never read from notes | #22 | KACST and the University of Delaware separate; the AS112 group goes from 51 ASNs / 13 organizations to 2 / 1 |
| LLM-reported and regex-only ASNs are kept apart; regex-only ASNs form `regex_detected` groups, a weak signal for the merge guard | #22 | No change with the guard off; with it on, a regex-only mention can attach a lone ASN but cannot join two established organizations |
| The favicon prompt ends with `VERDICT: SAME` or `VERDICT: DIFFERENT` and the verdict is parsed; answers without a verdict go through a negation-aware check | #22 | Rejections are no longer accepted |
| Lookup-service websites (`bgp.tools`, `rdap.*`) are dropped from favicon groups under the guard | #22 | "Vedege SAS", 8 unrelated personal ASNs, falls apart |
| `processing.notes_transit_context`: a regex-only ASN is dropped when its sentence says it is a transit provider, or its list is headed "peering with" | #25 | 27 pairs removed, 25 across organizations, all 25 read by hand and correct; no cross-organization sibling lost. "Netnod AB" 61 / 21 → 30 / 8; BBIX and PLDT separate |
| The transit-context filter also applies to ASNs the LLM reports | this page | Measured on a full run of 2026-12-18 (qwen3:8b): 28 of 1,126 LLM-reported pairs dropped, 24 across organizations; 21 of those are upstreams or RPSL lines, 3 are true (AllPoints Fibre) and stay joined by their PeeringDB and WHOIS organizations. 8 groups split, among them Lumen from Telefónica del Perú. See [Upstreams the LLM reports as siblings](#upstreams-the-llm-reports-as-siblings) |
| A favicon shared by websites on two or more registrable domains with the same name (`sewan.be`, `sewan.fr`, `sewan.nl`) is accepted without asking the vision model | this page | 17 more favicon groups kept, all true brands; no labeled false group accepted. See [The favicon verdict prompt, measured](#the-favicon-verdict-prompt-measured) |
| Merge guard on by default, with `trim_to_source` | #26 | No group spans 20 or more organizations; see [Merge guard evaluation](merge-guard-evaluation.md) |
| Consolidation computed once per stage, with the hot paths rewritten | #23 | Stage time 3.85 s → 0.84 s (guard off), 4.60 s → 1.05 s (guard on); output byte-identical |
| Loaders parse each input file once and no longer iterate DataFrames row by row | #24 | `load_data` 7.29 s → 1.14 s, `whois_processing` 5.46 s → 0.47 s; output byte-identical |

## What was tried and not adopted

| Idea | Why not |
|---|---|
| Blocklisting favicon hashes | Hashes change between runs; the cause was the acceptance check |
| Blocklisting ASNs one by one | Fixes a case, not the cause. AS34 and AS8895 were blocklisted in 2025 and stayed merged |
| Removing the regular expression (LLM answer only) | Fixes KACST, Quad9/PCH/Netnod and PLDT, but loses every true regex-only link. With a weaker model the loss is large: in the 2026-11-04 run Deutsche Telekom drops from 57 ASNs to 18 because the model returned 2 of the 12 subsidiaries AS3320 lists |
| A blocklist of frequently named ASNs | Measured at every threshold. At the best one it removes 34 links: 4 correct, about 29 true siblings |
| Filtering on single words ("transit", "upstream", "peer") | They appear in notes of true siblings; see above |
| Requiring that two networks name each other, or that the link fit a structural pattern | Not adopted: most true sibling mentions are one-directional, so it would drop real siblings. Not measured |
| Removing the large-organization rule of the merge guard | Leaves only 2 labeled sibling pairs apart, but Level3 and Orange merge again in both August replays |
| `peeringdb_tie_guard` for the AS4004 pattern | Blocks about four times more real merges than false ones; stays off, and the AS4004 exclusion stays |

## The favicon verdict prompt, measured

The verdict prompt of #22 was measured on the 2026-11-04 open-weight run
(`qwen3-vl:8b-instruct` through Ollama). The favicon stage was replayed offline from
that run's preserved favicons and redirects, without scraping and without rerunning
the pipeline: 1,567 favicon groups of two or more ASNs, 1,551 of them identical to the
run's accepted groups. Every group was asked again with the new prompt. The old
prompt's cached answers were recovered for 1,496 groups.

| New prompt, 1,567 answers | Single website | Several websites | All |
|---|---|---|---|
| `VERDICT: SAME` | 608 | 66 | 674 |
| `VERDICT: DIFFERENT` | 736 | 150 | 886 |
| No verdict (fallback: 3 accepted, 4 rejected) | 7 | 0 | 7 |

The seven answers without a verdict are single-website groups where the model kept
arguing about condition 2 ("the domains appear to belong to the same organization")
with only one domain to compare. They ran to 36,000 characters.

Hand labels: 129 true groups (one brand: Orange, CETIN, Sewan, Vodafone, NTT Data,
...) and 100 false groups (template icons: WordPress, Bootstrap, Joomla, Wix, hosting
panels, ...). They include every favicon group behind a final group spanning 10 or more
WHOIS organizations. The labels were made by looking at the icons and the websites
and have not been confirmed by a maintainer. The false groups are mostly template
icons, so precision on them says little about harder cases.

| Acceptance rule | True accepted | False accepted | Precision | Recall |
|---|---|---|---|---|
| Old prompt, old phrase check (the run) | 129 / 129 | 100 / 100 | 0.56 | 1.00 |
| Old prompt's answers, #22 fallback | 57 / 121 | 2 / 91 | 0.97 | 0.47 |
| New prompt, verdict | 74 / 129 | 2 / 100 | 0.97 | 0.57 |
| New prompt, verdict, plus same-name domains | 91 / 129 | 2 / 100 | 0.98 | 0.71 |

The model rejects many true brand groups, often with a bare `VERDICT: DIFFERENT`:
Orange (Africa sites, Orange Business, Jordan/Madagascar), CETIN, Yas, Axians, Sewan,
IONOS, Vero, NIC.br. It reads a corporate logo as "generic" under the prompt's
conservative wording. The two false groups it accepts are small: brconecta.com.br with
zaaztelecom.com.br, and smile-ixp.net with smn.lv.

Same-name domains: when the websites sharing a favicon fall on two or more registrable
domains with the same name (`axians.fr`, `axians.nl`, `axians.se`; `orange.jo`,
`wholesale.orange.com`), the group is accepted without asking the model. The rule
fires on 48 groups. The model already said SAME for 31 of them, and the other 17 are
all labeled true. Subdomains of one registrable domain (`bgp.he.net` and `he.net`) and
private suffixes (two `blogspot.com` sites) do not count.

Consolidation replay with the same network groups, only the favicon groups changed:

| Favicon groups | Guard | Groups | Spanning ≥ 2 orgs | ≥ 10 | ≥ 20 | Labeled multi-org true groups joined | False groups joined |
|---|---|---|---|---|---|---|---|
| Old (the run) | off | 93,443 | 1,211 | 31 | 9 | 87 / 87 | 100 / 100 |
| Old (the run) | on | 94,028 | 1,178 | 16 | 0 | 76 / 87 | 48 / 100 |
| New verdict | off | 94,066 | 1,079 | 18 | 2 | 69 / 87 | 2 / 100 |
| New verdict | on | 94,149 | 1,071 | 16 | 0 | 62 / 87 | 2 / 100 |
| New verdict + same-name domains | off | 94,052 | 1,086 | 18 | 2 | 77 / 87 | 2 / 100 |
| New verdict + same-name domains | on | 94,138 | 1,078 | 16 | 0 | 68 / 87 | 2 / 100 |

With the guard on, the same 16 groups span 10 or more organizations in every variant.
Favicons are not what holds them together. The favicon groups are needed only for
NTT (nttdata.com), Deutsche Telekom, Vodafone and Claro (CONECEL), all true
multinationals. The rest are held by notes links (i3D.net, DNS-OARC, BBIX, Ilir
Kurti, QCSTelecom, Telenet) or by shared websites (Digital Frankfurt, Sify).

Single-website groups: 736 of 1,351 were answered `DIFFERENT`, often because "there is
only one domain to compare". Accepting every single-website group without asking
changes nothing after consolidation (62 / 87 true groups joined with the guard on, as
with the verdict alone). Shared websites already join these ASNs, so this was not
adopted.

Stability: the 229 labeled groups were asked a second time with an empty cache and the
run's settings (temperature 0, seed 0, four requests at a time). All 229 answers were
identical, word for word. Other models, settings or Ollama versions were not tested.

## Upstreams the LLM reports as siblings

The transit-context filter first applied only to ASNs that the regular expression found
and the LLM did not report. On the 2025-09-29 run, applying it to the LLM's answer as
well separated Xfiber and WIMAXNET but dropped 3 true links, so it was left out.

A full run on 2026-12-18 (PeeringDB of 2026-12-17, `qwen3:8b`) showed the cost of that
choice. The note of AS274294 (Cable Vision Majes) reads:

```text
Upstream transit providers (IPv4 + IPv6):
- Cirion / Lumen - AS3356
- Fiberlux - AS262253
- Movistar / Integratel Peru - AS6147
```

The model reported all three as siblings, and Lumen, Telefónica del Perú and Fiberlux
ended in one group. The filter now applies to every ASN read from a note. Replaying the
consolidation of that run, with the merge guard on:

| | Before | After |
|---|---|---|
| LLM-reported pairs | 1,126 | 1,098 |
| Groups | 97,393 | 97,412 |
| Groups spanning 10 or more WHOIS organizations | 12 | 11 |

The 28 dropped pairs come from 15 notes. 4 are inside one WHOIS organization and change
nothing. Of the 24 across organizations, read one by one:

- 21 are upstreams, transit providers or RPSL `export:` lines: Cable Vision Majes
  (Lumen, Telefónica del Perú, Fiberlux), Prodware (Adista, Eurofiber), HostRoyale
  (EDGOO), IT Prosteer (Wnet, UARNet, Servisnet), World Connections (Ufinet), Akamind
  (OVH), Falcao Net (TELY, LinkNet), WIMAXNET (Algar, Ufinet Brasil, Link Brasil),
  CDmon (Colt, GTT) and KATNET (three upstreams).
- 3 are true: AllPoints Fibre writes that AS198440, AS208189 and AS208687 will "use
  AS5482 as their sole upstream peer". The four stay in one group because PeeringDB and
  WHOIS already place them in the same organizations.

Eight groups split:

| Before | After |
|---|---|
| Level 3 Parent, 138 ASNs / 6 organizations | Level 3 Parent 134 / 3, Integratel Perú 2, Econocable Media 1, Cable Vision Majes 1 |
| WIMAXNET, 24 / 12 | Ufinet Brasil 15 / 7, Algar Telecom 6 / 2 and three single ASNs |
| WAYCOM, 24 / 6 | Eurofiber France 17 / 3, WAYCOM 6 / 2, Prodware 1 |
| TELY, 20 / 5 | DB3 18 / 3, TELY 1, LinkNet 1 |
| EDGOO Networks, 16 / 2 | EDGOO 8, HostRoyale 8 |
| LLC EKSINTECH, 16 / 5 | Load.me 11 / 2, EKSINTECH 3, IT Prosteer 1, Servisnet 1 |
| LAKENETWORKS, 12 / 8 | two groups of 5 and two single ASNs |
| OVH, 11 / 6 | Akamind 7 / 4, OVH 4 / 2 |

Not measured: the 2025-09-29 run was not replayed with this change, and the 3 true
links reported lost there were not identified again. A true sibling that a note names
only in a transit sentence, and that no other evidence joins, is lost.

## What is still wrong or unverified

- **False links that remain with the guard off:** QIX ("provide connectivity to") still
  joins PCH, Netnod and RIPE NCC; iFog; RTIX and Megaport. With the guard on, QIX and
  iFog separate.
- **Transit mentions the phrases do not cover.** In the 2026-12-18 run two notes keep a
  false link after the filter: "our hosting provider AS29802 originates ... for us"
  (Akamind) and "GIGA+ (AS61832 and AS28598) as backup", which follows a semicolon
  after "Upstreams: ..." and so counts as another sentence (Falcao Net).
- **True siblings the guard separates:** of 275 hand-labeled sibling pairs, 8 end up
  apart, among them Deutsche Telekom from Hrvatski Telekom and Magyar Telekom, Astound
  from Wave, and GTT from Vtesse. Each is one note joining two large organizations, the
  exact pattern the rule exists to stop.
- **Labels are drafts.** The 369 labeled notes pairs and the merge guard labels were
  made by reading the records and have not been confirmed by a maintainer. A few are
  doubtful (aixit/IAG, AS8404/AS6830, Internetworking Atlantic/AS29988, Telekom
  Slovenije under Deutsche Telekom).
- **The favicon verdict prompt rejects true brands.** Measured with
  `qwen3-vl:8b-instruct` only (see above): even with the same-name rule, 38 of 129
  labeled true groups are rejected, among them Orange Business, Orange Africa, CETIN,
  Cellnex/Nexloop, Gamma and Taiwan Mobile. `gpt-4o-mini` was not measured. The merge
  guard then splits 9 accepted true groups (ARIN by the `rdap.` pattern, Seacom,
  Proact, Yas, GTD, T-Systems with Telekom.gr, ...).
- **A `max_tokens` cap can cut off the verdict.** Answers average 1,150 characters
  and reach 36,000 when the model loops. With `max_tokens: 256` and
  `max_tokens_field: max_tokens` (the Ollama profile has the cap commented out), many
  answers would end before the `VERDICT` line and fall back to the phrase check.
- **The transit-context phrases** were designed on the same run they were measured on
  and have not been tested on another.
- **Guard gaps:** a notes link between two small organizations is not checked (the rule
  needs 10 ASNs on both sides), and guard decisions depend on processing order, so a
  large organization can absorb small ones one at a time.
- **`asn_blocklist` semantics and PeeringDB-only ASNs** (table above) are open. The
  entries 34 and 8895 in `asn_blocklist` never had an effect and can be removed once the
  blocklist is fixed.
- **AS112 is the only entry of `processing.shared_asns`.** Other shared-service ASNs
  were not searched for systematically.
- **Output stability:** the detailed output was seen to vary with Python's hash seed
  (duplicate entries in `asn_details`). Not fixed.
- Statements about what `gpt-4o-mini` answered in 2025 are inferred from the stored
  confidence values, because raw answers of those runs were not kept. Keep raw LLM
  answers with every run.

## Probes for future changes

After any change to notes extraction, favicons or consolidation, replay the 2025-09-29
run and check where these ASNs end up:

| ASNs | Expectation |
|---|---|
| AS8895, AS2 | KACST and the University of Delaware in different groups |
| AS112 | With DNS-OARC only |
| AS42, AS19281 | PCH and Quad9 apart |
| AS9299 | PLDT apart from BBIX |
| AS3557 | ISC keeps its F-root nodes |
| AS3320 | Deutsche Telekom keeps T-Systems and the T-Mobile networks |
| AS3215, AS1239 | Orange and Sprint apart (needs the AS4004 exclusion) |
| AS3356 | Lumen only |
