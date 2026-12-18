# Methodology

This page summarizes the [paper](https://doi.org/10.1145/3730567.3732918) ([PDF](https://estcarisimo.github.io/assets/pdf/papers/2025-IMC-borges.pdf)).

## Signals

- **Organization IDs.** Borges starts from the organization IDs in CAIDA's AS2Org (WHOIS) and in PeeringDB.
- **PeeringDB text.** `gpt-4o-mini`, with few-shot prompts and temperature 0, extracts the sibling ASNs that operators write in `notes` and `aka`. Earlier work used regular expressions, which confuse phone numbers, years and prefix limits with ASNs.
- **Redirects.** Networks whose PeeringDB websites end at the same final URL are siblings. For example, Limelight (AS22822) and Edgecast (AS15133) both redirect to `www.edg.io`.
- **Favicons.** Websites with the same favicon and the same subdomain are grouped. A vision LLM classifies the other shared favicons. It separates company logos, such as the one Claro Chile and Claro Puerto Rico share, from framework defaults, such as Bootstrap's and WordPress's.

Borges then merges all groups that share an AS.

## Results

The paper used the July 2024 PeeringDB and AS2Org snapshots:

| Measure | Result |
|---|---|
| Sibling extraction from `notes` and `aka` (320 records checked by hand) | accuracy 0.947, precision 0.974, recall 0.94 |
| Favicon classifier (449 favicons checked by hand) | accuracy 0.986, precision 0.997, recall 0.984 |
| Organization Factor (new metric, 0 to 1) | 0.3576, which is 7% over AS2Org and 3.3% over as2org+ |
| Users newly attributed to large conglomerates | ≈192 million (≈5% of the Internet population) |

## Known limitations

- **No website history.** Nobody archives the websites listed in PeeringDB, so the code alone cannot reproduce a past run exactly. Keep your inputs and outputs.
- **Partial PeeringDB coverage.** Registration is voluntary, and entries can be incomplete or outdated. For example, some Microsoft ASNs are missing.
- **Input errors carry over.** If a PeeringDB record lists a wrong sibling, Borges extracts it. AS10026 listing AS2706 is one case.
- **Layered ownership is out of scope.** Borges does not link groups that span separate brands and regions, such as América Móvil's Claro and A1.
- **False merges through weak signals.** One favicon or website shared by unrelated networks can chain them into one group. The [merge guard](merge-guard-evaluation.md), on by default, prevents most of these. It can also split true siblings that only one PeeringDB note links, such as Deutsche Telekom and Hrvatski Telekom. The [investigation notes](consolidation-investigation.md) explain where false merges come from and what was tried.
- **Known false links.** `config.yaml` excludes them by hand. AS4004 is in `peeringdb_asn_exclusions` because it appears under Orange in PeeringDB and under Sprint in WHOIS. Blocklists cover shared PeeringDB listings and default favicons that join small networks to large operators.
- **LLM output varies by model.** The published numbers are for `gpt-4o-mini`. Other models need their own validation, such as the [open-weight evaluation](open-weight-evaluation.md).
