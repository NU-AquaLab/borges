# 🗺️ Borges

**Borges** (*Better ORGanizations Entities mappingS*) maps Autonomous Systems (ASes) to the organizations that operate them. It finds **sibling ASes** run by the same company, even when WHOIS lists them under different organizations. It combines CAIDA's WHOIS-based AS2Org and PeeringDB with two new signals: **LLM extraction** of sibling ASNs from PeeringDB's free-text fields, and **website inference** from redirect chains, domain similarity and favicons. It is the code of the ACM IMC 2025 paper [*Learning AS-to-Organization Mappings with Borges*](https://doi.org/10.1145/3730567.3732918).

[![CI](https://github.com/NU-AquaLab/borges/actions/workflows/ci.yml/badge.svg)](https://github.com/NU-AquaLab/borges/actions/workflows/ci.yml)
[![Website](https://img.shields.io/badge/website-nu--aqualab.github.io%2Fborges-blue.svg)](https://nu-aqualab.github.io/borges/)
[![Paper](https://img.shields.io/badge/DOI-10.1145%2F3730567.3732918-informational.svg)](https://doi.org/10.1145/3730567.3732918)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![PyPI](https://img.shields.io/pypi/v/borges.svg)](https://pypi.org/project/borges/)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)

> [!NOTE]
> **Mappings go stale quickly.** Companies merge, rebrand and disappear. Edgio vanished
> between the paper's submission and its presentation. The [published artifacts](https://nu-aqualab.github.io/borges/#downloads)
> are a September 2025 snapshot. To get current mappings, run Borges on fresh PeeringDB
> and AS2Org data. A full run with `gpt-4o-mini` costs about **US$3**. You can also run it
> with **no paid API key** (see [LLM backends](#-llm-backends-where-the-ai-inference-runs)).

> [!IMPORTANT]
> **OpenAI is retiring `gpt-4o-mini`**, the model used for the paper. According to
> [OpenAI's deprecations page](https://developers.openai.com/api/docs/deprecations), the API shuts it down
> on **14 January 2027** (announced 14 October 2026). From then on, choose another
> model with `borges --model NAME` or `api.llm.model` (see
> [Choosing a model](#choosing-a-model)), or run an open-weight model. Any other model
> gives mappings that differ somewhat from the paper's: a full run with Qwen3 agreed
> with `gpt-4o-mini` on 99.4% of sibling extractions
> ([evaluation](docs/open-weight-evaluation.md)). OpenAI recommends `gpt-6-luna` as the
> replacement; it has not been evaluated with Borges.

## ✨ Features

- 🏢 **Organization keys**: groups ASes by CAIDA AS2Org (WHOIS) organization IDs and PeeringDB organization IDs
- 🤖 **LLM sibling extraction**: few-shot prompting reads PeeringDB `notes` and `aka` fields and keeps only real sibling ASNs, not phone numbers, years or prefix limits
- 🔀 **Redirect analysis**: networks whose websites resolve to the same final URL are grouped together
- 🖼️ **Favicon analysis**: shared favicons plus similar domains reveal common branding; a vision LLM rejects framework defaults (WordPress, Bootstrap, …)
- 🧩 **Consolidation**: merges every signal into network groups, with blocklists for known false bridges
- 💾 **Robust pipeline**: nine stages with checkpoint/resume, parallel scraping with caching, and Parquet/JSON/CSV exports
- 💸 **Free to run**: tests and CI need no key. The LLM stages can be skipped or pointed at a local model

## 🚀 Quick Start

```bash
pip install borges                   # or: uv pip install borges
borges init                          # writes config.yaml (prompts, blocklists), .env and data/
borges download                      # latest PeeringDB + AS2Org snapshots into data/input/
borges pipeline run                  # needs an LLM key, or see below to skip it
```

From a clone (for development):

```bash
git clone https://github.com/NU-AquaLab/borges.git
cd borges
uv venv && source .venv/bin/activate
uv pip install -e ".[dev]"
```

## 📖 Usage

### Pipeline stages

| # | Stage | What it does | LLM |
|---|---|---|---|
| 1 | `load_data` | Load PeeringDB and WHOIS (AS2Org) data | |
| 2 | `redirect_scraping` | Follow each PeeringDB website to its final URL (no HTML stored) | |
| 3 | `as_detection` | Extract sibling ASNs from `notes` and `aka` | 🤖 |
| 4 | `redirect_analysis` | Group networks that share a final URL | |
| 5 | `favicon_download` | Download website favicons | |
| 6 | `favicon_analysis` | Decide whether shared favicons mean a shared company | 🤖 |
| 7 | `whois_processing` | Group ASes by AS2Org organization | |
| 8 | `network_consolidation` | Merge groups from all sources | |
| 9 | `export_results` | Write Parquet/JSON/CSV and reports to `data/output/` | |

### Commands

```bash
borges pipeline list                                   # stages and their dependencies
borges pipeline run                                    # full run
borges pipeline run --stage redirect_scraping --stage as_detection   # selected stages
borges pipeline run --skip favicon_analysis            # skip stages
borges pipeline run --resume                           # continue from checkpoints
borges pipeline run --dry-run                          # show what would run
borges --config my-config.yaml pipeline run            # or: export BORGES_CONFIG=...
borges --llm workers-ai pipeline run                   # another LLM backend: see local-llm.md
borges download --peeringdb-date 2025-07-16 --as2org-date 2025-07-01
```

`borges --help` lists the rest (`report generate`, `favicon download`, `config`, `version`).

### 🧠 LLM backends: where the AI inference runs

Only stages 3 (`as_detection`) and 6 (`favicon_analysis`) call an LLM. Borges talks to
any server that speaks the OpenAI chat completions API, so the same code runs on
OpenAI, on your own machine or GPU, or on a hosted open-model provider. Profiles in
`docs/llm-backends/` hold example settings for each, and `--llm` picks one for a
command without editing `config.yaml`.

| Backend | Where it runs | How | Cost and trade-off |
|---|---|---|---|
| **OpenAI** (default) | OpenAI's API | `OPENAI_API_KEY=...` in `.env` | About US$3 per full run with `gpt-4o-mini`, the paper's model, until OpenAI shuts it down on 14 January 2027. Any other OpenAI model with `--model` ([choosing a model](#choosing-a-model)) |
| **Ollama** | Your computer, a 12 GB GPU is enough | `borges --llm ollama pipeline run` | Free. A full run with Qwen3 agrees with `gpt-4o-mini` on 99.4% of sibling extractions ([evaluation](docs/open-weight-evaluation.md)) |
| **vLLM** | Your GPU server | `--llm vllm-qwen3`, `vllm-glm` or `vllm-kimi` | Free, fastest with many requests in parallel. From one 24 GB GPU (Qwen3-8B) to a node of 8 × 80 GB (Kimi K2) |
| **Cloudflare Workers AI** | Cloudflare, no GPU | `borges --llm workers-ai pipeline run`, with `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` set | Free plan of 10,000 neurons a day, so a run may span several days; Borges stops cleanly when the quota runs out and resumes from the cache. Smoke-tested with GLM-4.7-Flash and Llama 4 Scout |
| **Other OpenAI-compatible servers** | Your machine: SGLang, llama.cpp's `llama-server`, LM Studio | Set `base_url` and `model` in a profile or `config.yaml` | Free. No shipped profile; settings like `structured_output` depend on the server |
| **Skip the LLM stages** | Nowhere | `borges pipeline run --skip as_detection --skip favicon_analysis` | Free. No siblings from PeeringDB `notes`/`aka`, no favicon grouping |

Every model other than `gpt-4o-mini` gives mappings that differ from the paper's.
`favicon_analysis` needs a model that accepts images (`vision_model`); with a
text-only model, skip that stage. Other hosted APIs that follow the OpenAI format
should work the same way (`base_url`, plus `api_key: ${YOUR_KEY_VARIABLE}`), but
they are not tested.

A profile is a YAML file with the keys of `api.llm`:

```bash
borges --llm ollama pipeline run                 # a shipped profile, by name
borges --llm my-server.yaml pipeline run         # your own file
python scripts/check_llm_backend.py --llm ollama  # a few real requests first
```

To keep the settings in `config.yaml` instead, copy the whole profile into `api.llm`,
including `timeout`. [docs/local-llm.md](docs/local-llm.md) explains each
setting, concurrency and the answer cache.

### Choosing a model

The model is one setting. Use `--model` (or `BORGES_MODEL`) for one command, or set
`api.llm.model` in `config.yaml` to keep it:

```bash
borges --model NAME pipeline run
python scripts/check_llm_backend.py --model NAME --vision   # a few real requests first
```

`favicon_analysis` uses the same model unless `api.llm.vision_model` is set, so set
it only when the text model does not accept images. A `config.yaml` made before this
change may still say `vision_model: gpt-4o-mini`: delete that line or change it.

If the provider does not serve the model, or the model rejects a setting such as
`temperature: 0`, Borges stops at the first request and says which, instead of
recording empty answers. The cost estimate in the logs knows only `gpt-4o-mini`'s
price; for another model set `api.llm.input_price_per_mtok` and
`output_price_per_mtok` (US$ per million tokens).

### Programmatic use

```python
from borges.config import load_config, set_config
from borges.pipeline import Pipeline

config = load_config("config.yaml")
set_config(config)
pipeline = Pipeline(config)
results = pipeline.run(skip_stages=["as_detection", "favicon_analysis"])
```

## 🗃️ Output

`export_results` writes timestamped files to `data/output/`:

| File | Contents |
|---|---|
| `autonomous_systems_*.parquet` | One row per AS |
| `organizations_*.parquet` | Organization groupings |
| `relationships_*.parquet` | Detected sibling relationships and their source |
| `network_groups_*.parquet` | Consolidated groups of sibling ASes |
| `redirect_analysis_*.parquet` | Final URL of each network's website |
| `network_report_*.json` | Full analysis report |
| `export_summary_*.json` | Export metadata and statistics |

The main settings in `config.yaml`:

| Key | Default | Purpose |
|---|---|---|
| `api.llm.model` | `gpt-4o-mini` (shut down 14 January 2027) | LLM model; `--model` for one command |
| `api.llm.vision_model` | same as `model` | Model for `favicon_analysis`; must accept images |
| `api.llm.base_url` | *(unset: OpenAI)* | Any OpenAI-compatible endpoint |
| `api.llm.request_delay` / `retry_delay` | `0` / `30` s | Rate limiting |
| `scraping.html.max_workers` / `timeout` | `100` / `30` s | Redirect scraping parallelism |
| `scraping.favicon.max_workers` | `50` | Favicon download parallelism |
| `peeringdb_asn_exclusions`, blocklists | see file | Known false organizational bridges |
| `processing.shared_asns` | `[112]` | Anycast-service ASNs (AS112) never read as siblings from notes; IANA special-purpose ASNs are always ignored |
| `processing.notes_transit_context.enabled` | `true` | Drop ASNs that only the regex finds in notes when every mention is about transit or peering ("Peering with:", "our upstreams", "transit provider", RPSL `import:`/`export:`); phrases in `config.yaml` |
| `processing.merge_guard.enabled` | `true` | Guard against false merges (brand check, bridge guard); `false` reproduces the published 2025-09-29 mappings; see [evaluation](docs/merge-guard-evaluation.md) |

## 🔬 Methodology (brief)

The full method is in the [paper](https://doi.org/10.1145/3730567.3732918) ([PDF](https://estcarisimo.github.io/assets/pdf/papers/2025-IMC-borges.pdf)). In short:

- **Organization keys.** Start from organization IDs in CAIDA's AS2Org (WHOIS) and in PeeringDB.
- **Information extraction.** Few-shot prompting of `gpt-4o-mini` (temperature 0) recovers sibling ASNs written in PeeringDB's `notes` and `aka` fields. Earlier work used regular expressions, which confuse phone numbers, years and prefix limits with ASNs.
- **Website inference.**
  - *Redirects*: networks whose PeeringDB websites end at the same final URL are siblings. For example, Limelight (AS22822) and Edgecast (AS15133) both redirect to `www.edg.io`.
  - *Favicons*: websites with the same favicon and the same subdomain are grouped. Remaining shared favicons go to a vision-LLM classifier that separates company logos (Claro Chile and Claro Puerto Rico) from framework defaults (Bootstrap, WordPress).
- **Consolidation.** All signals are merged into organization groups.

Results on the July 2024 PeeringDB and AS2Org snapshots:

| Measure | Result |
|---|---|
| Sibling extraction from `notes`/`aka` (320 records checked by hand) | accuracy 0.947 · precision 0.974 · recall 0.94 |
| Favicon company classifier (449 favicons checked by hand) | accuracy 0.986 · precision 0.997 · recall 0.984 |
| Organization Factor (new metric, 0 to 1) | 0.3576: +7% over AS2Org, +3.3% over as2org+ |
| Users newly attributed to large conglomerates | ≈192 million (≈5% of the Internet population) |

### ⚠️ Known limitations

- **No website history.** There is no longitudinal archive of the websites listed in PeeringDB, so past runs cannot be reproduced exactly from the code alone. Keep your inputs and outputs.
- **PeeringDB coverage is partial.** Registration is voluntary, and entries can be incomplete or outdated. For example, some Microsoft ASNs are missing.
- **Errors in the input propagate.** If a PeeringDB record lists the wrong sibling, Borges faithfully extracts the wrong sibling (e.g. AS10026 listing AS2706).
- **Layered ownership is out of scope.** Groups spanning separate brands and regions are not linked, such as América Móvil's Claro and A1.
- **False merges through weak signals.** One favicon or website shared by unrelated networks can chain them into one group. The [merge guard](docs/merge-guard-evaluation.md), on by default, prevents most of these. It can also split true siblings that only one PeeringDB note links (for example Deutsche Telekom and Hrvatski Telekom).
- **Known false bridges** are handled by configuration:
  - AS4004 appears under Orange in PeeringDB but under Sprint in WHOIS. It is listed in `peeringdb_asn_exclusions`.
  - Shared PeeringDB listings and default favicons can wrongly join small networks to large operators. They are covered by blocklists in `config.yaml`.
- **LLM output varies by model.** The published numbers are for `gpt-4o-mini`, which OpenAI shuts down on 14 January 2027. Other models need their own validation; see the [open-weight evaluation](docs/open-weight-evaluation.md).

## 🏗️ Architecture

```
src/borges/
├── cli.py                  # Click CLI: init | pipeline | report | favicon | config | version
├── config.py               # Pydantic config, ${ENV} interpolation, global get_config()/set_config()
├── pipeline/
│   ├── runner.py           # Pipeline: stage ordering, dependencies, checkpoints
│   └── stages.py           # the nine stages
├── analyzers/              # LLM sibling extraction, redirects, WHOIS, number validation, consolidation
├── scrapers/               # redirect, HTML and favicon scrapers
├── data/                   # loaders, processors, exporters
├── models/                 # AS network model and Pydantic schemas
└── utils/                  # LLM client (OpenAI-compatible), HTTP client, logging
scripts/                    # download_data.py (= borges download), evaluate_merge_guard.py, check_wheel.py
config.yaml                 # default configuration, prompts and blocklists (shipped in the wheel)
data/reference/             # negative favicon samples (framework defaults)
tests/                      # unit tests; no network, no API key
```

## 🧪 Development

```bash
uv pip install -e ".[dev]"
ruff check src tests scripts --select E9,F63,F7,F82   # syntax errors and undefined names
black --check src tests                               # formatting (black 26)
mypy src/borges                                       # informational for now
pytest                                                # no network, no API key
git config blame.ignoreRevsFile .git-blame-ignore-revs   # hide the bulk reformat from blame
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full workflow.

## 📊 Example Output

```
$ borges pipeline run --skip as_detection --skip favicon_analysis --dry-run
Pipeline dry run - stages that would be executed:
  ✓ load_data: Load initial data from PeeringDB and WHOIS.
  ✓ redirect_scraping: Scrape redirect information from websites (no HTML content).
  ✓ redirect_analysis: Analyze URL redirects.
  ✓ favicon_download: Scrape favicons from websites.
  ✓ whois_processing: Process WHOIS data.
  ✓ network_consolidation: Consolidate network groups from different analysis sources.
  ✓ export_results: Export final results.
```

## 🤝 Contributing

Bug fixes, documentation, tests and new signals are welcome. Please open an issue before large changes. See [CONTRIBUTING.md](CONTRIBUTING.md), the [Code of Conduct](CODE_OF_CONDUCT.md), and [SECURITY.md](SECURITY.md) to report a vulnerability privately.

1. Fork the repository
2. Create a feature branch (`git checkout -b fix/my-fix`)
3. Commit your changes (`git commit -m 'Fix …'`)
4. Push to the branch (`git push origin fix/my-fix`)
5. Open a Pull Request

## 📄 License

[MIT](LICENSE).

## 📝 Citation

If you use Borges, please cite the paper. It is also in [CITATION.cff](CITATION.cff), which feeds GitHub's **Cite this repository** button:

```bibtex
@inproceedings{borges:imc,
  author    = {Selmo, Carlos and Carisimo, Esteban and Bustamante, Fabi{\'a}n E. and Alvarez-Hamelin, J. Ignacio},
  title     = {Learning AS-to-Organization Mappings with Borges},
  booktitle = {Proceedings of the 2025 ACM Internet Measurement Conference},
  series    = {IMC '25},
  year      = {2025},
  month     = {10},
  location  = {Madison, WI, USA},
  publisher = {Association for Computing Machinery},
  doi       = {10.1145/3730567.3732918},
  url       = {https://doi.org/10.1145/3730567.3732918}
}
```

## 🔗 Related Resources

- **Paper**: [ACM Digital Library](https://doi.org/10.1145/3730567.3732918) · [PDF](https://estcarisimo.github.io/assets/pdf/papers/2025-IMC-borges.pdf)
- **Documentation and artifacts**: [nu-aqualab.github.io/borges](https://nu-aqualab.github.io/borges/) (September 2025 mappings)
- **Press**: [Mapping Who Really Runs the Internet: Introducing Borges](https://pulse.internetsociety.org/blog/mapping-who-really-runs-the-internet-introducing-borges) (Internet Society Pulse)
- **CAIDA AS2Org**: [AS Organizations dataset](https://www.caida.org/catalog/datasets/as-organizations/) and the [PeeringDB archive](https://publicdata.caida.org/datasets/peeringdb/)
- **as2org+**: Arturi, Carisimo and Bustamante, *as2org+: Enriching AS-to-Organization Mappings with PeeringDB*, PAM 2023
- **State-Owned ASes**: [estcarisimo/state-owned-ases](https://github.com/estcarisimo/state-owned-ases), a hand-built dataset where Borges-style automation could help

## 🙏 Acknowledgements

- **Paper**: *Learning AS-to-Organization Mappings with Borges*
- **Authors**: Carlos Selmo, Esteban Carisimo, Fabián E. Bustamante, J. Ignacio Alvarez-Hamelin
- **Conference**: ACM Internet Measurement Conference (IMC) 2025, Madison, WI, USA
- **Funding**: NSF grant CNS-2107392 and UBACyT 20020220100053BA

Thanks to [CAIDA](https://www.caida.org/) for archiving PeeringDB snapshots and publishing AS2Org, to [PeeringDB](https://www.peeringdb.com), and to [@zhiyichenGT](https://github.com/zhiyichenGT) for the consolidator and WHOIS fixes.
