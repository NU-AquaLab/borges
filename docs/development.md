# Development

[CONTRIBUTING.md](https://github.com/NU-AquaLab/borges/blob/main/CONTRIBUTING.md) covers the checks, the rules for changes that affect results, and releases.

## Install from a clone

```bash
git clone https://github.com/NU-AquaLab/borges.git
cd borges
uv venv && source .venv/bin/activate
uv pip install -e ".[dev]"
pytest
```

The tests need no network and no API key.

## Code layout

```
src/borges/
├── cli.py              # Click CLI
├── config.py           # Pydantic config, get_config() and set_config()
├── pipeline/
│   ├── runner.py       # stage order, dependencies, checkpoints
│   └── stages.py       # the nine stages
├── analyzers/          # LLM extraction, redirects, WHOIS, number validation, consolidation
├── scrapers/           # redirects, HTML, favicons
├── data/               # loaders, processors, exporters
├── models/             # AS network model and Pydantic schemas
└── utils/              # LLM client, HTTP client, logging
scripts/                # download, LLM backend check, merge guard evaluation, wheel check
config.yaml             # default settings, prompts and blocklists, shipped in the wheel
data/reference/         # favicons of framework defaults
tests/
```

## Preview this site

[Material for MkDocs](https://squidfunk.github.io/mkdocs-material/) builds the site from `docs/`, and `main` deploys it.

```bash
uv pip install -e ".[docs]"
mkdocs serve
```
