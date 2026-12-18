# Reference

## Pipeline stages

| # | Stage | What it does | Calls an LLM |
|---|---|---|---|
| 1 | `load_data` | Loads the PeeringDB and AS2Org (WHOIS) snapshots | |
| 2 | `redirect_scraping` | Follows each PeeringDB website to its final URL, without storing HTML | |
| 3 | `as_detection` | Extracts sibling ASNs from `notes` and `aka` | Yes |
| 4 | `redirect_analysis` | Groups networks that share a final URL | |
| 5 | `favicon_download` | Downloads website favicons | |
| 6 | `favicon_analysis` | Decides whether a shared favicon means a shared company | Yes |
| 7 | `whois_processing` | Groups ASes by AS2Org organization | |
| 8 | `network_consolidation` | Merges the groups from all sources | |
| 9 | `export_results` | Writes the results to `data/output/` | |

## Commands

| Command | What it does |
|---|---|
| `borges init` | Writes `config.yaml`, `.env` and `data/` |
| `borges download` | Downloads PeeringDB and AS2Org snapshots. Dates: `--peeringdb-date`, `--as2org-date` |
| `borges pipeline list` | Lists the stages and their dependencies |
| `borges pipeline run` | Runs all stages |
| `borges pipeline run --stage NAME` | Runs only the named stages. Repeat the option for several |
| `borges pipeline run --skip NAME` | Skips the named stages. Repeat the option for several |
| `borges pipeline run --resume` | Continues from the checkpoints |
| `borges pipeline run --dry-run` | Shows what would run |
| `borges favicon download` | Downloads favicons outside the pipeline |
| `borges config --show`, `--validate` | Shows or validates the configuration |
| `borges version` | Shows the version |

These options go before the command, as in `borges --llm ollama pipeline run`:

| Option | Environment variable | What it does |
|---|---|---|
| `--config FILE` | `BORGES_CONFIG` | Uses another configuration file |
| `--llm PROFILE` | `BORGES_LLM` | Uses an [LLM profile](local-llm.md) for this command |
| `--model NAME` | `BORGES_MODEL` | Uses another model for this command |

## Settings

These are the main settings in `config.yaml`. [LLM backends](local-llm.md#settings) lists the rest of `api.llm`.

| Key | Default | Purpose |
|---|---|---|
| `api.llm.model` | `gpt-4o-mini` | LLM model |
| `api.llm.vision_model` | same as `model` | Model for `favicon_analysis`. It must accept images |
| `api.llm.base_url` | unset (OpenAI) | Any OpenAI-compatible endpoint |
| `api.llm.request_delay` | `0` s | Minimum time between requests |
| `api.llm.retry_delay` | `30` s | Wait after an HTTP 429 |
| `scraping.html.max_workers` | `100` | Parallel website requests |
| `scraping.favicon.max_workers` | `50` | Parallel favicon downloads |
| `scraping.*.timeout` | `30` s | Read timeout |
| `scraping.*.connect_timeout` | `10` s | Time to establish a connection. Slower hosts count as failed |
| `scraping.*.retry_attempts` | `3` | Total attempts. Only connection resets, read timeouts, HTTP 429 and HTTP 5xx are retried |
| `scraping.*.delay_between_requests` | `0` s | Minimum time between request starts, across all workers |
| `scraping.*.failure_cache_max_age_days` | `7` | How long [failed lookups](#failed-lookups) are remembered |
| `peeringdb_asn_exclusions`, blocklists | see file | Links known to join unrelated organizations |
| `processing.shared_asns` | `[112]` | Anycast-service ASNs never read as siblings from notes; IANA special-purpose ASNs are always ignored |
| `processing.notes_transit_context.enabled` | `true` | Drops ASNs read from notes (reported by the LLM or found only by the regex) when every mention is about transit or peering; phrases in `config.yaml` |
| `processing.merge_guard.enabled` | `true` | Blocks links that would merge unrelated organizations; `false` reproduces the published 2025-09-29 mappings ([evaluation](merge-guard-evaluation.md)) |

### Failed lookups

Both scrapers record failures on disk, and a rerun reports the same error without contacting the host again:

- `data/raw/html_cache/*.redirect-failed`: websites that could not be reached
- `data/raw/favicon_cache/*.favicon-failed`: favicons that failed to download or were not valid images

To retry them, set `failure_cache_max_age_days: 0` or delete the files. `borges favicon download --fresh` also ignores them.

## Output files

`export_results` writes timestamped files to `data/output/`. Each table is also written as JSON.

| File | Contents |
|---|---|
| `consolidated_groups_summary_*.parquet` | The mapping: one row per group of sibling ASes |
| `consolidated_groups_detailed_*.parquet` | The mapping: one row per AS, with its group |
| `network_groups_*.parquet` | Groups found by each signal, before consolidation |
| `autonomous_systems_*.parquet` | One row per AS |
| `organizations_*.parquet` | Organizations and their ASNs, before consolidation |
| `relationships_*.parquet` | Sibling relationships and their source |
| `redirect_analysis_*.parquet` | Final URL of each network's website |
| `network_report_*.json` | Full analysis report |
| `export_summary_*.json` | Export metadata and statistics |

## Python API

```python
from borges.config import load_config, set_config
from borges.pipeline import Pipeline

config = load_config("config.yaml")
set_config(config)
results = Pipeline(config).run(skip_stages=["as_detection", "favicon_analysis"])
```
