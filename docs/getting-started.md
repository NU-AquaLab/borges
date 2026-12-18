# Getting started

## Install

Borges needs Python 3.10 or later.

```bash
pip install borges
```

To work on the code, [install from a clone](development.md) instead.

## Run the pipeline

1. Create `config.yaml`, `.env` and the `data/` directory:

    ```bash
    borges init
    ```

2. Download the latest PeeringDB and AS2Org snapshots into `data/input/`:

    ```bash
    borges download
    ```

3. Add your key to `.env` as `OPENAI_API_KEY=...`. To run without a paid key, see [below](#run-without-a-paid-key).

4. Check which stages will run, then run them:

    ```bash
    borges pipeline run --dry-run
    borges pipeline run
    ```

The mapping is in `data/output/consolidated_groups_summary_*.parquet`, with one row per group of sibling ASes. The [reference](reference.md#output-files) lists the other files.

A full run with `gpt-4o-mini` costs about US$3. OpenAI shuts that model down on 14 January 2027. After that date, [choose another model](local-llm.md#choose-a-model).

## Run without a paid key

Only two of the nine stages call an LLM: `as_detection` and `favicon_analysis`. You can run them on [your own GPU or a free hosted plan](local-llm.md), or skip them:

```bash
borges pipeline run --skip as_detection --skip favicon_analysis
```

Without them, the mapping has no siblings from PeeringDB `notes` and `aka`, and no favicon groups.

## Run it again

If a run stops, continue from its checkpoints:

```bash
borges pipeline run --resume
```

To use snapshots from specific dates, pass them to `borges download`:

```bash
borges download --peeringdb-date 2025-07-16 --as2org-date 2025-07-01
```

Keep the inputs and outputs of each run. Websites change, so a later run on the same snapshots can give a different mapping.
