# 🗺️ Borges

**Borges** (*Better ORGanizations Entities mappingS*) maps Autonomous Systems (ASes) to the organizations that operate them. It finds sibling ASes: networks that one company runs, even when WHOIS lists them under different organizations. It is the code of the ACM IMC 2025 paper [*Learning AS-to-Organization Mappings with Borges*](https://doi.org/10.1145/3730567.3732918).

[![CI](https://github.com/NU-AquaLab/borges/actions/workflows/ci.yml/badge.svg)](https://github.com/NU-AquaLab/borges/actions/workflows/ci.yml)
[![Website](https://img.shields.io/badge/website-nu--aqualab.github.io%2Fborges-blue.svg)](https://nu-aqualab.github.io/borges/)
[![Paper](https://img.shields.io/badge/DOI-10.1145%2F3730567.3732918-informational.svg)](https://doi.org/10.1145/3730567.3732918)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![PyPI](https://img.shields.io/pypi/v/borges.svg)](https://pypi.org/project/borges/)
[![Dataset on Hugging Face](https://img.shields.io/badge/%F0%9F%A4%97%20Hugging%20Face-dataset-yellow.svg)](https://huggingface.co/datasets/estcarisimo/borges)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)

> [!IMPORTANT]
> OpenAI [shuts down `gpt-4o-mini`](https://developers.openai.com/api/docs/deprecations),
> the paper's model and the default, on **14 January 2027**. After that date,
> [choose another model](#choosing-a-model).

## ✨ Features

Borges merges five signals into groups of sibling ASes:

- **WHOIS** organization IDs, from CAIDA's AS2Org
- **PeeringDB** organization IDs
- **PeeringDB free text**: an LLM extracts the sibling ASNs written in `notes` and `aka`
- **Redirects**: networks whose websites end at the same URL
- **Favicons**: websites that share a company logo, checked by a vision LLM

## 🚀 Quick Start

```bash
pip install borges
borges init             # writes config.yaml, .env and data/
borges download         # latest PeeringDB and AS2Org snapshots
borges pipeline run     # needs OPENAI_API_KEY in .env
```

A full run with `gpt-4o-mini` costs about US$3. To run without a paid key, use a local model or skip the two LLM stages:

```bash
borges --llm ollama pipeline run
borges pipeline run --skip as_detection --skip favicon_analysis
```

The mapping is `consolidated_groups_summary_*.parquet` in `data/output/`. If you only need the paper's data, download the [September 2025 mappings](https://nu-aqualab.github.io/borges/#downloads). Companies merge and rebrand, so run Borges again for current mappings.

## 📖 Usage

```bash
borges pipeline list              # the nine stages and their dependencies
borges pipeline run --dry-run     # show what would run
borges pipeline run --resume      # continue from checkpoints
borges --help
```

| Guide | Contents |
|---|---|
| [Getting started](https://nu-aqualab.github.io/borges/getting-started/) | Install, first run, reruns |
| [LLM backends](https://nu-aqualab.github.io/borges/local-llm/) | OpenAI, Ollama, vLLM, Cloudflare Workers AI |
| [Reference](https://nu-aqualab.github.io/borges/reference/) | Stages, commands, settings, output files, Python API |

### Choosing a model

Use `--model` for one command, or set `api.llm.model` in `config.yaml`:

```bash
borges --model NAME pipeline run
```

`favicon_analysis` uses the same model, which must accept images. If yours does not, set `api.llm.vision_model` or skip that stage. Another model gives mappings that differ from the paper's. A full run with Qwen3 8B agreed with `gpt-4o-mini` on 99.4% of sibling extractions ([evaluation](https://nu-aqualab.github.io/borges/open-weight-evaluation/)).

## 🔬 Methodology

Results in the paper, on the July 2024 PeeringDB and AS2Org snapshots:

| Measure | Result |
|---|---|
| Sibling extraction from `notes` and `aka` (320 records checked by hand) | accuracy 0.947, precision 0.974, recall 0.94 |
| Favicon classifier (449 favicons checked by hand) | accuracy 0.986, precision 0.997, recall 0.984 |
| Organization Factor (0 to 1) | 0.3576, which is 7% over AS2Org and 3.3% over as2org+ |
| Users newly attributed to large conglomerates | ≈192 million (≈5% of the Internet population) |

[Methodology](https://nu-aqualab.github.io/borges/methodology/) describes each signal.

### ⚠️ Known limitations

- Past runs cannot be reproduced exactly, because nobody archives the websites listed in PeeringDB. Keep your inputs and outputs.
- Errors and gaps in PeeringDB carry over to the mapping.
- One favicon or website shared by unrelated networks can merge them. The [merge guard](https://nu-aqualab.github.io/borges/merge-guard-evaluation/), on by default, prevents most of these merges.

The [full list](https://nu-aqualab.github.io/borges/methodology/#known-limitations) has examples.

## 🤝 Contributing

Bug fixes, documentation, tests and new signals are welcome. Open an issue before a large change. [CONTRIBUTING.md](CONTRIBUTING.md) covers the setup and the checks, and [Development](https://nu-aqualab.github.io/borges/development/) covers the code layout. Follow the [Code of Conduct](CODE_OF_CONDUCT.md), and report vulnerabilities privately as [SECURITY.md](SECURITY.md) explains.

## 📄 License

[MIT](LICENSE).

## 📝 Citation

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

- [Paper PDF](https://estcarisimo.github.io/assets/pdf/papers/2025-IMC-borges.pdf)
- [Internet Society Pulse article](https://pulse.internetsociety.org/blog/mapping-who-really-runs-the-internet-introducing-borges) about Borges
- CAIDA's [AS2Org dataset](https://www.caida.org/catalog/datasets/as-organizations/) and [PeeringDB archive](https://publicdata.caida.org/datasets/peeringdb/)
- *as2org+: Enriching AS-to-Organization Mappings with PeeringDB* (Arturi, Carisimo and Bustamante, PAM 2023)
- [State-Owned ASes](https://github.com/estcarisimo/state-owned-ases), a dataset built by hand

## 🙏 Acknowledgements

NSF grant CNS-2107392 and UBACyT 20020220100053BA funded this work. Thanks to [CAIDA](https://www.caida.org/) for AS2Org and the PeeringDB archive, to [PeeringDB](https://www.peeringdb.com), and to [@zhiyichenGT](https://github.com/zhiyichenGT) for the consolidator and WHOIS fixes.
