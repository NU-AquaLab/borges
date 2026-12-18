# Learning AS-to-Organization Mappings with Borges

> ...the Cartographers Guilds made a Map of the Empire whose size was that of the Empire, and which coincided point for point with it.
>
> J.L. Borges, *On Rigor in Science* (1946)

**Carlos Selmo**, **Esteban Carisimo**, **Fabián E. Bustamante**, **J. Ignacio Alvarez-Hamelin**

Borges is a Python package and command-line tool that maps Autonomous Systems (ASes) to the organizations that operate them. It merges WHOIS and PeeringDB organization IDs with sibling ASNs that an LLM extracts from PeeringDB text, website redirects and shared favicons.

In the paper, sibling extraction reached 0.947 accuracy. The Organization Factor is 7% higher than AS2Org's, and about 192 million users are newly attributed to large conglomerates. [Methodology](methodology.md) explains the method and its limits.

[Get started](getting-started.md){ .md-button .md-button--primary }

## Downloads

- [Paper PDF](https://nu-aqualab.github.io/borges-website/assets/borges-paper.pdf) (ACM IMC 2025)
- [Artifacts, September 2025](https://nu-aqualab.github.io/borges-website/assets/borges-artifacts-sept25.zip): the dataset and supplementary materials
- [Source code](https://github.com/NU-AquaLab/borges)

!!! warning "The artifacts are a September 2025 snapshot"
    Companies merge and disappear. Edgio did so between the paper's submission and its presentation. For current mappings, [run Borges](getting-started.md) on new data.

## Citation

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

## Press

- [Mapping Who Really Runs the Internet: Introducing Borges](https://pulse.internetsociety.org/blog/mapping-who-really-runs-the-internet-introducing-borges), Internet Society Pulse
- [Announcement on X](https://twitter.com/estcarisimo/status/1958054727242985660) by Esteban Carisimo

## About the name

The project is named after Jorge Luis Borges, the Argentine writer. In his story "On Rigor in Science", cartographers draw a map as large as the territory itself.
