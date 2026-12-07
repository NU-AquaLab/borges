"""PeeringDB and AS2Org loading on small fixtures: no network, no API key.

EXPECTED was produced by the loaders as they were before the load_data
speedup (every input parsed two or three times, row by row with
iterrows()), so these tests pin that behavior.
"""

import json
import os
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import IO, Any

import pandas as pd
import pytest

import borges.data.loaders as loaders
from borges import resources
from borges.config import Config, get_config, load_config, set_config
from borges.pipeline.stages import (
    LoadDataStage,
    RedirectAnalysisStage,
    WHOISProcessingStage,
)

NETS = {
    "extra_columns_dropped_website_stripped": {
        "id": 1,
        "asn": 64496,
        "org_id": 10,
        "name": "Alpha Net",
        "website": " https://www.alpha.example/ ",
        "notes": "Sister network AS64497",
        "aka": "Alpha",
        "info_type": "NSP",
        "info_prefixes4": 10,
        "irr_as_set": "AS-ALPHA",
    },
    "empty_website_becomes_none_no_prefixes": {
        "id": 2,
        "asn": 64497,
        "org_id": 10,
        "name": "Alpha Two",
        "website": "",
        "notes": "",
        "aka": "",
        "info_type": "NSP",
    },
    "blocklisted_content_nulled": {
        "id": 3,
        "asn": 64498,
        "org_id": 11,
        "name": "Beta",
        "website": "http://beta.example",
        "notes": "beta notes",
        "aka": "B",
        "info_type": "Content",
        "info_prefixes4": 3,
    },
    "excluded_asn_dropped": {
        "id": 4,
        "asn": 4004,
        "org_id": 12,
        "name": "Excluded",
        "website": "https://excluded.example",
    },
    "no_aka_no_org_same_site_as_alpha": {
        "id": 5,
        "asn": 64499,
        "org_id": None,
        "name": "Gamma",
        "website": "https://alpha.example",
        "notes": "gamma",
    },
}

AS2ORG = """\
# name: AS Org
# format:org_id|changed|org_name|country|source
ORG-A|20250101|Alpha Org|US|ARIN
ORG-B|20250101|Beta Org|AR|LACNIC
ORG-EMPTY|20250101|No ASNs|BR|LACNIC
# format:aut|changed|aut_name|org_id|opaque_id|source
64496|20250101|ALPHA-1|ORG-A|x|ARIN
64497|20250101|ALPHA-2|ORG-A|x|ARIN
64500|20250101|ALPHA-WHOIS-ONLY|ORG-A|x|ARIN
64498|20250101|BETA|ORG-B|x|LACNIC
notanumber|20250101|BAD|ORG-B|x|LACNIC
4004|20250101|SPRINT|ORG-B|x|ARIN
64501|20250101|LONE||x|RIPE
"""

EXPECTED = {
    "autonomous_systems": [
        [
            ["int", 64496],
            ["int", 64496],
            "10.0",
            "Alpha Net",
            "https://www.alpha.example/",
            "Sister network AS64497",
            "Alpha",
        ],
        [["int", 64497], ["int", 64497], "10.0", "Alpha Two", None, "", ""],
        [["int", 64498], ["int", 64498], "11.0", "Beta", None, None, None],
        [
            ["int", 64499],
            ["int", 64499],
            None,
            "Gamma",
            "https://alpha.example/",
            "gamma",
            None,
        ],
        [
            ["int", 64500],
            ["int", 64500],
            "ORG-A",
            "ALPHA-WHOIS-ONLY",
            None,
            "WHOIS-only ASN (not in PeeringDB)",
            None,
        ],
        [
            ["int", 4004],
            ["int", 4004],
            "ORG-B",
            "SPRINT",
            None,
            "WHOIS-only ASN (not in PeeringDB)",
            None,
        ],
        [
            ["int", 64501],
            ["int", 64501],
            "",
            "LONE",
            None,
            "WHOIS-only ASN (not in PeeringDB)",
            None,
        ],
    ],
    "as_to_org": [
        [["int", 64496], "ORG-A"],
        [["int", 64497], "ORG-A"],
        [["int", 64498], "ORG-B"],
        [["int", 64500], "ORG-A"],
        [["int", 4004], "ORG-B"],
        [["int", 64501], ""],
    ],
    "org_to_as": [
        ["10.0", [64496, 64497]],
        ["11.0", [64498]],
        ["ORG-A", [64496, 64497, 64500]],
        ["ORG-B", [4004, 64498]],
        ["", [64501]],
    ],
    "as_to_peeringdb_org": [
        [["int", 64496], "peeringdb_10.0"],
        [["int", 64497], "peeringdb_10.0"],
        [["int", 64498], "peeringdb_11.0"],
    ],
    "peeringdb_org_to_as": [
        ["peeringdb_10.0", [64496, 64497]],
        ["peeringdb_11.0", [64498]],
    ],
    "as_to_website": [[64496, "alpha.example"], [64499, "alpha.example"]],
    "organizations": [
        [
            "ORG-A",
            "ORG-A",
            "Alpha Org",
            [["int", 64496], ["int", 64497], ["int", 64500]],
        ],
        ["ORG-B", "ORG-B", "Beta Org", [["int", 64498], ["int", 4004]]],
    ],
    "network_groups": [
        [
            "whois_relationship_64496",
            "sibling_as",
            [["int", 64496], ["int", 64497], ["int", 64500]],
        ],
        ["whois_relationship_4004", "sibling_as", [["int", 4004], ["int", 64498]]],
        ["org_ORG-A", "sibling_as", [["int", 64496], ["int", 64497], ["int", 64500]]],
        ["org_ORG-B", "sibling_as", [["int", 4004], ["int", 64498]]],
    ],
    "relationships": [
        [64496, [64497, 64500], "whois_analysis"],
        [4004, [64498], "whois_analysis"],
    ],
    "peeringdb_df": {
        "columns": [
            "asn",
            "org_id",
            "name",
            "website",
            "notes",
            "aka",
            "info_type",
            "info_prefixes4",
        ],
        "dtypes": [
            "int64",
            "float64",
            "object",
            "object",
            "object",
            "object",
            "object",
            "float64",
        ],
        "index": [0, 1, 2, 4],
        "rows": [
            [
                ["int", 64496],
                ["float", 10.0],
                ["str", "Alpha Net"],
                ["str", "https://www.alpha.example/"],
                ["str", "Sister network AS64497"],
                ["str", "Alpha"],
                ["str", "NSP"],
                ["float", 10.0],
            ],
            [
                ["int", 64497],
                ["float", 10.0],
                ["str", "Alpha Two"],
                None,
                ["str", ""],
                ["str", ""],
                ["str", "NSP"],
                None,
            ],
            [
                ["int", 64498],
                ["float", 11.0],
                ["str", "Beta"],
                None,
                None,
                None,
                ["str", "Content"],
                ["float", 3.0],
            ],
            [
                ["int", 64499],
                None,
                ["str", "Gamma"],
                ["str", "https://alpha.example"],
                ["str", "gamma"],
                None,
                None,
                None,
            ],
        ],
    },
}


@pytest.fixture
def inputs(tmp_path: Path) -> Iterator[tuple[Config, Path, Path]]:
    """PeeringDB dump, AS2Org file and a configuration that blocks AS64498."""
    pdb = tmp_path / "peeringdb_2_dump_2025_01_01.json"
    pdb.write_text(
        json.dumps({"org": {"data": []}, "net": {"data": list(NETS.values())}})
    )
    whois = tmp_path / "20250101.as-org2info.txt"
    whois.write_text(AS2ORG)

    previous = get_config()
    config = load_config(resources.default_config_path())
    config.paths.input_dir = tmp_path
    config.processing.asn_blocklist = [64498]
    config.processing.peeringdb_asn_exclusions = [4004]
    set_config(config)
    yield config, pdb, whois
    set_config(previous)


def run_stages(config: Config, pdb: Path, whois: Path) -> dict[str, Any]:
    context = {
        "config": config,
        "input_overrides": {"peeringdb": str(pdb), "whois": str(whois)},
        "website_data": [],
    }
    cfg = config.model_dump()
    for name, stage in [
        ("load_data", LoadDataStage),
        ("redirect_analysis", RedirectAnalysisStage),
        ("whois_processing", WHOISProcessingStage),
    ]:
        result = stage(name, cfg).run(context)
        assert result.status == "success", result.errors
    return context


def typed(value: Any) -> list[Any] | None:
    """Value with its type name, so an int cannot pass for a numpy integer."""
    if value is None or (isinstance(value, float) and value != value):
        return None
    return [type(value).__name__, value]


def _dtype_name(dtype: Any) -> str:
    """Dtype name, with pandas 3's ``str`` reported as pandas 2's ``object``."""
    return "object" if str(dtype) == "str" else str(dtype)


def snapshot(context: dict[str, Any]) -> dict[str, Any]:
    """Plain-data view of everything load_data and whois_processing produce."""
    net = context["as_network"]
    df = context["peeringdb_df"]
    return {
        "autonomous_systems": [
            [
                typed(asn),
                typed(a.asn),
                a.org_id,
                a.name,
                None if a.website is None else str(a.website),
                a.notes,
                a.aka,
            ]
            for asn, a in net.autonomous_systems.items()
        ],
        "as_to_org": [[typed(k), v] for k, v in net.as_to_org.items()],
        "org_to_as": [[k, sorted(v)] for k, v in net.org_to_as.items()],
        "as_to_peeringdb_org": [
            [typed(k), v] for k, v in net.as_to_peeringdb_org.items()
        ],
        "peeringdb_org_to_as": [
            [k, sorted(v)] for k, v in net.peeringdb_org_to_as.items()
        ],
        "as_to_website": list(map(list, net.as_to_website.items())),
        "organizations": [
            [k, o.org_id, o.name, [typed(a) for a in o.asns]]
            for k, o in net.organizations.items()
        ],
        "network_groups": [
            [g.group_id, g.group_type, [typed(a) for a in g.asns]]
            for g in net.network_groups
        ],
        "relationships": [
            [r.source_asn, sorted(r.related_asns), r.detected_by]
            for r in net.as_relationships
        ],
        "peeringdb_df": {
            "columns": list(df.columns),
            "dtypes": [_dtype_name(t) for t in df.dtypes],
            "index": df.index.tolist(),
            "rows": [[typed(v) for v in row] for row in df.itertuples(index=False)],
        },
    }


def test_loaded_network_is_pinned(inputs: tuple[Config, Path, Path]) -> None:
    assert snapshot(run_stages(*inputs)) == EXPECTED


def test_each_input_is_parsed_once(
    inputs: tuple[Config, Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    config, pdb, whois = inputs
    opened = Counter()
    real_open = open

    def counting_open(
        file: str | os.PathLike[str], *args: Any, **kwargs: Any
    ) -> IO[Any]:
        opened[os.fspath(file)] += 1
        return real_open(file, *args, **kwargs)

    monkeypatch.setattr(loaders, "open", counting_open, raising=False)
    run_stages(config, pdb, whois)
    assert opened == {str(pdb): 1, str(whois): 1}


def test_whois_loader_reparses_a_changed_file(
    inputs: tuple[Config, Path, Path],
) -> None:
    _, _, whois = inputs
    loader = loaders.WHOISLoader(whois)
    as_df, _ = loader.parse_as2org_file()
    assert loader.parse_as2org_file()[0] is as_df

    whois.write_text(AS2ORG + "64502|20250101|NEW|ORG-B|x|LACNIC\n")
    stat = whois.stat()
    os.utime(whois, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10**9))
    assert 64502 in loader.parse_as2org_file()[0]["asn"].tolist()


def test_peeringdb_loader_alone_matches_the_stage(
    inputs: tuple[Config, Path, Path],
) -> None:
    _, pdb, _ = inputs
    loader = loaders.PeeringDBLoader(pdb)
    alone = loader.load_to_as_network()
    shared = loader.load_to_as_network(networks=loader.load_networks())
    assert alone.autonomous_systems == shared.autonomous_systems
    assert alone.as_to_peeringdb_org == shared.as_to_peeringdb_org
    assert list(alone.autonomous_systems) == [64496, 64497, 64498, 64499]


def _old_url_to_asn(df: pd.DataFrame) -> dict[Any, list[Any]]:
    url_to_asn = {}
    for _, row in df.iterrows():
        if pd.notna(row.get("website")):
            url_to_asn.setdefault(row["website"], []).append(row["asn"])
    return url_to_asn


def test_url_to_asn_matches_iterrows(inputs: tuple[Config, Path, Path]) -> None:
    from borges.pipeline.stages import _url_to_asn

    _, pdb, _ = inputs
    df = loaders.PeeringDBLoader(pdb).load_networks()
    old = _old_url_to_asn(df)
    new = _url_to_asn(df)
    assert list(old.items()) == list(new.items())
    assert [type(a) for v in new.values() for a in v] == [int, int]


def _old_org_groups(df: pd.DataFrame) -> dict[Any, list[int]]:
    return (
        df.groupby("org_id")["ASN"]
        .apply(lambda x: sorted(list(set(x.astype(int)))))
        .to_dict()
    )


@pytest.mark.parametrize(
    "org_ids",
    [
        ["ORG-B", "ORG-a", "ORG-A", None, "ORG-B", "ORG-A", "ORG-Z"],
        [3, 1, 2, None, 3, 1, 2],
    ],
    ids=["strings", "numbers"],
)
def test_org_groups_match_groupby(org_ids: list[Any]) -> None:
    from borges.analyzers.whois_analyzer import _sorted_asns_by_org

    df = pd.DataFrame({"org_id": org_ids, "ASN": [7, 5, 3, 9, 1, 5, 2]})
    old = _old_org_groups(df)
    new = _sorted_asns_by_org(df["org_id"], df["ASN"])
    assert list(old.items()) == list(new.items())
    assert {type(a) for v in new.values() for a in v} == {int}
