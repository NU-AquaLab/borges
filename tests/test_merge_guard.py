"""Tests for the consolidation merge guard on a tiny synthetic network.

No network access and no LLM calls: the analysis groups are built by hand.
"""

import pytest

from borges.analyzers.network_consolidator import NetworkGroupConsolidator
from borges.config import MergeGuardConfig
from borges.models import ASNetwork, AutonomousSystem, NetworkGroup, Organization

# asn: (WHOIS org, website)
ASES = {
    # Claro: different legal entities, one brand, one favicon
    1: ("ORG-CLARO-CL", "https://www.clarochile.cl"),
    2: ("ORG-CLARO-PR", "https://www.claropr.com"),
    # Unrelated ISPs sharing a WordPress-style default favicon
    11: ("ORG-ALPHA", "https://alphanet.com.br"),
    12: ("ORG-BRAVO", "https://bravoisp.net"),
    13: ("ORG-CHARLIE", "https://charlietel.com"),
    14: ("ORG-DELTA", "https://deltanet.io"),
    # Two established organizations (2 ASNs each)
    21: ("ORG-ECHO", "https://echonet.com"),
    22: ("ORG-ECHO", "https://echonet.com"),
    31: ("ORG-FOXTROT", "https://foxtrot.net"),
    32: ("ORG-FOXTROT", "https://foxtrot.net"),
    # Unrelated networks listing an RIR lookup page as their website
    41: ("ORG-GOLF", None),
    42: ("ORG-HOTEL", None),
    43: ("ORG-INDIA", None),
}


def make_network(groups):
    net = ASNetwork()
    for asn, (org_id, website) in ASES.items():
        net.add_as(
            AutonomousSystem(asn=asn, org_id=org_id, name=f"AS{asn}", website=website)
        )
    for org_id, asns in net.org_to_as.items():
        net.organizations[org_id] = Organization(
            org_id=org_id, name=org_id, asns=sorted(asns)
        )
    net.network_groups = groups
    return net


def group(group_id, group_type, asns, attribute="x"):
    return NetworkGroup(
        group_id=group_id,
        group_type=group_type,
        asns=asns,
        common_attribute=attribute,
    )


GROUPS = [
    group("fav_claro", "favicon_match", [1, 2], "claro-logo"),
    group("fav_wordpress", "favicon_match", [11, 12, 13, 14], "wordpress-w"),
    group("redirect_bridge", "redirect_target", [21, 31], "https://parkingpage.com"),
    group("site_rdap", "website", [41, 42, 43], "rdap.apnic.net"),
]


def consolidate(groups, enabled):
    consolidator = NetworkGroupConsolidator(
        make_network(groups), merge_guard=MergeGuardConfig(enabled=enabled)
    )
    result = consolidator.consolidate_groups()
    return {frozenset(g["asns"]) for g in result}, consolidator.merge_guard_review


def together(partition, asns):
    return any(set(asns) <= g for g in partition)


@pytest.fixture(params=[False, True], ids=["guard_off", "guard_on"])
def run(request):
    return request.param, *consolidate(GROUPS, request.param)


def test_brand_favicon_merges_either_way(run):
    _, partition, _ = run
    assert together(partition, [1, 2])


def test_generic_favicon_only_merges_without_guard(run):
    enabled, partition, _ = run
    assert together(partition, [11, 12, 13, 14]) is not enabled


def test_single_redirect_bridge_only_merges_without_guard(run):
    enabled, partition, _ = run
    assert together(partition, [21, 22, 31, 32]) is not enabled
    assert together(partition, [21, 22]) and together(partition, [31, 32])


def test_lookup_service_website_only_merges_without_guard(run):
    enabled, partition, _ = run
    assert together(partition, [41, 42, 43]) is not enabled


def test_review_records_every_decision(run):
    enabled, _, review = run
    decisions = {(r["group_id"], r["decision"]) for r in review}
    if not enabled:
        assert not review
        return
    assert decisions == {
        ("fav_wordpress", "rejected"),
        ("redirect_bridge", "blocked_bridge"),
        ("site_rdap", "rejected"),
    }


def test_corroborated_bridge_is_allowed():
    corroboration = group("llm", "llm_detected", [22, 32], "notes of AS22")
    partition, review = consolidate(GROUPS + [corroboration], enabled=True)
    assert together(partition, [21, 22, 31, 32])
    assert "redirect_bridge" not in {r["group_id"] for r in review}


def test_mixed_favicon_keeps_brand_pairs():
    mixed = group("fav_mixed", "favicon_match", [1, 2, 11, 12], "shared")
    partition, review = consolidate([mixed], enabled=True)
    assert together(partition, [1, 2])
    assert not together(partition, [11, 12])
    (record,) = review
    assert record["decision"] == "split"
    assert record["kept"] == {"claro": [1, 2]}
    assert record["dropped"] == [11, 12]


def test_disabled_guard_matches_legacy_behavior():
    """With the guard off, the consolidator must not touch any group."""
    consolidator = NetworkGroupConsolidator(make_network(GROUPS))
    assert consolidator.merge_guard.enabled is False
    assert consolidator._guarded_analysis_groups() == GROUPS


def _large_network(groups):
    """Two large WHOIS organizations (10 ASNs each) plus one small one."""
    net = ASNetwork()
    layout = {"ORG-BIG-A": range(100, 110), "ORG-BIG-B": range(200, 210)}
    layout["ORG-SMALL"] = [300]
    for org_id, asns in layout.items():
        for asn in asns:
            net.add_as(AutonomousSystem(asn=asn, org_id=org_id, name=f"AS{asn}"))
    for org_id, asns in net.org_to_as.items():
        net.organizations[org_id] = Organization(
            org_id=org_id, name=org_id, asns=sorted(asns)
        )
    net.network_groups = groups
    return net


def test_note_listing_upstreams_cannot_join_two_large_orgs():
    """A network's notes naming two large providers is not a sibling claim."""
    note = group("llm_300", "llm_detected", [300, 100, 200], "notes of AS300")
    for enabled in (False, True):
        consolidator = NetworkGroupConsolidator(
            _large_network([note]), merge_guard=MergeGuardConfig(enabled=enabled)
        )
        partition = {frozenset(g["asns"]) for g in consolidator.consolidate_groups()}
        assert together(partition, [100, 200]) is not enabled


def test_peeringdb_single_asn_tie_does_not_pull_in_large_group():
    """AS4004 case: one ASN of a large WHOIS org sits in another PeeringDB org."""
    for enabled in (False, True):
        net = _large_network([])
        for asn in [109, 200, 201]:  # 109 belongs to ORG-BIG-A in WHOIS
            net.as_to_peeringdb_org[asn] = "peeringdb_2508"
            net.peeringdb_org_to_as["peeringdb_2508"].add(asn)
        consolidator = NetworkGroupConsolidator(
            net,
            merge_guard=MergeGuardConfig(enabled=enabled, peeringdb_tie_guard=True),
        )
        partition = {frozenset(g["asns"]) for g in consolidator.consolidate_groups()}
        assert together(partition, [100, 200]) is not enabled


def test_peeringdb_organization_corroborates_a_bridge():
    """A favicon pair joining two established orgs is allowed if PeeringDB links them."""
    pair = group("fav_pair", "favicon_match", [21, 31], "shared-logo")
    net = make_network([pair])
    for asn in (22, 32):
        net.as_to_peeringdb_org[asn] = "peeringdb_42"
        net.peeringdb_org_to_as["peeringdb_42"].add(asn)
    for corroborate in (False, True):
        consolidator = NetworkGroupConsolidator(
            net,
            merge_guard=MergeGuardConfig(
                enabled=True, corroborate_with_peeringdb=corroborate
            ),
        )
        consolidator.consolidate_groups()
        blocked = {r["group_id"] for r in consolidator.merge_guard_review}
        assert ("fav_pair" in blocked) is not corroborate


def _orgs_network(layout, groups):
    """WHOIS organizations from ``{org_id: asns}`` plus analysis groups."""
    net = ASNetwork()
    for org_id, asns in layout.items():
        for asn in asns:
            net.add_as(AutonomousSystem(asn=asn, org_id=org_id, name=f"AS{asn}"))
        net.organizations[org_id] = Organization(
            org_id=org_id, name=org_id, asns=sorted(asns)
        )
    net.network_groups = groups
    return net


def _consolidate(layout, groups, enabled):
    consolidator = NetworkGroupConsolidator(
        _orgs_network(layout, groups), merge_guard=MergeGuardConfig(enabled=enabled)
    )
    result = consolidator.consolidate_groups()
    return {frozenset(g["asns"]) for g in result}, consolidator.merge_guard_review


TWO_ORGS = {"ORG-A": list(range(1, 13)), "ORG-B": list(range(21, 33)), "ORG-C": [41]}


@pytest.mark.parametrize("signal", ["llm_detected", "regex_detected"])
def test_one_note_joins_everything_without_guard(signal):
    """Transitive closure: one 3-ASN note joins two 12-ASN organizations."""
    note = group("note_41", signal, [41, 1, 21], "notes of AS41")
    partition, review = _consolidate(TWO_ORGS, [note], enabled=False)
    assert frozenset([41, *TWO_ORGS["ORG-A"], *TWO_ORGS["ORG-B"]]) in partition
    assert not review


def test_regex_only_note_cannot_join_established_orgs():
    """F2: ASNs only the regex found are a weak signal."""
    note = group("regex_relationship_41", "regex_detected", [41, 1, 21])
    partition, review = _consolidate(TWO_ORGS, [note], enabled=True)
    assert not together(partition, [1, 21])
    [record] = review
    assert record["decision"] == "blocked_bridge"
    assert record["reason"] == (
        "single unverified signal joining established organizations"
    )


def test_regex_only_note_still_attaches_a_lone_asn():
    note = group("regex_relationship_41", "regex_detected", [41, 1])
    partition, review = _consolidate(TWO_ORGS, [note], enabled=True)
    assert together(partition, [41, *TWO_ORGS["ORG-A"]])
    assert not review


KACST_UDEL = {
    "ORG-KA17-RIPE": [8895, 20759, 208520, 210859, 211764],
    "UNIVER-19-Z-ARIN": [2, 34],
}


@pytest.mark.parametrize(
    "signal, merged", [("regex_detected", False), ("llm_detected", True)]
)
def test_kacst_and_delaware(signal, merged):
    """AS211764's "PEER-AS1&AS2" (fixed at extraction by F1), as a group.

    As a regex-only group the guard stops it. As an LLM group it still merges:
    the large-organization rule needs 10 ASNs on both sides (gap G1, left to
    the maintainer).
    """
    note = group("note_211764", signal, [211764, 2], "notes of AS211764")
    partition, _ = _consolidate(KACST_UDEL, [note], enabled=True)
    assert together(partition, [8895, 34]) is merged


def test_lookup_service_favicon_is_rejected():
    """G2: a bgp.tools favicon on personal networks' sites (the "Vedege SAS" case)."""
    layout = {f"ORG-{asn}": [asn] for asn in (200676, 216072, 216073, 213020)}
    net = _orgs_network(layout, [])
    sites = {
        200676: "https://as200676.net",
        216072: "https://x.bgp.tools",
        216073: "https://y.bgp.tools",
        213020: "https://t-w.dev",
    }
    for asn, site in sites.items():
        net.as_to_website[asn] = site
    net.network_groups = [
        group("favicon_c150dd61", "favicon_match", sorted(sites), "c150dd61")
    ]
    consolidator = NetworkGroupConsolidator(
        net, merge_guard=MergeGuardConfig(enabled=True)
    )
    partition = {frozenset(g["asns"]) for g in consolidator.consolidate_groups()}
    assert all(len(g) == 1 for g in partition)
    [record] = consolidator.merge_guard_review
    assert record["decision"] == "rejected"
    assert record["third_party"] == [216072, 216073]
    assert record["dropped"] == sorted(sites)


def test_peeringdb_pass_is_transitive():
    """B1: a PeeringDB organization touching two merge clusters joins them.

    Processed in the order P1 (g0, g3), P2 (g1, g2), P3 (g2, g3): P3 used to be
    merged into the first cluster only, so g2 came out twice.
    """
    net = ASNetwork()
    for pdb_org, asns in {"P1": [10, 40], "P2": [20, 30], "P3": [31, 41]}.items():
        for asn in asns:
            net.as_to_peeringdb_org[asn] = pdb_org
            net.peeringdb_org_to_as[pdb_org].add(asn)
    groups = [
        {
            "group_id": [f"g{i}"],
            "group_name": [f"g{i}"],
            "asns": asns,
            "asn_details": [],
            "sources": ["whois"],
        }
        for i, asns in enumerate([[10], [20], [30, 31], [40, 41]])
    ]
    merged = NetworkGroupConsolidator(net)._merge_peeringdb_organizations(groups)
    assert [sorted(g["asns"]) for g in merged] == [[10, 20, 30, 31, 40, 41]]


def test_website_group_ids_are_stable():
    """Website group ids do not depend on the process (hash() is salted)."""
    import hashlib

    from borges.pipeline.stages import NetworkGroupConsolidationStage

    net = ASNetwork()
    net.website_to_as["https://example.net"] = {64511, 3356}
    NetworkGroupConsolidationStage(
        "network_consolidation", {"processing": {}}
    )._create_website_network_groups(net)
    [website_group] = net.network_groups
    digest = hashlib.sha256(b"https://example.net").hexdigest()[:16]
    assert website_group.group_id == f"website_{digest}"


def test_replay_drops_notes_of_blocklisted_sources():
    """B5: scripts/evaluate_merge_guard.py honors asn_blocklist like a new run."""
    import importlib.util
    from pathlib import Path

    path = Path(__file__).parent.parent / "scripts" / "evaluate_merge_guard.py"
    spec = importlib.util.spec_from_file_location("evaluate_merge_guard", path)
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)

    net = _orgs_network({"ORG-CHERRY": [216444, 59642], "ORG-LUMEN": [3356]}, [])
    blocked = {216444}
    notes = group("llm_relationship_216444", "llm_detected", [216444, 60068, 3356])
    regex = group("regex_relationship_216444", "regex_detected", [216444, 3356])
    whois = group("llm_relationship_216444", "llm_detected", [216444, 59642])
    other = group("llm_relationship_3356", "llm_detected", [3356, 3549])
    assert script._notes_group_of_blocked_source(notes, net, blocked)
    assert script._notes_group_of_blocked_source(regex, net, blocked)
    assert not script._notes_group_of_blocked_source(whois, net, blocked)
    assert not script._notes_group_of_blocked_source(other, net, blocked)
    assert script._notes_metadata("llm_detected", "llm_relationship_3320") == {
        "source_asn": 3320
    }
    assert script._notes_metadata("website", "website_ab12") == {}


def test_llm_and_regex_groups_do_not_corroborate_each_other():
    """Both come from notes text: one is not a second signal for the other."""
    groups = [
        group("llm_relationship_7", "llm_detected", [1, 2, 21], "notes of AS1"),
        group("regex_relationship_7", "regex_detected", [3, 22], "notes of AS3"),
    ]
    partition, review = _consolidate(TWO_ORGS, groups, enabled=True)
    assert not together(partition, [1, 21])
    blocked = {r["group_id"] for r in review if r["decision"] == "blocked_bridge"}
    assert blocked == {"llm_relationship_7", "regex_relationship_7"}


PINNED_GROUPS = [
    *GROUPS,
    group("site_claro", "website", [1, 2], "claro.com"),
    group("llm_13", "llm_detected", [13, 21, 99], "notes of AS13"),
    group("regex_13", "regex_detected", [13, 21, 99], "notes of AS13"),
    group("fav_new", "favicon_match", [500, 501], "new-logo"),
    group("fav_new_twin", "redirect_target", [500, 501], "https://new.example"),
    group("llm_big", "llm_detected", [100, 200, 300], "notes of AS300"),
    group("only_blocked", "website", [14], "deltanet.io"),
    group("fav_mixed", "favicon_match", [1, 2, 11, 12], "mixed-logo"),
]


def _pinned_network():
    net = make_network(list(PINNED_GROUPS))
    for org_id, asns in {
        "ORG-BIG-A": range(100, 110),
        "ORG-BIG-B": range(200, 210),
        "ORG-SMALL": [300],
        "ORG-TIE": [301],
    }.items():
        for asn in asns:
            net.add_as(AutonomousSystem(asn=asn, org_id=org_id, name=f"Net {asn}"))
        net.organizations[org_id] = Organization(
            org_id=org_id, name=f"ASN-{org_id}", asns=sorted(asns)
        )
    net.organizations["ORG-GOLF-DUP"] = Organization(
        org_id="ORG-GOLF-DUP", name="Golf Duplicate", asns=[41]
    )
    for pdb_org, asns in {"P-FOX": [32, 42], "P-TIE": [109, 301]}.items():
        for asn in asns:
            net.as_to_peeringdb_org[asn] = pdb_org
            net.peeringdb_org_to_as[pdb_org].add(asn)
    return net


def _pinned_consolidator(enabled):
    return NetworkGroupConsolidator(
        _pinned_network(),
        blocklist={14},
        merge_guard=MergeGuardConfig(enabled=enabled, peeringdb_tie_guard=True),
    )


def _sorted_name(name):
    """``Multi-Source Group (a, b)`` lists a set of str: its order is salted."""
    if name.startswith("Multi-Source Group (") and name.endswith(")"):
        types = sorted(name[len("Multi-Source Group (") : -1].split(", "))
        return f"Multi-Source Group ({', '.join(types)})"
    return name


def _canonical(groups, review):
    """Output without the orders that depend on str hashing (PYTHONHASHSEED).

    Which organization id survives a transitive merge also depends on it, so
    the review keeps the sizes of the organizations a bridge would join.
    """
    return (
        sorted(
            (
                g["asns"],
                sorted(g["group_id"]),
                sorted(_sorted_name(n) for n in g["group_name"]),
                _sorted_name(g["primary_name"]),
                sorted(g["sources"]),
                g["asn_count"],
                g["has_websites"],
            )
            for g in groups
        ),
        sorted(
            (
                str(r["group_id"]),
                r["decision"],
                r["reason"],
                sorted(r.get("organization_sizes", [])),
                r.get("kept", {}),
                r.get("dropped", []),
            )
            for r in review
        ),
    )


PINNED = {
    False: (
        [
            (
                [1, 2, 11, 12, 13, 14, 21, 22, 31, 32, 41, 42, 43, 99],
                [
                    "org_ORG-ALPHA",
                    "org_ORG-BRAVO",
                    "org_ORG-CHARLIE",
                    "org_ORG-CLARO-CL",
                    "org_ORG-CLARO-PR",
                    "org_ORG-ECHO",
                    "org_ORG-FOXTROT",
                    "org_ORG-GOLF",
                    "org_ORG-GOLF-DUP",
                    "org_ORG-HOTEL",
                    "org_ORG-INDIA",
                ],
                [
                    "Golf Duplicate",
                    "ORG-ALPHA",
                    "ORG-BRAVO",
                    "ORG-CHARLIE",
                    "ORG-CLARO-CL",
                    "ORG-CLARO-PR",
                    "ORG-ECHO",
                    "ORG-FOXTROT",
                    "ORG-GOLF",
                    "ORG-HOTEL",
                    "ORG-INDIA",
                ],
                "ORG-ECHO",
                [
                    "favicon_analysis",
                    "llm_detected",
                    "notes_regex",
                    "redirect_analysis",
                    "website",
                    "whois_peeringdb",
                ],
                14,
                17,
            ),
            (
                [
                    100,
                    101,
                    102,
                    103,
                    104,
                    105,
                    106,
                    107,
                    108,
                    109,
                    200,
                    201,
                    202,
                    203,
                    204,
                    205,
                    206,
                    207,
                    208,
                    209,
                    300,
                    301,
                ],
                ["org_ORG-BIG-A", "org_ORG-BIG-B", "org_ORG-SMALL", "org_ORG-TIE"],
                ["Net 100", "Net 200", "Net 300", "Net 301"],
                "Net 100",
                ["llm_detected", "whois_peeringdb"],
                22,
                0,
            ),
            (
                [500, 501],
                ["multisource_2_fav_new"],
                ["Multi-Source Group (favicon_match, redirect_target)"],
                "Multi-Source Group (favicon_match, redirect_target)",
                ["favicon_match", "redirect_target"],
                2,
                0,
            ),
        ],
        [],
    ),
    True: (
        [
            (
                [1, 2],
                ["org_ORG-CLARO-CL", "org_ORG-CLARO-PR"],
                ["ORG-CLARO-CL", "ORG-CLARO-PR"],
                "ORG-CLARO-CL",
                ["favicon_analysis", "website", "whois_peeringdb"],
                2,
                3,
            ),
            (
                [11],
                ["org_ORG-ALPHA"],
                ["ORG-ALPHA"],
                "ORG-ALPHA",
                ["whois_peeringdb"],
                1,
                1,
            ),
            (
                [12],
                ["org_ORG-BRAVO"],
                ["ORG-BRAVO"],
                "ORG-BRAVO",
                ["whois_peeringdb"],
                1,
                1,
            ),
            (
                [13, 21, 22, 99],
                ["org_ORG-CHARLIE", "org_ORG-ECHO"],
                ["ORG-CHARLIE", "ORG-ECHO"],
                "ORG-ECHO",
                ["llm_detected", "notes_regex", "whois_peeringdb"],
                4,
                4,
            ),
            (
                [31, 32, 42],
                ["org_ORG-FOXTROT", "org_ORG-HOTEL"],
                ["ORG-FOXTROT", "ORG-HOTEL"],
                "ORG-HOTEL",
                ["whois_peeringdb"],
                3,
                0,
            ),
            (
                [41],
                ["org_ORG-GOLF", "org_ORG-GOLF-DUP"],
                ["Golf Duplicate", "ORG-GOLF"],
                "ORG-GOLF",
                ["whois_peeringdb"],
                1,
                0,
            ),
            (
                [43],
                ["org_ORG-INDIA"],
                ["ORG-INDIA"],
                "ORG-INDIA",
                ["whois_peeringdb"],
                1,
                0,
            ),
            (
                [100, 101, 102, 103, 104, 105, 106, 107, 108, 109],
                ["org_ORG-BIG-A"],
                ["Net 100"],
                "Net 100",
                ["whois_peeringdb"],
                10,
                0,
            ),
            (
                [200, 201, 202, 203, 204, 205, 206, 207, 208, 209],
                ["org_ORG-BIG-B"],
                ["Net 200"],
                "Net 200",
                ["whois_peeringdb"],
                10,
                0,
            ),
            (
                [300],
                ["org_ORG-SMALL"],
                ["Net 300"],
                "Net 300",
                ["whois_peeringdb"],
                1,
                0,
            ),
            ([301], ["org_ORG-TIE"], ["Net 301"], "Net 301", ["whois_peeringdb"], 1, 0),
            (
                [500, 501],
                ["multisource_2_fav_new"],
                ["Multi-Source Group (favicon_match, redirect_target)"],
                "Multi-Source Group (favicon_match, redirect_target)",
                ["favicon_match", "redirect_target"],
                2,
                0,
            ),
        ],
        [
            (
                "['org_ORG-BIG-A']",
                "blocked_bridge",
                "large group tied to a PeeringDB organization by one ASN whose WHOIS organization disagrees",
                [],
                {},
                [],
            ),
            (
                "fav_mixed",
                "split",
                "favicon shared by websites of different brands",
                [],
                {"claro": [1, 2]},
                [11, 12],
            ),
            (
                "fav_wordpress",
                "rejected",
                "favicon shared by websites of different brands",
                [],
                {},
                [11, 12, 13, 14],
            ),
            (
                "llm_big",
                "blocked_bridge",
                "single signal joining large organizations",
                [10, 10],
                {},
                [],
            ),
            (
                "redirect_bridge",
                "blocked_bridge",
                "single unverified signal joining established organizations",
                [2, 4],
                {},
                [],
            ),
            (
                "site_rdap",
                "rejected",
                "website is a third-party lookup service",
                [],
                {},
                [],
            ),
        ],
    ),
}


@pytest.mark.parametrize("enabled", [False, True], ids=["guard_off", "guard_on"])
def test_consolidated_output_is_pinned(enabled):
    consolidator = _pinned_consolidator(enabled)
    groups = consolidator.consolidate_groups()
    assert _canonical(groups, consolidator.merge_guard_review) == PINNED[enabled]


@pytest.mark.parametrize("enabled", [False, True], ids=["guard_off", "guard_on"])
def test_consolidation_is_repeatable(enabled):
    """A second call on the same consolidator returns exactly the same output."""
    consolidator = _pinned_consolidator(enabled)
    first = consolidator.consolidate_groups()
    first_review = consolidator.merge_guard_review
    assert consolidator.consolidate_groups() == first
    assert consolidator.merge_guard_review == first_review


@pytest.mark.parametrize("enabled", [False, True], ids=["guard_off", "guard_on"])
def test_stage_consolidates_once(enabled, tmp_path, monkeypatch):
    """The stage builds both DataFrames from one consolidate_groups() call."""
    import pandas as pd

    from borges.pipeline.stages import NetworkGroupConsolidationStage

    calls = []
    consolidate_groups = NetworkGroupConsolidator.consolidate_groups

    def counting(self):
        calls.append(self)
        return consolidate_groups(self)

    monkeypatch.setattr(NetworkGroupConsolidator, "consolidate_groups", counting)
    guard = {"enabled": enabled, "peeringdb_tie_guard": True}
    config = {
        "processing": {"asn_blocklist": [14], "merge_guard": guard},
        "paths": {"output_dir": str(tmp_path)},
    }
    net = _pinned_network()
    context = {"as_network": net}
    stage = NetworkGroupConsolidationStage("network_consolidation", config)
    assert stage.run(context).status == "success"
    assert len(calls) == 1

    fresh = NetworkGroupConsolidator(net, blocklist={14}, merge_guard=guard)
    pd.testing.assert_frame_equal(
        context["consolidated_groups_summary"], fresh.create_summary_dataframe()
    )
    pd.testing.assert_frame_equal(
        context["consolidated_groups_detailed"], fresh.create_detailed_dataframe()
    )
    assert context["merge_guard_review"] == fresh.merge_guard_review


def test_consolidation_restores_the_garbage_collector():
    import gc

    from borges.analyzers.network_consolidator import paused_gc

    assert gc.isenabled()
    _pinned_consolidator(True).consolidate_groups()
    assert gc.isenabled()
    gc.disable()
    try:
        with paused_gc():
            pass
        assert not gc.isenabled()
    finally:
        gc.enable()
    with pytest.raises(RuntimeError):
        with paused_gc():
            raise RuntimeError
    assert gc.isenabled()


DTAG = {
    "ORG-DT": list(range(1, 13)),
    "ORG-HT": list(range(21, 35)),
    "ORG-TMPL": [41],
    "ORG-TMCZ": [51, 52, 53],
}


def notes(source, asns, signal="llm_detected"):
    """A notes group as ``ASNetwork.add_relationship`` builds it."""
    prefix = "llm" if signal == "llm_detected" else "regex"
    return NetworkGroup(
        group_id=f"{prefix}_relationship_{source}",
        group_type=signal,
        asns=[source, *asns],
        common_attribute=f"notes of AS{source}",
        metadata={"source_asn": source},
    )


def _guarded(layout, groups, **settings):
    consolidator = NetworkGroupConsolidator(
        _orgs_network(layout, groups),
        merge_guard=MergeGuardConfig(enabled=True, **settings),
    )
    result = consolidator.consolidate_groups()
    return {frozenset(g["asns"]) for g in result}, consolidator.merge_guard_review


def test_large_source_keeps_its_small_siblings():
    """Deutsche Telekom's notes list its subsidiaries, one of them large."""
    partition, review = _guarded(DTAG, [notes(1, [21, 41, 51])])
    assert together(partition, [*DTAG["ORG-DT"], 41, *DTAG["ORG-TMCZ"]])
    assert not together(partition, [1, 21])
    [record] = review
    assert record["decision"] == "trimmed"
    assert record["dropped"] == [21]
    assert record["dropped_organizations"] == ["ORG-HT"]


def test_trim_can_be_turned_off():
    partition, review = _guarded(DTAG, [notes(1, [21, 41, 51])], trim_to_source=False)
    assert not together(partition, [1, 41])
    assert [r["decision"] for r in review] == ["blocked_bridge"]


def test_small_source_listing_large_orgs_is_not_trimmed():
    """A small network naming two large providers keeps nothing of its note."""
    partition, review = _guarded(DTAG, [notes(41, [1, 21, 51])])
    assert not together(partition, [41, 51])
    assert not together(partition, [1, 21])
    assert [r["decision"] for r in review] == ["blocked_bridge"]


def test_regex_only_bridge_is_not_trimmed():
    """The weak-signal rule still drops the whole regex-only group."""
    partition, review = _guarded(DTAG, [notes(1, [21, 41], signal="regex_detected")])
    assert not together(partition, [1, 41])
    assert [r["decision"] for r in review] == ["blocked_bridge"]


def test_guard_is_on_by_default():
    assert MergeGuardConfig().enabled is True
    assert MergeGuardConfig().trim_to_source is True
