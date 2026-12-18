"""Transit and peering contexts in PeeringDB notes: no network, no API key.

The texts are verbatim excerpts from PeeringDB notes in the inputs of the
published 2025-09-29 run.
"""

import pytest
import yaml

from borges.analyzers.notes_context import (
    TransitVocabulary,
    is_header,
    transit_only_asns,
)
from borges.config import NotesTransitContextConfig
from borges.resources import default_config_path

DEFAULTS = NotesTransitContextConfig()
VOCABULARY = TransitVocabulary.from_patterns(DEFAULTS.phrases, DEFAULTS.header_phrases)

QUAD9 = """**AS19281 does not peer.**

All of Quad9's upstream network partners peer with the route servers. If you want \
advice about how to route to the closest Quad9 location, feel free to contact us.

Please see our upstreams' PeeringDB pages:

    AS42 - PCH - Global
    AS49544 - i3D.net - North America, EMEA, Asia
    AS7195 - EdgeUno - LATAM + Miami"""

QIX = """AS14086 currently announce 206.126.112.0/24
and 2620:1f:4000::/48 (both have RPKI ROAs) through AS AS21949 who generously \
donate IP transit from QIX core POP. AS29909 provide backup connectivity from a \
secondary POP."""

XFIBER = """aut-num:        AS269461
import:         from AS61832 action pref = 100; accept ANY
mp-import:      afi ipv6.unicast from AS268503 action pref = 100; accept ANY
export:         to AS61832 announce AS65000:AS-provedor123-ALL
member-of:      AS269461:AS-XFIBER-ALL"""

DEUTSCHE_TELEKOM = """AS3320 has no upstream - peering partners are encouraged to \
actively filter out all routes with AS3320 in the as-path received from any other \
peer or customer. We do support Peer Lock.

Related networks:
- AS48951 TSI-IAS (T-Systems)
- AS5483 Magyar Telekom
- AS5391 Croatian Telecom"""

ANEXIA = """**AS47147 is our global backbone ASN and the primary upstream for the \
following corporate / group ASNs:**

AS42473 (Anexia), AS197540 (Netcup), AS42388 (CloudDNS)"""

PRODWARE = """Prodware is no longer peering at public IXPs.
You can reach us through our upstreams:
- Adista-Inherent AS16347
- Eurofiber France AS35625"""

TRANSIT_ONLY = [
    pytest.param(
        "Peering with:\nRETN AS9002;\nCogent Communications Inc. AS174.",
        {174, 9002},
        id="cherry-servers-peering-with-header",
    ),
    pytest.param(
        "St. Joseph Cable TV System (AS141676) currently receives full BGP table "
        "from:\n\n- PLDT (AS9299)\n- Infinivan (AS135607)\n\n\nWe import transit via "
        "BGP and filter routes via IRR (APNIC::AS141676:AS-ALL).\nOpen peering "
        "policy at all future IXP connections.",
        {9299, 135607},
        id="full-table-header-list-after-blank-line",
    ),
    pytest.param(QUAD9, {42, 49544, 7195}, id="quad9-upstreams-header"),
    pytest.param(QIX, {21949}, id="qix-transit-donor-sentence"),
    pytest.param(XFIBER, {61832, 268503, 65000}, id="rpsl-import-export"),
    pytest.param(
        "All peering via Global Partner Upstream AS47787\n\n"
        "Check and contact: https://www.peeringdb.com/asn/47787",
        {47787},
        id="hostroyale-upstream",
    ),
    pytest.param(
        "IT Prosteer is a Local Internet Provider that has peering with upstream "
        "ISPs AS1820, AS3255, AS51500. We offer Ethernet and dark fiber across the "
        "Lviv city and suburban territory [UA].",
        {1820, 3255, 51500},
        id="upstream-isps",
    ),
    pytest.param(
        "- Primary transit provider: Netia SA (AS12741)",
        {12741},
        id="transit-provider",
    ),
    pytest.param(PRODWARE, {16347, 35625}, id="through-our-upstreams-header"),
]

SIBLINGS = [
    pytest.param(
        "Welcome to F-Root. This ASN is used for peering with you. F-Root "
        "prefixes will always be sourced from AS3557.",
        id="f-root-peering-with-you-is-another-sentence",
    ),
    pytest.param(
        "AS4589 has been acquired by GTT Communications and is no longer directly "
        "peering.\n\nPlease visit the GTT / AS3257 PeeringDB entry for peering "
        "information, or contact peering [at] gtt [dot] net with any inquiries.",
        id="gtt-acquisition",
    ),
    pytest.param(
        "Please see https://as14061.peeringdb.com for our global network ASN "
        "information.",
        id="digitalocean",
    ),
    pytest.param(ANEXIA, id="upstream-for-our-group-asns"),
    pytest.param("Peerings via AS16265.", id="leaseweb-peering-via"),
    pytest.param(
        "Direct peering with AS213034 is not possible. Please peer with AS34854 "
        "instead.",
        id="staclar-peer-with-instead",
    ),
    pytest.param(
        "ASN for the Ninja-Connect product - a limited transit provider.  If you "
        "have a session with AS53698 please consider adding this ASN.",
        id="transit-provider-in-another-sentence",
    ),
    pytest.param(
        "AS16164 is the Sohonet Transit AS which serves the Sohonet Media Network "
        "(AS5555).",
        id="our-transit-as",
    ),
    pytest.param(
        "OPAQ was acquired by Fortinet, and all peering has transitioned from "
        "AS25885 to AS40934.",
        id="transitioned",
    ),
]


@pytest.mark.parametrize("notes, expected", TRANSIT_ONLY)
def test_transit_and_peering_mentions(notes, expected):
    assert transit_only_asns([notes], VOCABULARY) == expected


@pytest.mark.parametrize("notes", SIBLINGS)
def test_ownership_mentions_are_kept(notes):
    assert transit_only_asns([notes], VOCABULARY) == set()


def test_deutsche_telekom_related_networks_are_kept():
    """Only the source ASN, which the regex never reports, is in "no upstream"."""
    assert transit_only_asns([DEUTSCHE_TELEKOM], VOCABULARY) == {3320}


def test_a_mention_outside_transit_context_keeps_the_asn():
    notes = "Our upstreams:\n- AS174\n\nWe also operate AS174 in Brazil."
    assert transit_only_asns([notes], VOCABULARY) == set()


def test_a_mention_in_aka_keeps_the_asn():
    notes = "Peering with:\nCogent AS174."
    assert transit_only_asns([notes, "Former AS174 customer unit"], VOCABULARY) == set()


def test_header_scope_ends_at_the_next_paragraph():
    notes = "Our upstreams:\n- AS174\n\nWe also operate AS64500 and AS3356."
    assert transit_only_asns([notes], VOCABULARY) == {174}


def test_header_scope_ends_at_the_next_header():
    notes = "Upstreams:\n- AS174\nRelated networks:\n- AS3356"
    assert transit_only_asns([notes], VOCABULARY) == {174}


@pytest.mark.parametrize("missing", [None, float("nan"), ""])
def test_missing_texts_are_skipped(missing):
    assert transit_only_asns([missing, "Upstream: AS174"], VOCABULARY) == {174}


@pytest.mark.parametrize(
    "line, expected",
    [
        ("Peering with:", True),
        ("**Peering:**", True),
        ("Please see our upstreams' PeeringDB pages:  ", True),
        ("Peerings via AS16265.", False),
    ],
)
def test_is_header(line, expected):
    assert is_header(line) is expected


def test_packaged_config_matches_the_defaults():
    data = yaml.safe_load(default_config_path().read_text())
    configured = data["processing"]["notes_transit_context"]
    assert NotesTransitContextConfig(**configured) == DEFAULTS
