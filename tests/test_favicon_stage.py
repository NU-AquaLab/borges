"""FaviconAnalysisStage against a fake OpenAI-compatible server.

No network access and no API key: see tests/test_llm_client.py for the server.
"""

import time

import pytest

from borges.analyzers.llm_analyzer import (
    FaviconAnalyzer,
    favicon_answer_accepts,
    favicon_brand_domains,
)
from borges.models import WebsiteInfo
from borges.models.as_network import ASNetwork
from borges.pipeline.stages import FaviconAnalysisStage
from borges.utils.llm_client import LLMModelUnavailable

from .test_llm_client import FakeServer, use_llm  # noqa: F401 (fixture)

# favicon -> (ASN, site) pairs that share it, and the model's answer for it.
# None makes the fake server fail the request with HTTP 400.
FAVICONS = {
    b"icon-alpha": ([(64496, "alpha-one.com"), (64497, "alpha-two.com")], "SLOW"),
    b"icon-beta": ([(64498, "beta-one.com"), (64499, "beta-two.com")], "No sé"),
    b"icon-gamma": ([(64500, "gamma-one.com"), (64501, "gamma-two.com")], None),
    b"icon-delta": (
        [(64502, "delta-one.com"), (64503, "delta-two.com"), (64504, "delta-3.com")],
        "These sites belong to the same company, Delta.",
    ),
    b"icon-solo": ([(64505, "solo-one.com")], "same brand"),
    b"icon-echo": (
        [(64506, "echo-one.com"), (64507, "echo-two.com")],
        "**REJECT — NOT THE SAME ORGANIZATION**\n\n**Reasoning:** generic icon.",
    ),
    b"icon-foxtrot": (
        [(64508, "foxtrot-one.com"), (64509, "foxtrot-two.com")],
        "They may be the same organization, but the icon is a default.\n"
        "VERDICT: DIFFERENT",
    ),
    b"icon-hotel": (
        [(64510, "hotel.com"), (64511, "www.hotel.net")],
        "VERDICT: DIFFERENT",
    ),
}


def answer(prompt: str):
    for _, (sites, reply) in FAVICONS.items():
        if f"{sites[0][1]}/" in prompt:
            if reply == "SLOW":
                # Answer last when requests run concurrently
                time.sleep(0.3)
                return "Same organization: Alpha Networks"
            return reply
    return "No sé"


@pytest.fixture
def server():
    fake = FakeServer(answer)
    yield fake
    fake.close()


def stage_context():
    as_network = ASNetwork()
    website_data = []
    favicon_data = {}
    for icon, (sites, _) in FAVICONS.items():
        for asn, site in sites:
            info = WebsiteInfo(
                original_url=f"http://{site}", final_url=f"https://{site}"
            )
            website_data.append(info)
            as_network.website_to_as[str(info.original_url)].add(asn)
            favicon_data[str(info.final_url)] = icon
    return {
        "as_network": as_network,
        "website_data": website_data,
        "favicon_data": favicon_data,
    }


def run_stage(concurrency, use_llm):
    use_llm(max_concurrency=concurrency)
    context = stage_context()
    result = FaviconAnalysisStage("favicon_analysis", {}).run(context)
    assert result.status == "success"
    return {tuple(group.asns) for group in context["favicon_network_groups"]}


def step3_prompts(server):
    """Site names of the Step 3 requests, in the order they were sent."""
    sites = []
    for body in server.requests:
        text = body["messages"][-1]["content"][0]["text"]
        sites.append(text.split("Website URLs: ")[1].split("\n")[0])
    return sites


class TestFaviconAnalysisStage:
    def test_groups(self, use_llm, server):
        groups = run_stage(1, use_llm)
        assert groups == {(64496, 64497), (64502, 64503, 64504), (64510, 64511)}

    def test_sequential_requests_keep_order(self, use_llm, server):
        run_stage(1, use_llm)
        shared = [sites for sites, _ in FAVICONS.values() if len(sites) >= 2]
        expected = [", ".join(f"https://{site}/" for _, site in s) for s in shared]
        asked = [urls for urls in expected if "hotel" not in urls]
        assert step3_prompts(server) == expected + asked

    def test_concurrency_gives_same_groups(self, use_llm, server):
        sequential = run_stage(1, use_llm)
        concurrent = run_stage(4, use_llm)
        assert concurrent == sequential
        assert len(server.requests) == 26


class TestFaviconStop:
    @pytest.fixture
    def server(self):
        def gone(prompt: str):
            # analyze_favicons sends 4 requests first: fail in Step 3
            if len(fake.requests) > 4 and "gamma-one.com/" in prompt:
                return (404, {"error": {"message": "model not found"}})
            return answer(prompt)

        fake = FakeServer(gone)
        yield fake
        fake.close()

    @pytest.mark.parametrize("concurrency", [1, 4])
    def test_model_unavailable_stops_the_stage(self, use_llm, server, concurrency):
        use_llm(max_concurrency=concurrency)
        with pytest.raises(LLMModelUnavailable):
            FaviconAnalysisStage("favicon_analysis", {}).run(stage_context())


class TestFaviconBatch:
    def test_failure_does_not_affect_others(self, use_llm, server):
        use_llm(max_concurrency=4)
        analyzer = FaviconAnalyzer()
        items = [
            (b"icon", ["https://alpha-one.com/", "https://alpha-two.com/"]),
            (b"icon", ["https://gamma-one.com/", "https://gamma-two.com/"]),
            (b"icon", ["https://delta-one.com/", "https://delta-two.com/"]),
        ]
        batched = analyzer.analyze_favicon_batch(items)
        assert [[str(u) for u in a.urls] for a in batched] == [u for _, u in items]
        assert batched[0].llm_response == "Same organization: Alpha Networks"
        assert batched[1].llm_response.startswith("Error: ")
        assert batched[1].confidence == 0.0
        assert batched[2].company_name.startswith("These sites belong")

    def test_matches_single_calls(self, use_llm, server):
        use_llm(max_concurrency=4)
        analyzer = FaviconAnalyzer()
        items = [
            (icon, [f"https://{site}/" for _, site in sites])
            for icon, (sites, _) in FAVICONS.items()
        ]
        batched = analyzer.analyze_favicon_batch(items)
        single = [analyzer.analyze_favicon(*item) for item in items]
        assert [a.model_dump() for a in batched] == [a.model_dump() for a in single]


VERDICTS = [
    (
        "**REJECT — NOT THE SAME ORGANIZATION**\n\n**Reasoning:** The favicon is "
        "a simple geometric shape",
        False,
    ),
    ("These domains are not related and do not belong to the same company.", False),
    (
        "Both sites show the Claro logo and belong to the same brand.\nVERDICT: SAME",
        True,
    ),
    ("Same organization, same logo.\nVERDICT: DIFFERENT", False),
    ("Error: rate limit related failure", False),
    ("Analysis... VERDICT: SAME ... on reflection:\nVERDICT: DIFFERENT", False),
    ("Default icon.\nVERDICT: DIFFERENT\nCorrection:\n**VERDICT: SAME**", True),
    ("verdict: same", True),
    ("These sites belong to the same company, Delta.", True),
    ("Claro telecom", False),
    ("The sites are related.", False),
    (
        "- ✅ **Not one of the rejected icons** — It does not match any of the "
        'listed "common defaults".\n**Final Decision: Grouped.** Both are the '
        "same organization.",
        True,
    ),
    (
        "This indicates a single domain, not multiple unrelated sites. "
        "They belong to the same organization.",
        True,
    ),
    ("This is not a custom logo, so REJECT. Not the same organization.", False),
    ("No sé", False),
    ("", False),
    (None, False),
]


@pytest.mark.parametrize("answer, accepted", VERDICTS)
def test_favicon_verdict(answer, accepted):
    assert favicon_answer_accepts(answer) is accepted


BRAND_DOMAINS = [
    (["https://sewan.be/", "https://sewan.fr/", "https://sewan.nl/"], True),
    (["https://orange.jo/", "https://wholesale.orange.com/"], True),
    (["https://sargasso.co.uk/", "https://sargasso.net/"], True),
    (["https://cloud.ionos.com/", "https://ionos.com/", "https://ionos.de/"], True),
    (["https://bgp.he.net/AS64496", "https://he.net/"], False),
    (["https://digitalrealty.com/", "https://digitalrealty.com/about"], False),
    (["https://cellnex.com/", "https://nexloop.fr/"], False),
    (["https://acme.blogspot.com/", "https://other.blogspot.com/"], False),
    (["https://localhost/", "https://localhost.com/"], False),
    ([], False),
]


@pytest.mark.parametrize("urls, accepted", BRAND_DOMAINS)
def test_favicon_brand_domains(urls, accepted):
    assert favicon_brand_domains(urls) is accepted
