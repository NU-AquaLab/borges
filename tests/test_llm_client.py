"""Tests for the LLM client and analyzers against a fake OpenAI-compatible server.

No network access and no API key: the server runs on localhost in a thread and
answers from a function of the prompt.
"""

import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
import yaml
from click.testing import CliRunner

import borges.config as config_module
from borges.analyzers.llm_analyzer import (
    AS_LIST_RESPONSE_FORMAT,
    ASRelationshipAnalyzer,
    FaviconAnalyzer,
    answer_asns,
)
from borges.config import APIConfig, LLMConfig, load_config, set_config
from borges.models import ASNetwork
from borges.pipeline.runner import Pipeline
from borges.cli import cli
from borges.resources import default_config_path, llm_profile_path
from borges.utils.llm_client import (
    LLMModelUnavailable,
    LLMQuotaExceeded,
    create_llm_client,
    is_model_unavailable,
    is_quota_exhausted,
    strip_reasoning,
)

PRESETS = Path(__file__).resolve().parents[1] / "docs" / "llm-backends"


def default_answer(prompt: str):
    """Siblings for the fake PeeringDB rows; None means HTTP 400."""
    if "BROKEN" in prompt:
        return None
    if "FAVICON" in prompt:
        return "Claro telecom"
    if "AS1500" in prompt or "AS64500" in prompt:
        # 99999 is not in the text: the validator must drop it
        return '<think>sibling?</think>{"ASs": [1500, 99999]}'
    return '{"ASs": []}'


class FakeServer:
    """Minimal /v1/chat/completions endpoint that records request bodies."""

    def __init__(self, answer=default_answer):
        self.requests = []
        server = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                server.requests.append(body)
                content = body["messages"][-1]["content"]
                if isinstance(content, list):
                    content = " ".join(
                        part.get("text", "")
                        for part in content
                        if part["type"] == "text"
                    )
                reply = answer(content)
                if reply is None:
                    reply = (400, {"error": {"message": "bad request"}})
                if isinstance(reply, tuple):
                    status, error = reply
                    data = json.dumps(error).encode()
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
                payload = {
                    "id": "chatcmpl-test",
                    "object": "chat.completion",
                    "created": 0,
                    "model": body["model"],
                    "choices": [
                        {
                            "index": 0,
                            "message": {"role": "assistant", "content": reply},
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": 10,
                        "completion_tokens": 5,
                        "total_tokens": 15,
                    },
                }
                data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/v1"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()


@pytest.fixture
def server():
    fake = FakeServer()
    yield fake
    fake.close()


@pytest.fixture
def use_llm(tmp_path, server):
    """Load the default config with api.llm pointed at the fake server."""
    previous = config_module._config

    def configure(**llm):
        data = yaml.safe_load(default_config_path().read_text())
        data["paths"]["base_dir"] = str(tmp_path / "data")
        data["logging"]["log_dir"] = str(tmp_path / "logs")
        data["api"] = {
            "llm": {
                "base_url": server.url,
                "model": "fake-model",
                "vision_model": "fake-vision",
                "max_retries": 0,
                "timeout": 5,
                **llm,
            }
        }
        path = tmp_path / "config.yaml"
        path.write_text(yaml.safe_dump(data))
        set_config(load_config(path))

    yield configure
    config_module._config = previous


class TestLLMConfig:
    def test_openai_key_is_an_alias(self):
        api = APIConfig(openai={"api_key": "k", "model": "m"})
        assert api.llm.model == "m"
        assert api.openai is api.llm

    def test_both_keys_rejected(self):
        with pytest.raises(ValueError):
            APIConfig(openai={"model": "a"}, llm={"model": "b"})

    def test_defaults_reproduce_the_paper(self):
        llm = LLMConfig()
        assert llm.model == "gpt-4o-mini"
        assert llm.vision_model == "gpt-4o-mini"
        assert llm.api_key is None
        assert not llm.structured_output
        assert llm.max_concurrency == 1
        assert llm.cache_dir is None


class TestStripReasoning:
    def test_plain_answer_unchanged(self):
        assert strip_reasoning(' {"ASs": []} ') == ' {"ASs": []} '

    def test_think_block_removed(self):
        assert strip_reasoning('<think>\nhmm\n</think>\n{"ASs": [1]}') == '{"ASs": [1]}'

    def test_opened_in_template(self):
        assert strip_reasoning('hmm</think>{"ASs": [1]}') == '{"ASs": [1]}'


class TestLLMClient:
    def test_local_server_needs_no_key(self, use_llm, server):
        use_llm(api_key=None)
        client = create_llm_client()
        assert client.api_key == "unused"
        assert (
            client.invoke([{"role": "user", "content": "hi"}]).content == '{"ASs": []}'
        )

    def test_request_options(self, use_llm, server):
        use_llm(
            seed=7,
            max_tokens=64,
            extra_body={"chat_template_kwargs": {"enable_thinking": False}},
        )
        client = create_llm_client()
        response = client.invoke(
            [{"role": "user", "content": "AS1500"}],
            response_format=AS_LIST_RESPONSE_FORMAT,
        )
        body = server.requests[-1]
        assert body["seed"] == 7
        # newer langchain-openai sends the OpenAI successor field
        assert body.get("max_tokens", body.get("max_completion_tokens")) == 64
        assert body["chat_template_kwargs"] == {"enable_thinking": False}
        assert body["response_format"]["json_schema"]["name"] == "as_list"
        assert response.content == '{"ASs": [1500, 99999]}'

    def test_max_tokens_default_field(self, use_llm, server):
        use_llm(max_tokens=64)
        create_llm_client().invoke([{"role": "user", "content": "hi"}])
        body = server.requests[-1]
        # unchanged request: langchain-openai renames the field
        assert body["max_completion_tokens"] == 64
        assert "max_tokens" not in body

    def test_max_tokens_field_for_ollama(self, use_llm, server):
        use_llm(
            max_tokens=64,
            max_tokens_field="max_tokens",
            extra_body={"reasoning_effort": "none"},
        )
        create_llm_client(use_vision=True).invoke([{"role": "user", "content": "hi"}])
        body = server.requests[-1]
        # Ollama reads only max_tokens (its num_predict)
        assert body["max_tokens"] == 64
        assert "max_completion_tokens" not in body
        assert body["reasoning_effort"] == "none"

    @pytest.mark.parametrize("field", ["max_completion_tokens", "max_tokens"])
    def test_max_tokens_field_with_workers_ai_profile(self, use_llm, server, field):
        from borges.resources import llm_profile_path

        llm = yaml.safe_load(llm_profile_path("workers-ai").read_text())
        llm.update(base_url=server.url, api_key="unused", max_tokens_field=field)
        llm.pop("cache_dir")  # relative to the current directory
        use_llm(**llm)
        create_llm_client(use_vision=True).invoke([{"role": "user", "content": "hi"}])
        body = server.requests[-1]
        # the profile's own extra_body is kept next to the limit
        assert body["chat_template_kwargs"] == {"enable_thinking": False}
        assert body[field] == llm["max_tokens"]
        other = {"max_tokens", "max_completion_tokens"} - {field}
        assert not other & set(body)

    def test_max_tokens_field_without_limit(self, use_llm, server):
        use_llm(max_tokens_field="max_tokens")
        create_llm_client().invoke([{"role": "user", "content": "hi"}])
        body = server.requests[-1]
        assert "max_tokens" not in body
        assert "max_completion_tokens" not in body

    def test_max_tokens_field_in_cache_key(self, use_llm, server, tmp_path):
        messages = [{"role": "user", "content": "hi"}]
        use_llm(max_tokens=64, cache_dir=str(tmp_path / "cache"))
        create_llm_client().invoke(messages)
        use_llm(
            max_tokens=64,
            max_tokens_field="max_tokens",
            cache_dir=str(tmp_path / "cache"),
        )
        create_llm_client().invoke(messages)
        assert len(server.requests) == 2

    def test_default_request_has_no_extras(self, use_llm, server):
        use_llm()
        create_llm_client().invoke([{"role": "user", "content": "hi"}])
        body = server.requests[-1]
        for key in (
            "seed",
            "max_tokens",
            "max_completion_tokens",
            "response_format",
            "chat_template_kwargs",
        ):
            assert key not in body

    def test_cache(self, use_llm, server, tmp_path):
        use_llm(cache_dir=str(tmp_path / "cache"))
        messages = [{"role": "user", "content": "AS1500"}]
        first = create_llm_client().invoke(messages)
        client = create_llm_client()
        second = client.invoke(messages)
        assert len(server.requests) == 1
        assert second.content == first.content
        assert client.get_usage_stats()["cache_hits"] == 1

    def test_batch_keeps_order_and_errors(self, use_llm, server):
        use_llm(max_concurrency=4)
        prompts = ["AS1500", "BROKEN", "nothing"] * 5
        responses = create_llm_client().batch_invoke(
            [[{"role": "user", "content": p}] for p in prompts],
            return_exceptions=True,
        )
        assert len(responses) == len(prompts)
        for prompt, response in zip(prompts, responses):
            if prompt == "BROKEN":
                assert isinstance(response, Exception)
            elif prompt == "AS1500":
                assert response.content == '{"ASs": [1500, 99999]}'
            else:
                assert response.content == '{"ASs": []}'


PEERINGDB = pd.DataFrame(
    [
        {"asn": 64496, "notes": "We also operate AS1500", "aka": None},
        {"asn": 64497, "notes": "BROKEN AS1501", "aka": None},
        {"asn": 64498, "notes": "See AS1502 for peering", "aka": None},
        {"asn": 64499, "notes": "No numbers here", "aka": None},
    ]
)


class TestAnalyzers:
    @pytest.mark.parametrize("concurrency", [1, 4])
    def test_as_detection(self, use_llm, server, concurrency):
        use_llm(max_concurrency=concurrency, structured_output=True)
        analyzer = ASRelationshipAnalyzer()
        relationships = analyzer.analyze_dataframe(PEERINGDB)

        by_asn = {r.source_asn: r.related_asns for r in relationships}
        assert by_asn == {64496: [1500], 64498: [1502]}
        # rows without an ASN reference never reach the LLM
        assert len(server.requests) == 3
        assert all("response_format" in body for body in server.requests)

    def test_failed_answer_keeps_error(self, use_llm):
        use_llm()
        relationships = ASRelationshipAnalyzer().analyze_rows(
            [(64497, "BROKEN AS1501", None)]
        )
        assert relationships[0].related_asns == []
        assert relationships[0].error

    def test_rows_match_single_calls(self, use_llm):
        use_llm(max_concurrency=4)
        analyzer = ASRelationshipAnalyzer()
        rows = [(r.asn, r.notes, r.aka) for r in PEERINGDB.itertuples()]
        batched = analyzer.analyze_rows(rows)
        single = [analyzer.analyze_as(*row) for row in rows]
        assert [r.related_asns for r in batched] == [r.related_asns for r in single]

    def test_favicons(self, use_llm, server):
        use_llm(max_concurrency=2)
        analyses = FaviconAnalyzer().analyze_favicons(
            {"h1": b"png1", "h2": b"png2", "h3": b"png3"},
            {
                "h1": ["https://a.com", "https://b.com"],
                "h2": ["https://c.com"],
                "h3": ["https://d.com", "https://e.com"],
            },
        )
        # h2 is used by one site only
        assert len(analyses) == 2
        assert all(a.company_name == "Claro telecom" for a in analyses)
        assert all(a.is_telecom for a in analyses)
        assert server.requests[0]["model"] == "fake-vision"


class TestAnswerShapes:
    """as_detection answers come as an object, a bare list or null."""

    @pytest.mark.parametrize(
        "answer, asns",
        [
            ({"ASs": [64497, 64498]}, [64497, 64498]),
            ({"ASs": []}, []),
            ({"ASs": None}, []),
            ({"siblings": [1]}, []),  # as before: no ASs key, no siblings
            ([64497, 64498], [64497, 64498]),
            ([], []),
            (None, []),
        ],
    )
    def test_accepted(self, answer, asns):
        assert answer_asns(answer) == asns

    @pytest.mark.parametrize("answer", [64497, "AS64497", 1.5])
    def test_rejected(self, answer):
        with pytest.raises(ValueError):
            answer_asns(answer)

    @pytest.mark.parametrize("reply", ["[1500, 1501]", "null", '{"ASs": null}'])
    def test_analyzer_accepts_every_shape(self, use_llm, reply):
        fake = FakeServer(lambda prompt: reply)
        try:
            use_llm(base_url=fake.url)
            relationship = ASRelationshipAnalyzer().analyze_as(
                64496, "Also operating AS1500 and AS1501.", ""
            )
        finally:
            fake.close()
        assert relationship.error is None
        # the regex adds the ASNs in the text whatever the model said
        assert sorted(relationship.related_asns) == [1500, 1501]
        model_said = [1500, 1501] if reply.startswith("[") else []
        assert relationship.llm_asns == model_said
        assert relationship.regex_only_asns == sorted({1500, 1501} - set(model_said))


NOTES_PROVENANCE = [
    (
        216444,
        "Peering with:\nDatacamp Limited AS60068;\nLumen technologies inc. AS3356.",
        [],
        [],
        [],
    ),
    (
        141676,
        "currently receives full BGP table from:\n\n- PLDT (AS9299)\n"
        "- Infinivan (AS135607)",
        [],
        [],
        [],
    ),
    (
        30132,
        "Welcome to F-Root. This ASN is used for peering with you. "
        "F-Root prefixes will always be sourced from AS3557.",
        [],
        [],
        [3557],
    ),
    (
        4589,
        "AS4589 has been acquired by GTT Communications and is no longer directly "
        "peering.\n\nPlease visit the GTT / AS3257 PeeringDB entry for peering "
        "information",
        [],
        [],
        [3257],
    ),
    (
        4589,
        "acquired by GTT Communications and is no longer directly peering.  "
        "Please visit the GTT / AS3257 PeeringDB entry",
        [3257],
        [3257],
        [],
    ),
    (
        3320,
        "Related networks:\n- AS48951 TSI-IAS (T-Systems)\n"
        "- AS5483 Magyar Telekom\n- AS5391 Croatian Telecom",
        [48951],
        [48951],
        [5391, 5483],
    ),
    (
        211764,
        "- **(211764:1:0) (0:PEER-AS1) (0:PEER-AS2):** The route servers "
        "redistribute your prefixes to all (other) peers except PEER-AS1&AS2",
        [],
        [],
        [],
    ),
]


@pytest.mark.parametrize("source, notes, answer, llm, regex_only", NOTES_PROVENANCE)
def test_regex_matches_are_kept_apart_from_the_llm_answer(
    use_llm, source, notes, answer, llm, regex_only
):
    """F2: the regex no longer turns an upstream list into LLM-detected siblings.

    Regex-only ASNs that the notes name as upstreams or peers are dropped
    (``processing.notes_transit_context``); other regex-only ASNs are kept.
    """
    use_llm()
    relationship = ASRelationshipAnalyzer()._relationship_from_response(
        source, notes, "", SimpleNamespace(content=json.dumps({"ASs": answer}))
    )
    assert relationship.llm_asns == llm
    assert relationship.regex_only_asns == regex_only
    assert sorted(relationship.related_asns) == sorted(llm + regex_only)

    network = ASNetwork()
    network.add_relationship(relationship)
    groups = {g.group_type: g.asns for g in network.network_groups}
    expected = {}
    if llm:
        expected["llm_detected"] = sorted([source] + llm)
    if regex_only:
        expected["regex_detected"] = sorted([source] + regex_only)
    assert groups == expected


CHERRY_SERVERS = (
    216444,
    "Peering with:\nDatacamp Limited AS60068;\nLumen technologies inc. AS3356.",
)


def test_transit_context_filter_can_be_turned_off(use_llm):
    use_llm()
    config_module.get_config().processing.notes_transit_context.enabled = False
    source, notes = CHERRY_SERVERS
    relationship = ASRelationshipAnalyzer()._relationship_from_response(
        source, notes, "", SimpleNamespace(content=json.dumps({"ASs": []}))
    )
    assert relationship.regex_only_asns == [3356, 60068]


def test_transit_context_filter_applies_to_the_llm_answer(use_llm):
    use_llm()
    source, notes = CHERRY_SERVERS
    relationship = ASRelationshipAnalyzer()._relationship_from_response(
        source, notes, "", SimpleNamespace(content=json.dumps({"ASs": [3356]}))
    )
    assert relationship.llm_asns == []
    assert relationship.regex_only_asns == []
    assert relationship.related_asns == []


CABLE_VISION_MAJES = (
    274294,
    "Regional cable/FTTH ISP in Arequipa, Peru.\n\n"
    "Upstream transit providers (IPv4 + IPv6):\n"
    "- Cirion / Lumen - AS3356\n"
    "- Fiberlux - AS262253\n"
    "- Movistar / Integratel Peru - AS6147\n\n"
    "Peering policy: Open.",
)


def test_upstreams_the_llm_reports_as_siblings_are_dropped(use_llm):
    use_llm()
    source, notes = CABLE_VISION_MAJES
    answer = {"ASs": [3356, 262253, 6147]}
    relationship = ASRelationshipAnalyzer()._relationship_from_response(
        source, notes, "", SimpleNamespace(content=json.dumps(answer))
    )
    assert relationship.related_asns == []


def test_llm_answer_is_kept_when_the_filter_is_off(use_llm):
    use_llm()
    config_module.get_config().processing.notes_transit_context.enabled = False
    source, notes = CABLE_VISION_MAJES
    answer = {"ASs": [3356, 262253, 6147]}
    relationship = ASRelationshipAnalyzer()._relationship_from_response(
        source, notes, "", SimpleNamespace(content=json.dumps(answer))
    )
    assert relationship.llm_asns == [3356, 6147, 262253]


def test_llm_answer_outside_a_transit_context_is_kept(use_llm):
    use_llm()
    notes = "Upstreams: Colt (AS8220).\n" "Fly Conecta operates AS270585 and AS272193."
    relationship = ASRelationshipAnalyzer()._relationship_from_response(
        270585, notes, "", SimpleNamespace(content=json.dumps({"ASs": [8220, 272193]}))
    )
    assert relationship.llm_asns == [272193]


def workers_ai_error(code: int, message: str):
    """A Workers AI error answer: HTTP 429 with Cloudflare's error envelope."""
    return (429, {"success": False, "errors": [{"code": code, "message": message}]})


QUOTA = workers_ai_error(
    3036,
    "AiError: You have used up your daily free allocation of 10,000 neurons, "
    "please upgrade to Cloudflare's Workers Paid plan if you would like to "
    "continue usage.",
)
BUSY = workers_ai_error(3040, "Capacity temporarily exceeded, please try again.")


class QuotaServer(FakeServer):
    """Answers ``allowed`` requests, then reports the daily quota used up."""

    def __init__(self, allowed: int):
        self.allowed = allowed
        super().__init__(answer=self.answer)

    def answer(self, prompt: str):
        if len(self.requests) > self.allowed:
            return QUOTA
        return default_answer(prompt)


@pytest.fixture
def quota_server(server):
    """The default server, swapped for one that runs out after one request."""
    fake = QuotaServer(allowed=1)
    server.url = fake.url
    yield fake
    fake.close()


class _Error(Exception):
    def __init__(self, status_code, message, body=None):
        super().__init__(message)
        self.status_code = status_code
        self.body = body


def _tmp_config(tmp_path, **api):
    """The default config, writing under tmp_path, with ``api`` if given."""
    data = yaml.safe_load(default_config_path().read_text())
    data["paths"]["base_dir"] = str(tmp_path / "data")
    data["logging"]["log_dir"] = str(tmp_path / "logs")
    if api:
        data["api"] = api
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(data))
    return path


class TestLLMProfile:
    """--llm: replace api.llm with a shipped profile or a file."""

    def test_names_resolve_to_shipped_profiles(self):
        assert llm_profile_path("workers-ai") == PRESETS / "workers-ai.yaml"
        assert llm_profile_path("ollama.yaml") == PRESETS / "ollama.yaml"

    def test_unknown_name_lists_the_shipped_ones(self):
        with pytest.raises(FileNotFoundError, match="workers-ai"):
            llm_profile_path("no-such-backend")

    def test_profile_replaces_api_llm(self, tmp_path):
        path = _tmp_config(
            tmp_path,
            openai={"model": "gpt-4o-mini", "timeout": 30},
            other={"kept": True},
        )
        profile = tmp_path / "mine.yaml"
        profile.write_text("base_url: http://gpu-host:8000/v1\nmodel: qwen3-8b\n")
        config = load_config(path, llm_profile=profile)
        assert config.api.llm.model == "qwen3-8b"
        assert config.api.llm.base_url == "http://gpu-host:8000/v1"
        # nothing from the replaced section leaks in, e.g. the old timeout
        assert config.api.llm.timeout == LLMConfig().timeout

    def test_workers_ai_profile_keeps_its_timeout(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CLOUDFLARE_ACCOUNT_ID", "0123abcd")
        config = load_config(_tmp_config(tmp_path), llm_profile="workers-ai")
        assert config.api.llm.timeout == 120

    def test_cli_option(self, tmp_path):
        result = CliRunner().invoke(
            cli,
            [
                "--config",
                str(_tmp_config(tmp_path)),
                "--llm",
                "nope",
                "pipeline",
                "list",
            ],
        )
        assert result.exit_code == 1
        assert "LLM profile not found: nope" in result.output


class TestCheckScript:
    """scripts/check_llm_backend.py checks the backend, not the model."""

    @pytest.fixture
    def check(self, tmp_path, monkeypatch):
        previous = config_module._config
        spec = importlib.util.spec_from_file_location(
            "check_llm_backend",
            Path(__file__).resolve().parents[1] / "scripts" / "check_llm_backend.py",
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        def run(url):
            profile = tmp_path / "profile.yaml"
            profile.write_text(f"base_url: {url}\nmodel: fake\nmax_retries: 1\n")
            config = _tmp_config(tmp_path)
            monkeypatch.setattr(
                "sys.argv", ["check", "--config", str(config), "--llm", str(profile)]
            )
            return module.main()

        yield run
        config_module._config = previous

    def test_wrong_siblings_only_warn(self, check, server, capsys):
        # the fake model misses the siblings of one row and adds one to the other
        assert check(server.url) == 0
        assert "Warning: 2 answer(s) differ" in capsys.readouterr().out

    def test_bare_list_and_null_answers(self, check, capsys):
        answers = {"AS64497": "[64497, 64498]", "AS64500": "null"}
        fake = FakeServer(
            lambda prompt: next(v for k, v in answers.items() if k in prompt)
        )
        try:
            assert check(fake.url) == 0
        finally:
            fake.close()
        out = capsys.readouterr().out
        assert "expected [64497, 64498], got [64497, 64498] OK" in out
        assert "expected [], got [] OK" in out
        assert "Warning" not in out

    def test_account_id_is_not_printed(self, check, server, capsys):
        url = server.url.replace("/v1", "/client/v4/accounts/0123abcd/ai/v1")
        check(url)
        out = capsys.readouterr().out
        assert "0123abcd" not in out
        assert "/accounts/<account id>/" in out

    def test_failed_requests_fail(self, check, capsys):
        broken = FakeServer(lambda prompt: None)
        try:
            assert check(broken.url) == 1
        finally:
            broken.close()
        assert "2 request(s) failed" in capsys.readouterr().out


class TestWorkersAI:
    @pytest.fixture
    def preset(self, tmp_path):
        """Load the default config with the Workers AI preset as api.llm."""
        previous = config_module._config

        def load():
            config = load_config(_tmp_config(tmp_path), llm_profile="workers-ai")
            set_config(config)
            return config.api.llm

        yield load
        config_module._config = previous

    def test_preset_reads_environment(self, preset, monkeypatch):
        monkeypatch.setenv("CLOUDFLARE_ACCOUNT_ID", "0123abcd")
        monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "test-token")
        llm = preset()
        assert llm.base_url == (
            "https://api.cloudflare.com/client/v4/accounts/0123abcd/ai/v1"
        )
        assert llm.api_key == "test-token"
        assert llm.model.startswith("@cf/")
        assert llm.cache_dir is not None
        assert create_llm_client().api_key == "test-token"

    def test_missing_account_id_is_named(self, preset, monkeypatch):
        monkeypatch.delenv("CLOUDFLARE_ACCOUNT_ID", raising=False)
        monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "test-token")
        preset()
        with pytest.raises(ValueError, match="CLOUDFLARE_ACCOUNT_ID"):
            create_llm_client()

    def test_missing_token_is_named(self, preset, monkeypatch):
        monkeypatch.setenv("CLOUDFLARE_ACCOUNT_ID", "0123abcd")
        monkeypatch.delenv("CLOUDFLARE_API_TOKEN", raising=False)
        preset()
        with pytest.raises(ValueError, match="CLOUDFLARE_API_TOKEN"):
            create_llm_client()

    def test_quota_errors(self):
        assert is_quota_exhausted(_Error(429, json.dumps(QUOTA[1])))
        # the OpenAI SDK leaves Cloudflare's "errors" list out of the message
        assert is_quota_exhausted(_Error(429, "Error code: 429", body=QUOTA[1]))
        assert not is_quota_exhausted(_Error(429, json.dumps(BUSY[1])))
        assert not is_quota_exhausted(_Error(400, "daily free allocation"))
        assert not is_quota_exhausted(_Error(429, "Rate limit reached for gpt-4o"))


class TestQuotaExhausted:
    def test_batch_stops_and_rerun_resumes(self, use_llm, quota_server, tmp_path):
        # A long retry_delay would make this test hang if the client waited
        use_llm(cache_dir=str(tmp_path / "cache"), retry_delay=600)
        messages = [[{"role": "user", "content": f"AS6450{i}"}] for i in range(4)]

        with pytest.raises(LLMQuotaExceeded, match="cache"):
            create_llm_client().batch_invoke(messages, return_exceptions=True)
        # one answer, one refusal, and no request after it
        assert len(quota_server.requests) == 2

        quota_server.allowed = 100  # the quota resets
        responses = create_llm_client().batch_invoke(messages)
        assert all(r is not None for r in responses)
        # the cached first answer is not requested again
        assert len(quota_server.requests) == 2 + 3

    def test_busy_is_not_quota(self, use_llm, server):
        busy = FakeServer(answer=lambda prompt: BUSY)
        server.url = busy.url
        try:
            use_llm(retry_delay=0)
            responses = create_llm_client().batch_invoke(
                [[{"role": "user", "content": "hi"}]], return_exceptions=True
            )
        finally:
            busy.close()
        assert isinstance(responses[0], Exception)
        assert not isinstance(responses[0], LLMQuotaExceeded)

    def test_analyzer_does_not_record_empty_answers(self, use_llm, quota_server):
        use_llm()
        rows = [(r.asn, r.notes, r.aka) for r in PEERINGDB.itertuples()]
        with pytest.raises(LLMQuotaExceeded):
            ASRelationshipAnalyzer().analyze_rows(rows)
        with pytest.raises(LLMQuotaExceeded):
            ASRelationshipAnalyzer().analyze_as(64496, "AS1500", None)

    def test_pipeline_stops_without_checkpoint(self, use_llm, quota_server, tmp_path):
        use_llm()
        checkpoints = tmp_path / "checkpoints"
        pipeline = Pipeline(stage_order=["as_detection"], checkpoint_dir=checkpoints)
        pipeline.context["peeringdb_df"] = PEERINGDB
        pipeline.context["as_network"] = ASNetwork()
        with pytest.raises(LLMQuotaExceeded):
            pipeline.run()
        assert not list(checkpoints.iterdir())


class TestChoosingAModel:
    """The model is one setting: api.llm.model, or --model for one command."""

    def test_vision_model_follows_model(self):
        assert LLMConfig(model="m").vision_model == "m"
        assert LLMConfig(model="m", vision_model="v").vision_model == "v"

    def test_shipped_config_sets_no_vision_model(self, tmp_path):
        config = load_config(_tmp_config(tmp_path), model="other-model")
        assert config.api.llm.model == "other-model"
        assert config.api.llm.vision_model == "other-model"

    def test_model_replaces_the_profile_model(self, tmp_path):
        profile = tmp_path / "mine.yaml"
        profile.write_text("model: a\nvision_model: a-vision\n")
        config = load_config(_tmp_config(tmp_path), llm_profile=profile, model="b")
        assert config.api.llm.model == "b"
        # an explicit vision model is kept
        assert config.api.llm.vision_model == "a-vision"

    def test_model_with_the_old_openai_key(self, tmp_path):
        path = _tmp_config(tmp_path, openai={"model": "gpt-4o-mini"})
        assert load_config(path, model="b").api.llm.model == "b"

    def test_cli_option(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BORGES_MODEL", raising=False)
        args = ["--config", str(_tmp_config(tmp_path))]
        previous = config_module._config
        try:
            result = CliRunner().invoke(
                cli, [*args, "--model", "cli-model", "config", "--show"]
            )
            assert result.exit_code == 0, result.output
            llm = json.loads(result.output)["api"]["llm"]
            assert llm["model"] == llm["vision_model"] == "cli-model"

            monkeypatch.setenv("BORGES_MODEL", "env-model")
            result = CliRunner().invoke(cli, [*args, "config", "--show"])
            assert json.loads(result.output)["api"]["llm"]["model"] == "env-model"
        finally:
            config_module._config = previous

    def test_favicons_use_the_vision_model(self, use_llm, server):
        use_llm(model="text-only", vision_model=None)
        assert create_llm_client(use_vision=True).model == "text-only"


def openai_error(status: int, message: str, code: str, param=None):
    """An OpenAI error answer."""
    return (
        status,
        {
            "error": {
                "message": message,
                "type": "invalid_request_error",
                "param": param,
                "code": code,
            }
        },
    )


GONE = openai_error(
    404,
    "The model `gpt-4o-mini` does not exist or you do not have access to it.",
    "model_not_found",
)
NO_TEMPERATURE = openai_error(
    400,
    "Unsupported value: 'temperature' does not support 0.0 with this model. "
    "Only the default (1) value is supported.",
    "unsupported_value",
    "temperature",
)


@pytest.fixture
def answering(server):
    """Point the default server at one that answers every request with ``reply``."""
    fakes = []

    def start(reply):
        fake = FakeServer(answer=lambda prompt: reply)
        fakes.append(fake)
        server.url = fake.url
        return fake

    yield start
    for fake in fakes:
        fake.close()


class TestModelUnavailable:
    """A model the provider does not serve stops the run, like a used-up quota."""

    def test_detection(self):
        assert is_model_unavailable(_Error(404, "Error code: 404"))
        assert is_model_unavailable(_Error(400, "The model `x` has been deprecated"))
        assert is_model_unavailable(_Error(404, 'model "qwen3:8b" not found'))
        rejected = _Error(400, "Unsupported value: 'temperature'")
        rejected.code = "unsupported_value"
        assert is_model_unavailable(rejected)
        assert not is_model_unavailable(_Error(400, "bad request"))
        assert not is_model_unavailable(_Error(429, "Rate limit reached for model"))
        assert not is_model_unavailable(_Error(500, "model not found"))

    def test_retired_model_is_named(self, use_llm, answering):
        fake = answering(GONE)
        use_llm(model="gpt-4o-mini", retry_delay=600)
        messages = [[{"role": "user", "content": f"AS6450{i}"}] for i in range(3)]
        with pytest.raises(LLMModelUnavailable) as raised:
            create_llm_client().batch_invoke(messages, return_exceptions=True)
        assert "14 January 2027" in str(raised.value)
        assert "--model" in str(raised.value)
        # no request after the first refusal
        assert len(fake.requests) == 1

    def test_rejected_setting_is_named(self, use_llm, answering):
        answering(NO_TEMPERATURE)
        use_llm(model="new-reasoning-model")
        with pytest.raises(LLMModelUnavailable, match="setting temperature"):
            create_llm_client().invoke([{"role": "user", "content": "hi"}])

    def test_other_errors_do_not_stop(self, use_llm, server):
        use_llm()
        responses = create_llm_client().batch_invoke(
            [[{"role": "user", "content": "BROKEN"}]], return_exceptions=True
        )
        assert isinstance(responses[0], Exception)
        assert not isinstance(responses[0], LLMModelUnavailable)

    def test_analyzers_do_not_record_empty_answers(self, use_llm, answering):
        answering(GONE)
        use_llm()
        with pytest.raises(LLMModelUnavailable):
            ASRelationshipAnalyzer().analyze_as(64496, "AS1500", None)
        with pytest.raises(LLMModelUnavailable):
            FaviconAnalyzer().analyze_favicon(b"\x89PNG", ["https://example.com"])

    def test_pipeline_stops_without_checkpoint(self, use_llm, answering, tmp_path):
        answering(GONE)
        use_llm()
        checkpoints = tmp_path / "checkpoints"
        pipeline = Pipeline(stage_order=["as_detection"], checkpoint_dir=checkpoints)
        pipeline.context["peeringdb_df"] = PEERINGDB
        pipeline.context["as_network"] = ASNetwork()
        with pytest.raises(LLMModelUnavailable):
            pipeline.run()
        assert not list(checkpoints.iterdir())


class TestCostEstimate:
    """The as_detection cost estimate uses api.llm prices, not one hardcoded model."""

    def _cost(self, use_llm, **llm):
        use_llm(**llm)
        analyzer = ASRelationshipAnalyzer()
        analyzer.analyze_as(64496, "Transit from AS1500.", "")
        return analyzer.get_api_usage().estimated_cost_usd

    def test_paper_model_price_is_known(self, use_llm):
        assert self._cost(use_llm, model="gpt-4o-mini") > 0

    def test_unknown_model_has_no_estimate(self, use_llm):
        assert self._cost(use_llm, model="some-new-model") == 0

    def test_configured_prices(self, use_llm):
        cheap = self._cost(use_llm, input_price_per_mtok=0.1, output_price_per_mtok=0.5)
        dear = self._cost(use_llm, input_price_per_mtok=1.0, output_price_per_mtok=5.0)
        assert 0 < cheap < dear
