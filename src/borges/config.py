"""Configuration management for Borges.

This module handles loading configuration from YAML files and environment variables,
with support for variable interpolation and validation.
"""

import os
import re
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field, field_validator, model_validator, ConfigDict


class PathConfig(BaseModel):
    """Path configuration."""

    base_dir: Path = Field(default=Path("./data"))
    input_dir: Optional[Path] = None
    raw_dir: Optional[Path] = None
    processed_dir: Optional[Path] = None
    output_dir: Optional[Path] = None
    html_cache_dir: Optional[Path] = None
    favicon_cache_dir: Optional[Path] = None

    @model_validator(mode="after")
    def resolve_paths(self) -> "PathConfig":
        """Resolve paths relative to base_dir."""
        # Ensure base_dir is a Path
        if isinstance(self.base_dir, str):
            self.base_dir = Path(self.base_dir)

        # Set defaults for all paths if not already set
        if self.input_dir is None:
            self.input_dir = self.base_dir / "input"
        elif isinstance(self.input_dir, str):
            self.input_dir = Path(self.input_dir)

        if self.raw_dir is None:
            self.raw_dir = self.base_dir / "raw"
        elif isinstance(self.raw_dir, str):
            self.raw_dir = Path(self.raw_dir)

        if self.processed_dir is None:
            self.processed_dir = self.base_dir / "processed"
        elif isinstance(self.processed_dir, str):
            self.processed_dir = Path(self.processed_dir)

        if self.output_dir is None:
            self.output_dir = self.base_dir / "output"
        elif isinstance(self.output_dir, str):
            self.output_dir = Path(self.output_dir)

        if self.html_cache_dir is None:
            self.html_cache_dir = self.raw_dir / "html_cache"
        elif isinstance(self.html_cache_dir, str):
            self.html_cache_dir = Path(self.html_cache_dir)

        if self.favicon_cache_dir is None:
            self.favicon_cache_dir = self.raw_dir / "favicon_cache"
        elif isinstance(self.favicon_cache_dir, str):
            self.favicon_cache_dir = Path(self.favicon_cache_dir)

        return self

    model_config = ConfigDict(arbitrary_types_allowed=True)


# The model used for the paper's results (2024-2025). OpenAI shuts it down on
# 14 January 2027; after that choose another model with api.llm.model or
# `borges --model`. See the README, "Choosing a model"
PAPER_MODEL = "gpt-4o-mini"


class LLMConfig(BaseModel):
    """LLM backend: the OpenAI API or any OpenAI-compatible server.

    The defaults are the paper's settings (gpt-4o-mini, free-form JSON, one
    request at a time). The options below them are for self-hosted open-weight
    models served by vLLM, SGLang, llama.cpp or Ollama; see docs/local-llm.md.
    """

    # Local servers ignore the key; None is allowed when base_url is set
    api_key: Optional[str] = None
    model: str = PAPER_MODEL
    temperature: float = 0.0
    max_retries: int = 3
    timeout: int = 30
    # Model for favicon_analysis; it must accept images. None means ``model``
    vision_model: Optional[str] = None
    # Any OpenAI-compatible endpoint, e.g. http://localhost:8000/v1 (vLLM).
    # None means the official OpenAI API.
    base_url: Optional[str] = None
    # Seconds to wait after a 429 error, and minimum seconds between requests
    retry_delay: float = 60
    request_delay: float = 0
    # Requests in flight at once. Raise it for a local server: vLLM batches
    # concurrent requests on the GPU
    max_concurrency: int = 1
    # Constrain the AS detection answer to its JSON schema (response_format
    # json_schema). Small open models often break free-form JSON
    structured_output: bool = False
    seed: Optional[int] = None
    max_tokens: Optional[int] = None
    # Request field that carries max_tokens. langchain-openai renames max_tokens
    # to max_completion_tokens, which Ollama ignores: set "max_tokens" for Ollama
    max_tokens_field: Literal["max_completion_tokens", "max_tokens"] = (
        "max_completion_tokens"
    )
    # Passed verbatim in the request body, for server-specific options, e.g.
    # {"chat_template_kwargs": {"enable_thinking": false}} for Qwen3 on vLLM
    extra_body: Dict[str, Any] = Field(default_factory=dict)
    # Store every response on disk, keyed by model, settings and prompt. Reruns
    # are free and the answers can be audited. None disables the cache
    cache_dir: Optional[Path] = None
    # US$ per million input and output tokens, for the cost estimate of
    # as_detection. None uses the known price of gpt-4o-mini, or no estimate
    input_price_per_mtok: Optional[float] = None
    output_price_per_mtok: Optional[float] = None

    @model_validator(mode="after")
    def vision_model_defaults_to_model(self) -> "LLMConfig":
        """A vision model left unset follows ``model``."""
        if not self.vision_model:
            self.vision_model = self.model
        return self


class APIConfig(BaseModel):
    """API configuration."""

    llm: LLMConfig = Field(default_factory=LLMConfig)

    @model_validator(mode="before")
    @classmethod
    def accept_openai_alias(cls, data: Any) -> Any:
        """Accept the pre-1.2 key ``api.openai`` as an alias for ``api.llm``."""
        if isinstance(data, dict) and "openai" in data:
            if "llm" in data:
                raise ValueError("set api.llm or api.openai, not both")
            data = {**data, "llm": data["openai"]}
            del data["openai"]
        return data

    @property
    def openai(self) -> LLMConfig:
        """Deprecated alias of ``llm``."""
        return self.llm


# Kept for code that imported the old nested name
APIConfig.OpenAIConfig = LLMConfig  # type: ignore[attr-defined]


class ScrapingConfig(BaseModel):
    """Web scraping configuration."""

    class HTMLConfig(BaseModel):
        """HTML scraping configuration."""

        max_workers: int = 100
        # Read timeout in seconds
        timeout: float = 30
        # Seconds to establish a connection; slower hosts count as failed
        connect_timeout: float = 10
        user_agent: str = "Borges AS Inference 1.0"
        # Attempts in total; only transient errors are retried
        retry_attempts: int = 3
        # Minimum seconds between request starts, across all workers (0 = off)
        delay_between_requests: float = 0.0
        # Days a failed lookup is remembered; 0 refetches every failure
        failure_cache_max_age_days: float = 7.0

    class FaviconConfig(BaseModel):
        """Favicon scraping configuration."""

        max_workers: int = 50
        google_favicon_api: str = "https://t3.gstatic.com/faviconV2"
        api_params: Dict[str, Any] = {
            "client": "SOCIAL",
            "type": "FAVICON",
            "fallback_opts": "TYPE,SIZE,URL",
            "size": 16,
        }
        # Read and connect timeouts in seconds
        timeout: float = 30
        connect_timeout: float = 10
        # Attempts in total; only transient errors are retried
        retry_attempts: int = 3
        # Minimum seconds between request starts, across all workers (0 = off)
        delay_between_requests: float = 0.0
        # Days a failed or invalid favicon is remembered; 0 refetches them
        failure_cache_max_age_days: float = 7.0

    html: HTMLConfig
    favicon: FaviconConfig


class MergeGuardConfig(BaseModel):
    """Guard against false merges in network consolidation.

    On by default; see ``docs/merge-guard-evaluation.md``. With
    ``trim_to_source``, a notes group that the large-organization rule stops
    keeps the organizations its source ASN may join (its own and those below
    ``large_org_size``) instead of being dropped whole.
    """

    enabled: bool = True
    weak_signals: List[str] = [
        "favicon_match", "website", "redirect_target", "regex_detected",
    ]  # fmt: skip
    # Organizations with at least this many ASNs count as established
    established_org_size: int = 2
    # No single signal of any type (including extracted notes) may join two
    # organizations this large unless another signal type connects them, and
    # a PeeringDB organization may not pull such a group in through one ASN
    large_org_size: int = 10
    # Signal types the large-organization rule applies to. Extracted notes
    # often list upstream providers; websites and favicons that passed the
    # brand check are left to the rules above
    large_org_signals: List[str] = ["llm_detected"]
    trim_to_source: bool = True
    # Ignore single-ASN PeeringDB ties where WHOIS disagrees (AS4004 pattern).
    # Off: on the 2025-09-29 run it blocks ~4x more real merges than false ones
    peeringdb_tie_guard: bool = False
    # Count shared PeeringDB organizations as a second, corroborating signal
    corroborate_with_peeringdb: bool = True
    # Brand = first N letters of the registrable domain name ("claro" in
    # clarochile.cl and claropr.com)
    brand_prefix_length: int = 5
    # Prefixes too common to identify a brand; the full domain name is used
    generic_brand_prefixes: List[str] = [
        "inter", "telec", "telek", "netwo", "fiber", "fibra", "globa", "cable",
        "broad", "wirel", "speed", "onlin", "cloud", "digit", "conne", "ultra",
        "super", "comun", "commu", "telem", "infra", "hosti", "solut", "servi",
    ]  # fmt: skip
    # Favicon groups spanning this many WHOIS organizations are split by brand
    brand_check_min_orgs: int = 3
    # Websites that are lookup services, not a network's own site; groups
    # sharing one are dropped (substring match on the host)
    third_party_website_patterns: List[str] = [
        "rdap.", "whois.", "bgp.tools", "bgp.he.net", "peeringdb.", "radb.net",
    ]  # fmt: skip


class NotesTransitContextConfig(BaseModel):
    """Drop notes ASNs that are written only as transit providers or peers.

    Applies to every ASN read from PeeringDB ``notes``/``aka``, whether the LLM
    reported it or only the regex found it. Phrases are case-insensitive regular
    expressions; see ``borges.analyzers.notes_context``.
    """

    enabled: bool = True
    phrases: List[str] = [
        r"\bup-?streams?\b(?!\s+(?:for|to)\b)",
        r"\btransit (?:providers?|suppliers?|carriers?|from)\b",
        r"\b(?:receives?|receiving|buys?|buying|purchases?|gets?|donates?|donating)"
        r" (?:ip )?transit\b",
        r"\bfull (?:bgp |routing |internet )?(?:tables?|routes?|feeds?)\b",
        r"^\s*(?:mp-)?(?:import|export):",
    ]
    header_phrases: List[str] = [r"\bpeering with\b", r"\bpeers with\b"]


class ProcessingConfig(BaseModel):
    """Data processing configuration."""

    merge_guard: MergeGuardConfig = Field(default_factory=MergeGuardConfig)
    notes_transit_context: NotesTransitContextConfig = Field(
        default_factory=NotesTransitContextConfig
    )

    batch_size: int = 1000
    llm_batch_size: int = 10
    prompts: Dict[str, str] = {}
    asn_blocklist: List[int] = Field(default_factory=list)
    domain_blocklist: List[str] = Field(default_factory=list)
    favicon_blocklist: List[str] = Field(default_factory=list)
    peeringdb_asn_exclusions: List[int] = Field(default_factory=list)
    shared_asns: List[int] = Field(default_factory=lambda: [112])


class OutputConfig(BaseModel):
    """Output configuration."""

    class FormatsConfig(BaseModel):
        """Output format configuration."""

        default: str = "parquet"
        supported: list[str] = ["parquet", "json", "csv"]

    formats: FormatsConfig
    file_patterns: Dict[str, str] = {}


class LoggingConfig(BaseModel):
    """Logging configuration."""

    level: str = "INFO"
    format: str = "structured"
    log_dir: Path = Path("./logs")
    modules: Dict[str, str] = {}


class PipelineConfig(BaseModel):
    """Pipeline configuration."""

    stages: Dict[str, bool] = {}
    checkpoint: Dict[str, Any] = {}
    error_handling: Dict[str, Any] = {}


class Config(BaseModel):
    """Main configuration class."""

    environment: str = "development"
    paths: PathConfig
    input_files: Dict[str, str] = {}
    api: APIConfig
    scraping: ScrapingConfig
    processing: ProcessingConfig
    output: OutputConfig
    logging: LoggingConfig
    pipeline: PipelineConfig
    performance: Dict[str, Any] = {}
    development: Dict[str, Any] = {}

    @model_validator(mode="after")
    def resolve_input_files(self) -> "Config":
        """Resolve input file paths after paths are set."""
        # Replace ${paths.input_dir} with actual path
        for key, value in self.input_files.items():
            if isinstance(value, str) and "${paths.input_dir}" in value:
                self.input_files[key] = value.replace(
                    "${paths.input_dir}", str(self.paths.input_dir)
                )
        return self


def interpolate_env_vars(value: Any) -> Any:
    """Recursively interpolate environment variables in configuration values.

    Args:
        value: Configuration value to interpolate

    Returns:
        Interpolated value
    """
    if isinstance(value, str):
        # Match ${VAR} or ${VAR:default}
        pattern = re.compile(r"\$\{([^}:]+)(?::([^}]+))?\}")

        def replacer(match):
            var_name = match.group(1)
            default_value = match.group(2)
            return os.environ.get(var_name, default_value or f"${{{var_name}}}")

        return pattern.sub(replacer, value)
    elif isinstance(value, dict):
        return {k: interpolate_env_vars(v) for k, v in value.items()}
    elif isinstance(value, list):
        return [interpolate_env_vars(v) for v in value]
    else:
        return value


def interpolate_internal_vars(config_dict: Dict[str, Any]) -> Dict[str, Any]:
    """Interpolate internal configuration variables (e.g., ${paths.base_dir}).

    Args:
        config_dict: Configuration dictionary

    Returns:
        Interpolated configuration dictionary
    """

    def get_nested_value(obj: Dict[str, Any], path: str) -> Any:
        """Get nested dictionary value using dot notation."""
        keys = path.split(".")
        value = obj
        for key in keys:
            if isinstance(value, dict) and key in value:
                value = value[key]
            else:
                return None
        return value

    def interpolate_value(value: Any, config: Dict[str, Any]) -> Any:
        """Recursively interpolate internal variables."""
        if isinstance(value, str):
            # Match ${paths.base_dir} style references
            pattern = re.compile(r"\$\{([^}]+)\}")

            def replacer(match):
                var_path = match.group(1)
                if not var_path.startswith(("OPENAI_", "LOG_", "ENV")):  # Skip env vars
                    nested_value = get_nested_value(config, var_path)
                    if nested_value is not None:
                        return str(nested_value)
                return match.group(0)

            return pattern.sub(replacer, value)
        elif isinstance(value, dict):
            return {k: interpolate_value(v, config) for k, v in value.items()}
        elif isinstance(value, list):
            return [interpolate_value(v, config) for v in value]
        else:
            return value

    # Perform multiple passes to handle nested interpolations
    for _ in range(3):
        config_dict = interpolate_value(config_dict, config_dict)

    return config_dict


def load_config(
    config_path: Optional[Union[str, Path]] = None,
    llm_profile: Optional[Union[str, Path]] = None,
    model: Optional[str] = None,
) -> Config:
    """Load configuration from YAML file and environment variables.

    Args:
        config_path: Path to configuration file (defaults to config.yaml)
        llm_profile: Settings that replace ``api.llm``: a file, or the name of
            a shipped profile such as ``workers-ai`` (see docs/local-llm.md)
        model: Replaces ``api.llm.model`` (after the profile). The vision model
            follows it unless ``api.llm.vision_model`` is set

    Returns:
        Loaded configuration object

    Raises:
        FileNotFoundError: If configuration file not found
        ValueError: If configuration is invalid
    """
    # Load environment variables
    load_dotenv()

    # Determine config file path
    if config_path is None:
        config_path = os.environ.get("CONFIG_FILE", "config.yaml")
    config_path = Path(config_path)

    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    # Load YAML configuration
    with open(config_path, "r") as f:
        config_dict = yaml.safe_load(f)

    if llm_profile is not None:
        from .resources import llm_profile_path

        llm = yaml.safe_load(llm_profile_path(llm_profile).read_text())
        api = {
            k: v
            for k, v in (config_dict.get("api") or {}).items()
            if k not in ("llm", "openai")
        }
        config_dict["api"] = {**api, "llm": llm}

    if model:
        api = dict(config_dict.get("api") or {})
        key = "openai" if "openai" in api and "llm" not in api else "llm"
        api[key] = {**(api.get(key) or {}), "model": model}
        config_dict["api"] = api

    # Interpolate environment variables first
    config_dict = interpolate_env_vars(config_dict)

    # Then interpolate internal variables
    config_dict = interpolate_internal_vars(config_dict)

    # Create configuration object
    try:
        config = Config(**config_dict)
    except Exception as e:
        raise ValueError(f"Invalid configuration: {e}")

    # Create directories if they don't exist
    for path_attr in [
        "base_dir",
        "input_dir",
        "raw_dir",
        "processed_dir",
        "output_dir",
        "html_cache_dir",
        "favicon_cache_dir",
    ]:
        path = getattr(config.paths, path_attr)
        if path:
            path.mkdir(parents=True, exist_ok=True)

    # Create log directory
    config.logging.log_dir.mkdir(parents=True, exist_ok=True)

    return config


# Global configuration instance
_config: Optional[Config] = None


def get_config() -> Config:
    """Get the global configuration instance.

    Returns:
        Configuration object

    Raises:
        RuntimeError: If configuration not loaded
    """
    global _config
    if _config is None:
        _config = load_config()
    return _config


def set_config(config: Config) -> None:
    """Set the global configuration instance.

    Args:
        config: Configuration object
    """
    global _config
    _config = config
