"""LLM client utilities.

Talks to the OpenAI API or to any OpenAI-compatible server (vLLM, SGLang,
llama.cpp, Ollama) hosting an open-weight model. See docs/local-llm.md.
"""

import hashlib
import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List, Optional

from langchain_community.callbacks import get_openai_callback
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, convert_to_messages
from langchain_openai import ChatOpenAI

from ..config import get_config
from .logging import get_logger

logger = get_logger(__name__)

_THINK_BLOCK = re.compile(r"<think>.*?</think>", re.DOTALL)
_UNSET_VARIABLE = re.compile(r"\$\{([^}:]+)\}")

# Cloudflare Workers AI, see docs/local-llm.md
WORKERS_AI_HOST = "api.cloudflare.com"
# Workers AI error 3036 (HTTP 429): the free daily neuron allocation is used up
_QUOTA_ERROR = re.compile(r"daily free allocation|\b3036\b", re.IGNORECASE)


class LLMStopError(RuntimeError):
    """Every request would fail the same way: stop the run instead of recording
    empty answers.

    The stage is not saved, so a rerun after the cause is fixed asks again only
    what is not in ``cache_dir``.
    """


class LLMQuotaExceeded(LLMStopError):
    """The provider's daily quota is used up: retrying today cannot succeed.

    Raised instead of returning failed answers, so the pipeline stops before
    the stage is saved and a later rerun asks again only what is not cached.
    """


class LLMModelUnavailable(LLMStopError):
    """The provider does not serve the configured model, or rejects one of its
    settings (for example ``temperature``), so every request would fail.
    """


# Models whose shutdown date is known, with the date, for the error message
RETIRED_MODELS = {
    "gpt-4o-mini": "OpenAI shuts down gpt-4o-mini on 14 January 2027",
    "gpt-4o-mini-2024-07-18": "OpenAI shuts down gpt-4o-mini on 14 January 2027",
}
# A 404 or one of these says the model itself is the problem, not the request
_MODEL_GONE = re.compile(
    r"model.{0,80}\b(does not exist|not found|deprecated|decommissioned|retired|"
    r"no longer (available|supported))",
    re.IGNORECASE | re.DOTALL,
)
# The model refuses a setting that every request carries
_REJECTED_SETTING_CODES = {"unsupported_value", "unsupported_parameter"}


def is_model_unavailable(error: Exception) -> bool:
    """True if ``error`` says the model is not served or rejects a setting.

    Covers OpenAI (``model_not_found``, a retired model, ``temperature`` not
    supported by a reasoning model), vLLM and Ollama (HTTP 404 for an unknown
    model). A rate limit or a server error is not.
    """
    status = getattr(error, "status_code", None)
    code = getattr(error, "code", None)
    if status == 404 or code == "model_not_found":
        return True
    if code in _REJECTED_SETTING_CODES:
        return True
    if status is not None and status not in (400, 403, 404):
        return False
    return bool(_MODEL_GONE.search(error_text(error)))


def is_quota_exhausted(error: Exception) -> bool:
    """True if ``error`` says the daily quota is used up (not a short rate limit).

    Workers AI answers HTTP 429 with error code 3036 when the free plan's daily
    neurons run out, and HTTP 429 with code 3040 when it is only busy.
    """
    status = getattr(error, "status_code", None)
    if status is not None and status != 429:
        return False
    return bool(_QUOTA_ERROR.search(error_text(error)))


def error_text(error: Exception) -> str:
    """The error message plus the response body, if the error carries one.

    The OpenAI SDK puts only an OpenAI-style ``error`` field in the message;
    Cloudflare's ``errors`` list is only in ``error.body``.
    """
    body = getattr(error, "body", None)
    if body is None:
        return str(error)
    return f"{error} {json.dumps(body, default=str)}"


def _unset_variable(value: Optional[str]) -> Optional[str]:
    """Name of a ``${VAR}`` left in a setting because VAR is not set."""
    if not value:
        return None
    match = _UNSET_VARIABLE.search(value)
    return match.group(1) if match else None


def strip_reasoning(text: str) -> str:
    """Remove the ``<think>...</think>`` block reasoning models write before answering.

    Qwen3, GLM and Kimi emit one unless thinking is disabled. Answers without a
    block are returned unchanged.
    """
    if "</think>" not in text:
        return text
    text = _THINK_BLOCK.sub("", text)
    # Some chat templates open the block in the prompt: only the closing tag is left
    if "</think>" in text:
        text = text.split("</think>", 1)[1]
    return text.strip()


class LLMClient:
    """Wrapper for LLM interactions with logging and error handling."""

    def __init__(
        self,
        model: Optional[str] = None,
        temperature: Optional[float] = None,
        api_key: Optional[str] = None,
        timeout: Optional[int] = None,
        max_retries: Optional[int] = None,
    ):
        """Initialize LLM client.

        Args:
            model: Model name (uses config if not provided)
            temperature: Temperature setting
            api_key: API key (uses config if not provided)
            timeout: Request timeout
            max_retries: Maximum retries
        """
        config = get_config()
        llm_config = config.api.llm

        self.model = model or llm_config.model
        self.temperature = (
            temperature if temperature is not None else llm_config.temperature
        )
        self.base_url = llm_config.base_url
        self.api_key = api_key or llm_config.api_key
        self._check_environment()
        # Local servers ignore the key, but the OpenAI SDK insists on one
        if self.base_url and (not self.api_key or self.api_key.startswith("${")):
            self.api_key = "unused"
        self.timeout = timeout or llm_config.timeout
        self.max_retries = max_retries or llm_config.max_retries
        self.seed = llm_config.seed
        self.max_tokens = llm_config.max_tokens
        self.max_tokens_field = llm_config.max_tokens_field
        self.extra_body = llm_config.extra_body
        self.max_concurrency = max(1, llm_config.max_concurrency)
        self.structured_output = llm_config.structured_output
        self.cache_dir = Path(llm_config.cache_dir) if llm_config.cache_dir else None

        # Rate limiting settings
        self.request_delay = llm_config.request_delay
        self.retry_delay = llm_config.retry_delay

        # Set once retrying cannot help (quota used up, model unavailable);
        # later requests fail at once
        self._stop_error: Optional[LLMStopError] = None

        # Initialize LLM
        self.llm = self._create_llm()

        # Track usage (requests may run in several threads)
        self._lock = threading.Lock()
        self.total_tokens = 0
        self.total_cost = 0.0
        self.request_count = 0
        self.cache_hits = 0
        self.total_seconds = 0.0
        self.last_request_time = 0.0

    def _check_environment(self) -> None:
        """Fail early, naming the variable, when a setting uses an unset one.

        Raises:
            ValueError: If ``base_url`` uses an unset ``${VAR}``, or the key
                for Workers AI is missing
        """
        variable = _unset_variable(self.base_url)
        if variable:
            raise ValueError(
                f"api.llm.base_url uses ${{{variable}}}, but {variable} "
                "is not set in the environment"
            )
        if self.base_url and WORKERS_AI_HOST in self.base_url:
            variable = _unset_variable(self.api_key)
            if not self.api_key or variable:
                raise ValueError(
                    "Workers AI needs an API token in api.llm.api_key"
                    + (f": set {variable} in the environment" if variable else "")
                )

    def _quota_exceeded(self, error: Exception) -> LLMQuotaExceeded:
        """The error to raise, with what a rerun will and will not repeat."""
        if self.cache_dir:
            kept = (
                f"Answers received so far are cached in {self.cache_dir} and "
                "will not be requested again."
            )
        else:
            kept = "Set api.llm.cache_dir to keep answers between runs."
        return LLMQuotaExceeded(
            "The LLM provider's daily quota is used up (Workers AI free plan: "
            "10,000 neurons a day, reset at 00:00 UTC). The pipeline stopped "
            f"without saving this stage; run it again after the reset. {kept} "
            f"Provider error: {error_text(error)}"
        )

    def _model_unavailable(self, error: Exception) -> LLMModelUnavailable:
        """The error to raise, saying which model failed and how to change it."""
        retired = RETIRED_MODELS.get(self.model)
        param = getattr(error, "param", None)
        if retired:
            cause = f"{retired}."
        elif getattr(error, "code", None) in _REJECTED_SETTING_CODES:
            cause = (
                f"The model rejects the setting {param or 'in the error below'}: "
                "change it in api.llm, or choose another model."
            )
        else:
            cause = (
                "The server does not serve it (check api.llm.model and "
                "api.llm.base_url), or this key has no access to it."
            )
        return LLMModelUnavailable(
            f"The LLM model '{self.model}' cannot be used. {cause} Choose a model "
            "with `borges --model NAME ...` or api.llm.model (and "
            "api.llm.vision_model for favicons) in config.yaml; see the README, "
            "'Choosing a model'. The pipeline stopped without saving this stage. "
            f"Provider error: {error_text(error)}"
        )

    def _create_llm(self) -> BaseChatModel:
        """Create LLM instance.

        Returns:
            LLM instance
        """
        # Only pass the optional settings that are set, so the default request
        # stays exactly the one used for the paper
        optional: Dict[str, Any] = {}
        if self.seed is not None:
            optional["seed"] = self.seed
        extra_body = dict(self.extra_body)
        if self.max_tokens is not None:
            if self.max_tokens_field == "max_tokens":
                # langchain-openai would send max_completion_tokens; the OpenAI
                # SDK adds extra_body to the request as is
                extra_body["max_tokens"] = self.max_tokens
            else:
                optional["max_tokens"] = self.max_tokens
        if extra_body:
            optional["extra_body"] = extra_body

        return ChatOpenAI(
            model=self.model,
            temperature=self.temperature,
            api_key=self.api_key,
            timeout=self.timeout,
            max_retries=self.max_retries,
            base_url=self.base_url,
            **optional,
        )

    def _cache_path(self, messages: List[Any], kwargs: Dict[str, Any]) -> Path:
        """Path of the cached response for this request.

        The key covers the model name and every setting that changes the answer,
        but not the server URL: serve different quantizations under different
        model names.
        """
        payload = {
            "model": self.model,
            "temperature": self.temperature,
            "seed": self.seed,
            "max_tokens": self.max_tokens,
            "extra_body": self.extra_body,
            "messages": [
                {"type": m.type, "content": m.content}
                for m in convert_to_messages(messages)
            ],
            "kwargs": kwargs,
        }
        # Only in the key when not the default, so existing caches stay valid
        if self.max_tokens_field != "max_completion_tokens":
            payload["max_tokens_field"] = self.max_tokens_field
        key = hashlib.sha256(
            json.dumps(payload, sort_keys=True, default=str).encode()
        ).hexdigest()
        assert self.cache_dir is not None
        return self.cache_dir / key[:2] / f"{key}.json"

    def _wait_turn(self) -> None:
        """Keep at least ``request_delay`` seconds between request starts."""
        if self.request_delay <= 0:
            return
        with self._lock:
            now = time.time()
            start = max(now, self.last_request_time + self.request_delay)
            self.last_request_time = start
        if start > now:
            logger.info(f"Rate limiting: sleeping for {start - now:.1f} seconds")
            time.sleep(start - now)

    def invoke(self, messages: List[Any], **kwargs) -> Any:
        """Invoke LLM with messages.

        Args:
            messages: List of messages
            **kwargs: Additional arguments for the request (e.g. response_format)

        Returns:
            LLM response
        """
        cache_path = self._cache_path(messages, kwargs) if self.cache_dir else None
        if cache_path is not None and cache_path.exists():
            cached = json.loads(cache_path.read_text())
            with self._lock:
                self.cache_hits += 1
            return AIMessage(content=cached["content"])

        if self._stop_error is not None:
            raise self._stop_error

        self._wait_turn()

        logger.info("Invoking LLM", model=self.model, message_count=len(messages))

        try:
            started = time.time()
            with get_openai_callback() as cb:
                response = self.llm.invoke(messages, **kwargs)

            if isinstance(response.content, str):
                response.content = strip_reasoning(response.content)

            with self._lock:
                self.total_tokens += cb.total_tokens
                self.total_cost += cb.total_cost
                self.request_count += 1
                self.total_seconds += time.time() - started

            logger.info(
                "LLM invocation successful",
                model=self.model,
                tokens_used=cb.total_tokens,
                cost=cb.total_cost,
            )

            if cache_path is not None:
                self._write_cache(cache_path, response.content)

            return response

        except Exception as e:
            logger.error("LLM invocation failed", model=self.model, error=error_text(e))

            # Retrying cannot help until the quota resets or the model is
            # changed: stop the whole run
            stop = None
            if is_quota_exhausted(e):
                stop = self._quota_exceeded
            elif is_model_unavailable(e):
                stop = self._model_unavailable
            if stop is not None:
                with self._lock:
                    if self._stop_error is None:
                        self._stop_error = stop(e)
                raise self._stop_error from e

            # If it's a rate limit error, wait longer before retrying
            if "429" in str(e) or "rate limit" in str(e).lower():
                logger.warning(
                    f"Rate limit hit, waiting {self.retry_delay} seconds before retry"
                )
                time.sleep(self.retry_delay)

            raise

    def _write_cache(self, path: Path, content: Any) -> None:
        """Store a response atomically, so a crash never leaves half a file."""
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
        tmp.write_text(json.dumps({"model": self.model, "content": content}))
        tmp.replace(path)

    def batch_invoke(
        self,
        message_batches: List[List[Any]],
        batch_size: Optional[int] = None,
        max_concurrency: Optional[int] = None,
        return_exceptions: bool = False,
        **kwargs,
    ) -> List[Any]:
        """Invoke LLM with multiple message lists, ``max_concurrency`` at a time.

        Args:
            message_batches: List of message lists
            batch_size: Ignored; kept for compatibility
            max_concurrency: Requests in flight (default: api.llm.max_concurrency)
            return_exceptions: Return the exception of a failed request instead
                of None
            **kwargs: Additional arguments

        Returns:
            List of LLM responses, in input order

        Raises:
            LLMStopError: If the daily quota ran out or the model cannot be
                used, even with ``return_exceptions``. Earlier answers are kept
                in ``cache_dir``.
        """
        workers = max(1, max_concurrency or self.max_concurrency)

        logger.info(
            "Starting batch LLM invocation",
            total_requests=len(message_batches),
            max_concurrency=workers,
        )

        total = len(message_batches)
        # Log about every 5% of the batch, so long runs show a sign of life
        report_every = max(1, total // 20)
        started = time.time()
        done = 0

        def report_progress() -> None:
            nonlocal done
            with self._lock:
                done += 1
                current = done
            if current % report_every and current != total:
                return
            elapsed = time.time() - started
            remaining = elapsed / current * (total - current)
            logger.info(
                f"Batch progress: {current}/{total} requests "
                f"({100 * current / total:.0f}%), {elapsed:.0f} s elapsed, "
                f"about {remaining:.0f} s left"
            )

        def call(messages: List[Any]) -> Any:
            try:
                return self.invoke(messages, **kwargs)
            except Exception as e:
                logger.error("Batch item failed", error=str(e))
                return e if return_exceptions else None
            finally:
                report_progress()

        if workers == 1:
            responses = [call(messages) for messages in message_batches]
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                responses = list(pool.map(call, message_batches))

        if self._stop_error is not None:
            raise self._stop_error

        logger.info(
            "Batch LLM invocation complete",
            total_responses=len(responses),
            successful=sum(
                1 for r in responses if r is not None and not isinstance(r, Exception)
            ),
            total_tokens=self.total_tokens,
            total_cost=self.total_cost,
        )

        return responses

    def get_usage_stats(self) -> Dict[str, Any]:
        """Get usage statistics.

        Returns:
            Dictionary with usage stats
        """
        return {
            "model": self.model,
            "request_count": self.request_count,
            "cache_hits": self.cache_hits,
            "total_tokens": self.total_tokens,
            "total_cost": self.total_cost,
            "total_seconds": self.total_seconds,
            "average_tokens_per_request": (
                self.total_tokens / self.request_count if self.request_count > 0 else 0
            ),
            "average_cost_per_request": (
                self.total_cost / self.request_count if self.request_count > 0 else 0
            ),
        }

    def reset_usage_stats(self) -> None:
        """Reset usage statistics."""
        self.total_tokens = 0
        self.total_cost = 0.0
        self.request_count = 0
        self.cache_hits = 0
        self.total_seconds = 0.0


def create_llm_client(use_vision: bool = False, **kwargs) -> LLMClient:
    """Create LLM client from configuration.

    Args:
        use_vision: Whether to use vision model
        **kwargs: Override configuration values

    Returns:
        Configured LLM client
    """
    config = get_config()

    # Use vision model if requested
    if use_vision:
        kwargs.setdefault("model", config.api.llm.vision_model or config.api.llm.model)

    return LLMClient(**kwargs)
