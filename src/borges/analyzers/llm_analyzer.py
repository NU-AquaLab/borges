"""LLM-based analysis for sibling relationships and favicon identification."""

import base64
import re
import time
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import tldextract
from langchain_core.messages import HumanMessage
from langchain_core.output_parsers import JsonOutputParser
from langchain_core.prompts import PromptTemplate
from pydantic import BaseModel, Field
from langchain_openai import ChatOpenAI
from PIL import Image
from io import BytesIO

from ..config import get_config
from ..data.processors import ASNProcessor
from ..models import APIUsageStats, ASRelationship, FaviconAnalysis, NetworkGroup
from ..utils import get_logger
from ..utils.llm_client import LLMStopError
from .notes_context import TransitVocabulary, transit_only_asns
from .number_validator import validate_llm_output

logger = get_logger(__name__)

# US$ per million (input, output) tokens, for the cost estimate when api.llm
# sets no price. Only the paper model's 2024 price is known
KNOWN_PRICES_PER_MTOK: Dict[str, Tuple[float, float]] = {
    "gpt-4o-mini": (0.15, 0.60),
}


class ASList(BaseModel):
    """Model for LLM AS detection output."""

    ASs: Optional[List[int]] = Field(None, description="List of AS numbers")


def answer_asns(result: object) -> list:
    """ASNs in a parsed ``as_detection`` answer, before validation.

    The prompt asks for ``{"ASs": [...]}``, but its own examples show a bare
    list (``Output: [12345]``), and some models answer that way, or with
    ``null`` for no siblings. All three shapes are accepted; an object is read
    exactly as before. Items are left to ``validate_llm_output``, which keeps
    only numbers that appear in the text.

    Raises:
        ValueError: If the answer is not an object, a list or null
    """
    if result is None:
        return []
    if isinstance(result, dict):
        return result.get("ASs", []) or []
    if isinstance(result, list):
        return result
    raise ValueError(f"answer is not a list of ASNs: {result!r}")


# ASList as a strict JSON schema, for servers that constrain decoding to it
# (api.llm.structured_output)
AS_LIST_RESPONSE_FORMAT = {
    "type": "json_schema",
    "json_schema": {
        "name": "as_list",
        "strict": True,
        "schema": {
            "type": "object",
            "properties": {"ASs": {"type": "array", "items": {"type": "integer"}}},
            "required": ["ASs"],
            "additionalProperties": False,
        },
    },
}


class ASRelationshipAnalyzer:
    """Analyze AS relationships using LLM."""

    def __init__(self):
        """Initialize AS relationship analyzer."""
        config = get_config()
        self.config = config.api.llm
        self.prompt_template = config.processing.prompts.get("as_detection")
        self.asn_blocklist = set(config.processing.asn_blocklist)
        transit_context = config.processing.notes_transit_context
        self.transit_vocabulary = (
            TransitVocabulary.from_patterns(
                transit_context.phrases, transit_context.header_phrases
            )
            if transit_context.enabled
            else None
        )

        # Initialize LLM with rate limiting
        from ..utils.llm_client import create_llm_client

        self.llm_client = create_llm_client()
        self.llm = self.llm_client.llm

        # Initialize parser
        self.parser = JsonOutputParser(pydantic_object=ASList)

        # Create prompt
        self.prompt = PromptTemplate(
            template=self.prompt_template,
            input_variables=["aka", "notes", "asn"],
            partial_variables={
                "format_instructions": self.parser.get_format_instructions()
            },
        )

        # Create chain
        self.chain = self.prompt | self.llm | self.parser

        # Initialize cost tracking
        self.api_usage = APIUsageStats()
        self._warned_unknown_price = False

    def analyze_as(self, asn: int, notes: str, aka: str) -> ASRelationship:
        """Analyze AS relationships from notes and AKA fields.

        Args:
            asn: Source AS number
            notes: PeeringDB notes
            aka: AKA field

        Returns:
            AS relationship
        """
        # Skip analysis for blocklisted ASNs to prevent upstream pollution
        if asn in self.asn_blocklist:
            return self._blocked_relationship(asn)

        try:
            # Use LLM client with rate limiting
            response = self.llm_client.invoke(
                self._messages(asn, notes, aka), **self._request_kwargs()
            )
            return self._relationship_from_response(asn, notes, aka, response)

        except LLMStopError:
            raise
        except Exception as e:
            return self._error_relationship(asn, e)

    def _blocked_relationship(self, asn: int) -> ASRelationship:
        """Empty relationship for a blocklisted ASN."""
        return ASRelationship(
            source_asn=asn,
            related_asns=[],
            relationship_type="sibling",
            confidence=0.0,
            sources=[],
            detected_by="llm_analysis",
        )

    def _error_relationship(self, asn: int, error: Exception) -> ASRelationship:
        """Empty relationship for a request or parse failure."""
        return ASRelationship(
            source_asn=asn,
            related_asns=[],
            relationship_type="organization_related",
            confidence=0.0,
            error=str(error),
            detected_by="llm_analysis",
        )

    def _messages(self, asn: int, notes: str, aka: str) -> List[Dict[str, str]]:
        """Chat messages asking for the siblings of one ASN."""
        prompt_input = {"asn": asn, "notes": notes or "", "aka": aka or ""}
        formatted_prompt = self.prompt.format(**prompt_input)
        return [{"role": "user", "content": formatted_prompt}]

    def _request_kwargs(self) -> Dict[str, object]:
        """Extra request arguments: the JSON schema when structured output is on."""
        if self.llm_client.structured_output:
            return {"response_format": AS_LIST_RESPONSE_FORMAT}
        return {}

    def _relationship_from_response(
        self, asn: int, notes: str, aka: str, response
    ) -> ASRelationship:
        """Parse and validate the LLM answer, and add the regex matches.

        ``related_asns`` is the union of both; ``llm_asns`` and
        ``regex_only_asns`` say where each ASN came from. ASNs that the notes
        name only as transit providers or peers are left out, whether the LLM
        reported them or not (``processing.notes_transit_context``).

        Raises:
            OutputParserException: If the answer is not valid JSON
            ValueError: If the JSON is not a list of ASNs (see answer_asns)
        """
        # Parse the response
        result = self.parser.parse(response.content)

        # Track API usage (estimate tokens and cost)
        self._track_api_usage(notes or "", aka or "")

        # Extract ASNs from LLM
        llm_asns = answer_asns(result)

        # Validate LLM output - filter out hallucinated ASNs
        input_text = f"{notes or ''} {aka or ''}".strip()
        validated_llm_asns = validate_llm_output(
            input_text, llm_asns, source_asn=asn, blocklist=self.asn_blocklist
        )

        # Also extract ASNs using regex (keep existing functionality)
        text_asns = []
        if notes:
            text_asns.extend(ASNProcessor.detect_related_asns(notes, asn))
        if aka:
            text_asns.extend(ASNProcessor.detect_related_asns(aka, asn))

        # Combine validated LLM results with regex results
        all_asns = list(set(validated_llm_asns + text_asns))
        all_asns = [asn_num for asn_num in all_asns if asn_num != asn]

        # Filter out blocklisted ASNs from related_asns to prevent pollution
        all_asns = [
            asn_num for asn_num in all_asns if asn_num not in self.asn_blocklist
        ]

        from_llm = set(validated_llm_asns)
        llm_asns = self._outside_transit_context(
            [a for a in all_asns if a in from_llm], notes, aka
        )
        regex_only_asns = self._outside_transit_context(
            [a for a in all_asns if a not in from_llm], notes, aka
        )
        all_asns = llm_asns + regex_only_asns

        # Calculate dynamic confidence score
        confidence = self._calculate_confidence(
            llm_asns=validated_llm_asns, text_asns=text_asns, notes=notes, aka=aka
        )

        return ASRelationship(
            source_asn=asn,
            related_asns=all_asns,
            relationship_type="organization_related",
            confidence=confidence,
            evidence=f"Notes: {notes}" if notes else f"AKA: {aka}" if aka else None,
            detected_by="llm_analysis",
            llm_asns=llm_asns,
            regex_only_asns=regex_only_asns,
        )

    def _outside_transit_context(
        self, asns: List[int], notes: str, aka: str
    ) -> List[int]:
        """Sorted ``asns`` minus those named only as transit providers or peers.

        See ``processing.notes_transit_context`` and ``analyzers.notes_context``.
        """
        if self.transit_vocabulary is None:
            return sorted(asns)
        transit_only = transit_only_asns([notes, aka], self.transit_vocabulary)
        return sorted(a for a in asns if a not in transit_only)

    def analyze_dataframe(self, df: pd.DataFrame) -> List[ASRelationship]:
        """Analyze AS relationships from a DataFrame.

        Requests run ``api.llm.max_concurrency`` at a time; results keep the
        order of the rows.

        Args:
            df: DataFrame with asn, notes, and aka columns

        Returns:
            List of AS relationships
        """
        relationships = self.analyze_rows(self._rows_with_asn_reference(df))

        failed = [r for r in relationships if r.error]
        if failed:
            logger.warning(
                f"{len(failed)} of {len(relationships)} LLM answers failed "
                f"(first error: {failed[0].error})"
            )

        return [r for r in relationships if r.related_asns]

    @staticmethod
    def _rows_with_asn_reference(df: pd.DataFrame) -> List[tuple]:
        """(asn, notes, aka) of the rows whose notes or aka mention an ASN."""
        filtered_df = df[
            (df["notes"].notna() & df["notes"].apply(ASNProcessor.has_asn_reference))
            | (df["aka"].notna() & df["aka"].apply(ASNProcessor.has_asn_reference))
        ]
        return [
            (row["asn"], row.get("notes", ""), row.get("aka", ""))
            for _, row in filtered_df.iterrows()
        ]

    def analyze_rows(self, rows: List[tuple]) -> List[ASRelationship]:
        """Analyze (asn, notes, aka) rows, one relationship per row, in order.

        Same result as calling analyze_as on each row, with the requests sent
        ``api.llm.max_concurrency`` at a time.
        """
        relationships: List[Optional[ASRelationship]] = [None] * len(rows)
        pending = []
        for i, (asn, notes, aka) in enumerate(rows):
            if asn in self.asn_blocklist:
                relationships[i] = self._blocked_relationship(asn)
            else:
                pending.append(i)

        responses = self.llm_client.batch_invoke(
            [self._messages(*rows[i]) for i in pending],
            return_exceptions=True,
            **self._request_kwargs(),
        )

        for i, response in zip(pending, responses):
            asn, notes, aka = rows[i]
            if isinstance(response, Exception):
                relationships[i] = self._error_relationship(asn, response)
                continue
            try:
                relationships[i] = self._relationship_from_response(
                    asn, notes, aka, response
                )
            except Exception as e:
                relationships[i] = self._error_relationship(asn, e)

        return relationships  # type: ignore[return-value]

    def _calculate_confidence(
        self, llm_asns: List[int], text_asns: List[int], notes: str, aka: str
    ) -> float:
        """Calculate confidence score for AS relationship detection.

        Args:
            llm_asns: ASNs found by LLM analysis
            text_asns: ASNs found by text processing
            notes: Notes field content
            aka: AKA field content

        Returns:
            Confidence score between 0.0 and 1.0
        """
        if not llm_asns and not text_asns:
            return 0.0

        confidence = 0.0

        # Base confidence for finding any ASNs
        if llm_asns or text_asns:
            confidence += 0.3

        # Higher confidence if both LLM and text processing agree
        if llm_asns and text_asns:
            overlap = set(llm_asns) & set(text_asns)
            if overlap:
                confidence += 0.4  # Strong agreement
            else:
                confidence += 0.2  # Both found ASNs, but different ones

        # Confidence boost based on evidence quality
        evidence_text = (notes or "") + " " + (aka or "")
        evidence_length = len(evidence_text.strip())

        if evidence_length > 100:
            confidence += 0.2  # Rich evidence
        elif evidence_length > 20:
            confidence += 0.1  # Some evidence

        # Confidence based on number of ASNs found
        total_asns = len(set(llm_asns + text_asns))
        if total_asns == 1:
            confidence += 0.1  # Single ASN is more reliable
        elif total_asns <= 3:
            confidence += 0.05  # Small group is reasonable
        # No bonus for large groups (might be noisy)

        # Evidence source preference (notes are more reliable than aka)
        if notes and llm_asns:
            confidence += 0.05

        return min(confidence, 1.0)  # Cap at 1.0

    def _track_api_usage(self, notes: str, aka: str) -> None:
        """Track API usage for cost estimation.

        Args:
            notes: Notes text processed
            aka: AKA text processed
        """
        # Rough token estimation (1 token ≈ 4 characters for English text)
        input_text = f"{self.prompt_template} {notes} {aka}"
        estimated_input_tokens = len(input_text) // 4
        estimated_output_tokens = 50  # Estimated JSON response size

        # Update usage stats
        self.api_usage.total_requests += 1
        self.api_usage.total_input_tokens += estimated_input_tokens
        self.api_usage.total_output_tokens += estimated_output_tokens

        prices = self._prices()
        if prices is None:
            return
        input_price, output_price = prices
        input_cost = (estimated_input_tokens / 1_000_000) * input_price
        output_cost = (estimated_output_tokens / 1_000_000) * output_price
        self.api_usage.estimated_cost_usd += input_cost + output_cost

    def _prices(self) -> Optional[Tuple[float, float]]:
        """US$ per million input and output tokens, or None if unknown.

        ``api.llm.input_price_per_mtok`` and ``output_price_per_mtok`` win;
        otherwise only the paper model's price is known.
        """
        llm = get_config().api.llm
        if (
            llm.input_price_per_mtok is not None
            or llm.output_price_per_mtok is not None
        ):
            return (llm.input_price_per_mtok or 0.0, llm.output_price_per_mtok or 0.0)
        prices = KNOWN_PRICES_PER_MTOK.get(self.llm_client.model)
        if prices is None and not self._warned_unknown_price:
            self._warned_unknown_price = True
            logger.info(
                f"No price known for {self.llm_client.model}: the cost estimate "
                "stays at 0. Set api.llm.input_price_per_mtok and "
                "output_price_per_mtok to estimate it"
            )
        return prices

    def get_api_usage(self) -> APIUsageStats:
        """Get current API usage statistics.

        Returns:
            API usage statistics
        """
        return self.api_usage


_FAVICON_VERDICT = re.compile(
    r"VERDICT\s*:\s*[*_`\s]*(SAME|DIFFERENT)\b", re.IGNORECASE
)
_FAVICON_REJECTION = re.compile(
    r"\b(reject(ed)?|not the same|not from the same|do(es)? not belong|not related"
    r"|unrelated|different (organizations|companies|brands)|cannot be grouped"
    r"|should not be grouped)\b",
    re.IGNORECASE,
)
_FAVICON_NEGATED_REJECTION = re.compile(
    r"(?:\b(?:not|no|none|never)\b|n't\b)[^.,;:!?\n\u2014]{0,40}?"
    r"(?:reject\w*|unrelated|different (?:organizations|companies|brands))",
    re.IGNORECASE,
)
_FAVICON_ACCEPTANCE = (
    "same organization",
    "same company",
    "same brand",
    "belong to",
    "subsidiary",
)


def favicon_answer_accepts(answer: Optional[str]) -> bool:
    """Whether a ``favicon_analysis`` answer says the websites are one organization.

    The last ``VERDICT: SAME`` / ``VERDICT: DIFFERENT`` line decides. Without
    one, an answer with rejection wording ("REJECT", "not the same", ...) is a
    rejection, unless the wording is negated in the same clause ("not one of
    the rejected icons"); otherwise it is accepted only if it contains a
    same-organization phrase. Request failures
    (``Error: ...``) and empty answers are rejections.
    """
    if not answer:
        return False
    text = answer.strip()
    if text.startswith("Error:"):
        return False
    verdicts = _FAVICON_VERDICT.findall(text)
    if verdicts:
        return verdicts[-1].upper() == "SAME"
    if _FAVICON_REJECTION.search(_FAVICON_NEGATED_REJECTION.sub(" ", text)):
        return False
    lower = text.lower()
    return any(phrase in lower for phrase in _FAVICON_ACCEPTANCE)


_DOMAIN_EXTRACT = tldextract.TLDExtract(
    suffix_list_urls=(), cache_dir=None, include_psl_private_domains=True
)


def favicon_brand_domains(urls: List[str]) -> bool:
    """Whether the websites sharing a favicon are one brand on several domains.

    True when the URLs fall on at least two registrable domains that all carry
    the same name, such as ``sewan.be``, ``sewan.fr`` and ``sewan.nl``, or
    ``orange.jo`` and ``wholesale.orange.com``. A shared favicon on such sites
    is the brand's own icon, so the group needs no vision answer. Subdomains of
    a single registrable domain do not count (``bgp.he.net`` and ``he.net``),
    and private suffixes are respected, so two ``blogspot.com`` sites are
    different names.

    Parameters
    ----------
    urls : list of str
        Final website URLs of the ASNs that share the favicon.

    Returns
    -------
    bool
        Whether the group is accepted without asking the vision model.
    """
    parts = [_DOMAIN_EXTRACT(url) for url in urls if url]
    registrable = {f"{p.domain}.{p.suffix}".lower() for p in parts if p.suffix}
    names = {p.domain.lower() for p in parts if p.suffix}
    return len(registrable) >= 2 and len(names) == 1 and "" not in names


class FaviconAnalyzer:
    """Analyze favicons using LLM vision capabilities."""

    def __init__(self):
        """Initialize favicon analyzer."""
        config = get_config()
        self.config = config.api.llm
        self.prompt_template = config.processing.prompts.get("favicon_analysis")

        # Initialize vision LLM with rate limiting
        from ..utils.llm_client import create_llm_client

        self.llm_client = create_llm_client(use_vision=True)
        self.llm = self.llm_client.llm

        # Load negative example images
        self._load_negative_examples()

    def _load_negative_examples(self):
        """Load negative example favicon images for comparison."""
        from pathlib import Path

        from ..resources import negative_samples_dir as default_samples_dir

        self.negative_examples = []
        # A project's own data/reference/ overrides the samples shipped with Borges
        negative_samples_dir = Path("data/reference/negative_samples")
        if not negative_samples_dir.exists():
            try:
                negative_samples_dir = default_samples_dir()
            except FileNotFoundError as e:
                logger.warning(str(e))
                return

        # Load all PNG images from negative samples directory
        for image_file in negative_samples_dir.glob("*.png"):
            try:
                with open(image_file, "rb") as f:
                    image_bytes = f.read()

                # Create descriptive name from filename
                name = image_file.stem.replace("_", " ").title()

                # Store raw bytes for now, will encode when needed
                self.negative_examples.append(
                    {"name": name, "filename": image_file.name, "bytes": image_bytes}
                )

            except Exception as e:
                logger.warning(f"Failed to load negative example {image_file}: {e}")

        logger.info(f"Loaded {len(self.negative_examples)} negative favicon examples")

    def _encode_image(self, image_bytes: bytes) -> str:
        """Encode image to base64.

        Args:
            image_bytes: Image binary data

        Returns:
            Base64 encoded string
        """
        return base64.b64encode(image_bytes).decode("utf-8")

    def analyze_favicon(self, favicon_bytes: bytes, urls: List[str]) -> FaviconAnalysis:
        """Analyze a favicon to identify company.

        Args:
            favicon_bytes: Favicon binary data
            urls: URLs using this favicon

        Returns:
            Favicon analysis result
        """
        try:
            # Get LLM response with rate limiting
            response = self.llm_client.invoke([self._message(favicon_bytes, urls)])
            return self._analysis_from_response(favicon_bytes, urls, response)

        except LLMStopError:
            raise
        except Exception as e:
            return self._error_analysis(favicon_bytes, urls, e)

    def _message(self, favicon_bytes: bytes, urls: List[str]) -> HumanMessage:
        """Message with the prompt and the favicon image."""
        # Encode image
        image_data = self._encode_image(favicon_bytes)

        # Create message content starting with text and the favicon to analyze
        content = [
            {
                "type": "text",
                "text": self.prompt_template.format(urls=", ".join(urls[:5])),
            },
            {"type": "text", "text": "\n\n**FAVICON TO ANALYZE:**"},
            {
                "type": "image_url",
                "image_url": {"url": f"data:image/jpeg;base64,{image_data}"},
            },
        ]

        # Add negative examples if available
        # TEMPORARILY COMMENTED OUT: Visual negative examples consume too many tokens and cause rate limiting
        # Keeping text-based negative examples in the prompt for protection
        # if hasattr(self, 'negative_examples') and self.negative_examples:
        #     content.append({
        #         "type": "text",
        #         "text": "\n\n**NEGATIVE EXAMPLES - DO NOT GROUP if the favicon matches any of these common defaults:**"
        #     })
        #
        #     # Add up to 8 negative examples to avoid token limits
        #     for i, example in enumerate(self.negative_examples[:8]):
        #         content.extend([
        #             {
        #                 "type": "text",
        #                 "text": f"\n{i+1}. {example['name']}:"
        #             },
        #             {
        #                 "type": "image_url",
        #                 "image_url": {"url": f"data:image/jpeg;base64,{self._encode_image(example['bytes'])}"},
        #             }
        #         ])

        return HumanMessage(content=content)

    def _analysis_from_response(
        self, favicon_bytes: bytes, urls: List[str], response
    ) -> FaviconAnalysis:
        """Read the company name and kind out of the free-text answer."""
        content = response.content.lower()

        # Parse response
        company_name = None
        is_telecom = False
        is_hosting = False
        confidence = 0.0

        if "no sé" not in content and "no se" not in content:
            company_name = response.content.strip()
            confidence = 0.8

            # Check for telecom keywords
            telecom_keywords = [
                "telecom",
                "telco",
                "communications",
                "móvil",
                "mobile",
                "fiber",
            ]
            if any(keyword in content for keyword in telecom_keywords):
                is_telecom = True

            # Check for hosting keywords
            hosting_keywords = ["hosting", "cloud", "server", "data center", "cdn"]
            if any(keyword in content for keyword in hosting_keywords):
                is_hosting = True

        # Generate hash
        from hashlib import sha256

        favicon_hash = sha256(favicon_bytes).hexdigest()

        return FaviconAnalysis(
            favicon_hash=favicon_hash,
            urls=urls,
            company_name=company_name,
            is_telecom=is_telecom,
            is_hosting=is_hosting,
            confidence=confidence,
            llm_response=response.content,
            same_organization=favicon_answer_accepts(response.content),
        )

    def _error_analysis(
        self, favicon_bytes: bytes, urls: List[str], e: Exception
    ) -> FaviconAnalysis:
        """Empty analysis for a request failure."""
        # Return empty analysis on error
        from hashlib import sha256

        favicon_hash = sha256(favicon_bytes).hexdigest()

        return FaviconAnalysis(
            favicon_hash=favicon_hash,
            urls=urls,
            confidence=0.0,
            llm_response=f"Error: {str(e)}",
        )

    def analyze_favicons(
        self, favicon_data: Dict[str, bytes], url_groups: Dict[str, List[str]]
    ) -> List[FaviconAnalysis]:
        """Analyze multiple favicons, ``api.llm.max_concurrency`` at a time.

        Args:
            favicon_data: Dictionary of favicon_hash -> favicon_bytes
            url_groups: Dictionary of favicon_hash -> list of URLs

        Returns:
            List of favicon analyses
        """
        # Data-driven: analyze if used by 2+ sites
        return self.analyze_favicon_batch(
            [
                (favicon_bytes, url_groups.get(favicon_hash, []))
                for favicon_hash, favicon_bytes in favicon_data.items()
                if len(url_groups.get(favicon_hash, [])) >= 2
            ]
        )

    def analyze_favicon_batch(
        self, items: List[Tuple[bytes, List[str]]]
    ) -> List[FaviconAnalysis]:
        """Analyze several favicons, ``api.llm.max_concurrency`` at a time.

        Each result is what :meth:`analyze_favicon` returns for that item: a
        failed request gives an error analysis and does not affect the others.
        With ``max_concurrency: 1`` the requests are sent one by one in input
        order, exactly as calling :meth:`analyze_favicon` in a loop.

        Args:
            items: (favicon_bytes, urls) pairs

        Returns:
            Favicon analyses, in input order
        """
        messages: List[Any] = []
        for favicon_bytes, urls in items:
            try:
                messages.append([self._message(favicon_bytes, urls)])
            except Exception as e:
                messages.append(e)

        responses = iter(
            self.llm_client.batch_invoke(
                [m for m in messages if not isinstance(m, Exception)],
                return_exceptions=True,
            )
        )

        analyses = []
        for (favicon_bytes, urls), message in zip(items, messages):
            response = message if isinstance(message, Exception) else next(responses)
            if isinstance(response, Exception):
                analyses.append(self._error_analysis(favicon_bytes, urls, response))
                continue
            try:
                analyses.append(
                    self._analysis_from_response(favicon_bytes, urls, response)
                )
            except Exception as e:
                analyses.append(self._error_analysis(favicon_bytes, urls, e))

        return analyses

    def create_favicon_network_groups(
        self,
        favicon_hash_to_asns: Dict[str, List[int]],
        favicon_hash_to_urls: Dict[str, List[str]],
        min_asns: int = 2,
    ) -> List[NetworkGroup]:
        """Create NetworkGroups from favicon matches.

        Args:
            favicon_hash_to_asns: Mapping of favicon hash to ASNs using it
            favicon_hash_to_urls: Mapping of favicon hash to URLs using it
            min_asns: Minimum number of ASNs to form a group

        Returns:
            List of NetworkGroups based on shared favicons
        """
        groups = []

        for favicon_hash, asns in favicon_hash_to_asns.items():
            # Only create group if multiple ASNs share the favicon
            if len(asns) >= min_asns:
                # Get URLs for metadata
                urls = favicon_hash_to_urls.get(favicon_hash, [])

                group = NetworkGroup(
                    group_id=f"favicon_{favicon_hash[:16]}",
                    group_type="favicon_match",
                    asns=sorted(set(asns)),
                    common_attribute=favicon_hash,
                    metadata={
                        "favicon_hash": favicon_hash,
                        "url_count": len(urls),
                        "sample_urls": urls[:5],  # Keep first 5 URLs as examples
                        "confidence": 0.6,  # Medium confidence for favicon matches
                    },
                )
                groups.append(group)

        return groups
