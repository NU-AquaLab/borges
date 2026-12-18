"""Tests for data processors."""

import pandas as pd
import pytest

from borges.analyzers.number_validator import (
    extract_numbers_from_text,
    is_special_purpose_asn,
    mask_placeholders,
    validate_llm_output,
)
from borges.config import get_config

from borges.data.processors import (
    ASNProcessor,
    DataCleaner,
    FaviconProcessor,
    URLProcessor,
)


class TestURLProcessor:
    """Test URL processing functionality."""

    def test_extract_domain(self):
        """Test domain extraction from URLs (backward compatibility)."""
        # Test backward compatibility - extract_domain now delegates to FQDN
        assert URLProcessor.extract_domain("https://example.com/path") == "example.com"
        assert (
            URLProcessor.extract_domain("http://sub.example.co.uk")
            == "sub.example.co.uk"
        )
        assert URLProcessor.extract_domain("https://test.org") == "test.org"

    def test_extract_fqdn(self):
        """Test FQDN extraction from URLs."""
        assert URLProcessor.extract_fqdn("https://example.com/path") == "example.com"
        assert (
            URLProcessor.extract_fqdn("http://sub.example.co.uk") == "sub.example.co.uk"
        )
        assert URLProcessor.extract_fqdn("https://test.org") == "test.org"
        assert (
            URLProcessor.extract_fqdn("https://www.github.com/repo") == "www.github.com"
        )
        assert (
            URLProcessor.extract_fqdn("https://api.linkedin.com/v2")
            == "api.linkedin.com"
        )

    def test_is_blocked_domain(self):
        """Test domain blocking functionality."""
        # Test blocked domains from config
        assert URLProcessor.is_blocked_domain("example.com") == True
        assert URLProcessor.is_blocked_domain("www.github.com") == True
        assert URLProcessor.is_blocked_domain("api.linkedin.com") == True
        assert URLProcessor.is_blocked_domain("facebook.com") == True
        assert URLProcessor.is_blocked_domain("discord.com") == True

        # Test non-blocked domains
        assert URLProcessor.is_blocked_domain("google.com") == False
        assert URLProcessor.is_blocked_domain("cloudflare.com") == False
        assert URLProcessor.is_blocked_domain("microsoft.com") == False

    def test_process_redirects(self):
        """Test redirect data processing."""
        df = pd.DataFrame(
            [
                {"final_url": "https://google.com", "asn": [100, 200]},
                {"final_url": "https://google.com", "asn": [300]},
                {"final_url": "https://test.org", "asn": [400]},
            ]
        )

        result = URLProcessor.process_redirects(df)

        # Should group by final URL (example.com is now blocked, so expect 2 results)
        assert len(result) == 2

        # Check google.com group
        google_row = result[result["final_url"] == "https://google.com"].iloc[0]
        assert set(google_row["asn"]) == {100, 200, 300}
        assert google_row["domain"] == "google.com"  # Now FQDN
        assert google_row["asn_count"] == 3

    def test_group_by_domain(self):
        """Test grouping by domain."""
        df = pd.DataFrame(
            [
                {"final_url": "https://google.com/page1", "asn": [100, 200]},
                {"final_url": "https://google.com/page2", "asn": [200, 300]},
                {"final_url": "https://test.org", "asn": [400, 500]},
            ]
        )

        result = URLProcessor.group_by_domain(df)

        # example.com is blocked, so expect only 2 groups
        assert len(result) == 2

        google_row = result[result["domain"] == "google.com"].iloc[0]  # Now FQDN
        assert set(google_row["asn"]) == {100, 200, 300}


class TestASNProcessor:
    """Test ASN processing functionality."""

    def test_detect_related_asns(self):
        """Test ASN detection in text."""
        text = "This network is connected to AS12345 and AS263890. Also see AS100."
        source_asn = 12345

        asns = ASNProcessor.detect_related_asns(text, source_asn)

        assert 12345 not in asns  # Source ASN excluded
        assert 263890 in asns
        assert 100 in asns

    def test_has_asn_reference(self):
        """Test checking for ASN references."""
        assert ASNProcessor.has_asn_reference("Connected to AS12345")
        assert ASNProcessor.has_asn_reference("See as100 for details")
        assert not ASNProcessor.has_asn_reference("No ASN references here")
        assert not ASNProcessor.has_asn_reference("")
        assert not ASNProcessor.has_asn_reference(None)
        assert not ASNProcessor.has_asn_reference(float("nan"))

    def test_rows_with_missing_notes(self):
        """Blocklisted ASNs get their notes cleared; pandas 3 stores NaN."""
        from borges.analyzers.llm_analyzer import ASRelationshipAnalyzer

        df = pd.DataFrame(
            {
                "asn": [1, 2, 3],
                "notes": ["We also operate AS64500", None, "nothing"],
                "aka": [None, "AS64501", None],
            }
        )
        rows = ASRelationshipAnalyzer._rows_with_asn_reference(df)
        assert [row[0] for row in rows] == [1, 2]

    def test_merge_asn_lists(self):
        """Test merging ASN lists."""
        lists = [[100, 200, 300], [200, 400], [100, 500]]

        result = ASNProcessor.merge_asn_lists(lists)

        assert result == [100, 200, 300, 400, 500]


# Verbatim excerpts of PeeringDB notes from the 2025-09-29 run:
# (source ASN, text, what the LLM answered, ASNs that may be extracted)
NOTES_WITHOUT_SIBLINGS = [
    (
        211764,
        "- **(211764:1:0) (0:PEER-AS1) (0:PEER-AS2):** The route servers "
        "redistribute your prefixes to all (other) peers except PEER-AS1&AS2",
        [],
    ),
    (
        20759,
        "Standard or Large Community (20759:20759) (0:PEER-AS1) (0:PEER-AS2) or "
        "(20759:1:0) (20759:0:PEER-AS1) (20759:0:PEER-AS2)",
        [1, 2],
    ),
    (6881, "used for hosting of own and ccTLD DNS servers and AS112 node.", []),
    (269461, "import:         from AS65000 accept ANY", [65000]),
]


class TestSpecialPurposeASNs:
    """Placeholders, reserved and shared-service ASNs are never siblings (F1)."""

    @pytest.mark.parametrize("source, text, llm_answer", NOTES_WITHOUT_SIBLINGS)
    def test_notes_yield_no_siblings(self, source, text, llm_answer):
        assert ASNProcessor.detect_related_asns(text, source) == []
        assert extract_numbers_from_text(text) == set()
        assert validate_llm_output(text, llm_answer, source_asn=source) == []

    @pytest.mark.parametrize(
        "asn",
        [0, 112, 23456, 64496, 64511, 64512, 65000, 65534, 65535, 65536, 65551]
        + [65552, 131071, 4200000000, 4294967294, 4294967295],
    )
    def test_special_purpose(self, asn):
        assert is_special_purpose_asn(asn)

    @pytest.mark.parametrize("asn", [1, 2, 111, 113, 3356, 64495, 131072, 263890])
    def test_ordinary(self, asn):
        assert not is_special_purpose_asn(asn)

    def test_shared_asns_come_from_config(self):
        assert get_config().processing.shared_asns == [112]
        assert not is_special_purpose_asn(112, shared_asns=[])
        assert is_special_purpose_asn(3356, shared_asns=[3356])

    @pytest.mark.parametrize(
        "text",
        ["except PEER-AS1&AS2", "PEER-AS1/AS2", "PEER-AS1, AS2", "peer-as1 & as2"],
    )
    def test_placeholder_continuations_are_masked(self, text):
        assert "2" not in mask_placeholders(text)
        assert ASNProcessor.detect_related_asns(text, 64496) == []

    def test_real_asns_next_to_a_placeholder_are_kept(self):
        text = "Send PEER-AS1 communities to AS3356."
        assert ASNProcessor.detect_related_asns(text, 64496) == [3356]


class TestFaviconProcessor:
    """Test favicon processing functionality."""

    def test_hash_favicon(self):
        """Test favicon hashing."""
        data1 = b"favicon data 1"
        data2 = b"favicon data 2"

        hash1 = FaviconProcessor.hash_favicon(data1)
        hash2 = FaviconProcessor.hash_favicon(data2)

        # Different data should have different hashes
        assert hash1 != hash2

        # Same data should have same hash
        assert hash1 == FaviconProcessor.hash_favicon(data1)

    def test_group_by_favicon(self):
        """Test grouping by favicon."""
        df = pd.DataFrame(
            [
                {"final_url": "https://site1.com", "favicon": b"icon1"},
                {"final_url": "https://site2.com", "favicon": b"icon1"},
                {"final_url": "https://site3.com", "favicon": b"icon2"},
                {"final_url": "https://site4.com", "favicon": None},
            ]
        )

        result = FaviconProcessor.group_by_favicon(df)

        # Should have 2 groups (icon1 and icon2, not None)
        assert len(result) == 2

        # Check grouping
        icon1_hash = FaviconProcessor.hash_favicon(b"icon1")
        icon1_row = result[result["favicon_hash"] == icon1_hash].iloc[0]
        assert len(icon1_row["final_url"]) == 2
        assert icon1_row["url_count"] == 2

    def test_filter_common_favicons(self):
        """Test filtering common favicons."""
        df = pd.DataFrame(
            [
                {"favicon_hash": "hash1", "url_count": 5},
                {"favicon_hash": "hash2", "url_count": 2},
                {"favicon_hash": "hash3", "url_count": 10},
            ]
        )

        result = FaviconProcessor.filter_common_favicons(df, min_urls=3)

        assert len(result) == 2
        assert "hash2" not in result["favicon_hash"].values


class TestDataCleaner:
    """Test data cleaning functionality."""

    def test_clean_url(self):
        """Test URL cleaning."""
        assert DataCleaner.clean_url("https://example.com") == "https://example.com"
        assert DataCleaner.clean_url("example.com") == "https://example.com"
        assert DataCleaner.clean_url("  http://example.com  ") == "http://example.com"
        assert DataCleaner.clean_url("") is None
        assert DataCleaner.clean_url("bad url with spaces") is None
        assert DataCleaner.clean_url("short") is None

    def test_clean_asn(self):
        """Test ASN cleaning."""
        assert DataCleaner.clean_asn(12345) == 12345
        assert DataCleaner.clean_asn("12345") == 12345
        assert DataCleaner.clean_asn("AS12345") == 12345
        assert DataCleaner.clean_asn("as12345") == 12345
        assert DataCleaner.clean_asn(0) is None
        assert DataCleaner.clean_asn(4294967296) is None  # Too large
        assert DataCleaner.clean_asn("invalid") is None

    def test_clean_dataframe(self):
        """Test DataFrame cleaning."""
        df = pd.DataFrame(
            [
                {"asn": "AS100", "website": "example.com"},
                {"asn": 200, "website": "https://test.org"},
                {"asn": "invalid", "website": "bad url"},
                {"asn": 0, "website": ""},
            ]
        )

        result = DataCleaner.clean_dataframe(df)

        # Should have cleaned ASNs and URLs
        assert len(result) == 2  # Two valid rows
        assert result.iloc[0]["asn"] == 100
        assert result.iloc[0]["website"] == "https://example.com"
        assert result.iloc[1]["asn"] == 200
