"""Find the ASNs that PeeringDB notes name only as transit providers or peers.

Notes often list a network's upstreams ("Peering with: Cogent AS174"), its transit
providers ("Primary transit provider: Netia SA (AS12741)") or pasted RPSL policy
("export: to AS52648 announce AS53118:AS-ALL"). Such ASNs are not siblings.

A mention is in a transit context when the sentence that holds it contains one of
the configured phrases, or when it sits in a list under a header line (a line ending
with ``:``) that contains a phrase or a header phrase, such as::

    Please see our upstreams' PeeringDB pages:

        AS42 - PCH - Global
        AS49544 - i3D.net - North America, EMEA, Asia
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass

ASN_MENTION = re.compile(r"\bAS(\d+)\b", re.IGNORECASE)
SENTENCE_BREAK = re.compile(r"(?<=[.!?;])\s+")
LIST_ITEM = re.compile(r"^\s*(?:[-*•+]|\d+[.)]\s|\(?AS\d)", re.IGNORECASE)
MARKUP = re.compile(r"[*_#`>\s]+")


@dataclass(frozen=True)
class TransitVocabulary:
    """Phrases (regular expressions, case-insensitive) that mark a transit context.

    Attributes:
        phrases: Mark the sentence they occur in, or a list under a header line
        header_phrases: Mark only a list under a header line that contains them
    """

    phrases: tuple[re.Pattern[str], ...]
    header_phrases: tuple[re.Pattern[str], ...]

    @classmethod
    def from_patterns(
        cls, phrases: Iterable[str], header_phrases: Iterable[str] = ()
    ) -> TransitVocabulary:
        """Compile the configured patterns."""
        return cls(
            phrases=tuple(re.compile(p, re.IGNORECASE) for p in phrases),
            header_phrases=tuple(re.compile(p, re.IGNORECASE) for p in header_phrases),
        )

    def marks_sentence(self, text: str) -> bool:
        """Whether a sentence is about transit or peering."""
        return any(p.search(text) for p in self.phrases)

    def marks_header(self, text: str) -> bool:
        """Whether a header line introduces a list of transit providers or peers."""
        return self.marks_sentence(text) or any(
            p.search(text) for p in self.header_phrases
        )


def is_header(line: str) -> bool:
    """Whether a line introduces what follows (ends with ``:``, markup aside)."""
    return MARKUP.sub(" ", line).strip().endswith(":")


def is_list_item(line: str) -> bool:
    """Whether a line is a list item (bullet, number or a leading ASN)."""
    return LIST_ITEM.match(line) is not None


def marked_segments(
    text: str, vocabulary: TransitVocabulary
) -> Iterator[tuple[str, bool]]:
    """Split text into sentences and list lines, each with its transit mark.

    A header line that the vocabulary marks carries its mark to the lines below
    it: the rest of its paragraph, then list items after blank lines, up to the
    next header or the first other line.
    """
    under_marked_header = False
    after_blank = False
    for line in text.split("\n"):
        if not line.strip():
            after_blank = True
            continue
        continues_list = not after_blank or is_list_item(line)
        if under_marked_header and continues_list and not is_header(line):
            yield line, True
            continue
        after_blank = False
        if is_header(line):
            under_marked_header = vocabulary.marks_header(line)
            yield line, under_marked_header
            continue
        under_marked_header = False
        for sentence in SENTENCE_BREAK.split(line):
            yield sentence, vocabulary.marks_sentence(sentence)


def transit_only_asns(
    texts: Iterable[str | None], vocabulary: TransitVocabulary
) -> set[int]:
    """ASNs written as ``AS<n>`` only in transit or peering contexts.

    An ASN that any of the texts also mentions elsewhere is not returned.

    Args:
        texts: The notes and aka of one network; missing (None, NaN) and empty
            texts are skipped
        vocabulary: Phrases that mark a transit context

    Returns:
        The ASNs every mention of which is in a transit context
    """
    marked: set[int] = set()
    unmarked: set[int] = set()
    for text in texts:
        if not isinstance(text, str):
            continue
        for segment, is_transit in marked_segments(text, vocabulary):
            found = {int(m) for m in ASN_MENTION.findall(segment)}
            (marked if is_transit else unmarked).update(found)
    return marked - unmarked
