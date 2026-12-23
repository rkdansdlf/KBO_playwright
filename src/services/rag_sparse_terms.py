"""Query token normalization shared by the RAG search paths."""

from __future__ import annotations

import re

SEARCH_TOKEN_SUFFIXES = (
    "으로",
    "에서",
    "에게",
    "께서",
    "의",
    "은",
    "는",
    "이",
    "가",
    "을",
    "를",
    "와",
    "과",
    "도",
    "에",
)
_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)


def _strip_particle(token: str) -> str:
    """Remove one trailing Korean particle using the query normalization contract."""
    for suffix in SEARCH_TOKEN_SUFFIXES:
        if len(token) > len(suffix) + 1 and token.endswith(suffix):
            return token[: -len(suffix)]
    return token


def search_keywords(query: str) -> list[str]:
    """Normalize whitespace-delimited query terms without changing their case."""
    keywords: list[str] = []
    for raw_keyword in query.split():
        for word_match in _TOKEN_RE.finditer(raw_keyword):
            keyword = _strip_particle(word_match.group().strip())
            if len(keyword) > 1:
                keywords.append(keyword)
    return keywords
