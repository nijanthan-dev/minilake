"""Keyword search with Okapi BM25, and the fusion of two result lists."""

import math
import re
from collections import Counter
from typing import Any, Dict, Iterable, List, Tuple

_WORD = re.compile(r"\w+")
_K1, _B = 1.2, 0.75
# The constant of Reciprocal Rank Fusion that Databricks uses.
_RRF = 60

Match = Tuple[Any, float]


def words(text: str) -> List[str]:
    return _WORD.findall(text.lower())


def bm25(query: str, documents: Iterable[Tuple[Any, str]]) -> List[Match]:
    """The documents that have a word of the query, best first."""
    wanted = set(words(query))
    count, length, found = 0, 0, []
    for key, text in documents:
        tokens = words(text)
        count, length = count + 1, length + len(tokens)
        if hits := {word: n for word, n in Counter(tokens).items() if word in wanted}:
            found.append((key, len(tokens), hits))
    if not found:
        return []
    average = length / count
    holders = Counter(word for _, _, hits in found for word in hits)
    weight = {word: math.log(1 + (count - n + 0.5) / (n + 0.5)) for word, n in holders.items()}

    def score(size: int, hits: Dict[str, int]) -> float:
        norm = _K1 * (1 - _B + _B * size / average)
        return sum(weight[word] * n * (_K1 + 1) / (n + norm) for word, n in hits.items())

    return sorted(((key, score(size, hits)) for key, size, hits in found), key=lambda match: -match[1])


def fuse(*rankings: List[Match]) -> List[Match]:
    """Reciprocal Rank Fusion. A document that is first in every list has the score 1."""
    scores: Dict[Any, float] = {}
    for ranking in rankings:
        for rank, (key, _) in enumerate(ranking, start=1):
            scores[key] = scores.get(key, 0.0) + (_RRF + 1) / len(rankings) / (_RRF + rank)
    return sorted(scores.items(), key=lambda match: -match[1])
