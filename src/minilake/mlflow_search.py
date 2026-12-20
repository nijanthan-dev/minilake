"""The filter and the order of MLflow's search requests, such as `metrics.loss < 0.1 and tags.team = 'a'`."""

import math
import operator
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from minilake.errors import DatabricksError

# What a record has for a (kind, key), such as ("metric", "loss"). None: it has no such value.
Lookup = Callable[[Dict[str, Any], str, str], Any]

_KINDS = {
    name: kind
    for kind, names in {
        "metric": ("metric", "metrics"),
        "param": ("param", "params", "parameter", "parameters"),
        "tag": ("tag", "tags"),
        "attribute": ("attribute", "attributes", "attr", "run", "trace"),
        "dataset": ("dataset", "datasets"),
        "metadata": ("metadata", "request_metadata"),
        "feedback": ("feedback",),
        "expectation": ("expectation",),
    }.items()
    for name in names
}
_TOKEN = re.compile(
    r"""\s*(?:(?P<text>'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.)*")|(?P<quoted>`[^`]*`)"""
    r"""|(?P<number>[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?(?![\w.]))|(?P<op><=|>=|!=|<>|==|=|<|>)"""
    r"""|(?P<mark>[(),])|(?P<word>[\w./:@-]+?(?=\.[`"]|[^\w./:@-]|$)\.?))"""
)
_COMPARE = {
    "=": operator.eq,
    "!=": operator.ne,
    "<": operator.lt,
    ">": operator.gt,
    "<=": operator.le,
    ">=": operator.ge,
}


def _invalid(message: str) -> DatabricksError:
    return DatabricksError("INVALID_PARAMETER_VALUE", message)


def _like(value: str, pattern: str, flags: int = 0) -> bool:
    parts = (".*" if c == "%" else "." if c == "_" else re.escape(c) for c in pattern)
    return re.fullmatch("".join(parts), value, flags | re.DOTALL) is not None


class _Filter:
    def __init__(self, text: str):
        self.text, self.tokens, self.next = text, [], 0
        end = len(text.rstrip())
        position = 0
        while position < end:
            match = _TOKEN.match(text, position)
            if match is None:
                raise _invalid(f"The filter is not correct near '{text[position:].strip()}'")
            self.tokens.append((match.lastgroup, match[match.lastgroup]))
            position = match.end()

    def take(self) -> Tuple[Optional[str], str]:
        token = self.tokens[self.next] if self.next < len(self.tokens) else (None, "")
        self.next += 1
        return token

    def word(self, *words: str) -> bool:
        """Go past these words, if they are next."""
        found = [text.upper() for kind, text in self.tokens[self.next : self.next + len(words)] if kind == "word"]
        if found != list(words):
            return False
        self.next += len(words)
        return True

    def wrong(self) -> DatabricksError:
        return _invalid(f"The filter '{self.text}' is not supported. Use comparisons with AND between them.")

    def value(self) -> Any:
        kind, text = self.take()
        if kind == "text":
            quote = text[0]
            return re.sub(r"\\(.)", r"\1", text[1:-1].replace(quote * 2, quote))
        if kind == "number":
            number = float(text)
            return int(number) if number.is_integer() and abs(number) < 2**63 else number
        if kind == "word" and text.lower() in ("true", "false"):
            return text.lower() == "true"
        raise self.wrong()

    def conditions(self) -> "List[Tuple[str, str, Callable[[Any], bool]]]":
        found = []
        while self.next < len(self.tokens):
            kind, text = self.take()
            if kind not in ("word", "quoted", "text"):
                raise self.wrong()
            if kind == "word" and text.endswith("."):
                kind, more = self.take()
                text += more.strip('`"')
            found.append((*column(text.strip("`")), self.condition()))
            if self.next < len(self.tokens) and not (self.word("AND") and self.next < len(self.tokens)):
                raise self.wrong()
        return found

    def condition(self) -> Callable[[Any], bool]:
        if self.word("IS", "NOT", "NULL"):
            return lambda value: value is not None
        if self.word("IS", "NULL"):
            return lambda value: value is None
        if self.word("NOT", "IN"):
            values = self.values()
            return lambda value: value is not None and value not in values
        if self.word("IN"):
            values = self.values()
            return lambda value: value in values
        for name, flags in (("LIKE", 0), ("ILIKE", re.IGNORECASE)):
            if self.word(name):
                pattern = str(self.value())
                return lambda value: value is not None and _like(str(value), pattern, flags)  # noqa: B023
        if self.word("RLIKE"):
            try:
                found = re.compile(str(self.value()))
            except re.error as e:
                raise _invalid(f"The pattern of RLIKE is not correct: {e}") from None
            return lambda value: value is not None and found.search(str(value)) is not None
        kind, text = self.take()
        if kind != "op":
            raise self.wrong()
        compare, wanted = _COMPARE[{"==": "=", "<>": "!="}.get(text, text)], self.value()

        def matches(value: Any) -> bool:
            if value is None:
                return False
            if isinstance(value, (int, float)) != isinstance(wanted, (int, float)):
                return compare(str(value), str(wanted))
            return compare(value, wanted)

        return matches

    def values(self) -> List[Any]:
        if self.take() != ("mark", "("):
            raise self.wrong()
        values = [self.value()]
        while (token := self.take()) == ("mark", ","):
            values.append(self.value())
        if token != ("mark", ")"):
            raise self.wrong()
        return values


def column(text: str) -> Tuple[str, str]:
    """The kind and the key of `metrics.loss`. A name without a kind is an attribute."""
    first, dot, rest = text.partition(".")
    if dot and first.lower() in _KINDS:
        return _KINDS[first.lower()], rest.strip('`"')
    return "attribute", text.strip('`"')


def search(
    records: Iterable[Dict[str, Any]],
    filter_text: Optional[str],
    order_by: Optional[List[str]],
    lookup: Lookup,
    attributes: Iterable[str],
) -> List[Dict[str, Any]]:
    """The records that match, in order. `attributes` are the ones that a client can name."""
    conditions = _Filter(filter_text or "").conditions()
    names = set(attributes)
    for kind, key, _ in conditions:
        if kind == "attribute" and key not in names:
            raise _invalid(f"Invalid attribute key '{key}'. The valid keys are {sorted(names)}")
    found = [r for r in records if all(test(lookup(r, kind, key)) for kind, key, test in conditions)]
    for text in reversed(order_by or []):
        match = re.fullmatch(r"\s*(.+?)(?:\s+(ASC|DESC))?\s*", text, re.IGNORECASE)
        if match is None:
            raise _invalid(f"Invalid order_by '{text}'")
        kind, key = column(match[1].strip("`"))
        if kind == "attribute" and key not in names:
            raise _invalid(f"Invalid order_by key '{key}'. The valid keys are {sorted(names)}")
        down = (match[2] or "").upper() == "DESC"
        values = {id(r): lookup(r, kind, key) for r in found}
        # Records without a value come last in both directions, as in MLflow.
        empty = [r for r in found if _is_empty(values[id(r)])]
        full = [r for r in found if not _is_empty(values[id(r)])]
        full.sort(key=lambda r: values[id(r)], reverse=down)  # noqa: B023
        found = full + empty
    return found


def _is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))
