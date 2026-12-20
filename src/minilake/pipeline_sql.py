"""The SQL of a Databricks pipeline, in the words that open source Spark knows.

Spark has `CREATE STREAMING TABLE`, `CREATE MATERIALIZED VIEW` and `CREATE FLOW`. Databricks has
more: `CREATE OR REFRESH`, `LIVE`, expectations, `AUTO CDC`, `read_files`, `read_kafka` and `${parameters}`.
This module changes the text of a statement only where Spark does not know it. What has no form in
SQL becomes data, and `launchers/pipeline.py` does it with the Python API.
"""

import hashlib
import re
from typing import Any, Dict, List, Optional, Tuple

from sqlglot.dialects.databricks import Databricks
from sqlglot.errors import TokenError

from minilake.errors import DatabricksError

_PARAMETER_RE = re.compile(r"\$\{([\w.-]+)\}")
_SET_RE = re.compile(r"\s*SET\s+([\w.-]+)\s*=\s*(.*?)\s*", re.IGNORECASE | re.DOTALL)
_CLAUSE_WORDS = {"AS", "COMMENT", "TBLPROPERTIES", "PARTITIONED BY", "CLUSTER BY", "SCHEDULE", "TRIGGER", "USING"}
_FILE_FUNCTIONS = {"READ_FILES", "CLOUD_FILES", "READ_KAFKA"}
# The options of `read_kafka` that have another name in Spark.
_KAFKA_OPTIONS = {"bootstrapservers": "kafka.bootstrap.servers"}


class _Text:
    """One statement as tokens. A change replaces the text from one token to another one."""

    def __init__(self, text: str, file: str):
        self.text, self.file = text, file
        try:
            tokens = Databricks().tokenize(text)
        except TokenError as e:
            raise self.error(str(e)) from None
        self.tokens = tokens
        # One token can have more words, such as CLUSTER BY.
        self.words = [" ".join(text[t.start : t.end + 1].upper().split()) for t in tokens]
        self.changes: List[Tuple[int, int, str]] = []
        self.query: Optional[int] = None  # where the query starts

    def error(self, message: str) -> DatabricksError:
        return DatabricksError("INVALID_PARAMETER_VALUE", f"{self.file}: {message}")

    def at(self, i: int, *words: str) -> bool:
        return self.words[i : i + len(words)] == list(words)

    def between(self, first: int, end: int) -> str:
        """The text of the tokens from `first`, before `end`."""
        return self.text[self.tokens[first].start : self.tokens[end - 1].end + 1] if first < end else ""

    def replace(self, first: int, end: int, new: str) -> None:
        if first < end:
            self.changes.append((self.tokens[first].start, self.tokens[end - 1].end + 1, new))

    def closing(self, opening: int) -> int:
        """The position of the parenthesis that closes this one."""
        depth = 0
        for i in range(opening, len(self.words)):
            depth += {"(": 1, ")": -1}.get(self.words[i], 0)
            if depth == 0:
                return i
        raise self.error("A parenthesis has no end")

    def name_end(self, i: int) -> int:
        """The position after a name such as `a.b.c`."""
        while i + 1 < len(self.words) and self.words[i + 1] == ".":
            i += 2
        return i + 1

    def result(self) -> Tuple[str, Optional[str]]:
        """The changed text: what comes before the query, and the query."""
        split = self.tokens[self.query].start if self.query and self.query < len(self.tokens) else len(self.text)
        parts = {False: self.text[:split], True: self.text[split:]}
        for start, end, new in sorted(self.changes, reverse=True):
            late = start >= split
            start, end = (start - split, end - split) if late else (start, end)
            parts[late] = parts[late][:start] + new + parts[late][end:]
        return parts[False].strip(), parts[True].strip() or None


def unquoted(name: str) -> str:
    return re.sub(r"^LIVE\.", "", name.replace("`", ""), flags=re.IGNORECASE)


def _string(text: str) -> str:
    return text[1:-1] if text[:1] in "'\"" else text


def _split(source: _Text, first: int, end: int) -> List[Tuple[int, int]]:
    """The parts between the commas from `first` before `end`."""
    parts, depth, start = [], 0, first
    for i in range(first, end):
        depth += {"(": 1, ")": -1}.get(source.words[i], 0)
        if source.words[i] == "," and depth == 0:
            parts.append((start, i))
            start = i + 1
    return [*parts, (start, end)] if start < end else parts


def translate(sql: str, file: str, parameters: Dict[str, str]) -> List[Dict[str, Any]]:
    """What the statements of a SQL file define, in their order.

    Each entry has the `sql` for Spark and the `query` at its end, the `kind` and the `name` of what
    it makes, and its `expectations` and `files`. An entry with `cdc` is a flow for the Python API.
    """
    parameters = dict(parameters)
    result = []
    whole = _Text(sql, file)
    start = 0
    for i in [*(i for i, word in enumerate(whole.words) if word == ";"), len(whole.words)]:
        text = whole.between(start, i)
        start = i + 1
        if not text:
            continue
        for name, value in parameters.items():
            text = text.replace(f"${{{name}}}", value)
        if setting := _SET_RE.fullmatch(text):
            parameters[setting[1]] = _string(setting[2])
            continue
        if unknown := _PARAMETER_RE.search(text):
            raise whole.error(f"The configuration of the pipeline has no value for '{unknown[1]}'")
        result.append(_statement(_Text(text, file)) | {"file": file})
    return result


def _statement(source: _Text) -> Dict[str, Any]:
    entry: Dict[str, Any] = {"kind": None, "name": None, "expectations": [], "files": []}
    if source.at(0, "APPLY", "CHANGES", "INTO"):
        return entry | {"kind": "CDC", "cdc": _cdc(source, 3, None, entry)}
    if source.at(0, "CREATE"):
        _create(source, entry)
    if not entry.get("cdc"):
        _references(source, entry)
    entry["sql"], entry["query"] = source.result()
    return entry


def _create(source: _Text, entry: Dict[str, Any]) -> None:
    i, words = 1, source.words
    flags = set()
    if source.at(i, "OR", "REFRESH") or source.at(i, "OR", "REPLACE"):
        i += 2
    while i < len(words) and words[i] in ("PRIVATE", "TEMPORARY", "TEMP", "LIVE", "STREAMING", "INCREMENTAL"):
        flags.add(words[i])
        i += 1
    if source.at(i, "MATERIALIZED", "VIEW"):
        kind, i = "MATERIALIZED VIEW", i + 2
    elif source.at(i, "LIVE", "TABLE"):
        kind, i = "TABLE", i + 2
    elif i < len(words) and words[i] in ("TABLE", "VIEW", "FLOW"):
        kind, i = words[i], i + 1
    else:
        return  # a function, for example. Spark says what it thinks of it
    if kind == "TABLE":
        kind = "STREAMING TABLE" if flags & {"STREAMING", "INCREMENTAL"} else "MATERIALIZED VIEW"
    elif kind == "VIEW" and flags & {"TEMPORARY", "TEMP", "LIVE"}:
        kind = "TEMPORARY VIEW"
    exists = source.at(i, "IF", "NOT", "EXISTS")
    source.replace(0, i, f"CREATE {kind}")
    i += 3 if exists else 0
    end = source.name_end(i)
    entry |= {"kind": kind, "name": unquoted(source.between(i, end))}
    if "PRIVATE" in flags:
        entry["private"] = True
    if kind == "FLOW":
        _flow(source, entry, end)
        return
    if source.at(end, "("):
        close = source.closing(end)
        _columns(source, entry, end, close)
        end = close + 1
    for start in range(end, len(words)):
        if source.at(start, "FLOW", "AUTO", "CDC"):
            entry["cdc"] = _cdc(source, start + 3, None, entry, target=entry["name"])
            source.replace(start, len(words), "")
            _clauses(source, end, start)
            return
    _clauses(source, end, len(words))


def _columns(source: _Text, entry: Dict[str, Any], opening: int, close: int) -> None:
    """Take the expectations out of the list of columns."""
    kept = []
    parts = _split(source, opening + 1, close)
    for first, end in parts:
        if not (source.at(first, "CONSTRAINT") and source.at(first + 2, "EXPECT")):
            kept.append(source.between(first, end))
            continue
        condition_end = source.closing(first + 3)
        action = source.words[condition_end + 1 : end]
        entry["expectations"].append(
            {
                "name": unquoted(source.between(first + 1, first + 2)),
                "condition": source.between(first + 4, condition_end),
                "action": "fail" if "FAIL" in action else "drop" if "DROP" in action else "warn",
            }
        )
    if len(kept) < len(parts):
        source.replace(opening, close + 1, f"({', '.join(kept)})" if kept else "")


def _clauses(source: _Text, i: int, last: int) -> None:
    """Remove the clauses before the query that only Databricks has. They do not change the data."""
    while i < last and source.words[i] != "AS":
        end = i + 1
        while end < last and source.words[end] not in _CLAUSE_WORDS:
            end = source.closing(end) + 1 if source.words[end] == "(" else end + 1
        if source.words[i] in ("SCHEDULE", "TRIGGER") or source.at(i, "CLUSTER BY", "AUTO"):
            source.replace(i, end, "")
        i = end
    if i < last:
        source.query = i + 1


def _flow(source: _Text, entry: Dict[str, Any], i: int) -> None:
    if source.at(i, "COMMENT"):
        source.replace(i, i + 2, "")
        i += 2
    if source.at(i, "AS", "AUTO", "CDC", "INTO"):
        entry |= {"kind": "CDC", "cdc": _cdc(source, i + 4, entry["name"], entry)}
    elif source.at(i, "AS", "AUTO", "CDC", "ONCE"):
        raise source.error("MiniLake cannot run an AUTO CDC flow with ONCE")
    elif source.at(i, "AS", "INSERT"):
        # The place of ONCE is not the same in all pages of the documentation.
        first = i + 2
        while first < len(source.words) and source.words[first] in ("INTO", "ONCE"):
            entry["once"] = entry.get("once") or source.words[first] == "ONCE"
            first += 1
        end = source.name_end(first)
        entry["target"] = unquoted(source.between(first, end))
        source.query = end + 2 if source.at(end, "BY", "NAME") else end


_CDC_CLAUSES = {
    ("IGNORE", "NULL", "UPDATES"): "ignore_null_updates",
    ("APPLY", "AS", "DELETE", "WHEN"): "apply_as_deletes",
    ("APPLY", "AS", "TRUNCATE", "WHEN"): "apply_as_truncates",
    ("SEQUENCE", "BY"): "sequence_by",
    ("COLUMNS",): "column_list",
    ("STORED", "AS", "SCD", "TYPE"): "stored_as_scd_type",
    ("TRACK", "HISTORY", "ON"): "track_history_column_list",
    ("KEYS",): "keys",
    ("WHERE",): "where",
    ("WITH", "VERSION"): "version",
    ("FROM",): "source",
}


def _cdc(
    source: _Text, i: int, flow: Optional[str], entry: Dict[str, Any], target: Optional[str] = None
) -> Dict[str, Any]:
    """The arguments of `create_auto_cdc_flow`, from the clauses of AUTO CDC INTO.

    The query of `FROM SNAPSHOT (...)` is `snapshot`, and its files go to the `entry`."""
    end = i if target else source.name_end(i)
    found: Dict[str, Any] = {"target": target or unquoted(source.between(i, end)), "name": flow}
    while end < len(source.words):
        clause = next((c for c in _CDC_CLAUSES if source.at(end, *c)), None)
        if clause is None:
            raise source.error(f"AUTO CDC does not have the clause '{source.words[end]}'")
        first = end + len(clause)
        end = first
        while end < len(source.words) and not any(source.at(end, *c) for c in _CDC_CLAUSES):
            end = source.closing(end) + 1 if source.words[end] == "(" else end + 1
        name = _CDC_CLAUSES[clause]
        text = source.between(first, end)
        if name == "ignore_null_updates":
            found[name] = True
        elif name == "version":
            raise source.error("MiniLake cannot run WITH VERSION. In Python, the source of the flow can be a function")
        elif name == "source" and source.at(first, "SNAPSHOT", "("):
            query = _Text(source.between(first + 2, end - 1), source.file)
            _references(query, entry)
            found["snapshot"] = found["source"] = query.result()[0]
        elif name == "source":
            inner = source.at(first, "STREAM") and source.at(first + 1, "(")
            first += 2 if inner else int(source.at(first, "STREAM"))
            found[name] = unquoted(source.between(first, end - 1 if inner else end))
        elif name in ("column_list", "track_history_column_list", "keys"):
            excluded = source.at(first, "*", "EXCEPT")
            opening = first + 2 if excluded else first
            listed = source.at(opening, "(")
            parts = _split(source, opening + listed, end - listed)
            if text != "*":
                names = [unquoted(source.between(*part)) for part in parts]
                found[name.replace("column", "except_column") if excluded else name] = names
        else:
            found[name] = text
    if "snapshot" in found:
        del found["source"]
        if "sequence_by" in found or "where" in found:
            raise source.error("AUTO CDC FROM SNAPSHOT has no SEQUENCE BY and no WHERE")
    for required in ("keys",) if "snapshot" in found else ("source", "keys", "sequence_by"):
        if not found.get(required):
            raise source.error(f"AUTO CDC needs the clause {required.upper().replace('_', ' ')}")
    return found


def _references(source: _Text, entry: Dict[str, Any]) -> None:
    """Replace `LIVE.name`, and the functions that read files or Kafka, in the query."""
    for i, word in enumerate(source.words):
        if word == "LIVE" and source.at(i + 1, ".") and not source.at(i - 1, "."):
            source.replace(i, i + 2, "")
        elif word in _FILE_FUNCTIONS and source.at(i + 1, "("):
            close = source.closing(i + 1)
            arguments = _split(source, i + 2, close)
            # `read_files` finds the types of the columns. `cloud_files` keeps text, as Auto Loader does.
            options: Dict[str, str] = {"inferColumnTypes": "true"} if word == "READ_FILES" else {}
            for first, end in arguments[0 if word == "READ_KAFKA" else 1 :]:
                if source.at(first + 1, "=") or source.at(first + 1, "=>"):
                    option = source.between(first, first + 1).strip("`")
                    if word == "READ_KAFKA":
                        option = _KAFKA_OPTIONS.get(option.lower(), option)
                    options[option] = _string(source.between(first + 2, end))
                elif source.at(first, "MAP"):
                    pairs = [_string(source.between(*part)) for part in _split(source, first + 2, end - 1)]
                    options |= dict(zip(pairs[::2], pairs[1::2], strict=False))
                else:
                    options["format"] = _string(source.between(first, end))
            streams = source.at(i - 1, "STREAM") or source.at(i - 2, "STREAM", "(") or word == "CLOUD_FILES"
            view = f"__files_{hashlib.sha256(source.text.encode()).hexdigest()[:8]}_{i}"
            if word == "READ_KAFKA":
                options["format"] = "kafka"
                path = None
            else:
                path = _string(source.between(*arguments[0]))
            entry["files"].append({"view": view, "path": path, "options": options, "stream": streams})
            already = source.at(i - 1, "STREAM") or source.at(i - 2, "STREAM", "(")
            source.replace(i, close + 1, f"STREAM({view})" if streams and not already else view)
