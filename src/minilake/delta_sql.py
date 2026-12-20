"""Databricks SQL for the versions of a Delta table: time travel, DESCRIBE HISTORY and RESTORE.

DuckDB reads an old version with `delta_scan(location, version => n)`. So this module only finds the
table and the version in the text of a statement, before the SQL dialect translates the rest.
"""

import re
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Tuple

from minilake import delta_log, external_tables
from minilake.errors import DatabricksError

# (value in upper case, start, end, kind), see sql_statements._sql_token_spans
Token = Tuple[Optional[str], int, int, str]
Moment = Callable[[str], datetime]

_MAYBE_TIME_TRAVEL = re.compile(r"\b(?:VERSION|TIMESTAMP)\s+AS\s+OF\b|@", re.IGNORECASE)
_AT_RE = re.compile(r"@(?:v(\d+)|(\d{17}))\b", re.IGNORECASE)
_NAME = r"(?P<table>(?:`(?:[^`]|``)+`|\"(?:[^\"]|\"\")+\"|[\w]+)(?:\.(?:`(?:[^`]|``)+`|\"(?:[^\"]|\"\")+\"|[\w]+))*)"
_HISTORY_RE = re.compile(
    rf"\s*(?:DESCRIBE|DESC)\s+HISTORY\s+{_NAME}(?:\s+LIMIT\s+(?P<limit>\d+))?\s*;?\s*", re.IGNORECASE
)
_RESTORE_RE = re.compile(
    rf"\s*RESTORE\s+(?:TABLE\s+)?{_NAME}\s+TO\s+(?P<kind>VERSION|TIMESTAMP)\s+AS\s+OF\s+(?P<value>.+?)\s*;?\s*",
    re.IGNORECASE | re.DOTALL,
)
# What can follow the time of `TIMESTAMP AS OF <expression>`.
_AFTER_TIME = {
    *("ANTI", "AS", "CROSS", "EXCEPT", "FULL", "GROUP", "HAVING", "INNER", "INTERSECT", "JOIN", "LATERAL", "LEFT"),
    *("LIMIT", "MINUS", "NATURAL", "ON", "ORDER", "QUALIFY", "RIGHT", "SEMI", "TABLESAMPLE", "UNION", "USING"),
    *("WHEN", "WHERE", "WINDOW"),
}

# The result of RESTORE: the name of each column -> its name in the log of the table
RESTORE_COLUMNS = {
    "table_size_after_restore": "tableSizeAfterRestore",
    "num_of_files_after_restore": "numOfFilesAfterRestore",
    "num_removed_files": "numRemovedFiles",
    "num_restored_files": "numRestoredFiles",
    "removed_files_size": "removedFilesSize",
    "restored_files_size": "restoredFilesSize",
}


class Table(NamedTuple):
    name: str
    location: str

    @property
    def folder(self) -> Path:
        path = external_tables.local_path(self.location)
        if path is None:
            raise DatabricksError("NOT_IMPLEMENTED", f"MiniLake reads the log of '{self.name}' only in a local folder")
        return path


Find = Callable[[str], Table]


def find_table(name: str, parts: List[str], entry: Optional[Dict[str, Any]]) -> Table:
    """The Delta table behind a name, or an error that says why it has no versions."""
    if len(parts) == 2 and parts[0].lower() == "delta" and "/" in parts[1]:
        return Table(name, parts[1])
    if entry is None:
        raise DatabricksError(
            "INVALID_REQUEST",
            f"'{name}' has no versions here. SQL tables of MiniLake are in DuckDB. "
            "A table has versions if Spark writes it, or if it has a LOCATION",
        )
    if external_tables.is_parquet(entry):
        raise DatabricksError("INVALID_REQUEST", f"'{name}' is a Parquet table, and only Delta tables have versions")
    return Table(name, entry["storage_location"])


def time_travel(sql: str, tokens: List[Token], find: Find, moment: Moment) -> str:
    """Replace each table with a version, such as `t VERSION AS OF 3` or `t@v3`, with a scan of that version."""
    changed: List[str] = []
    position = i = 0
    while i < len(tokens):
        first = i
        while _is_name(sql, tokens, i) and _joined(sql, tokens, i, "."):
            i += 2
        if not _is_name(sql, tokens, i):
            i += 1
            continue
        start, end = tokens[first][1], tokens[i][2]
        found = _version_after(sql, tokens, i, moment)
        i += 1
        if found is None:
            continue
        kind, value, last = found
        table = find(sql[start:end])
        if kind == "VERSION":
            version = delta_log.check_version(table.folder, table.name, value)
        else:
            version = delta_log.version_at(table.folder, table.name, value)
        scan = f"delta_scan({external_tables.dialect_string(table.location)}, version => {version})"
        if not _has_alias(tokens, last + 1):
            scan += f" AS {sql[tokens[i - 1][1] : end]}"  # the query can use the name of the table for its columns
        changed += [sql[position:start], scan]
        position, i = tokens[last][2], last + 1
    return "".join([*changed, sql[position:]])


def _is_name(sql: str, tokens: List[Token], i: int) -> bool:
    if i >= len(tokens):
        return False
    text = sql[tokens[i][1] : tokens[i][2]]
    return text[0] in '`"' or bool(re.fullmatch(r"\w+", text))


def _joined(sql: str, tokens: List[Token], i: int, symbol: str) -> bool:
    return i + 2 < len(tokens) and sql[tokens[i][2] : tokens[i + 2][1]] == symbol


def _version_after(sql: str, tokens: List[Token], i: int, moment: Moment) -> Optional[Tuple[str, Any, int]]:
    """(kind, version or time, last token) of the version that follows a table name, if there is one."""
    words = [token[0] for token in tokens[i + 1 : i + 6]]
    if at := _AT_RE.match(sql, tokens[i][2]):
        last = i + 1
        while tokens[last][2] < at.end():
            last += 1
        if at[1]:
            return "VERSION", int(at[1]), last
        return "TIMESTAMP", moment(f"'{datetime.strptime(at[2], '%Y%m%d%H%M%S%f')}'"), last
    skip = 1 if words[:1] == ["FOR"] else 0
    if words[skip : skip + 3] not in (["VERSION", "AS", "OF"], ["TIMESTAMP", "AS", "OF"]):
        return None
    kind, first = words[skip], i + skip + 4
    if first >= len(tokens):
        raise DatabricksError("INVALID_REQUEST", f"{kind} AS OF needs a value")
    if kind == "VERSION":
        return kind, _version_number(sql[tokens[first][1] : tokens[first][2]]), first
    last = _end_of_time(sql, tokens, first)
    return kind, moment(sql[tokens[first][1] : tokens[last][2]]), last


def _version_number(text: str) -> int:
    digits = text.strip("'\"")
    if not digits.isdecimal():
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"VERSION AS OF needs a whole number, not {text}")
    return int(digits)


def _end_of_time(sql: str, tokens: List[Token], first: int) -> int:
    depth, last = 0, first
    for i in range(first, len(tokens)):
        text = sql[tokens[i][1] : tokens[i][2]]
        if depth == 0 and (text in (",", ";", ")") or tokens[i][0] in _AFTER_TIME):
            break
        if i == first + 1 and text[0] not in "+-:(." and sql[tokens[first][1]] == "'":
            break  # a name after a text is the alias of the table
        depth += {"(": 1, ")": -1}.get(text, 0)
        last = i
    return last


def _has_alias(tokens: List[Token], i: int) -> bool:
    if i >= len(tokens):
        return False
    word, kind = tokens[i][0], tokens[i][3]
    return word == "AS" or (kind in ("word", "identifier") and word not in _AFTER_TIME)


def is_about_versions(sql: str) -> bool:
    return bool(_MAYBE_TIME_TRAVEL.search(sql) or _HISTORY_RE.fullmatch(sql) or _RESTORE_RE.fullmatch(sql))


def history(sql: str, find: Find) -> Optional[List[List[Any]]]:
    """The rows of `DESCRIBE HISTORY`, or None for another statement."""
    match = _HISTORY_RE.fullmatch(sql)
    if not match:
        return None
    table = find(match["table"])
    rows = delta_log.history(table.folder)
    if not rows:
        raise DatabricksError("INVALID_REQUEST", f"'{table.name}' is not a Delta table with a log")
    return rows[: int(match["limit"])] if match["limit"] else rows


def restore(sql: str, find: Find, moment: Moment) -> Optional[Tuple[Table, int]]:
    """The table and the version of a `RESTORE`, or None for another statement."""
    match = _RESTORE_RE.fullmatch(sql)
    if not match:
        return None
    table = find(match["table"])
    if match["kind"].upper() == "VERSION":
        return table, delta_log.check_version(table.folder, table.name, _version_number(match["value"]))
    return table, delta_log.version_at(table.folder, table.name, moment(match["value"]))


def with_files(sql: str, files_of: Callable[[str], str]) -> str:
    """The same statement, with files in place of each table name, so that Spark can run it.

    `files_of` gives `delta.`/path`` or `parquet.`/path`` for a name. The text of the user stays as it is.
    """
    import sqlglot
    from sqlglot import exp

    try:
        tree = sqlglot.parse_one(sql, read="databricks")
    except sqlglot.errors.SqlglotError as e:
        raise DatabricksError("INVALID_REQUEST", f"[PARSE_SYNTAX_ERROR] {str(e).splitlines()[0]}") from e
    queries = {query.alias.lower() for query in tree.find_all(exp.CTE)}
    target = tree.this.this if isinstance(tree.this, exp.Schema) else tree.this
    spans = []
    for table in tree.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier) or (not table.db and table.name.lower() in queries):
            continue
        start, end = table.parts[0].meta["start"], table.parts[-1].meta["end"] + 1
        text = files_of(sql[start:end])
        if not table.alias and not (table is target and isinstance(tree, exp.Insert)):
            text += " AS `" + table.name.replace("`", "``") + "`"
        spans.append((start, end, text))
    for start, end, text in sorted(spans, reverse=True):
        sql = sql[:start] + text + sql[end:]
    return sql
