"""SQL Statement Execution API endpoints."""

import asyncio
import base64
import contextlib
import csv
import functools
import io
import json
import logging
import math
import re
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Dict, List, Optional

from fastapi import APIRouter, Query, Request, Response
from pydantic import BaseModel, ValidationError

from minilake import copy_into, delta_log, delta_sql, delta_writer, external_tables, sql_files, table_changes
from minilake.app import get_duckdb_pool
from minilake.config import is_in_data_dir, settings
from minilake.errors import DatabricksError, invalid_fields_error
from minilake.external_tables import sql_string as _sql_string
from minilake.models.sql import (
    ChunkInfo,
    ColumnInfo,
    ExecuteStatementRequest,
    ExecuteStatementResponse,
    ExternalLink,
    GetStatementResponse,
    ListQueriesResponse,
    QueryInfo,
    QueryMetrics,
    QueryStatus,
    ResultData,
    ResultManifest,
    ResultSchema,
    ServiceError,
    StatementState,
    StatementStatus,
)

# Real Databricks constraint: JSON_ARRAY works with either disposition;
# ARROW_STREAM/CSV require EXTERNAL_LINKS (no INLINE binary/CSV embedding).
_VALID_FORMATS = ("JSON_ARRAY", "ARROW_STREAM", "CSV")
_INLINE_ONLY_FORMATS = ("JSON_ARRAY",)

# Rows per chunk. Real Databricks chunks large results the same way; most
# test-sized result sets here will fit in a single chunk.
_CHUNK_SIZE = 100_000

_MAX_EXACT_INTEGER = 2**53 - 1

# DuckDB fills Arrow batches of a few rows very slowly.
_MIN_ARROW_BATCH_ROWS = 2048

logger = logging.getLogger(__name__)

# INSERT/UPDATE/DELETE against an EXTERNAL Delta table: DuckDB's delta
# extension is read-only, so these are detected here and executed for real
# via a generated Spark job instead (see _run_on_delta).
# Atomic, or else many comments before another statement take exponential time.
_LEADING_COMMENTS = r"\A(?>(?:\s|--[^\n]*(?:\n|\Z)|/\*.*?\*/)*)"
_NAME_PART = r'(?:"(?:[^"]|"")+"|`(?:[^`]|``)+`|\w+)'
_TABLE_NAME = rf"(?P<table>{_NAME_PART}(?:\s*\.\s*{_NAME_PART}){{0,2}})"
_INSERT_RE = re.compile(
    rf"{_LEADING_COMMENTS}INSERT\s+INTO\s+(?:TABLE\s+)?{_TABLE_NAME}\s*(?:\((?P<columns>[^)]*)\))?\s*"
    r"(?P<payload>(?:VALUES|SELECT|WITH|FROM|TABLE)\b.*)\Z",
    re.IGNORECASE | re.DOTALL,
)
# A statement that changes the data of a table, for the jobs that a table update starts.
_WRITE_RE = re.compile(
    rf"{_LEADING_COMMENTS}(?:INSERT\s+(?:INTO|OVERWRITE)(?:\s+TABLE)?|UPDATE|DELETE\s+FROM|MERGE\s+INTO|TRUNCATE(?:\s+TABLE)?"
    rf"|CREATE\s+(?:OR\s+REPLACE\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?|COPY\s+INTO)\s+{_TABLE_NAME}(?=[\s;(]|\Z)",
    re.IGNORECASE | re.DOTALL,
)
# The statements on a Delta table that only Spark can run. The other INSERT statements go to `_INSERT_RE`.
_SPARK_DELTA_RE = re.compile(
    rf"{_LEADING_COMMENTS}(?P<verb>MERGE\s+(?:WITH\s+SCHEMA\s+EVOLUTION\s+)?INTO|UPDATE|DELETE\s+FROM|TRUNCATE\s+TABLE"
    r"|INSERT\s+OVERWRITE(?:\s+TABLE)?|OPTIMIZE|VACUUM|ALTER\s+TABLE|DESC(?:RIBE)?\s+DETAIL"
    rf"|INSERT\s+INTO(?:\s+TABLE)?(?=\s+{_TABLE_NAME.replace('?P<table>', '?:')}\s+(?:BY\s+NAME|REPLACE)\b))"
    rf"\s+{_TABLE_NAME}(?=[\s;(]|\Z)",
    re.IGNORECASE | re.DOTALL,
)
_DROP_RE = re.compile(
    rf"{_LEADING_COMMENTS}DROP\s+(?P<kind>TABLE|SCHEMA|DATABASE)\s+(?:IF\s+EXISTS\s+)?{_TABLE_NAME}(?=[\s;]|\Z)",
    re.IGNORECASE | re.DOTALL,
)
_CREATE_SCHEMA_RE = re.compile(
    rf"{_LEADING_COMMENTS}CREATE\s+(?:SCHEMA|DATABASE)\s+(?P<exists>IF\s+NOT\s+EXISTS\s+)?{_TABLE_NAME}"
    r"(?:\s+COMMENT\s+'(?P<comment>(?:[^']|'')*)')?\s*;?\s*\Z",
    re.IGNORECASE | re.DOTALL,
)
_DROP_SCHEMA_RE = re.compile(
    rf"{_LEADING_COMMENTS}DROP\s+(?:SCHEMA|DATABASE)\s+(?:IF\s+EXISTS\s+)?{_TABLE_NAME}"
    r"(?:\s+(?P<mode>CASCADE|RESTRICT))?\s*;?\s*\Z",
    re.IGNORECASE | re.DOTALL,
)
_DROP_TABLE_RE = re.compile(
    rf"{_LEADING_COMMENTS}DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?{_TABLE_NAME}\s*;?\s*\Z", re.IGNORECASE | re.DOTALL
)

router = APIRouter(prefix="/api/2.0/sql", tags=["sql_statements"])

# In-memory statement results cache (keyed by statement_id). Insertion-ordered, which
# is what makes both the FIFO eviction below and the newest-first history listing work
# without a separate index.
_state: Dict[str, Any] = {
    "statements": {},
}

# `SUCCEEDED` in the Statement Execution API is `FINISHED` in query history. The two
# vocabularies are genuinely different in real Databricks, so the mapping is explicit
# rather than a passthrough.
_QUERY_STATUS_BY_STATE = {
    StatementState.PENDING.value: QueryStatus.QUEUED,
    StatementState.RUNNING.value: QueryStatus.RUNNING,
    StatementState.SUCCEEDED.value: QueryStatus.FINISHED,
    StatementState.FAILED.value: QueryStatus.FAILED,
    StatementState.CANCELED.value: QueryStatus.CANCELED,
    StatementState.CLOSED.value: QueryStatus.FINISHED,
}


def _record_statement(entry: Dict[str, Any]) -> None:
    """Store an executed statement, evicting the oldest entries over the cap."""
    statements: Dict[str, Any] = _state["statements"]
    statements[entry["id"]] = entry

    limit = max(1, settings.statement_cache_size)
    while len(statements) > limit:
        del statements[next(iter(statements))]


def _record_failure(
    statement_id: str,
    req: ExecuteStatementRequest,
    disposition: str,
    fmt: str,
    started_ms: int,
    error_code: Optional[str],
    message: Optional[str],
    state: StatementState = StatementState.FAILED,
) -> None:
    """Record a statement without a result, so that query history shows it too."""
    _record_statement(
        {
            "id": statement_id,
            "sql": req.statement,
            "warehouse_id": req.warehouse_id,
            "query_tags": req.query_tags,
            "status": state.value,
            "result": None,
            "raw_columns": [],
            "raw_column_types": [],
            "raw_rows": [],
            "row_count": 0,
            "disposition": disposition,
            "format": fmt,
            "error_code": error_code,
            "error_message": message,
            "created_at": started_ms,
            "started_at": started_ms,
            "ended_at": int(time.time() * 1000) if state is StatementState.FAILED else None,
        }
    )


def _format_value(val: Any) -> Any:
    """Format a DuckDB value for JSON serialization."""
    if val is None:
        return None
    if isinstance(val, float) and not math.isfinite(val):
        # JSON has no such numbers. Databricks sends the same words.
        return "NaN" if math.isnan(val) else "Infinity" if val > 0 else "-Infinity"
    if isinstance(val, int) and abs(val) > _MAX_EXACT_INTEGER:
        # JavaScript, and so the web UI, rounds a larger JSON number.
        return str(val)
    if isinstance(val, (str, int, float, bool)):
        return val
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    if isinstance(val, (dict, list)):  # STRUCT, MAP, ARRAY
        return json.dumps(val, default=_format_value, ensure_ascii=False)
    return str(val)


def _scan_quoted_token(sql: str, start: int, quote: str, backslash_escapes: bool = False) -> tuple[int, bool]:
    """Return the end and closed state of a single/double/backtick quoted token."""
    i = start + 1
    while i < len(sql):
        if backslash_escapes and sql[i] == "\\":
            i = min(i + 2, len(sql))
        elif sql[i] != quote:
            i += 1
        elif i + 1 < len(sql) and sql[i + 1] == quote:
            i += 2
        else:
            return i + 1, True
    return i, False


# DuckDB 1.5.6 normalizes these characters outside quoted tokens before lexing.
# Keep this distinct from Python's isspace() and from characters allowed in dollar tags.
# Source: https://github.com/duckdb/duckdb/blob/v1.5.6/src/parser/parser.cpp#L50-L98
_DUCKDB_UNICODE_SPACES = frozenset(
    "\u00a0\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u200b\u202f\u205f\u2060\u3000\ufeff"
)


def _is_duckdb_identifier_char(char: str) -> bool:
    """Match DuckDB's ASCII identifier characters and non-ASCII identifier bytes."""
    if char in _DUCKDB_UNICODE_SPACES:
        return False
    if not char.isascii():
        return True
    return char.isalnum() or char in "_$"


def _is_duckdb_space(char: str) -> bool:
    """Match whitespace DuckDB accepts directly or normalizes before lexing."""
    return char in " \t\f\r\n" or char in _DUCKDB_UNICODE_SPACES


def _skip_string_continuation_whitespace(sql: str, start: int) -> Optional[int]:
    """Return the next position after SQL whitespace/comments containing a newline."""
    i = start
    has_newline = False
    while i < len(sql):
        if _is_duckdb_space(sql[i]):
            has_newline = has_newline or sql[i] in "\r\n"
            i += 1
        elif sql.startswith("--", i):
            while i < len(sql) and sql[i] not in "\r\n":
                i += 1
        else:
            break
    return i if has_newline else None


def _dollar_quote_delimiter(sql: str, start: int) -> Optional[str]:
    """Return the dollar-string delimiter at `start`, if there is one.

    DuckDB permits non-ASCII characters, including symbols and combining marks,
    in dollar tags and unquoted identifiers. Python's word-character class omits some of
    those characters, so inspect them directly instead of using a regex.
    """
    if start and _is_duckdb_identifier_char(sql[start - 1]):
        return None

    end = sql.find("$", start + 1)
    if end == -1:
        return None

    tag = sql[start + 1 : end]
    if tag and (
        (tag[0].isascii() and not (tag[0].isalpha() or tag[0] == "_"))
        or any(char.isascii() and not (char.isalnum() or char == "_") for char in tag[1:])
    ):
        return None
    return sql[start : end + 1]


def _debacktick_identifiers(sql: str) -> str:
    """Convert backtick-quoted identifiers (Databricks/MySQL-style, e.g. the
    DDL generated by the Databricks Terraform provider) to DuckDB's standard
    double-quoted identifiers: DuckDB's parser rejects backticks outright.
    """
    if "`" not in sql:
        return sql

    # Quotes inside strings, already-quoted identifiers and comments are data, not
    # identifier delimiters. Consume those tokens whole before looking for backticks.
    parts = []
    i = 0
    while i < len(sql):
        start = i
        if sql.startswith("--", i):
            while i < len(sql) and sql[i] not in "\r\n":
                i += 1
        elif sql.startswith("/*", i):
            depth = 1
            i += 2
            while i < len(sql) and depth:
                if sql.startswith("/*", i):
                    depth += 1
                    i += 2
                elif sql.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
        elif sql[i] == "$" and (dollar_quote := _dollar_quote_delimiter(sql, i)):
            # Only the matching tag closes a dollar string; ordinary quotes,
            # comments and other dollar tags inside it are literal text.
            delimiter = dollar_quote
            end = sql.find(delimiter, i + len(delimiter))
            i = len(sql) if end == -1 else end + len(delimiter)
        elif sql[i] in "'\"`":
            quote = sql[i]
            start = i
            backslash_escapes = (
                quote == "'"
                and start > 0
                and sql[start - 1] in "eE"
                and (start == 1 or not _is_duckdb_identifier_char(sql[start - 2]))
            )
            i, closed = _scan_quoted_token(sql, i, quote, backslash_escapes)
            # DuckDB concatenates quoted string segments separated by a newline.
            # If an E-string starts the sequence, backslash escapes also apply to
            # the following plain segments, including across intervening comments.
            if quote == "'" and backslash_escapes and closed:
                while True:
                    continuation = _skip_string_continuation_whitespace(sql, i)
                    if continuation is None or continuation >= len(sql) or sql[continuation] != "'":
                        break

                    i, closed = _scan_quoted_token(sql, continuation, quote, backslash_escapes=True)
                    if not closed:
                        break
            if quote == "`" and closed:
                # Databricks escapes a backtick by doubling it; DuckDB instead
                # needs any embedded double quote doubled in the translated name.
                identifier = sql[start + 1 : i - 1].replace("``", "`").replace('"', '""')
                parts.append(f'"{identifier}"')
                continue
        else:
            i += 1
        parts.append(sql[start:i])
    return "".join(parts)


def _sql_token_spans(sql: str, include_comments: bool = False) -> List[tuple[Optional[str], int, int, str]]:
    """Return SQL token spans, skipping whitespace and comments.

    Quoted strings and identifiers are emitted as opaque tokens so punctuation or
    keywords inside them cannot be mistaken for syntax by the DDL compatibility pass.
    """
    tokens = []
    i = 0
    while i < len(sql):
        if _is_duckdb_space(sql[i]):
            i += 1
            continue
        if sql.startswith("--", i):
            start = i
            while i < len(sql) and sql[i] not in "\r\n":
                i += 1
            if include_comments:
                tokens.append((None, start, i, "comment"))
            continue
        if sql.startswith("/*", i):
            start = i
            depth = 1
            i += 2
            while i < len(sql) and depth:
                if sql.startswith("/*", i):
                    depth += 1
                    i += 2
                elif sql.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            if include_comments:
                tokens.append((None, start, i, "comment"))
            continue

        start = i
        if sql[i] == "$" and (delimiter := _dollar_quote_delimiter(sql, i)):
            end = sql.find(delimiter, i + len(delimiter))
            i = len(sql) if end == -1 else end + len(delimiter)
            tokens.append((None, start, i, "string"))
        elif sql[i] in "'\"`":
            quote = sql[i]
            backslash_escapes = (
                quote == "'"
                and start > 0
                and sql[start - 1] in "eE"
                and (start == 1 or not _is_duckdb_identifier_char(sql[start - 2]))
            )
            i, closed = _scan_quoted_token(sql, i, quote, backslash_escapes)
            # DuckDB concatenates quoted string segments separated by a newline.
            # If the first segment is an E-string, backslash escapes continue in
            # the following plain segments, including across comments.
            if quote == "'" and backslash_escapes and closed:
                while True:
                    continuation = _skip_string_continuation_whitespace(sql, i)
                    if continuation is None or continuation >= len(sql) or sql[continuation] != "'":
                        break
                    i, closed = _scan_quoted_token(sql, continuation, quote, backslash_escapes=True)
                    if not closed:
                        break
            kind = "identifier" if quote in ('"', "`") else "string"
            tokens.append((None, start, i, kind))
        elif _is_duckdb_identifier_char(sql[i]):
            i += 1
            while i < len(sql) and _is_duckdb_identifier_char(sql[i]):
                i += 1
            tokens.append((sql[start:i].upper(), start, i, "word"))
        else:
            i += 1
            tokens.append((sql[start:i], start, i, "punctuation"))
    return tokens


def _sql_without_comments(sql: str) -> str:
    """Replace SQL comments with whitespace without changing quoted text."""
    parts = []
    cursor = 0
    for _token, start, end, kind in _sql_token_spans(sql, include_comments=True):
        if kind != "comment":
            continue
        parts.append(sql[cursor:start])
        parts.append("".join("\n" if char == "\n" else "\r" if char == "\r" else " " for char in sql[start:end]))
        cursor = end
    parts.append(sql[cursor:])
    return "".join(parts)


def _strip_databricks_ddl_tail(statement: str) -> str:
    """Strip a real trailing `USING <format>` clause from one CREATE TABLE."""
    tokens = _sql_token_spans(statement)
    if len(tokens) < 4 or tokens[0][0] != "CREATE":
        return statement

    i = 1
    if i < len(tokens) and tokens[i][0] == "OR":
        i += 1
        if i >= len(tokens) or tokens[i][0] != "REPLACE":
            return statement
        i += 1
    if i < len(tokens) and tokens[i][0] in {"TEMP", "TEMPORARY"}:
        i += 1
    if i >= len(tokens) or tokens[i][0] != "TABLE":
        return statement

    # The first parenthesis after the table name opens its column list. Match its
    # closing parenthesis so function calls in CTAS queries cannot look like DDL.
    opening = next((j for j in range(i + 1, len(tokens)) if tokens[j][0] == "("), None)
    if opening is None:
        return statement
    # CTAS queries may contain function calls or subqueries followed by DuckDB
    # clauses such as `USING SAMPLE`; their parentheses are not a column list.
    if any(token[0] == "AS" for token in tokens[i + 1 : opening]):
        return statement
    depth = 0
    closing = None
    for j in range(opening, len(tokens)):
        if tokens[j][0] == "(":
            depth += 1
        elif tokens[j][0] == ")":
            depth -= 1
            if depth == 0:
                closing = j
                break
    if closing is None or closing + 2 >= len(tokens):
        return statement

    using, format_token = tokens[closing + 1], tokens[closing + 2]
    if using[0] != "USING" or format_token[3] != "word":
        return statement

    # External-table declarations must be registered before their format tail is
    # removed. If the classifier above cannot handle a valid variant (for example
    # CREATE OR REPLACE or a quoted name), leave LOCATION in place so DuckDB rejects
    # the unsupported statement instead of silently replacing a table without its data.
    if any(token[0] == "LOCATION" for token in tokens[closing + 3 :]):
        return statement

    return statement[: tokens[closing][2]]


def _strip_databricks_ddl_clauses(sql: str) -> str:
    """Drop Databricks-only table-format tails without changing other SQL.

    `USING DELTA ... LOCATION` is handled before this, by `_classify_create_external`.
    Only an actual `USING <format>` after a CREATE TABLE column list is stripped;
    matches inside comments, strings, CTAS queries, or later statements are ignored.
    """
    parts = []
    cursor = 0
    for token, start, end, kind in _sql_token_spans(sql):
        if kind == "punctuation" and token == ";":
            parts.append(_strip_databricks_ddl_tail(sql[cursor:start]))
            parts.append(sql[start:end])
            cursor = end
    parts.append(_strip_databricks_ddl_tail(sql[cursor:]))
    return "".join(parts)


# `CREATE TABLE cat.sch.tbl (cols) USING <format> [LOCATION '...'] [TBLPROPERTIES ...]`
_CREATE_USING_RE = re.compile(
    r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"(?P<name>[\w.\"`]+(?:\s*\.\s*[\w.\"`]+)*)\s*"
    r"(?:\((?P<columns>.*)\)\s*)?"
    r"USING\s+(?P<format>\w+)"
    r"(?P<tail>.*)\Z",
    re.IGNORECASE | re.DOTALL,
)
_LOCATION_RE = re.compile(r"\bLOCATION\s+'(?P<path>[^']+)'", re.IGNORECASE)


def _classify_create_external(sql: str):
    """If `sql` is `CREATE TABLE ... USING DELTA LOCATION '<path>'`, return the
    UC registration it implies: else None.

    This is the most Databricks-native way to create a table, and until now it was the
    one that silently did the wrong thing: the `USING`/`LOCATION` tail was regex-stripped
    along with everything after it, leaving a plain DuckDB table at no location that UC
    never heard of, and reporting success.
    """
    # Token spans omit comments while preserving quoted strings, so comments may
    # appear anywhere in the DDL without hiding an external-table declaration or
    # making words inside a LOCATION string look like SQL syntax.
    without_comments = _sql_without_comments(sql)
    match = _CREATE_USING_RE.match(without_comments.strip())
    if not match or match.group("format").upper() != "DELTA":
        return None

    location = _LOCATION_RE.search(match.group("tail"))
    if not location:
        # `USING DELTA` with no LOCATION is a managed table; DuckDB handles it once the
        # tail is stripped.
        return None

    if re.search(r"\bAS\s+(?:SELECT|WITH|\()", match.group("tail")[location.end() :], re.IGNORECASE):
        raise DatabricksError(
            "NOT_IMPLEMENTED", "MiniLake cannot fill a table at a LOCATION in the same statement. Use a Spark job"
        )
    return _name_parts(match.group("name")), _parse_ddl_columns(match.group("columns") or ""), location.group("path")


def _parse_ddl_columns(columns_sql: str) -> List[dict]:
    """Parse a DDL column list into `[{"name": ..., "type_text": ...}]`.

    Deliberately shallow: it splits on top-level commas and takes the first token as the
    name and the rest as the type, so `ARRAY<INT>` and `DECIMAL(10,2)` survive. Column
    constraints beyond the type are dropped: the Delta log is the real schema anyway.
    """
    from minilake.uc_types import _split_top_level

    columns = []
    for part in _split_top_level(columns_sql):
        name, _, type_text = part.strip().partition(" ")
        name = name.strip().strip('"').strip("`")
        type_text = type_text.strip()
        if not name or not type_text:
            raise DatabricksError("INVALID_REQUEST", f"Could not parse column definition '{part.strip()}'")
        # Drop trailing constraints: `id INT NOT NULL` -> `INT`.
        for marker in (" NOT NULL", " COMMENT ", " DEFAULT "):
            idx = type_text.upper().find(marker)
            if idx != -1:
                type_text = type_text[:idx].strip()
        columns.append({"name": name, "type_text": type_text})
    return columns


def _current_namespace(conn) -> tuple[str, str]:
    """The catalog and the schema that a short table name belongs to."""
    return conn.execute("SELECT current_catalog(), current_schema()").fetchone()


def _find_external_table(
    parts: List[str], namespace: Optional[tuple[str, str]]
) -> Optional[tuple[str, Dict[str, Any]]]:
    """The full name and the entry of an EXTERNAL table. Names ignore case, as in Unity Catalog."""
    from minilake.services import unity_catalog

    if len(parts) < 3:
        if namespace is None:
            return None
        parts = [*namespace[: 3 - len(parts)], *parts]
    registered = unity_catalog._state.get("external_tables", {})
    wanted = ".".join(parts)
    if wanted not in registered:
        wanted = next((name for name in registered if name.lower() == wanted.lower()), None)
    return (wanted, registered[wanted]) if wanted else None


def _rewrite_sql_for_duckdb(sql: str, conn=None) -> str:
    """Rewrite EXTERNAL table references to a scan of their files, such as `delta_scan('location')`.

    Native MANAGED tables use real, native `catalog.schema.table` addressing
    (each UC catalog is its own ATTACHed DuckDB database, see
    duckdb_pool.attach_catalog) and need no rewriting at all. Only EXTERNAL
    tables (real Delta or Parquet files written by e.g. a Spark/notebook session
    sharing the data volume, see unity_catalog.py's `external_tables`) are
    not real DuckDB tables and must be swapped for a scan, see external_tables.py.

    `conn` gives the default catalog and schema, for a name with one or two parts.
    """
    from minilake.services import unity_catalog

    if not unity_catalog._state.get("external_tables"):
        return sql
    namespace = _current_namespace(conn) if conn is not None else None

    # Tokenize executable SQL while skipping literals and comments. Quoted
    # identifiers stay as tokens so fully quoted table names still work, but
    # can never be mistaken for keywords such as FROM or JOIN.
    tokens = []
    i = 0
    while i < len(sql):
        if _is_duckdb_space(sql[i]):
            i += 1
        elif sql.startswith("--", i):
            while i < len(sql) and sql[i] not in "\r\n":
                i += 1
        elif sql.startswith("/*", i):
            depth = 1
            i += 2
            while i < len(sql) and depth:
                if sql.startswith("/*", i):
                    depth += 1
                    i += 2
                elif sql.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
        elif sql[i] == "'":
            start = i
            backslash_escapes = i > 0 and sql[i - 1] in "eE" and (i == 1 or not _is_duckdb_identifier_char(sql[i - 2]))
            i, closed = _scan_quoted_token(sql, i, "'", backslash_escapes)
            if backslash_escapes and closed:
                while True:
                    continuation = _skip_string_continuation_whitespace(sql, i)
                    if continuation is None or continuation >= len(sql) or sql[continuation] != "'":
                        break
                    i, closed = _scan_quoted_token(sql, continuation, "'", backslash_escapes=True)
                    if not closed:
                        break
            tokens.append((start, i, "literal", sql[start:i]))
        elif sql[i] == "$" and (dollar_quote := _dollar_quote_delimiter(sql, i)):
            start = i
            end = sql.find(dollar_quote, i + len(dollar_quote))
            i = len(sql) if end == -1 else end + len(dollar_quote)
            tokens.append((start, i, "literal", sql[start:i]))
        elif sql[i] in '"`':
            start = i
            quote = sql[i]
            i, closed = _scan_quoted_token(sql, i, quote)
            raw = sql[start + 1 : i - 1] if closed else sql[start + 1 : i]
            value = raw.replace(quote * 2, quote)
            tokens.append((start, i, "quoted_identifier", value))
        elif _is_duckdb_identifier_char(sql[i]):
            start = i
            while i < len(sql) and _is_duckdb_identifier_char(sql[i]):
                i += 1
            tokens.append((start, i, "word", sql[start:i]))
        else:
            tokens.append((i, i + 1, "symbol", sql[i]))
            i += 1

    def is_symbol(token_index, symbol):
        return token_index < len(tokens) and tokens[token_index][2:] == ("symbol", symbol)

    def is_word(token_index, *words):
        return (
            token_index < len(tokens) and tokens[token_index][2] == "word" and tokens[token_index][3].upper() in words
        )

    def name_at(token_index):
        """Return (parts, end-token-index) for a contiguous identifier with one to three parts."""
        parts = []
        cursor = token_index
        while cursor < len(tokens) and tokens[cursor][2] in ("word", "quoted_identifier"):
            parts.append(tokens[cursor][3])
            if not (is_symbol(cursor + 1, ".") and tokens[cursor][1] == tokens[cursor + 1][0]):
                return (parts, cursor) if len(parts) <= 3 else None
            if cursor + 2 >= len(tokens) or tokens[cursor + 1][1] != tokens[cursor + 2][0]:
                return None
            cursor += 2
        return None

    def is_cte(name):
        """True if `name AS (` or `name (columns) AS (` is somewhere in the statement."""
        for index, (_start, _end, kind, value) in enumerate(tokens):
            if kind not in ("word", "quoted_identifier") or value.lower() != name.lower():
                continue
            cursor = index + 1
            if is_symbol(cursor, "("):
                while cursor < len(tokens) and not is_symbol(cursor, ")"):
                    cursor += 1
                cursor += 1
            if is_word(cursor, "AS"):
                cursor += 1
                while is_word(cursor, "NOT", "MATERIALIZED"):
                    cursor += 1
                if is_symbol(cursor, "("):
                    return True
        return False

    def external_at(token_index):
        """Return (entry, end-token-index) if the name here is an EXTERNAL table."""
        name = name_at(token_index)
        if name is None or is_symbol(name[1] + 1, "("):
            return None
        external = _find_external_table(name[0], namespace)
        if external is None or (len(name[0]) == 1 and is_cte(name[0][0])):
            return None
        return external[1], name[1]

    def is_stored_query():
        """True for CREATE VIEW and CREATE MACRO, which keep the rewritten SQL."""
        head = []
        for _start, _end, kind, value in tokens if is_word(0, "CREATE") else []:
            if kind == "word" and value.upper() == "AS":
                break
            head.append(value.upper() if kind == "word" else None)
        return not {"VIEW", "MACRO", "FUNCTION"}.isdisjoint(head)

    def scan(table_entry, last_token_index):
        """The scan of the files. It gets the table name as alias if a column uses that name."""
        call = external_tables.scan_sql(table_entry, allow_empty=not is_stored_query())
        table = tokens[last_token_index][3]
        after = last_token_index + 1
        no_alias = after >= len(tokens) or tokens[after][2] == "symbol" or is_word(after, *after_relation)
        used = any(
            kind in ("word", "quoted_identifier")
            and value.lower() == table.lower()
            and is_symbol(index + 1, ".")
            and not is_symbol(index - 1, ".")
            for index, (_start, _end, kind, value) in enumerate(tokens)
        )
        return f'{call} AS "{table.replace(chr(34), chr(34) * 2)}"' if no_alias and used else call

    replacements = []
    scopes = [
        {
            "in_from": False,
            "expect_relation": False,
            "query_started": False,
            "allow_bare_from": True,
            "write_kind": None,
            "write_source_pending": False,
        }
    ]
    relation_modifiers = {"LATERAL", "ONLY"}
    clause_ends = {
        "EXCEPT",
        "FETCH",
        "GROUP",
        "HAVING",
        "INTERSECT",
        "LIMIT",
        "OFFSET",
        "ORDER",
        "QUALIFY",
        "RETURNING",
        "UNION",
        "VALUES",
        "WHERE",
        "WINDOW",
    }
    # A word after a table name that is not its alias.
    after_relation = clause_ends | {
        "ANTI",
        "ASOF",
        "CROSS",
        "FULL",
        "INNER",
        "JOIN",
        "LEFT",
        "NATURAL",
        "ON",
        "POSITIONAL",
        "RIGHT",
        "SELECT",
        "SEMI",
        "USING",
        "WHEN",
    }

    if is_word(0, "DESCRIBE", "DESC"):
        first = 2 if is_word(1, "TABLE") and not is_symbol(2, ".") else 1
        external = external_at(first)
        if external and all(is_symbol(index, ";") for index in range(external[1] + 1, len(tokens))):
            return f"DESCRIBE SELECT * FROM {external_tables.scan_sql(external[0])}"

    token_index = 0
    while token_index < len(tokens):
        start, _end, kind, value = tokens[token_index]
        scope = scopes[-1]

        if kind == "symbol" and value == "(":
            # Parentheses can wrap either a relation or a nested query.
            relation_group = scope["expect_relation"]
            next_token = tokens[token_index + 1] if token_index + 1 < len(tokens) else None
            from_first_query = bool(
                next_token and next_token[2] == "word" and next_token[3].upper() in {"FROM", "WITH"}
            )
            scope["expect_relation"] = False
            scopes.append(
                {
                    "in_from": relation_group,
                    "expect_relation": relation_group,
                    "query_started": False,
                    "allow_bare_from": from_first_query,
                    "write_kind": None,
                    "write_source_pending": False,
                }
            )
            token_index += 1
            continue
        if kind == "symbol" and value == ")":
            if len(scopes) > 1:
                scopes.pop()
                scopes[-1]["expect_relation"] = False
            token_index += 1
            continue
        if kind == "symbol" and value == ",":
            if scope["in_from"]:
                scope["expect_relation"] = True
            token_index += 1
            continue
        if kind == "symbol" and value == ";":
            scope.update(
                in_from=False,
                expect_relation=False,
                query_started=False,
                allow_bare_from=True,
                write_kind=None,
                write_source_pending=False,
            )
            token_index += 1
            continue

        # A qualified relation can start with a word that is also a clause
        # keyword, such as the catalog name `values`.
        if scope["expect_relation"] and kind in ("word", "quoted_identifier"):
            external = external_at(token_index)
            if external is not None:
                table_entry, last_token_index = external
                replacements.append((start, tokens[last_token_index][1], scan(table_entry, last_token_index)))
            else:
                name = name_at(token_index)
                last_token_index = name[1] if name and len(name[0]) == 3 else None
            if last_token_index is not None:
                token_index = last_token_index + 1
                scope["expect_relation"] = False
                continue

        if kind == "word":
            keyword = value.upper()
            is_qualified_part = token_index > 0 and tokens[token_index - 1][2:] == ("symbol", ".")
            previous_words = [
                token[3].upper() if token[2] == "word" else None
                for token in tokens[max(0, token_index - 3) : token_index]
            ]
            is_distinct_from = (
                keyword == "FROM"
                and len(previous_words) >= 2
                and previous_words[-1] == "DISTINCT"
                and previous_words[-2] in {"IS", "NOT"}
                and (previous_words[-2] != "NOT" or (len(previous_words) >= 3 and previous_words[-3] == "IS"))
            )

            if (
                not is_qualified_part
                and keyword in {"DELETE", "MERGE"}
                and scope["write_kind"] is None
                and not scope["query_started"]
                and not scope["in_from"]
            ):
                scope["write_kind"] = keyword
                scope["write_source_pending"] = True

            if not is_qualified_part and keyword == "SELECT":
                scope["query_started"] = True
                scope["allow_bare_from"] = False
                scope["in_from"] = False
                scope["expect_relation"] = False
                token_index += 1
                continue
            if not is_qualified_part and keyword in {"FROM", "JOIN"}:
                if keyword == "JOIN" or (not is_distinct_from and (scope["query_started"] or scope["allow_bare_from"])):
                    scope["in_from"] = True
                    scope["expect_relation"] = True
                token_index += 1
                continue
            if (
                not is_qualified_part
                and keyword in {"PIVOT", "PIVOT_WIDER", "UNPIVOT"}
                and not scope["query_started"]
                and (not scope["in_from"] or scope["expect_relation"])
            ):
                # These query forms can use a table as their direct input.
                scope["in_from"] = True
                scope["expect_relation"] = True
                scope["query_started"] = True
                scope["allow_bare_from"] = False
                token_index += 1
                continue
            if not is_qualified_part and keyword == "USING" and scope["write_source_pending"]:
                # DELETE and MERGE use USING to introduce a source relation.
                scope["in_from"] = True
                scope["expect_relation"] = True
                scope["write_source_pending"] = False
                token_index += 1
                continue
            if not is_qualified_part and keyword in {"ON", "USING"}:
                # These begin join/pivot conditions, but the surrounding FROM
                # list remains active so a following comma can add a relation.
                scope["expect_relation"] = False
                token_index += 1
                continue
            if not is_qualified_part and keyword in {"UNION", "INTERSECT", "EXCEPT"}:
                # The next operand begins a new query at the same nesting level.
                scope.update(in_from=False, expect_relation=False, query_started=False, allow_bare_from=True)
                token_index += 1
                continue
            if (
                not is_qualified_part
                and keyword == "VALUES"
                and (
                    (scope["in_from"] and not scope["expect_relation"])
                    or (not scope["query_started"] and not scope["in_from"])
                )
            ):
                # VALUES can be an identifier, or start a query operand.
                token_index += 1
                continue
            if not is_qualified_part and not is_distinct_from and keyword in clause_ends:
                scope["in_from"] = False
                scope["expect_relation"] = False
                scope["allow_bare_from"] = False
                token_index += 1
                continue
            if scope["expect_relation"] and keyword in relation_modifiers:
                token_index += 1
                continue

        if scope["expect_relation"] and kind in ("word", "quoted_identifier", "literal"):
            scope["expect_relation"] = False

        token_index += 1

    for start, end, replacement in reversed(replacements):
        sql = sql[:start] + replacement + sql[end:]

    logger.debug(f"Rewritten SQL: {sql}")
    return sql


def _name_parts(table: str) -> List[str]:
    """Split `catalog."my schema".table` into names without quotes."""
    parts = re.findall(_NAME_PART, table)
    return [p[1:-1].replace(p[0] * 2, p[0]) if p[0] in '"`' else p for p in parts]


def _classify_external_insert(sql: str, namespace: Optional[tuple[str, str]] = None):
    """The (entry of the table, match) of an INSERT into a registered EXTERNAL table, else None."""
    match = _INSERT_RE.match(sql)
    external = _find_external_table(_name_parts(match["table"]), namespace) if match else None
    if not external:
        return None
    return external[1], match


def _extract_error_summary(logs: str, limit: int = 3000) -> str:
    """Pull the most relevant slice of a failed job's logs: the Python
    traceback, if present (Spark's shutdown-hook noise otherwise dominates a
    plain tail truncation and hides the actual error)."""
    marker = "Traceback (most recent call last)"
    idx = logs.rfind(marker)
    if idx != -1:
        return logs[idx : idx + limit]
    return logs[-limit:]


def _ensure_delta_tree_writable(storage_location: str) -> None:
    """Recursively chmod an existing Delta table's directory tree to 0777.

    Whoever wrote the table's *existing* files (deltalake/delta-rs as root, a
    previous Spark run as uid 185, ...) may have created `_delta_log/` and
    friends with restrictive permissions. The container about to write here
    runs as its own arbitrary non-root UID (see config.py's
    `ensure_writable_dir`, which only covers directory creation time): this
    covers every later write too, since Delta commits create *new* files
    (`_delta_log/000...N.json`) each time.

    A table outside data_dir belongs to the user, and the job container cannot see it, so its
    permissions stay as they are.
    """
    import os

    root = Path(storage_location)
    if not root.exists() or not is_in_data_dir(root):
        return
    for dirpath, dirnames, filenames in os.walk(root):
        try:
            os.chmod(dirpath, 0o777)
        except OSError:
            pass
        for name in filenames:
            try:
                os.chmod(os.path.join(dirpath, name), 0o666)
            except OSError:
                pass


def _delta_config_lines() -> str:
    from minilake import docker_executor

    return "".join(f"    .config({k!r}, {v!r})\n" for k, v in docker_executor.DELTA_SPARK_CONF.items())


def _insert_payload(match: "re.Match") -> str:
    """The query of an INSERT, in a form that can stand inside parentheses."""
    payload = _sql_without_comments(match["payload"]).rstrip().rstrip(";")
    return re.sub(r"\ATABLE\b", "FROM", payload, flags=re.IGNORECASE)


def _insert_select(
    conn,
    payload: str,
    explicit_columns: Optional[str],
    target_schema: Optional[List[tuple[str, str]]],
    *,
    fill_missing: bool,
) -> str:
    """The query of an INSERT, with the column names and types of the table.

    `fill_missing` adds a NULL for each column that the INSERT does not name.
    """
    # Spark matches an INSERT by position: the columns of the list, or else of the table.
    source = _rewrite_sql_for_duckdb(payload, conn)
    if explicit_columns:
        col_names = [c.strip() for c in explicit_columns.split(",")]
    elif target_schema:
        col_names = [f'"{name}"' for name, _ in target_schema]
    elif payload.strip().upper().startswith("VALUES"):
        raise DatabricksError(
            "INVALID_REQUEST",
            "Cannot infer column names for INSERT INTO ... VALUES without an "
            "explicit column list: the Delta table has no existing data/schema "
            "to read yet. Either write the table's first version with Spark "
            "directly, or use INSERT INTO table (col1, col2) VALUES (...).",
        )
    else:
        return f"SELECT * FROM ({source})"

    given = len(conn.execute(f"DESCRIBE SELECT * FROM ({source})").fetchall())
    if given != len(col_names):
        raise DatabricksError("INVALID_REQUEST", f"INSERT has {given} values for {len(col_names)} columns")
    select_exprs = "*"
    if target_schema:
        # The name and the type of the table win: Delta compares both.
        by_name = {name.lower(): (name, sql_type) for name, sql_type in target_schema}
        targets = [by_name.get(c.strip('"').lower()) for c in col_names]
        if len(set(targets) - {None}) < len(targets) - targets.count(None):
            raise DatabricksError("INVALID_REQUEST", "INSERT names a column more than once")
        sources = list(zip(targets, col_names))
        if fill_missing and None not in targets:
            # Spark writes NULL into a column that the INSERT does not name.
            given_by = dict(sources)
            sources = [(column, given_by.get(column, "NULL")) for column in target_schema]
        select_exprs = ", ".join(f'CAST({c} AS {target[1]}) AS "{target[0]}"' if target else c for target, c in sources)
    return f"SELECT {select_exprs} FROM ({source}) AS t({', '.join(col_names)})"


async def _insert_into_parquet(
    table: Dict[str, Any],
    match: "re.Match",
    catalog: Optional[str] = None,
    schema_name: Optional[str] = None,
) -> tuple[List[str], List[List[Any]]]:
    """INSERT into an EXTERNAL Parquet table: DuckDB writes one new file into its folder."""
    folder = external_tables.parquet_insert_dir(table)
    async with _uc_session(catalog, schema_name) as conn:
        try:
            described = conn.execute(f"DESCRIBE SELECT * FROM {external_tables.scan_sql(table)}").fetchall()
            schema = [(row[0], row[1]) for row in described]
            if match["columns"]:
                known = {name.lower() for name, _ in schema}
                named = [c.strip().strip('"') for c in match["columns"].split(",")]
                if unknown := [name for name in named if name.lower() not in known]:
                    raise DatabricksError("INVALID_REQUEST", f"The table has no column '{unknown[0]}'")
            select = _insert_select(conn, _insert_payload(match), match["columns"], schema, fill_missing=True)
            count = external_tables.write_parquet(conn, folder, select)
        except DatabricksError:
            raise
        except Exception as e:
            raise DatabricksError("INVALID_REQUEST", f"Parquet INSERT failed: {e}") from e
    return ["num_affected_rows"], [[count]]


async def _insert_into_delta(
    storage_location: str,
    match: "re.Match",
    catalog: Optional[str] = None,
    schema_name: Optional[str] = None,
) -> tuple[List[str], List[List[Any]]]:
    """Append to an EXTERNAL Delta table. DuckDB runs the query, and delta-rs or a Spark job writes
    the rows, see `delta_writer.py`: DuckDB's delta extension can't write."""
    from minilake import docker_executor

    _ensure_delta_tree_writable(storage_location)

    scratch_dir = settings.data_dir / "scratch"
    scratch_dir.mkdir(parents=True, exist_ok=True)
    run_id = uuid.uuid4().hex[:8]

    payload = _insert_payload(match)
    pool = get_duckdb_pool()
    if not pool:
        raise DatabricksError("INVALID_STATE", "DuckDB pool not initialized", status_code=500)

    # Note: filenames must NOT start with `_` (or `.`): Spark's Hadoop-based
    # file listing treats leading-underscore files as hidden (the same
    # convention as `_SUCCESS` markers) and silently excludes them, which
    # surfaces as a confusing "UNABLE_TO_INFER_SCHEMA" error, not a clear
    # "file not found".
    tmp_table = f"delta_write_{run_id}"
    native = delta_writer.is_available()
    if native and (reason := delta_writer.unsupported_reason(storage_location)):
        logger.info(f"Delta INSERT runs as a Spark job: {reason}")
        native = False
    parquet_path = scratch_dir / f"{tmp_table}.parquet"
    conn = await pool.get_uc_connection()
    async with await pool.get_uc_lock():
        previous = await _apply_default_namespace(conn, catalog, schema_name)
        try:
            try:
                # Read the existing Delta table's real schema (name + type) via
                # delta_scan (read-only, fine for inspection) so the appended
                # data's types are CAST to match exactly: DuckDB's literal type
                # inference (e.g. a bare integer -> INTEGER) commonly doesn't
                # match the real table's type (e.g. pandas/Spark int64 -> BIGINT),
                # and Delta's writer rejects mismatched types rather than
                # silently truncating. A first-ever write (no existing data) has
                # no schema to conform to, so falls back to no casting.
                try:
                    schema_rows = conn.execute(
                        f"DESCRIBE SELECT * FROM delta_scan({_sql_string(storage_location)})"
                    ).fetchall()
                    target_schema = [(row[0], row[1]) for row in schema_rows]
                except Exception:
                    target_schema = None

                select = _insert_select(conn, payload, match["columns"], target_schema, fill_missing=native)
                conn.execute(f"CREATE TEMP TABLE {tmp_table} AS {select}")
                row_count = conn.execute(f"SELECT COUNT(*) FROM {tmp_table}").fetchone()[0]
                if native:
                    rows = conn.execute(f"FROM {tmp_table}").fetch_record_batch(_CHUNK_SIZE)
                    # Not in a thread: a cancelled request would release the connection too early.
                    delta_writer.append(storage_location, rows, run_id)
                else:
                    conn.execute(f"COPY {tmp_table} TO {_sql_string(parquet_path)} (FORMAT PARQUET)")
            except DatabricksError:
                raise
            except Exception as e:
                raise DatabricksError("INVALID_REQUEST", f"Failed to prepare INSERT data: {e}")
            finally:
                conn.execute(f"DROP TABLE IF EXISTS {tmp_table}")
        finally:
            _restore_default_namespace(conn, previous)

    if native:
        # The new files belong to this process, and a Spark job has to write next to them.
        _ensure_delta_tree_writable(storage_location)
        return ["num_affected_rows"], [[row_count]]

    script = (
        "from pyspark.sql import SparkSession\n"
        "spark = (\n"
        '    SparkSession.builder.appName("minilake-delta-insert")\n'
        f"{_delta_config_lines()}"
        "    .getOrCreate()\n"
        ")\n"
        f"df = spark.read.parquet({str(parquet_path)!r})\n"
        f'df.write.format("delta").mode("append").save({storage_location!r})\n'
        "spark.stop()\n"
    )
    script_path = scratch_dir / f"{tmp_table}.py"
    script_path.write_text(script)
    try:
        result = await docker_executor.run_python_task(
            str(script_path),
            packages=[docker_executor.DEFAULT_DELTA_PACKAGE],
            timeout_seconds=300,
        )
    finally:
        script_path.unlink(missing_ok=True)
        parquet_path.unlink(missing_ok=True)

    if result.exit_code != 0:
        raise DatabricksError(
            "INVALID_REQUEST", f"Delta INSERT failed: {result.error or _extract_error_summary(result.logs)}"
        )
    return ["num_affected_rows"], [[row_count]]


async def _run_on_delta(
    sql: str, match: "re.Match", catalog: Optional[str], schema_name: Optional[str]
) -> tuple[List[str], List[List[Any]]]:
    """Let Spark run a statement on an EXTERNAL Delta table, such as MERGE, UPDATE or OPTIMIZE.

    Spark gets the text of the user, with files in place of the names. It cannot see a table of
    DuckDB, so such a table goes to Spark as a Parquet file.
    """
    run_id, exported = uuid.uuid4().hex[:8], []
    folder = settings.data_dir / "scratch"
    folder.mkdir(parents=True, exist_ok=True)
    verb = " ".join(match["verb"].upper().split())

    async with _uc_session(catalog, schema_name) as conn:
        namespace = _current_namespace(conn)

        def files_of(name: str) -> str:
            parts = _name_parts(name)
            if len(parts) == 2 and parts[0].lower() in ("delta", "parquet") and "/" in parts[1]:
                return name
            external = _find_external_table(parts, namespace)
            if external and not external_tables.is_parquet(external[1]):
                location = external[1]["storage_location"]
                return "delta.`" + location.replace("`", "``") + "`"
            path = folder / f"delta_{run_id}_{len(exported)}.parquet"
            exported.append(path)
            query = _rewrite_sql_for_duckdb("SELECT * FROM " + ".".join(map(external_tables._quoted, parts)), conn)
            conn.execute(f"COPY ({query}) TO {_sql_string(path)} (FORMAT PARQUET)")
            return "parquet.`" + str(path).replace("`", "``") + "`"

        try:
            target = files_of(match["table"])
            if verb.split()[0] in ("MERGE", "INSERT", "UPDATE", "DELETE"):
                statement = delta_sql.with_files(sql, files_of)
            else:
                # The open source Delta has no TRUNCATE. It is a DELETE of all rows.
                start = match.start("verb") if verb == "TRUNCATE TABLE" else match.start("table")
                new = f"DELETE FROM {target}" if verb == "TRUNCATE TABLE" else target
                statement = sql[:start] + new + sql[match.end("table") :]
        except Exception as e:
            for path in exported:
                path.unlink(missing_ok=True)
            if isinstance(e, DatabricksError):
                raise
            raise DatabricksError("INVALID_REQUEST", f"Failed to prepare the data for {verb}: {e}") from e
        location = _find_external_table(_name_parts(match["table"]), namespace)[1]["storage_location"]
    _ensure_delta_tree_writable(location)
    try:
        return await _run_delta_statement(statement.rstrip().rstrip(";"), verb)
    finally:
        for path in exported:
            path.unlink(missing_ok=True)


_SPARK_RESULT = "MINILAKE_RESULT "


async def _run_delta_statement(statement: str, kind: str) -> tuple[List[str], List[List[Any]]]:
    """Run one statement on a Delta table in a Spark container. Returns its columns and rows."""
    from minilake import docker_executor

    script = (
        "import json\n"
        "from pyspark.sql import SparkSession\n"
        "spark = (\n"
        f'    SparkSession.builder.appName("minilake-delta-{kind.lower()}")\n'
        f"{_delta_config_lines()}"
        # VACUUM lists the files in this number of tasks. The default is 10000, which takes 20 seconds on one machine.
        "    .config('spark.sql.sources.parallelPartitionDiscovery.parallelism', '8')\n"
        "    .getOrCreate()\n"
        ")\n"
        f"result = spark.sql({statement!r})\n"
        "rows = result.collect() if result.columns else []\n"
        f"print({_SPARK_RESULT!r} + json.dumps([result.columns, rows], default=str))\n"
        "spark.stop()\n"
    )
    folder = settings.data_dir / "scratch"
    folder.mkdir(parents=True, exist_ok=True)
    script_path = folder / f"delta_write_{uuid.uuid4().hex[:8]}.py"
    script_path.write_text(script)
    try:
        result = await docker_executor.run_python_task(
            str(script_path),
            packages=[docker_executor.DEFAULT_DELTA_PACKAGE],
            timeout_seconds=300,
        )
    finally:
        script_path.unlink(missing_ok=True)

    if result.exit_code != 0:
        raise DatabricksError(
            "INVALID_REQUEST", f"Delta {kind.upper()} failed: {result.error or _extract_error_summary(result.logs)}"
        )
    for line in reversed(result.logs.splitlines()):
        if _SPARK_RESULT in line:
            columns, rows = json.loads(line.split(_SPARK_RESULT, 1)[1])
            return columns, rows
    return [], []


async def _restore_delta(table: delta_sql.Table, version: int) -> tuple[List[str], List[List[Any]]]:
    """`RESTORE`: a new commit that has the files of an old version. Returns the numbers that Databricks gives."""
    _ensure_delta_tree_writable(table.location)
    if delta_writer.is_available() and not delta_writer.unsupported_reason(table.location):
        numbers = await asyncio.to_thread(delta_writer.restore, table.location, version)
        _ensure_delta_tree_writable(table.location)
    else:
        path = table.location.replace("`", "``")
        await _run_delta_statement(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF {version}", "restore")
        numbers = next(delta_log.commits(table.folder)).info.get("operationMetrics", {})
    return list(delta_sql.RESTORE_COLUMNS), [[int(numbers.get(key, 0)) for key in delta_sql.RESTORE_COLUMNS.values()]]


@contextlib.asynccontextmanager
async def _uc_session(catalog: Optional[str], schema_name: Optional[str]) -> AsyncIterator[Any]:
    """The shared Unity Catalog connection, locked, with the default namespace of one statement.

    Every warehouse shares this connection. The lock runs one statement at a time, so the
    namespace can change here and go back afterwards.
    """
    pool = get_duckdb_pool()
    if not pool:
        raise DatabricksError("INVALID_STATE", "DuckDB pool not initialized", status_code=500)
    try:
        conn = await pool.get_uc_connection()
        lock = await pool.get_uc_lock()
    except Exception as e:
        raise DatabricksError("INVALID_REQUEST", f"Failed to get UC connection: {e}") from e
    async with lock:
        # A statement blocks the server until it ends. Between two statements of a job, the
        # server answers the other requests, for example the one that cancels the job.
        await asyncio.sleep(0)
        previous = await _apply_default_namespace(conn, catalog, schema_name)
        try:
            yield conn
        finally:
            _restore_default_namespace(conn, previous)


async def _apply_default_namespace(conn, catalog: Optional[str], schema_name: Optional[str]):
    """Point the connection at `catalog[.schema]`, returning what to restore afterwards."""
    if catalog is None and schema_name is None:
        return None

    if catalog == "":
        raise DatabricksError("INVALID_PARAMETER_VALUE", "Catalog cannot be empty")
    if schema_name == "":
        raise DatabricksError("INVALID_PARAMETER_VALUE", "Schema cannot be empty")

    if catalog:
        from minilake.services import unity_catalog

        # DuckDB accepts `USE <name>` when the name is a schema in the current
        # catalog, even if it is not a catalog. Check the UC registry first so a
        # catalog-only request cannot silently select a same-named schema.
        known = {"unity_catalog", *(name.lower() for name in unity_catalog._state["catalogs"])}
        if catalog.lower() not in known:
            raise DatabricksError("INVALID_PARAMETER_VALUE", f"Catalog '{catalog}' does not exist")

    current = conn.execute("SELECT current_catalog(), current_schema()").fetchone()
    target_catalog = catalog if catalog is not None else current[0]
    # A catalog-only request keeps DuckDB's established `main` schema default,
    # but names it explicitly so DuckDB cannot mistake the catalog for a schema
    # in the connection's previous catalog.
    target_schema = schema_name if schema_name is not None else ("main" if catalog is not None else current[1])
    target = f'"{target_catalog}"."{target_schema}"'
    try:
        conn.execute(f"USE {target}")
    except Exception as e:
        logger.warning(f"Could not set default namespace {catalog}.{schema_name}: {e}")
        _restore_default_namespace(conn, current)
        raise DatabricksError(
            "INVALID_PARAMETER_VALUE", f"Could not set default namespace {catalog}.{schema_name}: {e}"
        ) from e
    return current


def _restore_default_namespace(conn, previous) -> None:
    if not previous:
        return
    try:
        conn.execute(f'USE "{previous[0]}"."{previous[1]}"')
    except Exception as e:
        logger.warning(f"Could not restore default namespace: {e}")


async def _register_external_delta(
    parts: List[str], columns: List[dict], storage_location: str
) -> tuple[List[str], List[List[Any]]]:
    """Register `CREATE TABLE ... USING DELTA LOCATION` as an EXTERNAL UC table."""
    from minilake.models.unity_catalog import ColumnInfo, CreateTableRequest
    from minilake.services import unity_catalog

    catalog_name, schema_name, table_name = parts
    await unity_catalog.create_table(
        CreateTableRequest(
            name=table_name,
            catalog_name=catalog_name,
            schema_name=schema_name,
            table_type="EXTERNAL",
            data_source_format="DELTA",
            storage_location=storage_location,
            columns=[ColumnInfo(**c) for c in columns],
        )
    )
    return [], []


async def _execute_sql_real(
    warehouse_id: str,
    sql: str,
    catalog: Optional[str] = None,
    schema_name: Optional[str] = None,
) -> tuple[List[str], List[List[Any]]]:
    """Execute SQL against DuckDB and return (column_names, rows).

    Kept as a two-tuple wrapper around `_execute_sql_real_typed` because
    `services/jobs.py` calls it and has no use for the types.
    """
    columns, _types, rows, _arrow_table, _truncated = await _execute_sql_real_typed(
        warehouse_id, sql, catalog, schema_name
    )
    return columns, rows


def _fetch_rows(result, row_limit: Optional[int]) -> tuple[List[tuple], bool]:
    """Read at most `row_limit` rows. The second value tells if DuckDB has more rows."""
    if row_limit is None:
        return result.fetchall(), False
    # DuckDB streams a result, so the rows after the limit are never computed or converted.
    rows = result.fetchmany(row_limit + 1)
    return rows[:row_limit], len(rows) > row_limit


def _fetch_arrow(result, row_limit: Optional[int]) -> tuple[Any, bool]:
    """Same as `_fetch_rows`, as an Arrow table."""
    if row_limit is None:
        return result.fetch_arrow_table(), False

    import pyarrow as pa

    wanted = row_limit + 1
    reader = result.fetch_record_batch(min(max(wanted, _MIN_ARROW_BATCH_ROWS), _CHUNK_SIZE))
    batches, count = [], 0
    for batch in reader:
        batches.append(batch)
        count += batch.num_rows
        if count >= wanted:
            break
    table = pa.Table.from_batches(batches, reader.schema)
    return table.slice(0, row_limit), count > row_limit


def _translate_databricks_sql(conn, sql: str) -> Optional[List[str]]:
    """Translate Databricks SQL for DuckDB, or return None if the statement runs as it is."""

    def column_types(table: str) -> Dict[str, str]:
        try:
            rows = conn.execute(_rewrite_sql_for_duckdb(f"DESCRIBE SELECT * FROM {table}", conn)).fetchall()
        except Exception:
            # The table does not exist. The statement itself gives the error message.
            return {}
        return {row[0]: row[1] for row in rows}

    from minilake import sql_dialect  # loads sqlglot, see duckdb_pool.py

    return sql_dialect.translate(sql, column_types)


async def _translate_insert(sql: str, catalog: Optional[str], schema_name: Optional[str]) -> str:
    async with _uc_session(catalog, schema_name) as conn:
        try:
            statements = _translate_databricks_sql(conn, sql)
        except ValueError as e:
            raise DatabricksError("INVALID_REQUEST", str(e))
    return statements[-1] if statements else sql


_PARAMETER_TYPE_RE = re.compile(r"[A-Za-z_]+(\s*\(\s*\d+\s*(,\s*\d+\s*)?\))?")


def _parameter_literal(parameter: Dict[str, Any]) -> str:
    """The SQL of one parameter value: a literal, with a cast when the parameter has a type."""
    value, type_name = parameter.get("value"), parameter.get("type") or "STRING"
    if not _PARAMETER_TYPE_RE.fullmatch(type_name.strip()):
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"Parameter '{parameter['name']}' has type '{type_name}'")
    if value is None:
        return f"CAST(NULL AS {type_name})"
    text = external_tables.dialect_string(str(value))
    return text if type_name.upper() == "STRING" else f"CAST({text} AS {type_name})"


def bind_parameters(sql: str, parameters: List[Dict[str, Any]]) -> str:
    """Put values in place of the `:name` markers, as literals and never as SQL text.

    `IDENTIFIER(:name)` becomes the quoted name. `column:field` and `value::type` are not markers.
    """
    if not parameters:
        return sql
    values = {p["name"]: p for p in parameters}
    tokens = _sql_token_spans(sql)
    parts, done = [], 0
    for index, (token, start, _end, _kind) in enumerate(tokens[:-1]):
        _name, name_start, name_end, kind = tokens[index + 1]
        before = sql[start - 1] if start else " "
        if token != ":" or kind != "word" or name_start != start + 1 or sql[name_start].isdigit():
            continue
        if before in ":)]'\"`" or _is_duckdb_identifier_char(before):
            continue
        name = sql[name_start:name_end]
        if name not in values:
            raise DatabricksError(
                "INVALID_PARAMETER_VALUE", f"[UNBOUND_SQL_PARAMETER] The parameter '{name}' has no value"
            )
        around = [t[0] for t in (*tokens[max(0, index - 2) : index], *tokens[index + 2 : index + 3])]
        if around == ["IDENTIFIER", "(", ")"]:
            start, name_end = tokens[index - 2][1], tokens[index + 2][2]
            names = str(values[name].get("value") or "").replace("`", "").split(".")
            literal = ".".join(f"`{part}`" for part in names)
        else:
            literal = _parameter_literal(values[name])
        parts += [sql[done:start], literal]
        done = name_end
    return "".join([*parts, sql[done:]])


_CREATE_VIEW_RE = re.compile(r"\s*CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\b", re.IGNORECASE)


async def create_native_view(sql: str, catalog: str, schema_name: str) -> None:
    """Make a view of Spark in DuckDB. The SQL is always Databricks SQL, whatever the setting is."""
    async with _uc_session(catalog, schema_name) as conn:
        try:
            for statement in _translate_databricks_sql(conn, sql) or [sql]:
                conn.execute(_rewrite_sql_for_duckdb(statement, conn))
        except Exception as e:
            raise DatabricksError("INVALID_REQUEST", str(e)) from e


def _register_view(databricks_sql: str, catalog: str, schema_name: str) -> None:
    """After a CREATE VIEW: keep its query for Spark."""
    import sqlglot
    from sqlglot import exp

    from minilake.services import unity_catalog

    try:
        tree = sqlglot.parse_one(databricks_sql, read="databricks")
    except sqlglot.errors.SqlglotError:
        return
    table = tree.find(exp.Table)
    if not isinstance(tree, exp.Create) or tree.expression is None or table is None:
        return
    name = [part.name for part in table.parts]
    query = tree.expression.sql(dialect="databricks")
    if isinstance(tree.this, exp.Schema) and tree.this.expressions:  # CREATE VIEW v (a, b)
        names = ", ".join(exp.to_identifier(c.name, quoted=True).sql("databricks") for c in tree.this.expressions)
        query = f"SELECT * FROM ({query}) AS `view`({names})"
    unity_catalog.register_sql_view(name, query, catalog, schema_name, keep_existing=bool(tree.args.get("exists")))


_READ_KAFKA_RE = re.compile(r"\bread_kafka\s*\(", re.IGNORECASE)
_NAMED_OPTION_RE = re.compile(r"\s*`?([\w.]+)`?\s*=>\s*'((?:[^']|'')*)'\s*(?:,|\Z)")


async def _read_kafka(sql: str) -> tuple[str, Dict[str, Any]]:
    """Replace each `read_kafka(...)` with a table that has its messages. Returns the SQL and the tables."""
    from minilake.services import kafka

    tokens = _sql_token_spans(sql)
    words = [sql[start:end] for _, start, end, _ in tokens]
    changed: List[str] = []
    position, tables = 0, {}
    for i, word in enumerate(words):
        following = words[i + 1] if i + 1 < len(words) else ""
        if word.lower() == "offset" and not re.match(r"[\d:?(]", following):
            # Here it is a column of Kafka, and not the clause after LIMIT. DuckDB reserves the word.
            changed += [sql[position : tokens[i][1]], f"`{word}`"]
            position = tokens[i][2]
        if word.lower() != "read_kafka" or words[i + 1 : i + 2] != ["("] or ")" not in words[i:]:
            continue
        close = words.index(")", i)
        text = sql[tokens[i + 1][2] : tokens[close][1]]
        options = {option[1]: option[2].replace("''", "'") for option in _NAMED_OPTION_RE.finditer(text)}
        if len(options) != text.count("=>"):
            raise DatabricksError("INVALID_PARAMETER_VALUE", "Write each option of read_kafka as name => 'value'")
        name = f"__kafka_{uuid.uuid4().hex[:8]}"
        tables[name] = await kafka.read_as_table(options)
        # `STREAM read_kafka(...)` is for a pipeline. A statement reads what is there now.
        start = tokens[i - 1][1] if i and words[i - 1].upper() == "STREAM" else tokens[i][1]
        changed += [sql[position:start], name]
        position = tokens[close][2]
    return "".join([*changed, sql[position:]]), tables


def _delta_finder(conn) -> Callable[[str], delta_sql.Table]:
    namespace = _current_namespace(conn)

    def find(name: str) -> delta_sql.Table:
        parts = _name_parts(name)
        external = _find_external_table(parts, namespace)
        return delta_sql.find_table(name, parts, external[1] if external else None)

    return find


def _time_reader(conn) -> Callable[[str], datetime]:
    """What turns the expression after `TIMESTAMP AS OF` into a time."""

    def moment(expression: str) -> datetime:
        query = f"SELECT CAST({expression} AS TIMESTAMP)"
        try:
            if settings.sql_dialect == "databricks":
                query = (_translate_databricks_sql(conn, query) or [query])[-1]
            value = conn.execute(query).fetchone()[0]
        except Exception as e:
            raise DatabricksError("INVALID_PARAMETER_VALUE", f"{expression} is not a time: {e}") from e
        if value is None:
            raise DatabricksError("INVALID_PARAMETER_VALUE", f"{expression} is NULL, and not a time")
        return value

    return moment


async def _execute_sql_real_typed(
    warehouse_id: str,
    sql: str,
    catalog: Optional[str] = None,
    schema_name: Optional[str] = None,
    include_arrow: bool = False,
    row_limit: Optional[int] = None,
) -> tuple[List[str], List[Optional[str]], List[List[Any]], Optional[Any], bool]:
    """Run a statement as `_execute_statement_text` does, and then keep its lineage."""
    from minilake.services import lineage

    answer = await _execute_statement_text(warehouse_id, sql, catalog, schema_name, include_arrow, row_limit)
    await lineage.after_statement(sql, catalog, schema_name)
    return answer


async def _execute_statement_text(
    warehouse_id: str,
    sql: str,
    catalog: Optional[str],
    schema_name: Optional[str],
    include_arrow: bool,
    row_limit: Optional[int],
) -> tuple[List[str], List[Optional[str]], List[List[Any]], Optional[Any], bool]:
    """Execute SQL against DuckDB and return columns, types, rows, optional Arrow data, and
    whether `row_limit` cut the result.

    Uses UC connection (shared) instead of warehouse-specific connection,
    so that Unity Catalog tables are accessible to all warehouses.
    """
    from minilake.services import lineage

    if copy_into.is_copy_into(text := _sql_without_comments(sql)):
        return await _copy_into(warehouse_id, copy_into.parse(text, _sql_token_spans(text)), catalog, schema_name)
    tables: Dict[str, Any] = {}
    if lineage.MAYBE_SYSTEM_TABLE.search(sql):
        sql = await lineage.replace_system_tables(sql, _sql_token_spans(sql), tables)
    if _READ_KAFKA_RE.search(sql):
        sql, messages = await _read_kafka(sql)
        tables |= messages
    if delta_sql.is_about_versions(text):
        async with _uc_session(catalog, schema_name) as conn:
            find, moment = _delta_finder(conn), _time_reader(conn)
            restored = delta_sql.restore(text, find, moment)
            history = delta_sql.history(text, find)
            if history is not None:
                name = f"__history_{uuid.uuid4().hex[:8]}"
                tables[name] = delta_log.history_table(history)
                sql = f"SELECT * FROM {name}"
            elif restored is None:
                sql = delta_sql.time_travel(sql, _sql_token_spans(sql), find, moment)
        if restored is not None:
            columns, rows = await _restore_delta(*restored)
            return columns, ["BIGINT"] * len(columns), rows, None, False
    if sql_files.MAYBE_READ_FILES.search(text):
        if _CREATE_VIEW_RE.match(text):
            raise DatabricksError("NOT_IMPLEMENTED", "MiniLake keeps no view on read_files. Create a table from it")
        async with _uc_session(catalog, schema_name) as conn:
            sql = sql_files.replace_calls(sql, _sql_token_spans(sql), lambda call: _files_table(conn, call, tables))
    async with _temporary_tables(tables):
        return await _execute_prepared_sql(warehouse_id, sql, catalog, schema_name, include_arrow, row_limit)


def _files_table(conn, call: sql_files.Call, tables: Dict[str, Any]) -> str:
    options = {name.lower(): value for name, value in call.options.items()}
    files = sql_files.find_files(call.path, options.get("filenamepattern", options.get("pathglobfilter")))
    name = f"__files_{uuid.uuid4().hex[:8]}"
    tables[name] = _read(sql_files.query, conn, files, None, options, metadata=call.wants_metadata, is_copy=False)
    return name


def _read(function: Callable[..., Any], *arguments: Any, **options: Any) -> Any:
    """Run something that looks into files of the user, with a clear error if DuckDB cannot read them."""
    try:
        return function(*arguments, **options)
    except DatabricksError:
        raise
    except Exception as e:
        raise DatabricksError("INVALID_REQUEST", f"MiniLake cannot read the files: {e}") from e


async def _copy_into(
    warehouse_id: str, copy: copy_into.Statement, catalog: Optional[str], schema_name: Optional[str]
) -> tuple[List[str], List[Optional[str]], List[List[Any]], Optional[Any], bool]:
    from minilake.services import unity_catalog

    files = sql_files.find_files(copy.path, copy.pattern, copy.names)
    async with _uc_session(catalog, schema_name) as conn:
        namespace = _current_namespace(conn)
        parts = _name_parts(copy.target)
        key = ".".join([*namespace[: 3 - len(parts)], *parts]).lower()
        target = _describe(conn, f"SELECT * FROM {copy.target}")
        loaded = set(unity_catalog._state["copied_files"].get(key, []))
        if not copy.force and not copy.validate:
            files = {path: shown for path, shown in files.items() if shown not in loaded}
        if not files:
            return copy_into.RESULT_COLUMNS, ["BIGINT"] * 3, [[0, 0, 0]], None, False
        options = dict(copy.format_options)
        wants_metadata = copy.select is not None and "_metadata" in "".join(copy.select).lower()
        rows = _read(sql_files.query, conn, files, copy.file_format, options, metadata=wants_metadata, is_copy=True)
    name = f"__files_{uuid.uuid4().hex[:8]}"

    async def run(statement: str) -> List[List[Any]]:
        return (await _execute_prepared_sql(warehouse_id, statement, catalog, schema_name, False, None))[2]

    async with _temporary_tables({name: rows}):
        source = f"(SELECT * FROM {name})"
        if copy.select:
            # The path stands in the FROM of the user. The name of the view takes its place.
            text = "".join([copy.select[0], name, copy.select[1]])
            source = f"({sql_files.hide_metadata(text, _sql_token_spans(text), name) if wants_metadata else text})"
        async with _uc_session(catalog, schema_name) as conn:
            found = _describe(conn, f"SELECT * FROM {source}")
            pairs, new = copy_into.match_columns(copy, list(target), list(found))
        if new and not copy.validate:
            for_spark = settings.sql_dialect == "databricks" or _find_external_table(parts, namespace) is not None
            for column in new:
                definition = copy_into.column_definition(column, found[column], for_spark)
                await run(f"ALTER TABLE {copy.target} ADD COLUMN {definition}")
        if copy.validate:
            limit = "" if copy.preview_rows is None else f" LIMIT {copy.preview_rows}"
            return await _execute_prepared_sql(
                warehouse_id, f"SELECT * FROM {source}{limit}", catalog, schema_name, False, None
            )

        columns = ", ".join(_dialect_name(column) for column, _ in pairs)
        values = ", ".join(_dialect_name(column) for _, column in pairs)
        count = int((await run(f"SELECT count(*) FROM {source}"))[0][0])
        await run(f"INSERT INTO {copy.target} ({columns}) SELECT {values} FROM {source}")
    unity_catalog._state["copied_files"][key] = sorted(loaded | set(files.values()))
    return copy_into.RESULT_COLUMNS, ["BIGINT"] * 3, [[count, count, 0]], None, False


def _dialect_name(name: str) -> str:
    if settings.sql_dialect == "databricks":
        return "`" + name.replace("`", "``") + "`"
    return '"' + name.replace('"', '""') + '"'


def _describe(conn, query: str) -> Dict[str, str]:
    """The columns of a query in the dialect of the user, with their DuckDB types."""
    try:
        if settings.sql_dialect == "databricks":
            query = (_translate_databricks_sql(conn, query) or [query])[-1]
        query = _rewrite_sql_for_duckdb(_debacktick_identifiers(query), conn)
        return {name: str(kind) for name, kind, *_ in conn.execute(f"SELECT * FROM ({query}) LIMIT 0").description}
    except DatabricksError:
        raise
    except Exception as e:
        raise DatabricksError("INVALID_REQUEST", f"COPY INTO failed: {e}") from e


@contextlib.asynccontextmanager
async def _temporary_tables(tables: Dict[str, Any]) -> AsyncIterator[None]:
    """Give one statement rows that are not in DuckDB: Arrow data, or the text of a query.

    Every step of the statement sees them.
    """
    if not tables:
        yield
        return
    async with _uc_session(None, None) as conn:
        for name, table in tables.items():
            if isinstance(table, str):
                conn.execute(f"CREATE TEMP VIEW {name} AS {table}")
            else:
                conn.register(name, table)
    try:
        yield
    finally:
        async with _uc_session(None, None) as conn:
            for name, table in tables.items():
                if isinstance(table, str):
                    conn.execute(f"DROP VIEW IF EXISTS temp.{name}")
                else:
                    conn.unregister(name)


async def _execute_prepared_sql(
    warehouse_id: str,
    sql: str,
    catalog: Optional[str],
    schema_name: Optional[str],
    include_arrow: bool,
    row_limit: Optional[int],
) -> tuple[List[str], List[Optional[str]], List[List[Any]], Optional[Any], bool]:
    """Run a statement that names only tables which the connection can see."""
    from minilake.services import lineage, uc_storage, unity_catalog

    original_sql = sql
    databricks_sql = sql if settings.sql_dialect == "databricks" else None
    sql = _debacktick_identifiers(sql)
    if not _sql_token_spans(sql):
        raise DatabricksError("INVALID_PARAMETER_VALUE", "The statement is empty")

    done = await uc_storage.run_sql(_sql_without_comments(original_sql))
    if done is not None:
        return done[0], ["STRING"] * len(done[0]), done[1], None, False

    create_external = _classify_create_external(sql)
    if create_external is not None:
        async with _uc_session(catalog, schema_name) as conn:
            namespace = _current_namespace(conn)
        parts, declared, location = create_external
        parts = [*namespace[: 3 - len(parts)], *parts]
        columns, rows = await _register_external_delta(parts, declared, location)
        return columns, [None] * len(columns), rows, None, False

    if databricks_sql is None:
        sql = _strip_databricks_ddl_clauses(sql)

    schema_made = _CREATE_SCHEMA_RE.match(sql)
    if schema_made:
        # DuckDB has no comment here, and DATABASE is something else there. Unity Catalog keeps the comment.
        sql = f"CREATE SCHEMA {schema_made['exists'] or ''}{schema_made['table']}"
        databricks_sql = databricks_sql and sql

    if schema_gone := _DROP_SCHEMA_RE.match(sql):
        async with _uc_session(catalog, schema_name) as conn:
            parts = _name_parts(schema_gone["table"])
            full_name = ".".join([*_current_namespace(conn)[: 2 - len(parts)], *parts])
        # Unity Catalog also has the volumes and the external tables of the schema, and what belongs to them.
        if unity_catalog._stored_name("schemas", full_name) in unity_catalog._state["schemas"]:
            unity_catalog.forget_copied_files(full_name)
            await unity_catalog.delete_schema(full_name, (schema_gone["mode"] or "").upper() == "CASCADE")
            return [], [], [], None, False

    namespace = None
    dropped = _DROP_TABLE_RE.match(sql)
    for_spark = _SPARK_DELTA_RE.match(original_sql)
    if unity_catalog._state["external_tables"] and (dropped or for_spark or _INSERT_RE.match(sql)):
        async with _uc_session(catalog, schema_name) as conn:
            namespace = _current_namespace(conn)

    if dropped and (external := _find_external_table(_name_parts(dropped["table"]), namespace)):
        await unity_catalog.delete_table(external[0])
        return [], [], [], None, False

    if for_spark and (external := _find_external_table(_name_parts(for_spark["table"]), namespace)):
        if external_tables.is_parquet(external[1]):
            raise DatabricksError(
                "INVALID_REQUEST",
                f"{for_spark['verb'].upper()} works only on Delta tables, and this is a Parquet table",
            )
        columns, rows = await _run_on_delta(original_sql, for_spark, catalog, schema_name)
        return columns, [None] * len(columns), rows[:row_limit], None, row_limit is not None and len(rows) > row_limit

    external_insert = _classify_external_insert(sql, namespace)
    if external_insert is not None:
        table, match = external_insert
        if databricks_sql is not None:
            translated = await _translate_insert(databricks_sql, catalog, schema_name)
            table, match = _classify_external_insert(translated, namespace) or external_insert
        if external_tables.is_parquet(table):
            columns, rows = await _insert_into_parquet(table, match, catalog, schema_name)
        else:
            columns, rows = await _insert_into_delta(table["storage_location"], match, catalog, schema_name)
        truncated = row_limit is not None and len(rows) > row_limit
        return columns, [None] * len(columns), rows[:row_limit], None, truncated

    async with _uc_session(catalog, schema_name) as conn:
        try:
            statements = _translate_databricks_sql(conn, databricks_sql) if databricks_sql is not None else None
            # Execute the SQL. Only the last statement has the result.
            for statement in statements or [sql]:
                statement = _rewrite_sql_for_duckdb(statement, conn)
                logger.debug(f"Executing SQL on warehouse {warehouse_id}: {statement}")
                result = conn.execute(statement)

            # Fetch results. DuckDB's cursor description carries the declared type in
            # desc[1]: the only place a result column's type is available, since an
            # expression like `count(*)` has no Unity Catalog column behind it.
            description = result.description or []
            columns = [desc[0] for desc in description]
            column_types = [str(desc[1]) if desc[1] is not None else None for desc in description]
            if include_arrow:
                arrow_table, truncated = _fetch_arrow(result, row_limit)
                # Arrow data is serialized from the table below. Keep empty row
                # placeholders for chunk counts instead of converting Arrow scalars
                # to Python values, which can fail for dates outside Python's range.
                rows = [[] for _ in range(arrow_table.num_rows)]
            else:
                arrow_table = None
                rows, truncated = _fetch_rows(result, row_limit)
            if truncated:
                # The next statement ends the open stream, and with it the transaction that reads.
                conn.execute("SELECT 1")

            # Format rows for JSON
            formatted_rows = [[_format_value(cell) for cell in row] for row in rows]

            logger.debug(f"SQL execution returned {len(rows)} rows")
            if _CREATE_VIEW_RE.match(original_sql):
                _register_view(original_sql, *_current_namespace(conn))
            if gone := _DROP_RE.match(original_sql):
                names = _name_parts(gone["table"])
                length = 3 if gone["kind"].upper() == "TABLE" else 2
                full = [*_current_namespace(conn)[: length - len(names)], *names] if len(names) < length else names
                unity_catalog.forget_copied_files(".".join(full))
                lineage.forget(".".join(full))
            if schema_made:
                names = _name_parts(schema_made["table"])
                names = [*_current_namespace(conn)[: 2 - len(names)], *names]
                unity_catalog.register_sql_schema(*names, (schema_made["comment"] or "").replace("''", "'") or None)
            if written := _WRITE_RE.match(original_sql):
                names = _name_parts(written["table"])
                table_changes.note(".".join([*_current_namespace(conn)[: 3 - len(names)], *names]))
            return columns, column_types, formatted_rows, arrow_table, truncated

        except Exception as e:
            # A failed statement inside an explicit transaction leaves DuckDB's shared
            # connection in an aborted state. Roll it back before releasing the lock so
            # the failed request cannot poison later statements or strand partial writes.
            try:
                conn.execute("ROLLBACK")
            except Exception:
                # No active transaction is the normal case for non-transactional errors.
                pass
            # DuckDB quotes the statement in its message, and a statement can hold a password
            # (CREATE SECRET, a URL). The caller gets the full message; the log gets the type.
            logger.error(f"SQL execution failed: {type(e).__name__}")
            raise DatabricksError(
                "INVALID_REQUEST", unity_catalog.spark_only_view(sql) or f"SQL execution failed: {str(e)}"
            )


def _as_text(value: Any) -> Optional[str]:
    """One value of a JSON_ARRAY result. Databricks sends text for every type, and its Go clients
    (the CLI, Terraform) refuse a number."""
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, (bool, list, dict)):
        return json.dumps(value)
    return str(value)


def _as_text_rows(rows: List[List[Any]]) -> List[List[Optional[str]]]:
    """All values as text. It works on whole columns, because one call for each value is slow."""
    columns: List[Any] = []
    for column in zip(*rows):
        kinds = set(map(type, column))
        if kinds == {str}:
            columns.append(column)
        else:
            columns.append(map(str if kinds <= {int, float} else _as_text, column))
    return [list(row) for row in zip(*columns)]


def _for_client(result: Optional[ResultData], request: Request) -> Optional[ResultData]:
    """The result as this client wants it. MiniLake's own UI and MCP tools ask for numbers."""
    if result is None or not result.data_array or request.headers.get("x-minilake-values") == "typed":
        return result
    return result.model_copy(update={"data_array": _as_text_rows(result.data_array)})


def _reply(answer: BaseModel) -> Response:
    """Write the JSON here, without a second check of every row by FastAPI."""
    return Response(answer.model_dump_json(exclude_none=True, by_alias=True), media_type="application/json")


def _serialize_chunk(columns: List[str], rows: List[List[Any]], fmt: str) -> tuple[bytes, str]:
    """Serialize one chunk's rows to the requested wire format. Returns (bytes, content_type)."""
    if fmt == "CSV":
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(columns)
        writer.writerows(rows)
        return buf.getvalue().encode("utf-8"), "text/csv"

    if fmt == "ARROW_STREAM":
        import pyarrow as pa

        arrays = [pa.array([row[i] for row in rows] if rows else []) for i in range(len(columns))]
        table = pa.Table.from_arrays(arrays, names=columns)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        return sink.getvalue().to_pybytes(), "application/vnd.apache.arrow.stream"

    # JSON_ARRAY
    return json.dumps(_as_text_rows(rows)).encode("utf-8"), "application/json"


def _serialize_arrow_table(table: Any, offset: int, length: int) -> bytes:
    """Serialize a slice of DuckDB's Arrow result while retaining its field types."""
    import pyarrow as pa

    # Slicing the table retains field metadata, including DuckDB Arrow extensions
    # such as the opaque type used for VARINT values.
    chunk = table.slice(offset, length)
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, chunk.schema) as writer:
        writer.write_table(chunk)
    return sink.getvalue().to_pybytes()


def _serialize_arrow_chunks(table: Any) -> List[str]:
    """Serialize Arrow chunks as base64 so statement snapshots remain JSON-safe."""
    chunk_count = max(1, (table.num_rows + _CHUNK_SIZE - 1) // _CHUNK_SIZE)
    return [
        base64.b64encode(
            _serialize_arrow_table(
                table,
                index * _CHUNK_SIZE,
                min(_CHUNK_SIZE, table.num_rows - index * _CHUNK_SIZE),
            )
        ).decode("ascii")
        for index in range(chunk_count)
    ]


def _serialize_stored_chunk(
    stmt: Dict[str, Any], columns: List[str], rows: List[List[Any]], fmt: str, chunk_index: int
) -> tuple[bytes, str]:
    """Return a previously materialized Arrow chunk or serialize the cached rows."""
    arrow_chunks = stmt.get("raw_arrow_chunks") or []
    if fmt == "ARROW_STREAM" and chunk_index < len(arrow_chunks):
        return base64.b64decode(arrow_chunks[chunk_index]), "application/vnd.apache.arrow.stream"
    return _serialize_chunk(columns, rows, fmt)


def _column_infos(columns: List[str], column_types: Optional[List[Optional[str]]] = None) -> List[ColumnInfo]:
    """Build the `ColumnInfo` list for a result set, tolerating a missing type list
    (statements restored from an older snapshot, and the DDL paths that return no
    columns at all)."""
    types = column_types or []
    return [
        ColumnInfo(
            name=name,
            type_text=types[i] if i < len(types) else None,
            type_name=types[i] if i < len(types) else None,
            position=i,
        )
        for i, name in enumerate(columns)
    ]


def _chunks(rows: List[List[Any]], disposition: str) -> List[List[List[Any]]]:
    """The rows of each chunk. An INLINE answer has every row, so it is one chunk."""
    size = _CHUNK_SIZE if disposition == "EXTERNAL_LINKS" else len(rows)
    return [rows[i : i + size] for i in range(0, len(rows), size or 1)] or [[]]


def _build_manifest(
    columns: List[str],
    rows: List[List[Any]],
    fmt: str,
    column_types: Optional[List[Optional[str]]] = None,
    truncated: bool = False,
    disposition: str = "INLINE",
) -> ResultManifest:
    """Describe a result set's schema and chunking, the way the real API does."""
    chunks = _chunks(rows, disposition)
    infos = _column_infos(columns, column_types)
    return ResultManifest(
        format=fmt,
        schema=ResultSchema(column_count=len(infos), columns=infos),
        total_chunk_count=len(chunks),
        total_row_count=len(rows),
        truncated=truncated,
        chunks=[
            ChunkInfo(chunk_index=i, row_offset=i * _CHUNK_SIZE, row_count=len(chunk)) for i, chunk in enumerate(chunks)
        ],
    )


def _build_result_data(
    request: Request,
    statement_id: str,
    columns: List[str],
    rows: List[List[Any]],
    disposition: str,
    fmt: str,
    column_types: Optional[List[Optional[str]]] = None,
    arrow_chunks: Optional[List[str]] = None,
    truncated: bool = False,
) -> ResultData:
    """The first chunk of a statement: its rows, or with EXTERNAL_LINKS a link to them."""
    chunks = _chunks(rows, disposition)
    fields: Dict[str, Any] = {"data_array": rows}
    if disposition == "EXTERNAL_LINKS":
        if fmt == "ARROW_STREAM" and arrow_chunks:
            content = base64.b64decode(arrow_chunks[0])
        else:
            content, _ = _serialize_chunk(columns, chunks[0], fmt)
        fields = {"external_links": [_external_link(request, statement_id, chunks, 0, len(content))]}
    return ResultData(
        columns=_column_infos(columns, column_types),
        chunk_index=0,
        row_offset=0,
        row_count=len(rows),
        truncated=truncated,
        **fields,
    )


def _external_link(request: Request, statement_id: str, chunks: List[Any], index: int, size: int) -> ExternalLink:
    """The link to one chunk, and the number of the next one."""
    path = f"/api/2.0/sql/statements/{statement_id}/result/chunks"
    following = index + 1 if index + 1 < len(chunks) else None
    return ExternalLink(
        chunk_index=index,
        row_offset=index * _CHUNK_SIZE,
        row_count=len(chunks[index]),
        byte_count=size,
        external_link=f"{str(request.base_url).rstrip('/')}{path}/{index}/data",
        next_chunk_index=following,
        next_chunk_internal_link=f"{path}/{following}" if following else None,
    )


def _within_bytes(rows: List[List[Any]], arrow_table: Optional[Any], limit: int) -> tuple[List[List[Any]], Any, bool]:
    """Cut a result at `byte_limit`. The size of a row is the size of its JSON text."""
    if arrow_table is not None:
        size = arrow_table.nbytes
        if size <= limit:
            return rows, arrow_table, False
        count = arrow_table.num_rows * limit // size
        return rows[:count], arrow_table.slice(0, count), True
    used = 0
    for index, row in enumerate(_as_text_rows(rows)):
        used += len(json.dumps(row).encode("utf-8"))
        if used > limit:
            return rows[:index], None, True
    return rows, None, False


# How long a call waits for the end of a statement when the client does not say it: the longest time that Databricks
# allows, so a program that never asks again gets its result in most cases. The SDK ends a connection after 60 seconds.
_DEFAULT_WAIT_SECONDS = 50.0

# The statements that have not ended. A task needs a reference until it ends.
_running: Dict[str, "asyncio.Task[Any]"] = {}


@router.post("/statements", response_model=ExecuteStatementResponse)
async def execute_statement(req: ExecuteStatementRequest, request: Request) -> Response:
    """Execute a SQL statement."""
    # Validate warehouse exists
    from minilake.services import sql_warehouses

    if req.warehouse_id not in sql_warehouses._state["warehouses"]:
        raise DatabricksError("INVALID_REQUEST", f"Warehouse '{req.warehouse_id}' not found")

    disposition = req.disposition or "INLINE"
    fmt = req.format or "JSON_ARRAY"

    if disposition not in ("INLINE", "EXTERNAL_LINKS"):
        raise DatabricksError("NOT_IMPLEMENTED", f"Disposition '{disposition}' is not implemented")

    if fmt not in _VALID_FORMATS:
        raise DatabricksError("NOT_IMPLEMENTED", f"Format '{fmt}' is not implemented")

    if disposition == "INLINE" and fmt not in _INLINE_ONLY_FORMATS:
        raise DatabricksError(
            "INVALID_REQUEST", f"Format '{fmt}' requires disposition=EXTERNAL_LINKS (INLINE only supports JSON_ARRAY)"
        )
    wait = re.fullmatch(r"(\d+)s", req.wait_timeout) if req.wait_timeout else None
    if req.wait_timeout and (wait is None or not (wait[1] == "0" or 5 <= int(wait[1]) <= 50)):
        raise DatabricksError("INVALID_PARAMETER_VALUE", "wait_timeout is 0s, or a value from 5s to 50s")
    seconds = float(wait[1]) if wait else _DEFAULT_WAIT_SECONDS

    # The record exists before the work, so a client can ask for the state of the statement, or cancel it.
    statement_id = str(uuid.uuid4())
    state = StatementState.RUNNING if seconds else StatementState.PENDING
    _record_failure(statement_id, req, disposition, fmt, int(time.time() * 1000), None, None, state)
    task = asyncio.create_task(_run_statement(statement_id, req, request, disposition, fmt))
    _running[statement_id] = task
    task.add_done_callback(functools.partial(_ended, statement_id))
    if seconds:
        await asyncio.wait({task}, timeout=seconds)
        if task.done() and not task.cancelled():
            return _reply(task.result())
        if req.on_wait_timeout == "CANCEL":
            await cancel_statement(statement_id)
    state = StatementState(_state["statements"][statement_id]["status"])
    return _reply(ExecuteStatementResponse(statement_id=statement_id, status=StatementStatus(state=state)))


def _ended(statement_id: str, task: "asyncio.Task[Any]") -> None:
    _running.pop(statement_id, None)
    if not task.cancelled():
        task.exception()  # It is in the record of the statement. Without this call, Python logs it as lost.


async def _run_statement(
    statement_id: str, req: ExecuteStatementRequest, request: Request, disposition: str, fmt: str
) -> ExecuteStatementResponse:
    """Run a statement to its end, and keep its result for the later requests."""
    from minilake.services import lineage

    lineage.statement.set(statement_id)
    now_ms = int(time.time() * 1000)
    try:
        columns, column_types, rows, arrow_table, truncated = await _execute_sql_real_typed(
            req.warehouse_id,
            bind_parameters(req.statement, [p.model_dump() for p in req.parameters or []]),
            req.catalog,
            req.schema_name,
            include_arrow=fmt == "ARROW_STREAM",
            row_limit=req.row_limit,
        )
        if req.byte_limit is not None:
            rows, arrow_table, cut = _within_bytes(rows, arrow_table, req.byte_limit)
            truncated = truncated or cut

        arrow_chunks = _serialize_arrow_chunks(arrow_table) if arrow_table is not None else []
        result_data = _build_result_data(
            request, statement_id, columns, rows, disposition, fmt, column_types, arrow_chunks, truncated
        )
        manifest = _build_manifest(columns, rows, fmt, column_types, truncated, disposition)

        # Store the raw rows/columns too (not just the first chunk's rendering)
        # so later /result/chunks/{n} and /result/chunks/{n}/data requests can
        # serve any chunk, in any of the formats real Databricks supports.
        _record_statement(
            {
                "id": statement_id,
                "sql": req.statement,
                "warehouse_id": req.warehouse_id,
                "query_tags": req.query_tags,
                "status": StatementState.SUCCEEDED.value,
                "result": result_data.model_dump(),
                "manifest": manifest.model_dump(by_alias=True),
                "raw_columns": columns,
                "raw_column_types": column_types,
                "raw_rows": rows,
                "raw_arrow_chunks": arrow_chunks,
                "row_count": len(rows),
                "truncated": truncated,
                "disposition": disposition,
                "format": fmt,
                "created_at": now_ms,
                "started_at": now_ms,
                "ended_at": int(time.time() * 1000),
            }
        )

        logger.info(f"Statement {statement_id} executed successfully")

        return ExecuteStatementResponse(
            statement_id=statement_id,
            status=StatementStatus(state=StatementState.SUCCEEDED),
            manifest=manifest,
            result=_for_client(result_data, request),
            created_at=now_ms,
            started_at=now_ms,
            ended_at=int(time.time() * 1000),
        )

    # A failed statement is still a statement that ran: record it before re-raising,
    # or query history would only ever show the queries that worked, which is the
    # opposite of what anyone opens a history panel to find.
    except DatabricksError as e:
        _record_failure(statement_id, req, disposition, fmt, now_ms, e.error_code, e.message)
        raise
    except Exception as e:
        logger.error(f"Failed to execute statement {statement_id}: {type(e).__name__}")
        message = f"Failed to execute statement: {str(e)}"
        _record_failure(statement_id, req, disposition, fmt, now_ms, "INTERNAL_ERROR", message)
        raise DatabricksError("INTERNAL_ERROR", message)


def _statement_or_404(statement_id: str) -> Dict[str, Any]:
    stmt = _state["statements"].get(statement_id)
    if stmt is None:
        raise DatabricksError("NOT_FOUND", f"Statement '{statement_id}' not found")
    return stmt


def _stored_chunk(statement_id: str, chunk_index: int) -> tuple[Dict[str, Any], List[Any]]:
    """The record of a statement and the rows of all its chunks, one of which is `chunk_index`."""
    stmt = _statement_or_404(statement_id)
    chunks = _chunks(stmt.get("raw_rows", []), stmt.get("disposition", "INLINE"))
    if not 0 <= chunk_index < len(chunks):
        raise DatabricksError("NOT_FOUND", f"Chunk {chunk_index} not found for statement '{statement_id}'")
    return stmt, chunks


@router.get("/statements/{statement_id}", response_model=GetStatementResponse)
async def get_statement(statement_id: str, request: Request) -> Response:
    """Get statement status and result."""
    stmt = _statement_or_404(statement_id)

    # Reconstruct result data if present
    result = None
    if stmt.get("result"):
        result_dict = stmt["result"]
        result = ResultData(
            columns=[ColumnInfo(**col) for col in result_dict.get("columns", [])],
            chunk_index=0,
            row_offset=0,
            data_array=result_dict.get("data_array"),
            external_links=(
                [ExternalLink(**link) for link in result_dict["external_links"]]
                if result_dict.get("external_links")
                else None
            ),
            row_count=result_dict.get("row_count"),
            truncated=result_dict.get("truncated", False),
        )

    # Rebuild rather than trusting the stored copy: statements restored from a
    # snapshot written before manifests existed have none.
    manifest = _build_manifest(
        stmt.get("raw_columns", []),
        stmt.get("raw_rows", []),
        stmt.get("format", "JSON_ARRAY"),
        stmt.get("raw_column_types"),
        stmt.get("truncated", False),
        stmt.get("disposition", "INLINE"),
    )

    error = stmt.get("error_message")
    answer = GetStatementResponse(
        statement_id=statement_id,
        status=StatementStatus(
            state=StatementState(stmt.get("status", "SUCCEEDED")),
            error=ServiceError(error_code=stmt.get("error_code"), message=error) if error else None,
        ),
        manifest=manifest if result else None,
        result=_for_client(result, request),
        created_at=stmt.get("created_at"),
        started_at=stmt.get("started_at"),
        ended_at=stmt.get("ended_at"),
    )
    return _reply(answer)


@router.get("/statements/{statement_id}/result/chunks/{chunk_index}", response_model=ResultData)
async def get_result_chunk(statement_id: str, chunk_index: int, request: Request) -> Response:
    """Get metadata (or, for INLINE, the actual data) for a specific result chunk."""
    stmt, chunks = _stored_chunk(statement_id, chunk_index)
    columns, rows = stmt.get("raw_columns", []), chunks[chunk_index]
    fields = {
        "chunk_index": chunk_index,
        "row_offset": chunk_index * _CHUNK_SIZE,
        "row_count": len(rows),
        "truncated": stmt.get("truncated", False),
    }
    if stmt.get("disposition") == "EXTERNAL_LINKS":
        content, _ = _serialize_stored_chunk(stmt, columns, rows, stmt.get("format", "JSON_ARRAY"), chunk_index)
        link = _external_link(request, statement_id, chunks, chunk_index, len(content))
        return _reply(ResultData(external_links=[link], **fields))

    infos = _column_infos(columns, stmt.get("raw_column_types"))
    return _reply(_for_client(ResultData(columns=infos, data_array=rows, **fields), request))


@router.get("/statements/{statement_id}/result/chunks/{chunk_index}/data")
async def get_result_chunk_data(statement_id: str, chunk_index: int) -> Response:
    """Serve a chunk's real content: the destination an EXTERNAL_LINKS
    `external_link` URL points to (real Databricks points these at cloud
    storage; minilake points them at itself, same two-step client flow)."""
    stmt, chunks = _stored_chunk(statement_id, chunk_index)
    content, content_type = _serialize_stored_chunk(
        stmt, stmt.get("raw_columns", []), chunks[chunk_index], stmt.get("format", "JSON_ARRAY"), chunk_index
    )
    return Response(content=content, media_type=content_type)


@router.post("/statements/{statement_id}/cancel")
async def cancel_statement(statement_id: str) -> dict[str, str]:
    """Cancel a statement. One that has ended keeps its result."""
    stmt = _statement_or_404(statement_id)
    if stmt["status"] not in (StatementState.PENDING.value, StatementState.RUNNING.value):
        return {}
    if task := _running.get(statement_id):
        task.cancel()
    logger.info(f"Canceling statement {statement_id}")
    stmt["status"] = StatementState.CANCELED.value
    stmt["ended_at"] = int(time.time() * 1000)
    return {}


# Version 2 of the API names the warehouse in the path. The rest is the same.
_V2 = "/warehouses/{warehouse_id}/statements"


@router.post(_V2, response_model=ExecuteStatementResponse)
async def execute_statement_v2(warehouse_id: str, body: Dict[str, Any], request: Request) -> Response:
    """Execute a SQL statement on the warehouse of the path."""
    try:
        req = ExecuteStatementRequest(**(body | {"warehouse_id": warehouse_id}))
    except ValidationError as e:
        raise invalid_fields_error(e) from e
    return await execute_statement(req, request)


def _on_warehouse(warehouse_id: str, statement_id: str) -> None:
    if _statement_or_404(statement_id).get("warehouse_id") != warehouse_id:
        raise DatabricksError("NOT_FOUND", f"Statement '{statement_id}' not found on warehouse '{warehouse_id}'")


@router.get(_V2 + "/{statement_id}", response_model=GetStatementResponse)
async def get_statement_v2(warehouse_id: str, statement_id: str, request: Request) -> Response:
    """Get statement status and result."""
    _on_warehouse(warehouse_id, statement_id)
    return await get_statement(statement_id, request)


@router.get(_V2 + "/{statement_id}/result/chunks/{chunk_index}", response_model=ResultData)
async def get_result_chunk_v2(warehouse_id: str, statement_id: str, chunk_index: int, request: Request) -> Response:
    """Get one chunk of the result."""
    _on_warehouse(warehouse_id, statement_id)
    return await get_result_chunk(statement_id, chunk_index, request)


@router.post(_V2 + "/{statement_id}/cancel")
async def cancel_statement_v2(warehouse_id: str, statement_id: str) -> dict[str, str]:
    """Cancel a statement."""
    _on_warehouse(warehouse_id, statement_id)
    return await cancel_statement(statement_id)


# ============================================================================
# Query History (`GET /api/2.0/sql/history/queries`)
#
# Backed by the statement cache above rather than a second store: every execution
# already lands there, including the failures, so a parallel history table would
# only be a way for the two to disagree.
# ============================================================================


def _statement_type(sql: str) -> Optional[str]:
    """Classify a statement by its leading keyword, the way query history reports it."""
    depth = 0
    after_with = False
    for token, _start, _end, _kind in _sql_token_spans(sql or ""):
        if token in ("(", ")"):
            depth += 1 if token == "(" else -1
        elif token == "WITH" and not after_with:
            after_with = True
        elif after_with and (depth or token not in ("SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "FROM", "VALUES")):
            continue
        elif token and token[0].isalpha():
            return token
    return None


def _query_info(stmt: Dict[str, Any], include_metrics: bool) -> QueryInfo:
    """Render one cached statement as a query history entry."""
    from minilake.services import identity

    started = stmt.get("started_at") or stmt.get("created_at")
    ended = stmt.get("ended_at")
    duration = (ended - started) if (started is not None and ended is not None) else None
    rows_produced = stmt.get("row_count")
    status = _QUERY_STATUS_BY_STATE.get(stmt.get("status", ""), QueryStatus.FINISHED)

    metrics = None
    if include_metrics:
        metrics = QueryMetrics(
            total_time_ms=duration,
            execution_time_ms=duration,
            rows_produced_count=rows_produced,
            read_bytes=0,
        )

    return QueryInfo(
        query_id=stmt.get("id"),
        query_text=stmt.get("sql"),
        status=status,
        statement_type=_statement_type(stmt.get("sql", "")),
        warehouse_id=stmt.get("warehouse_id"),
        endpoint_id=stmt.get("warehouse_id"),
        duration=duration,
        rows_produced=rows_produced,
        query_start_time_ms=started,
        query_end_time_ms=ended,
        execution_end_time_ms=ended,
        is_final=ended is not None,
        user_name=identity.USER_NAME,
        executed_as_user_name=identity.USER_NAME,
        error_message=stmt.get("error_message"),
        metrics=metrics,
        query_tags=stmt.get("query_tags"),
    )


def _parse_filter_by(params) -> Dict[str, Any]:
    """Read a QueryFilter out of the query string.

    The SDK flattens nested query objects into dotted, repeatable parameters
    (`filter_by.statuses=FAILED&filter_by.warehouse_ids=abc`) rather than JSON,
    see `_BaseClient._fix_query_string`, which implements the Google HttpRule
    convention. A JSON-encoded `filter_by=` is also accepted, because it is the
    obvious thing to reach for by hand and costs one branch to support.
    """
    raw_json = params.get("filter_by")
    if raw_json:
        try:
            parsed = json.loads(raw_json)
        except (TypeError, ValueError):
            parsed = None
        if not isinstance(parsed, dict):
            raise DatabricksError(
                "INVALID_PARAMETER_VALUE", "filter_by must be a JSON object, or use the filter_by.<field> form"
            )
        for field in ("statuses", "warehouse_ids", "statement_ids", "user_ids"):
            if not isinstance(parsed.get(field) or [], list):
                raise DatabricksError("INVALID_PARAMETER_VALUE", f"filter_by.{field} must be a list")
        bounds = parsed.get("query_start_time_range") or {}
        try:
            parsed["query_start_time_range"] = {key: int(value) for key, value in bounds.items() if value is not None}
        except (AttributeError, TypeError, ValueError):
            raise DatabricksError(
                "INVALID_PARAMETER_VALUE", "filter_by.query_start_time_range must have integer bounds"
            )
        return parsed

    filters: Dict[str, Any] = {}
    for field in ("statuses", "warehouse_ids", "statement_ids", "user_ids"):
        values = params.getlist(f"filter_by.{field}")
        if values:
            filters[field] = values

    time_range = {}
    for bound in ("start_time_ms", "end_time_ms"):
        value = params.get(f"filter_by.query_start_time_range.{bound}")
        if value is not None:
            try:
                time_range[bound] = int(value)
            except ValueError:
                raise DatabricksError(
                    "INVALID_PARAMETER_VALUE", f"filter_by.query_start_time_range.{bound} must be an integer"
                )
    if time_range:
        filters["query_start_time_range"] = time_range

    return filters


def _matches_filter(info: QueryInfo, filters: Dict[str, Any]) -> bool:
    statuses = filters.get("statuses")
    if statuses and (info.status.value if info.status else None) not in statuses:
        return False

    warehouse_ids = filters.get("warehouse_ids")
    if warehouse_ids and info.warehouse_id not in warehouse_ids:
        return False

    statement_ids = filters.get("statement_ids")
    if statement_ids and info.query_id not in statement_ids:
        return False

    time_range = filters.get("query_start_time_range") or {}
    start_ms = time_range.get("start_time_ms")
    end_ms = time_range.get("end_time_ms")
    started = info.query_start_time_ms
    if start_ms is not None and (started is None or started < start_ms):
        return False
    if end_ms is not None and (started is None or started > end_ms):
        return False

    return True


@router.get("/history/queries", response_model=ListQueriesResponse)
async def list_query_history(
    request: Request,
    max_results: Optional[int] = Query(None),
    page_token: Optional[str] = Query(None),
    include_metrics: bool = Query(False),
) -> ListQueriesResponse:
    """List executed queries, newest first."""
    # Read the filter off the raw query params: its fields arrive as dotted,
    # repeatable keys that cannot be declared as function arguments.
    filters = _parse_filter_by(request.query_params)

    entries = []
    for stmt in _state["statements"].values():
        info = _query_info(stmt, include_metrics)
        if _matches_filter(info, filters):
            entries.append(info)
    entries.reverse()  # insertion order is oldest-first; history reads newest-first

    limit = max_results if max_results is not None else 100
    if limit < 1 or limit > 1000:
        raise DatabricksError("INVALID_PARAMETER_VALUE", "max_results must be between 1 and 1000")

    # The page token is just an offset. Real Databricks returns an opaque cursor;
    # nothing in the SDK inspects it, and an offset stays correct here because the
    # list is regenerated per request from an append-only cache.
    try:
        offset = int(page_token) if page_token else 0
        if offset < 0:
            raise ValueError
    except ValueError:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"Invalid page_token '{page_token}'")

    page = entries[offset : offset + limit]
    has_next = offset + limit < len(entries)

    return ListQueriesResponse(
        res=page,
        next_page_token=str(offset + limit) if has_next else None,
        has_next_page=has_next,
    )
