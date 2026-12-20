"""The statement `COPY INTO`: it loads each file of a folder one time.

MiniLake keeps the names of the loaded files with the table, so a second run loads only new files.
The rows go into the table with an ordinary INSERT, which works for each kind of table.
"""

import re
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

from minilake import sql_files
from minilake.errors import DatabricksError

RESULT_COLUMNS = ["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"]
_COPY_INTO = re.compile(r"\s*COPY\s+INTO\b", re.IGNORECASE)
_MAX_FILES = 1000


class Statement(NamedTuple):
    target: str
    columns: Optional[List[str]]
    by_position: bool
    path: str
    select: Optional[Tuple[str, str]]  # the text before and after the path
    file_format: str
    names: Optional[List[str]]
    pattern: Optional[str]
    format_options: Dict[str, str]
    merge_schema: bool
    force: bool
    preview_rows: Optional[int]  # VALIDATE: show rows, and load nothing
    validate: bool


def is_copy_into(sql: str) -> bool:
    return bool(_COPY_INTO.match(sql))


def _error(message: str) -> DatabricksError:
    return DatabricksError("INVALID_REQUEST", f"[PARSE_SYNTAX_ERROR] {message}")


class _Words:
    """Reads the tokens of one statement from left to right."""

    def __init__(self, sql: str, tokens: List[sql_files.Token]):
        self.sql, self.tokens, self.i = sql, tokens, 0
        self.words = [sql[start:end] for _, start, end, _ in tokens]

    @property
    def next(self) -> str:
        return self.words[self.i].upper() if self.i < len(self.words) else ""

    def take(self, *wanted: str) -> bool:
        if [word.upper() for word in self.words[self.i : self.i + len(wanted)]] != list(wanted):
            return False
        self.i += len(wanted)
        return True

    def need(self, *wanted: str) -> None:
        if not self.take(*wanted):
            raise _error(f"COPY INTO needs {' '.join(wanted)} here, and not '{self.next}'")

    def word(self) -> str:
        if self.i >= len(self.words):
            raise _error("COPY INTO ends too early")
        self.i += 1
        return self.words[self.i - 1]

    def text(self) -> str:
        word = self.word()
        value = sql_files.constant(word)
        if value is None:
            raise _error(f"COPY INTO needs a text in quotes here, and not '{word}'")
        return value

    def name(self) -> str:
        start = self.i
        self.word()
        while self.next == ".":
            self.i += 1
            self.word()
        return self.sql[self.tokens[start][1] : self.tokens[self.i - 1][2]]

    def items(self, read: Any) -> List[Any]:
        self.need("(")
        found = [read()]
        while self.take(","):
            found.append(read())
        self.need(")")
        return found

    def options(self) -> Dict[str, str]:
        def option() -> Tuple[str, str]:
            word = self.word()
            name = sql_files.constant(word) or word
            self.need("=")
            return name, self.text()

        return dict(self.items(option))


def parse(sql: str, tokens: List[sql_files.Token]) -> Statement:
    read = _Words(sql, tokens)
    read.need("COPY", "INTO")
    target = read.name()
    by_position = read.take("BY", "POSITION")
    columns = read.items(read.word) if read.next == "(" else None
    read.need("FROM")
    select = None
    if read.next == "(":
        opening = read.i
        closing = sql_files._closing(read.words, opening)
        read.i = _path_in_select(read.words, opening, closing)
        start = read.i
        path = read.text()
        select = (
            sql[tokens[opening][2] : tokens[start][1]],
            sql[tokens[start][2] : tokens[closing][1]],
        )
        read.i = closing + 1
    else:
        path = read.text()
    if read.next == "WITH":
        raise DatabricksError("NOT_IMPLEMENTED", "COPY INTO reads local files, so it takes no CREDENTIAL or ENCRYPTION")
    read.need("FILEFORMAT", "=")
    file_format = read.word()

    names = pattern = preview = None
    validate = False
    format_options: Dict[str, str] = {}
    copy_options: Dict[str, str] = {}
    while read.next and read.next != ";":
        if read.take("VALIDATE"):
            validate = True
            if not read.take("ALL") and read.next.isdecimal():
                preview = int(read.word())
                read.need("ROWS")
        elif read.take("FILES", "="):
            names = read.items(read.text)
        elif read.take("PATTERN", "="):
            pattern = read.text()
        elif read.take("FORMAT_OPTIONS"):
            format_options = read.options()
        elif read.take("COPY_OPTIONS"):
            copy_options = {name.lower(): value for name, value in read.options().items()}
        else:
            raise _error(f"COPY INTO does not know '{read.next}'")
    if names is not None and pattern is not None:
        raise _error("COPY INTO takes FILES or PATTERN, and not both")
    if names is not None and len(names) > _MAX_FILES:
        raise _error(f"FILES takes {_MAX_FILES} files at most")
    if unknown := sorted(set(copy_options) - {"force", "mergeschema"}):
        raise _error(f"COPY INTO does not know the copy option '{unknown[0]}'")
    if by_position and file_format.upper() != "CSV":
        raise _error("BY POSITION is for CSV files without a header")
    return Statement(
        target=target,
        columns=columns,
        by_position=by_position or columns is not None,
        path=path,
        select=select,
        file_format=file_format,
        names=names,
        pattern=pattern,
        format_options=format_options,
        merge_schema=sql_files.is_true(copy_options.get("mergeschema")),
        force=sql_files.is_true(copy_options.get("force")),
        preview_rows=preview,
        validate=validate,
    )


def _path_in_select(words: List[str], opening: int, closing: int) -> int:
    """The position of the path in `(SELECT ... FROM 'path' ...)`."""
    depth = 0
    for i in range(opening, closing):
        depth += {"(": 1, ")": -1}.get(words[i], 0)
        if depth == 1 and words[i].upper() == "FROM" and sql_files.constant(words[i + 1]) is not None:
            return i + 1
    raise _error("COPY INTO needs a SELECT that reads FROM 'path'")


def match_columns(copy: Statement, target: List[str], found: List[str]) -> Tuple[List[Tuple[str, str]], List[str]]:
    """Pairs of (column of the table, column of the files), and the columns that the table does not have."""
    by_name = {name.lower(): name for name in target}
    if copy.by_position:
        wanted = target
        if copy.columns is not None:
            wanted = [by_name.get(name.strip('`"').lower(), "") for name in copy.columns]
            if "" in wanted:
                raise _mismatch(f"the table has no column {copy.columns[wanted.index('')]}")
        if len(wanted) != len(found):
            raise _mismatch(f"the files have {len(found)} columns, and the table takes {len(wanted)}")
        return list(zip(wanted, found)), []
    new = [name for name in found if name.lower() not in by_name]
    if new and not copy.merge_schema:
        hint = "Add COPY_OPTIONS ('mergeSchema' = 'true') to add them"
        raise _mismatch(f"the table does not have the columns {', '.join(new)} of the files. {hint}")
    return [(by_name.get(name.lower(), name), name) for name in found], new


def _mismatch(message: str) -> DatabricksError:
    return DatabricksError(
        "INVALID_REQUEST", f"[COPY_INTO_SCHEMA_MISMATCH_WITH_TARGET_TABLE] COPY INTO failed: {message}"
    )


def column_definition(name: str, kind: str, for_spark: bool) -> str:
    """The text of a new column. `kind` is a DuckDB type."""
    if not for_spark:
        return '"' + name.replace('"', '""') + f'" {kind}'
    from sqlglot import exp

    return "`" + name.replace("`", "``") + "` " + exp.DataType.build(kind, dialect="duckdb").sql(dialect="databricks")
