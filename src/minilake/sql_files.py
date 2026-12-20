"""Files as tables in SQL: `read_files(...)` and the source of `COPY INTO`.

DuckDB reads the files. This module gives it the files, the options and the column names that
Databricks would use. The result is the text of a query, which the caller keeps as a temporary view.
An option that MiniLake does not know is an error, so that no query gives other rows without a word.
"""

import glob
import re
from datetime import datetime, timezone
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Tuple

from minilake.config import settings
from minilake.errors import DatabricksError
from minilake.external_tables import sql_string

Column = Tuple[str, str]  # name, DuckDB type
Token = Tuple[Optional[str], int, int, str]  # see sql_statements._sql_token_spans

MAYBE_READ_FILES = re.compile(r"\bread_files\s*\(", re.IGNORECASE)
_FILE = "__minilake_file"
_ENDINGS = {"csv": "csv", "json": "json", "jsonl": "json", "ndjson": "json", "parquet": "parquet", "txt": "text"}
_FORMATS = {"csv", "json", "parquet", "text", "binaryfile"}
_SPARK_ONLY = {"avro", "orc", "xml"}

# These options change nothing here: there is one reader on one computer, and the files are complete.
_NO_EFFECT = {
    *("enforceschema", "ignorecorruptfiles", "ignoremissingfiles", "locale", "maxcharspercolumn", "maxcolumns"),
    *("maxfilespertrigger", "maxbytespertrigger", "mergeschema", "preferdate", "readercasesensitive"),
    *("recursivefilelookup", "usestrictglobber", "includeexistingfiles", "allowoverwrites", "timezone"),
}
_OPTIONS = {
    "": {"format", "schema", "schemahints", "filenamepattern", "pathglobfilter", "partitioncolumns", "mode"}
    | {"infercolumntypes", "inferschema", "schemaevolutionmode", "dateformat", "timestampformat"},
    "csv": {"header", "headers", "sep", "delimiter", "quote", "escape", "nullvalue", "comment", "skiprows"}
    | {"encoding", "charset", "multiline"},
    "json": {"multiline", "primitivesasstring"},
    "parquet": set(),
    "text": {"wholetext"},
    "binaryfile": set(),
}


def _error(message: str) -> DatabricksError:
    return DatabricksError("INVALID_PARAMETER_VALUE", message)


def is_true(value: Any) -> bool:
    return str(value).strip().lower() == "true"


# ---------------------------------------------------------------------------
# The files


def _local_path(path: str) -> Path:
    from minilake.services.volume_paths import resolve_volume_path

    scheme = re.match(r"([A-Za-z][A-Za-z0-9+.-]*):/+", path)
    if scheme and scheme[1].lower() not in ("dbfs", "file"):
        raise DatabricksError(
            "NOT_IMPLEMENTED", f"MiniLake reads files from volumes and local folders, and not from '{path}'"
        )
    bare = "/" + path[scheme.end() :] if scheme else path
    if not bare.startswith("/"):
        raise _error(f"'{path}' is not a full path, such as /Volumes/catalog/schema/volume/folder")
    if volume := resolve_volume_path(bare):
        return volume
    if scheme and scheme[1].lower() == "dbfs":
        root = (settings.data_dir / "dbfs").resolve()
        target = (root / bare.lstrip("/")).resolve()
        if not target.is_relative_to(root):
            raise _error("Invalid path")
        return target
    return Path(bare)


def _without_braces(pattern: str) -> List[str]:
    """`*.{csv,json}` as `*.csv` and `*.json`."""
    match = re.search(r"\{([^{}]*)\}", pattern)
    if not match:
        return [pattern.replace("[^", "[!")]
    return [
        result
        for choice in match[1].split(",")
        for result in _without_braces(pattern[: match.start()] + choice.strip() + pattern[match.end() :])
    ]


def _files_below(folder: Path, recursive: bool) -> Iterable[Path]:
    for child in sorted(folder.iterdir()):
        if child.name[0] in "._" and "=" not in child.name:
            continue
        if child.is_file():
            yield child
        elif child.is_dir() and not child.is_symlink() and (recursive or "=" in child.name):
            yield from _files_below(child, recursive)


def find_files(path: str, name_pattern: Optional[str] = None, names: Optional[List[str]] = None) -> Dict[str, str]:
    """The files of a path, with the name that the user sees: {local path: dbfs:/Volumes/...}."""
    special = re.search(r"[*?\[{]", path)
    base_text = path[: path.rindex("/", 0, special.start()) + 1] if special else path
    base = _local_path(base_text)
    if special:
        rest = path[len(base_text) :]
        matches = {m for p in _without_braces(rest) for m in glob.glob(glob.escape(str(base)) + "/" + p)}
        found = []
        for match in sorted(map(Path, matches)):
            found += [match] if match.is_file() else _files_below(match, False)
    elif names is not None:
        found = [base / name for name in names]
        if missing := [file.name for file in found if not file.is_file()]:
            raise DatabricksError("NOT_FOUND", f"[PATH_NOT_FOUND] There is no file '{missing[0]}' in '{path}'")
    elif base.is_dir():
        found = list(_files_below(base, True))
    elif base.is_file():
        found = [base]
    else:
        raise DatabricksError("NOT_FOUND", f"[PATH_NOT_FOUND] Path does not exist: {path}")
    if name_pattern:
        patterns = _without_braces(name_pattern)
        # A pattern with a folder, such as `2026/*.csv`, is for the path below the source.
        found = [
            file
            for file in found
            if any(
                fnmatchcase(
                    str(file.relative_to(base)) if "/" in pattern and base in file.parents else file.name, pattern
                )
                for pattern in patterns
            )
        ]
    if "." in (file.name for file in found):
        raise _error("Invalid path")
    start = re.sub(r"^(dbfs|file):/+", "/", base_text).rstrip("/")
    prefix = "" if path.startswith("file:") or not base_text.startswith(("/Volumes", "dbfs:")) else "dbfs:"
    return {
        str(file): prefix + (f"{start}/{file.relative_to(base).as_posix()}" if file != base else start)
        for file in dict.fromkeys(found)
    }


# ---------------------------------------------------------------------------
# The query


class _Reader(NamedTuple):
    conn: Any
    files: Dict[str, str]
    options: Dict[str, str]  # names in lower case
    partitions: List[str]
    is_copy: bool

    def flag(self, name: str, default: bool = False) -> bool:
        return is_true(self.options[name]) if name in self.options else default

    @property
    def infer(self) -> bool:
        return self.flag("inferschema", self.flag("infercolumntypes", not self.is_copy))

    @property
    def strict(self) -> bool:
        return self.options.get("mode", "").upper() == "FAILFAST"

    def call(self, function: str, **arguments: str) -> str:
        files = "[" + ", ".join(map(sql_string, self.files)) + "]"
        arguments = {**arguments, "filename": sql_string(_FILE)}
        return f"{function}({files}, {', '.join(f'{name} = {value}' for name, value in arguments.items())})"

    def columns(self, source: str) -> List[Tuple[str, Any]]:
        described = self.conn.execute(f"SELECT * FROM {source} LIMIT 0").description
        return [(name, kind) for name, kind, *_ in described if name != _FILE]


def query(
    conn: Any,
    files: Dict[str, str],
    file_format: Optional[str],
    options: Dict[str, str],
    *,
    metadata: bool,
    is_copy: bool,
) -> str:
    """The text of a DuckDB query that gives the rows of the files."""
    options = {re.sub(r"^cloudfiles\.", "", name.lower()): value for name, value in options.items()}
    if not files:
        raise DatabricksError("INVALID_REQUEST", "[CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE] The path has no files")
    kind = _format_of(files, file_format or options.get("format"))
    known = _OPTIONS[""] | _OPTIONS[kind] | _NO_EFFECT
    if unknown := sorted(set(options) - known):
        raise _error(f"MiniLake does not know the option '{unknown[0]}' for files of the format {kind}")
    mode = options.get("mode", "PERMISSIVE").upper()
    if mode not in ("PERMISSIVE", "DROPMALFORMED", "FAILFAST"):
        raise _error(f"'{mode}' is not a mode. Use PERMISSIVE, DROPMALFORMED or FAILFAST")

    partitions = _partitions(files)
    if "partitioncolumns" in options:
        wanted = {name.strip().lower() for name in options["partitioncolumns"].split(",")}
        partitions = [name for name in partitions if name.lower() in wanted]
    reader = _Reader(conn, files, options, partitions, is_copy)
    selected, source, condition = _READERS[kind](reader)
    rescued = not is_copy and "schema" not in options and options.get("schemaevolutionmode", "").lower() != "none"
    if rescued and kind not in ("text", "binaryfile"):
        selected.append("CAST(NULL AS VARCHAR) AS _rescued_data")
    if metadata:
        selected.append(f"{_metadata(files)}[{_FILE}] AS _metadata")
    return f"SELECT {', '.join(selected)} FROM {source}{condition}"


def _format_of(files: Dict[str, str], wanted: Optional[str]) -> str:
    if wanted is None:
        endings = {re.sub(r"\.(gz|zst|bz2)$", "", name.lower()).rpartition(".")[2] for name in files}
        kinds = {_ENDINGS.get(ending) for ending in endings}
        if len(kinds) != 1 or None in kinds:
            raise _error("MiniLake cannot see the format from the names of the files. Add the option format")
        return kinds.pop()
    wanted = wanted.lower()
    if wanted in _SPARK_ONLY:
        raise DatabricksError(
            "NOT_IMPLEMENTED", f"Read files of the format {wanted} with Spark, in a job or a pipeline"
        )
    if wanted not in _FORMATS:
        raise _error(f"'{wanted}' is not a file format. Use one of: {', '.join(sorted(_FORMATS))}")
    return wanted


def _partitions(files: Dict[str, str]) -> List[str]:
    """The columns that the folders name, such as `day` in `day=2026-01-02/a.csv`, if each file has them."""
    names = [[part.split("=", 1)[0] for part in name.split("/")[:-1] if "=" in part] for name in files.values()]
    return names[0] if all(each == names[0] for each in names) else []


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _struct(values: Dict[str, str]) -> str:
    return "{" + ", ".join(f"{sql_string(name)}: {value}" for name, value in values.items()) + "}"


def _metadata(files: Dict[str, str]) -> str:
    rows = []
    for path, shown in files.items():
        stat = Path(path).stat()
        changed = datetime.fromtimestamp(stat.st_mtime, timezone.utc)
        fields = {
            "file_path": sql_string(shown),
            "file_name": sql_string(shown.rsplit("/", 1)[-1]),
            "file_size": f"{stat.st_size}::BIGINT",
            "file_modification_time": f"TIMESTAMP '{changed:%Y-%m-%d %H:%M:%S.%f}'",
        }
        rows.append(_struct(fields))
    return f"MAP([{', '.join(map(sql_string, files))}], [{', '.join(rows)}])"


def _declared(text: str) -> List[Column]:
    """The columns of a schema such as `id INT, tags ARRAY<STRING>`, with DuckDB types."""
    from sqlglot import exp, parse_one
    from sqlglot.errors import SqlglotError

    from minilake import sql_dialect

    try:
        schema = parse_one(f"CREATE TABLE t ({text})", read="databricks").find(exp.Schema)
        columns = [(column.name, column.args["kind"]) for column in schema.expressions]
    except (SqlglotError, KeyError, AttributeError) as e:
        raise _error(f"'{text}' is not a list of columns, such as: id INT, name STRING") from e
    return [(name, sql_dialect.duckdb_type(kind)) for name, kind in columns]


def _cast(reader: _Reader, column: str, kind: str) -> str:
    """A text as a value of this type. A text that does not fit gives NULL, or an error with FAILFAST."""
    attempt = "" if reader.strict else "try_"
    for option, types in (("dateformat", {"DATE"}), ("timestampformat", {"TIMESTAMP", "TIMESTAMPTZ"})):
        if kind.upper() in types and option in reader.options:
            return f"CAST({attempt}strptime({column}, {_layout(reader.options[option])}) AS {kind})"
    return f"{attempt.upper()}CAST({column} AS {kind})"


def _layout(java: str) -> str:
    from minilake import sql_dialect

    return sql_string(sql_dialect.duckdb_date_format(java))


def _fitted(reader: _Reader, wanted: List[Column], found: List[str], *, by_position: bool) -> Tuple[List[str], str]:
    """The columns of a declared schema, and the filter of DROPMALFORMED."""
    by_name = {name.lower(): name for name in found}
    data = [name for name in found if name not in reader.partitions]
    selected, checks, position = [], [], 0
    for name, kind in wanted:
        source = by_name.get(name.lower())
        if by_position and name.lower() not in {partition.lower() for partition in reader.partitions}:
            source = data[position] if position < len(data) else None
            position += 1
        if source is None:
            selected.append(f"CAST(NULL AS {kind}) AS {_quoted(name)}")
            continue
        value = _cast(reader, _quoted(source), kind)
        selected.append(f"{value} AS {_quoted(name)}")
        checks.append(f"({_quoted(source)} IS NULL OR {value} IS NOT NULL)")
    drop = reader.options.get("mode", "").upper() == "DROPMALFORMED"
    return selected, f" WHERE {' AND '.join(checks)}" if drop and checks else ""


def _read_csv(reader: _Reader) -> Tuple[List[str], str, str]:
    options = reader.options
    # read_files expects a header if it has to find the names of the columns.
    header = reader.flag("header", reader.flag("headers", not reader.is_copy and "schema" not in options))
    separator = options.get("sep", options.get("delimiter", ",")).replace("\\t", "\t")
    arguments = {
        "delim": sql_string(separator),
        "header": str(header).lower(),
        "quote": sql_string(options.get("quote", '"')),
        "escape": sql_string(options.get("escape", "\\")),
        "strict_mode": "false",
        "union_by_name": "true",
        "sample_size": "-1",
        "hive_partitioning": str(bool(reader.partitions)).lower(),
    }
    if not reader.strict:
        # DuckDB fills short rows only with one reader, if a text has a line break in it.
        arguments |= {"null_padding": "true", "parallel": "false"}
    if options.get("mode", "").upper() == "DROPMALFORMED":
        arguments["ignore_errors"] = "true"
    for option, argument in (("nullvalue", "nullstr"), ("comment", "comment"), ("encoding", "encoding")):
        if value := options.get(option) or (option == "encoding" and options.get("charset")):
            arguments[argument] = sql_string(value)
    if "skiprows" in options:
        arguments["skip"] = str(_whole_number("skipRows", options["skiprows"]))

    schema = _declared(options["schema"]) if "schema" in options else None
    hints = dict(_declared(options["schemahints"])) if "schemahints" in options else {}
    if schema or not reader.infer:
        arguments["all_varchar"] = "true"
    else:
        for option, argument in (("dateformat", "dateformat"), ("timestampformat", "timestampformat")):
            if option in options:
                arguments[argument] = _layout(options[option])
        names = [name for name, _ in reader.columns(reader.call("read_csv", **arguments))]
        if texts := {name: "'VARCHAR'" for name in names if name.lower() in map(str.lower, hints)}:
            arguments["types"] = _struct(texts)
    source = reader.call("read_csv", **arguments)
    found = reader.columns(source)
    if schema:
        selected, condition = _fitted(reader, schema, [name for name, _ in found], by_position=not header)
        return selected, source, condition
    hinted = {name.lower(): kind for name, kind in hints.items()}
    selected = []
    for position, (name, kind) in enumerate(found):
        unnamed = not header or re.fullmatch(r"column\d+", name)
        shown = f"_c{position}" if unnamed and name not in reader.partitions else name
        value = _quoted(name)
        if shown.lower() in hinted:
            value = _cast(reader, f"CAST({value} AS VARCHAR)", hinted[shown.lower()])
        elif str(kind) == "TIME":
            value = f"CAST({value} AS VARCHAR)"
        selected.append(f"{value} AS {_quoted(shown)}")
    return selected, source, ""


def _whole_number(name: str, value: str) -> int:
    if not value.isdecimal():
        raise _error(f"The option {name} needs a whole number, and not '{value}'")
    return int(value)


def _json_type(kind: Any, only_text: bool) -> str:
    """The type that Databricks finds: a date in JSON stays a text."""
    if kind.id == "list":
        return f"{_json_type(kind.children[0][1], only_text)}[]"
    if kind.id == "struct":
        return f"STRUCT({', '.join(f'{_quoted(name)} {_json_type(part, only_text)}' for name, part in kind.children)})"
    if only_text or str(kind) not in ("BIGINT", "DOUBLE", "BOOLEAN", "HUGEINT", "UBIGINT"):
        return "VARCHAR"
    return "DECIMAL(38, 0)" if str(kind) in ("HUGEINT", "UBIGINT") else str(kind)


def _read_json(reader: _Reader) -> Tuple[List[str], str, str]:
    options = reader.options
    arguments = {
        "format": "'auto'" if reader.flag("multiline") else "'newline_delimited'",
        "union_by_name": "true",
        "hive_partitioning": str(bool(reader.partitions)).lower(),
    }
    if not reader.strict and not reader.flag("multiline"):
        arguments["ignore_errors"] = "true"
    partitions = {name.lower() for name in reader.partitions}
    if "schema" in options:
        schema = _declared(options["schema"])
        columns = {name: kind for name, kind in schema if name.lower() not in partitions}
    else:
        everything = {"sample_size": "-1", "map_inference_threshold": "-1", "field_appearance_threshold": "0"}
        found = reader.columns(reader.call("read_json", **arguments, **everything))
        only_text = reader.flag("primitivesasstring")
        columns = {
            name: _json_type(kind, only_text) if reader.infer or reader.is_copy else "VARCHAR"
            for name, kind in found
            if name.lower() not in partitions
        }
        spelling = {name.lower(): name for name in columns}
        for name, kind in _declared(options["schemahints"]) if "schemahints" in options else []:
            columns[spelling.get(name.lower(), name)] = kind
        schema = [*columns.items(), *((name, "") for name in reader.partitions)]
    if columns:
        arguments["columns"] = _struct({name: sql_string(kind) for name, kind in columns.items()})
    source = reader.call("read_json", **arguments)
    selected = [
        f"CAST({_quoted(name)} AS {kind}) AS {_quoted(name)}" if kind and name.lower() in partitions else _quoted(name)
        for name, kind in schema
    ]
    return selected, source, ""


def _read_parquet(reader: _Reader) -> Tuple[List[str], str, str]:
    partitioned = str(bool(reader.partitions)).lower()
    source = reader.call("read_parquet", union_by_name="true", hive_partitioning=partitioned)
    found = [name for name, _ in reader.columns(source)]
    if "schema" in reader.options:
        selected, condition = _fitted(reader, _declared(reader.options["schema"]), found, by_position=False)
        return selected, source, condition
    hints = (
        {n.lower(): k for n, k in _declared(reader.options["schemahints"])} if "schemahints" in reader.options else {}
    )
    return (
        [
            f"{_cast(reader, _quoted(name), hints[name.lower()])} AS {_quoted(name)}"
            if name.lower() in hints
            else _quoted(name)
            for name in found
        ],
        source,
        "",
    )


def _read_text(reader: _Reader) -> Tuple[List[str], str, str]:
    files = "[" + ", ".join(map(sql_string, reader.files)) + "]"
    if reader.flag("wholetext"):
        return ["content AS value"], f"(SELECT content, filename AS {_FILE} FROM read_text({files}))", ""
    lines = r"string_split(regexp_replace(replace(content, chr(13) || chr(10), chr(10)), '\n$', ''), chr(10))"
    source = f"(SELECT unnest({lines}) AS value, filename AS {_FILE} FROM read_text({files}) WHERE content <> '')"
    return ["value"], source, ""


def _read_binary(reader: _Reader) -> Tuple[List[str], str, str]:
    files = "[" + ", ".join(map(sql_string, reader.files)) + "]"
    source = f"(SELECT *, filename AS {_FILE} FROM read_blob({files}))"
    shown = "MAP([" + ", ".join(map(sql_string, reader.files)) + "], ["
    shown += ", ".join(map(sql_string, reader.files.values())) + "])"
    return (
        [
            f"{shown}[{_FILE}] AS path",
            'CAST(last_modified AS TIMESTAMP) AS "modificationTime"',
            "size AS length",
            "content",
        ],
        source,
        "",
    )


_READERS = {
    "csv": _read_csv,
    "json": _read_json,
    "parquet": _read_parquet,
    "text": _read_text,
    "binaryfile": _read_binary,
}


# ---------------------------------------------------------------------------
# `read_files(...)` in the text of a statement


class Call(NamedTuple):
    path: str
    options: Dict[str, str]
    wants_metadata: bool


def constant(text: str) -> Optional[str]:
    """The value of a constant: a text in quotes, a number, true or false."""
    if text[:1] in ("'", '"') and text[-1:] == text[0] and len(text) > 1:
        value = text[1:-1].replace(text[0] * 2, text[0])
        if settings.sql_dialect == "databricks":
            names = {"t": "\t", "n": "\n", "r": "\r", "0": "\0"}
            value = re.sub(r"\\(.)", lambda match: names.get(match[1], match[1]), value, flags=re.DOTALL)
        return value
    return text if re.fullmatch(r"[+-]?[\d.]+|true|false", text, re.IGNORECASE) else None


def replace_calls(sql: str, tokens: List[Token], name_of: Any) -> str:
    """Put a name in place of each `read_files(...)`. `name_of(call)` makes the view and gives its name."""
    words = [sql[start:end] for _, start, end, _ in tokens]
    edits: List[Tuple[int, int, str]] = []
    wants_metadata = "_metadata" in (word.strip('`"').lower() for word in words)
    for i, word in enumerate(words):
        if word.lower() != "read_files" or words[i + 1 : i + 2] != ["("]:
            continue
        close = _closing(words, i + 1)
        call = _parse_call(sql, tokens, words, i + 2, close)
        name = name_of(Call(*call, wants_metadata))
        # `STREAM read_files(...)` is for a pipeline. A statement reads what is there now.
        first = i - 1 if i and words[i - 1].upper() == "STREAM" else i
        edits.append((tokens[first][1], tokens[close][2], name))
        if wants_metadata:
            edits += _hide_metadata(tokens, words, i)
    for start, end, text in sorted(set(edits), reverse=True):
        sql = sql[:start] + text + sql[end:]
    return sql


def _closing(words: List[str], opening: int) -> int:
    depth = 0
    for i in range(opening, len(words)):
        depth += {"(": 1, ")": -1}.get(words[i], 0)
        if depth == 0:
            return i
    raise _error("A bracket of read_files is not closed")


def _parse_call(sql: str, tokens: List[Token], words: List[str], first: int, close: int) -> Tuple[str, Dict[str, str]]:
    parts: List[List[int]] = [[]]
    for i in range(first, close):
        if words[i] == ",":
            parts.append([])
        else:
            parts[-1].append(i)
    path, options = None, {}
    for position, part in enumerate(parts):
        text = sql[tokens[part[0]][1] : tokens[part[-1]][2]] if part else ""
        option = re.fullmatch(r"`?([\w.]+)`?\s*=>\s*(.+)", text, re.DOTALL)
        value = constant(option[2] if option else text)
        if value is None or (option is None and position):
            raise _error(f"Write the path of read_files as a text, and each option as name => 'value', not: {text}")
        if option:
            options[option[1]] = value
        else:
            path = value
    if path is None:
        raise _error("read_files needs a path")
    return path, options


def _hide_metadata(tokens: List[Token], words: List[str], source: int) -> List[Tuple[int, int, str]]:
    """Leave `_metadata` out of `SELECT *`, as Databricks does. Returns the changes of the text."""
    word = "EXCEPT" if settings.sql_dialect == "databricks" else "EXCLUDE"
    depth, i = 0, source - 1
    stars = []
    in_select = False
    while i >= 0 and depth <= 0:
        depth += {"(": 1, ")": -1}.get(words[i], 0)
        upper = words[i].upper()
        if depth == 0 and upper == "FROM":
            in_select = True
        elif depth == 0 and upper == "SELECT":
            break
        elif (
            depth == 0
            and in_select
            and words[i] == "*"
            and words[i - 1].upper() in ("SELECT", "DISTINCT", "ALL", ",", ".")
        ):
            stars.append(i)
        i -= 1
    edits = []
    for star in stars:
        end = tokens[star][2]
        if words[star + 1].upper() in ("EXCEPT", "EXCLUDE") and words[star + 2] == "(":
            edits.append((tokens[star + 2][2], tokens[star + 2][2], "_metadata, "))
        else:
            edits.append((end, end, f" {word} (_metadata)"))
    return edits


def hide_metadata(sql: str, tokens: List[Token], source: str) -> str:
    """The same for a SELECT that reads a view with the column `_metadata`."""
    words = [sql[start:end] for _, start, end, _ in tokens]
    for start, end, text in sorted(_hide_metadata(tokens, words, words.index(source)), reverse=True):
        sql = sql[:start] + text + sql[end:]
    return sql
