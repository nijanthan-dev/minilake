"""Read the files of EXTERNAL tables with DuckDB, and append to Parquet tables.

An EXTERNAL table is a registration: its rows are the files in `storage_location`. DuckDB reads
a Delta table with `delta_scan()`. A Parquet table has no log, so the folder itself says which
files belong to it. The rules here are those of Spark:

- A name that starts with `_` or `.` is not data (`_SUCCESS`, `_temporary`, `.part-0.crc`).
- The files are directly in the folder, or in partition folders such as `year=2024/month=01`.
- Files can have different columns. A column that a file does not have is NULL.
- The declared columns come first, in their order. A positional INSERT depends on that.
"""

import os
import re
import uuid
from contextvars import ContextVar
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import unquote

from minilake.config import ensure_writable_dir, is_in_data_dir, settings
from minilake.errors import DatabricksError

SUPPORTED_FORMATS = ("DELTA", "PARQUET")

# Tables that serverless Spark creates without a LOCATION: <catalog>/<schema>/<table>-<id>.
MANAGED_TABLES_DIRNAME = "managed-tables"

# True while the server answers a serverless Spark engine (see app.SparkCatalogMiddleware).
for_spark: ContextVar[bool] = ContextVar("for_spark", default=False)


def sql_string(value: Any) -> str:
    """Quote a value, such as a file path, as a SQL string."""
    return "'" + str(value).replace("'", "''") + "'"


def dialect_string(value: str) -> str:
    """A text in the SQL dialect of the user. Databricks SQL reads '' as two joined texts."""
    if settings.sql_dialect == "databricks":
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return sql_string(value)


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def local_path(storage_location: str) -> Optional[Path]:
    """The path of a location on this machine, or None for a remote store such as `s3://`."""
    scheme = re.match(r"([A-Za-z][A-Za-z0-9+.-]+):/", storage_location)
    if not scheme:
        return Path(storage_location)
    if scheme[1].lower() != "file":
        return None
    return Path("/" + unquote(storage_location[len(scheme[0]) :]).lstrip("/"))


def managed_path(storage_location: Optional[str]) -> Optional[Path]:
    """The folder of a table that Spark made without a LOCATION, or None for another table.

    MiniLake chose that folder, so it belongs to the table: it goes when the table goes.
    """
    path = local_path(storage_location) if storage_location else None
    if path is None:
        return None
    root = (settings.data_dir / MANAGED_TABLES_DIRNAME).resolve()
    path = path.resolve()
    return path if path.is_relative_to(root) and len(path.relative_to(root).parts) == 3 else None


def is_parquet(table: Dict[str, Any]) -> bool:
    # Entries from before version 1.12.1 have no format. They are all Delta tables.
    return table.get("data_source_format") == "PARQUET"


def scan_sql(table: Dict[str, Any], *, allow_empty: bool = True) -> str:
    """The SQL that reads an entry of `external_tables`, for use after `FROM`.

    A Parquet table without files has no rows and its declared columns. A view keeps the SQL that
    it was made with, so it would stay empty: `allow_empty=False` makes that an error.
    """
    if not is_parquet(table):
        return f"delta_scan({sql_string(table['storage_location'])})"

    root = _parquet_root(table)
    columns = ", ".join(f"CAST(NULL AS {sql_type}) AS {_quoted(name)}" for name, sql_type in table["columns"])
    declared_only = f"SELECT {columns} WHERE false"
    if root.is_file():
        return _with_declared_columns(f"read_parquet({sql_string(_glob_literal(root))})", columns and declared_only)

    partitions = _partition_names(root)
    if not partitions and not any(path.is_file() for path in _visible(root)):
        if not allow_empty or not columns:
            raise DatabricksError("INVALID_REQUEST", f"There are no Parquet files in '{table['storage_location']}' yet")
        return f"({declared_only})"

    # A pattern, not a list of files: a view must see the files that arrive after it.
    pattern = "/[!._]*=*/**/[!._]*" if partitions else "/[!._]*"
    options = f"union_by_name = true, hive_partitioning = {str(bool(partitions)).lower()}"
    # Without its declared type, DuckDB guesses: the STRING '01' would become the number 1.
    declared = {name.lower(): sql_type for name, sql_type in table["columns"]}
    types = [f"{sql_string(name)}: {declared[name.lower()]}" for name in partitions if name.lower() in declared]
    if types:
        options += f", hive_types = {{{', '.join(types)}}}"
    files = f"read_parquet({sql_string(_glob_literal(root) + pattern)}, {options})"
    return _with_declared_columns(files, columns and declared_only)


def _with_declared_columns(files: str, declared_only: str) -> str:
    """The rows of `files`, with the columns in the order of `declared_only`, a query without rows."""
    return f"({declared_only} UNION ALL BY NAME SELECT * FROM {files})" if declared_only else files


def parquet_insert_dir(table: Dict[str, Any]) -> Path:
    """The folder for the new file of an INSERT, or an error if the table cannot take one."""
    root = _parquet_root(table)
    if root.is_file():
        reason = "its location is one file, not a folder"
    elif partitions := _partition_names(root):
        reason = f"it has partitions ({', '.join(partitions)}). Write the files with Spark"
    else:
        ensure_writable_dir(root)
        return root
    raise DatabricksError("NOT_IMPLEMENTED", f"minilake cannot INSERT into this Parquet table: {reason}")


def write_parquet(conn, folder: Path, select: str) -> int:
    """Add the rows of `select` as one new file. Returns the number of rows."""
    name = f"part-{uuid.uuid4()}.parquet"
    # Hidden until it is complete, so that no query reads half a file.
    unfinished = folder / f".{name}.tmp"
    try:
        count = conn.execute(f"COPY ({select}) TO {sql_string(unfinished)} (FORMAT PARQUET)").fetchone()[0]
        if is_in_data_dir(folder):
            unfinished.chmod(0o666)
        os.replace(unfinished, folder / name)
    finally:
        unfinished.unlink(missing_ok=True)
    return count


def _parquet_root(table: Dict[str, Any]) -> Path:
    path = local_path(table["storage_location"])
    if path is None:
        raise DatabricksError(
            "NOT_IMPLEMENTED",
            f"minilake reads Parquet tables only from local folders, not from '{table['storage_location']}'",
        )
    return path.absolute()


def _glob_literal(path: Path) -> str:
    """Escape the characters that have a meaning in a DuckDB file pattern."""
    return re.sub(r"([*?\[])", r"[\1]", str(path))


def _visible(folder: Path) -> List[Path]:
    try:
        return sorted(path for path in folder.iterdir() if path.name[0] not in "._")
    except (FileNotFoundError, NotADirectoryError):
        return []


def _partition_names(folder: Path) -> List[str]:
    """The partition columns, from the first partition folder that has a file in it."""
    for child in _visible(folder):
        if "=" in child.name and child.is_dir():
            deeper = _partition_names(child)
            if deeper or any(path.is_file() for path in _visible(child)):
                return [unquote(child.name.split("=", 1)[0]), *deeper]
    return []
