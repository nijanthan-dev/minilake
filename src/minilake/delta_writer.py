"""Append rows to a local Delta table with delta-rs, without a Spark container.

Optional: `pip install "minilake[delta-writer]"`. Without the package, and for each table that
`unsupported_reason` refuses, the Spark job in `services/sql_statements.py` does the write.
"""

import json
import logging
import re
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any, Dict, Optional

from minilake.config import is_in_data_dir

logger = logging.getLogger(__name__)

# 1.6.0 and 1.6.1 write NULL in place of a list that contains a NULL.
_MIN_VERSION = (1, 6, 2)

# A table that has only these settings needs nothing from a writer except an append.
_HARMLESS_SETTINGS = {"delta.appendOnly"}

# The key in the commit information that finds our own commit again after an error.
_WRITE_ID = "minilakeWriteId"


def is_available() -> bool:
    try:
        installed = version("deltalake")
    except PackageNotFoundError:
        return False
    return tuple(int(part) for part in re.findall(r"\d+", installed)[:3]) >= _MIN_VERSION


def _has_constraints(node: Any) -> bool:
    """Whether a Delta schema, at any depth, has a NOT NULL column or a rule in its metadata.

    Examples of a rule: a generated column, an identity column, and the length of a VARCHAR(n).
    """
    if isinstance(node, list):
        return any(_has_constraints(item) for item in node)
    if not isinstance(node, dict):
        return False
    if any(node.get(key) is False for key in ("nullable", "containsNull", "valueContainsNull")):
        return True
    if set(node.get("metadata") or {}) - {"comment"}:
        return True
    return any(_has_constraints(value) for key, value in node.items() if key != "metadata")


def unsupported_reason(location: str) -> Optional[str]:
    """Why Spark has to append to this table, or None if delta-rs can do it.

    The rule accepts only what the tests compare with Spark. It reads the table and changes nothing.
    """
    from deltalake import DeltaTable

    path = Path(location)
    if not path.is_absolute() or not is_in_data_dir(path):
        return "the table is not in the data folder"
    if not (path / "_delta_log").is_dir():
        return "the table has no data yet"
    try:
        table = DeltaTable(location)
        protocol, settings = table.protocol(), table.metadata().configuration
    except Exception as e:
        return f"delta-rs cannot read the table ({type(e).__name__})"
    if protocol.min_reader_version > 1 or protocol.min_writer_version > 2:
        return f"protocol {protocol.min_reader_version}/{protocol.min_writer_version}"
    if special := sorted(key for key in settings if key.startswith("delta.") and key not in _HARMLESS_SETTINGS):
        return f"table settings {special}"
    if _has_constraints(json.loads(table.schema().to_json())):
        return "column constraints"
    return None


def append(location: str, rows: Any, write_id: str) -> None:
    """Append Arrow data in one commit. Raises if the commit is not in the table, or not known to be.

    The write is never tried again here. After an error, the table log tells if the commit is in
    the table: a second try, by us or by Spark, would then write the rows twice.
    """
    from deltalake import CommitProperties, DeltaTable, write_deltalake

    before = DeltaTable(location).version()
    try:
        write_deltalake(
            location, rows, mode="append", commit_properties=CommitProperties(custom_metadata={_WRITE_ID: write_id})
        )
    except Exception as error:
        try:
            table = DeltaTable(location)
            new_commits = list(table.history(table.version() - before)) if table.version() > before else []
        except Exception:
            raise RuntimeError(f"the result of the write is not known, look at the table before a retry: {error}")
        if not any(commit.get(_WRITE_ID) == write_id for commit in new_commits):
            raise
        logger.warning(f"Delta append {write_id} reported an error after its commit")


def _file_sizes(location: str) -> Dict[str, int]:
    from deltalake import DeltaTable

    files = DeltaTable(location).get_add_actions(flatten=True)
    columns = {name: files.column(name).to_pylist() for name in ("path", "size_bytes")}
    return dict(zip(columns["path"], columns["size_bytes"]))


def restore(location: str, to_version: int) -> Dict[str, int]:
    """Add a commit with the files of an old version. Returns the numbers under the names that Spark gives them."""
    from deltalake import DeltaTable

    before = _file_sizes(location)
    DeltaTable(location).restore(to_version)
    after = _file_sizes(location)
    removed = [size for path, size in before.items() if path not in after]
    restored = [size for path, size in after.items() if path not in before]
    return {
        "tableSizeAfterRestore": sum(after.values()),
        "numOfFilesAfterRestore": len(after),
        "numRemovedFiles": len(removed),
        "numRestoredFiles": len(restored),
        "removedFilesSize": sum(removed),
        "restoredFilesSize": sum(restored),
    }
