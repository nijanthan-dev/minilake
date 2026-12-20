"""Which version of its data a table has, so that a job can start when the table changes.

A table with files shows its changes in the files, whoever writes them. A table in DuckDB has no
versions, so the SQL API notes each statement that writes.
"""

import re
import time
from pathlib import Path
from typing import Dict, Optional

from minilake import external_tables

_noted: Dict[str, float] = {}  # full name, in lower case -> time of the last write


def note(full_name: str) -> None:
    _noted[full_name.lower()] = time.time()


def forget_all() -> None:
    _noted.clear()


def version(full_name: str) -> Optional[str]:
    """A text that changes when the data changes. None if nothing is known."""
    from minilake.services import unity_catalog

    entries = unity_catalog._state.get("external_tables", {})
    entry = next((entry for name, entry in entries.items() if name.lower() == full_name.lower()), None)
    folder = external_tables.local_path(entry["storage_location"]) if entry else None
    if folder is None:
        noted = _noted.get(full_name.lower())
        return None if noted is None else str(noted)
    return _delta_version(folder) or _files_version(folder)


def _delta_version(folder: Path) -> Optional[str]:
    commits = [path.name for path in (folder / "_delta_log").glob("*.json") if re.fullmatch(r"\d{20}\.json", path.name)]
    return max(commits, default=None)


def _files_version(folder: Path) -> Optional[str]:
    times = [path.stat().st_mtime_ns for path in folder.rglob("*.parquet")]
    return f"{len(times)}-{max(times)}" if times else None
