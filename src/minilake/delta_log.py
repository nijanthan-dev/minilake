"""The versions of a Delta table, read from its log.

A commit is one file, `_delta_log/<version>.json`. Its `commitInfo` says who did what, and when.
Delta deletes old commit files after a checkpoint, so the oldest versions can be gone.
"""

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List

import pyarrow as pa

from minilake.errors import DatabricksError

_COMMIT_RE = re.compile(r"(\d{20})\.json")

_TEXT_MAP = pa.map_(pa.string(), pa.string())
HISTORY_SCHEMA = pa.schema(
    [
        ("version", pa.int64()),
        ("timestamp", pa.timestamp("us")),
        ("userId", pa.string()),
        ("userName", pa.string()),
        ("operation", pa.string()),
        ("operationParameters", _TEXT_MAP),
        ("job", pa.string()),
        ("notebook", pa.string()),
        ("clusterId", pa.string()),
        ("readVersion", pa.int64()),
        ("isolationLevel", pa.string()),
        ("isBlindAppend", pa.bool_()),
        ("operationMetrics", _TEXT_MAP),
        ("userMetadata", pa.string()),
        ("engineInfo", pa.string()),
    ]
)


@dataclass
class Commit:
    version: int
    milliseconds: int
    info: Dict[str, Any] = field(default_factory=dict)

    @property
    def time(self) -> datetime:
        return datetime.fromtimestamp(self.milliseconds / 1000, timezone.utc)


def _commit_files(folder: Path) -> Dict[int, Path]:
    files = {}
    for path in (folder / "_delta_log").glob("*.json"):
        if match := _COMMIT_RE.fullmatch(path.name):
            files[int(match[1])] = path
    return files


def _read(version: int, path: Path) -> Commit:
    info, in_commit = {}, None
    with path.open(encoding="utf-8") as lines:
        for line in lines:
            # Only these lines: the log of a large write has a line for each of its files.
            if '"commitInfo"' in line:
                info = json.loads(line).get("commitInfo") or info
                in_commit = info.get("inCommitTimestamp")
    milliseconds = in_commit or info.get("timestamp") or int(path.stat().st_mtime * 1000)
    return Commit(version, int(milliseconds), info)


def commits(folder: Path) -> Iterator[Commit]:
    """The commits that the log still has, the newest first."""
    files = _commit_files(folder)
    for version in sorted(files, reverse=True):
        yield _read(version, files[version])


def check_version(folder: Path, name: str, version: int) -> int:
    known = _commit_files(folder)
    if not known:
        raise DatabricksError("INVALID_REQUEST", f"'{name}' is not a Delta table with a log")
    if not min(known) <= version <= max(known):
        raise DatabricksError(
            "INVALID_PARAMETER_VALUE",
            f"[DELTA_VERSION_NOT_FOUND] Cannot time travel '{name}' to version {version}. "
            f"Available versions: [{min(known)}, {max(known)}]",
        )
    return version


def version_at(folder: Path, name: str, moment: datetime) -> int:
    """The version that the table had at this time."""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    wanted = moment.timestamp() * 1000
    oldest = newest = None
    for commit in commits(folder):
        newest = newest or commit
        oldest = commit
        if commit.milliseconds <= wanted:
            if commit is newest and wanted > commit.milliseconds:
                raise DatabricksError(
                    "INVALID_PARAMETER_VALUE",
                    f"[DELTA_TIMESTAMP_GREATER_THAN_COMMIT] The time {moment:%Y-%m-%d %H:%M:%S} is after the latest "
                    f"version of '{name}', which is of {commit.time:%Y-%m-%d %H:%M:%S.%f}",
                )
            return commit.version
    if oldest is None:
        raise DatabricksError("INVALID_REQUEST", f"'{name}' is not a Delta table with a log")
    raise DatabricksError(
        "INVALID_PARAMETER_VALUE",
        f"[DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION] The time {moment:%Y-%m-%d %H:%M:%S} is before the oldest "
        f"version of '{name}', which is of {oldest.time:%Y-%m-%d %H:%M:%S.%f}",
    )


def _as_text(values: Any) -> Dict[str, str]:
    return {
        str(key): value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
        for key, value in (values or {}).items()
    }


def history(folder: Path) -> List[List[Any]]:
    """The rows of `DESCRIBE HISTORY`, in the order of HISTORY_SCHEMA."""
    rows = []
    for commit in commits(folder):
        info = commit.info
        rows.append(
            [
                commit.version,
                commit.time.replace(tzinfo=None),
                info.get("userId"),
                info.get("userName"),
                info.get("operation"),
                _as_text(info.get("operationParameters")),
                json.dumps(info["job"]) if info.get("job") else None,
                json.dumps(info["notebook"]) if info.get("notebook") else None,
                info.get("clusterId"),
                info.get("readVersion"),
                info.get("isolationLevel"),
                info.get("isBlindAppend"),
                _as_text(info.get("operationMetrics")),
                info.get("userMetadata"),
                info.get("engineInfo") or info.get("clientVersion"),
            ]
        )
    return rows


def history_table(rows: List[List[Any]]) -> pa.Table:
    return pa.table([list(column) for column in zip(*rows)], schema=HISTORY_SCHEMA)
