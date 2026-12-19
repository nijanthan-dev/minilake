"""Optional JSON snapshot persistence for minilake state.

Modules expose get_state()/restore_state()/reset() functions which are
orchestrated here: state is snapshotted to a version-stamped JSON envelope
on shutdown (if MINILAKE_PERSIST=1) and reloaded on startup.
"""

import json
import logging
import os
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Iterable

logger = logging.getLogger(__name__)

FORMAT_VERSION = 1
SUPPORTED_MIN_FORMAT_VERSION = 1
SUPPORTED_MAX_FORMAT_VERSION = 1

# Entries of the loaded snapshot that this process does not hold: their service is off, or it
# could not restore them. They go into the next snapshot unchanged, so that they are not lost.
_kept_modules: dict[str, Any] = {}


def drop_kept_modules(names: Iterable[str] | None = None) -> None:
    """Forget the kept snapshot entries of these modules, or of all modules."""
    for name in list(_kept_modules if names is None else names):
        _kept_modules.pop(name, None)


class StateEnvelope:
    """Version-stamped state snapshot envelope."""

    def __init__(self, modules_state: dict[str, Any]):
        self.format_version = FORMAT_VERSION
        self.modules = modules_state

    def to_dict(self) -> dict:
        return {
            "format_version": self.format_version,
            "modules": self.modules,
        }

    @staticmethod
    def from_dict(data: dict) -> "StateEnvelope":
        """Load from dict, raising if version is incompatible."""
        version = data.get("format_version", 1)
        if version < SUPPORTED_MIN_FORMAT_VERSION or version > SUPPORTED_MAX_FORMAT_VERSION:
            raise ValueError(
                f"Snapshot format version {version} not supported "
                f"(this binary supports {SUPPORTED_MIN_FORMAT_VERSION}-{SUPPORTED_MAX_FORMAT_VERSION})"
            )
        modules = data.get("modules") or {}
        if not isinstance(modules, dict):
            raise ValueError("Snapshot modules must be an object")
        return StateEnvelope(modules)


def _set_aside(snapshot_path: Path) -> None:
    """Rename a snapshot that cannot be read. The next save would overwrite it."""
    target = snapshot_path.with_name(f"{snapshot_path.name}.bad-{time.time_ns()}")
    try:
        snapshot_path.rename(target)
        logger.error(f"The unreadable state snapshot is now {target}. MiniLake starts with no saved state.")
    except OSError as e:
        logger.error(f"Failed to rename the unreadable state snapshot {snapshot_path}: {e}")


async def save_state(
    snapshot_path: Path,
    get_state_funcs: dict[str, Callable[[], dict[str, Any]]],
) -> None:
    """Save state from all modules to a snapshot file."""
    modules_state = {}
    for name, get_state_func in get_state_funcs.items():
        try:
            modules_state[name] = get_state_func()
        except Exception as e:
            logger.warning(f"Failed to get state from {name}: {e}")

    envelope = StateEnvelope({**modules_state, **_kept_modules})
    temporary_path = None
    try:
        # Serialize before touching the current snapshot. A non-serializable
        # module state must not truncate the last good snapshot.
        snapshot_json = json.dumps(envelope.to_dict(), indent=2)
        snapshot_path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=snapshot_path.parent,
            prefix=f".{snapshot_path.name}.",
            suffix=".tmp",
            delete=False,
        ) as f:
            temporary_path = Path(f.name)
            f.write(snapshot_json)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temporary_path, snapshot_path)
        temporary_path = None
        logger.info(f"Saved state snapshot to {snapshot_path}")
    except Exception as e:
        logger.error(f"Failed to save state snapshot to {snapshot_path}: {e}")
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError as e:
                logger.warning(f"Failed to remove temporary state snapshot {temporary_path}: {e}")


async def load_state(
    snapshot_path: Path,
    restore_state_funcs: dict[str, Callable[[dict[str, Any]], None]],
) -> None:
    """Load state from snapshot and restore to all modules."""
    drop_kept_modules()
    if not snapshot_path.exists():
        logger.debug(f"No snapshot file at {snapshot_path}")
        return

    try:
        with open(snapshot_path) as f:
            data = json.load(f)
        envelope = StateEnvelope.from_dict(data)
    except Exception as e:
        logger.error(f"Failed to load state snapshot: {e}")
        _set_aside(snapshot_path)
        return

    _kept_modules.update({name: state for name, state in envelope.modules.items() if name not in restore_state_funcs})
    for name, restore_state_func in restore_state_funcs.items():
        module_state = envelope.modules.get(name)
        if module_state is None:
            continue
        try:
            restore_state_func(module_state)
            logger.info(f"Restored state for {name}")
        except Exception as e:
            _kept_modules[name] = module_state
            logger.warning(
                f"Failed to restore state for {name}: {e}. The snapshot keeps its old entry for {name}, "
                f"so changes to {name} are not saved until a reset."
            )
