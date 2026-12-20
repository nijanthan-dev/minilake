"""Databricks notebooks on this machine: their cells, their magic commands and `dbutils`.

This file has two jobs:

- MiniLake reads a notebook with `load_notebook`, to refuse one that cannot run before it starts
  a container. Then it copies this file next to a launcher, and the container runs `main`.
- The serverless images have it as the module `dbruntime`. The Databricks SDK looks for that name,
  so `from databricks.sdk.runtime import dbutils` works in Python files and wheels too.

It uses only the standard library and works with Python 3.8, which older Spark images have.

`dbutils` uses the files that MiniLake shares with its containers, so it needs no network. Only
the secrets come from the API.
"""

import __future__

import ast
import base64
import functools
import importlib
import json
import linecache
import os
import posixpath
import re
import shlex
import shutil
import site
import subprocess
import sys
import tempfile
import traceback
import types
import urllib.error
import urllib.parse
import urllib.request
import warnings
from pathlib import Path
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

# ----------------------------------------------------------------------------------------------
# Reading a notebook
# ----------------------------------------------------------------------------------------------


class NotebookError(ValueError):
    """A notebook, or a cell in it, that cannot run here."""


class Step(NamedTuple):
    """A part of a cell that runs in one go."""

    kind: str  # python, sql, sh, fs, pip, restart or widgets
    text: str
    file: str  # the name that an error message shows
    line: int  # where the text starts in that file
    cell: int  # counts through the notebook and the notebooks that it includes


class _Line(NamedTuple):
    number: int
    text: str
    magic: bool


_HEADERS = {
    "-- Databricks notebook source": "sql",
    "// Databricks notebook source": "scala",
}
_COMMENTS = {"python": "#", "sql": "--"}
_EXTENSIONS = ("", ".py", ".ipynb", ".sql", ".scala", ".r")
_MAGIC_RE = re.compile(r"\s*%([\w-]+)\s*(.*)", re.DOTALL)
_RUN_ARGUMENT_RE = re.compile(r"""\$([\w.-]+)\s*=\s*("[^"]*"|'[^']*'|\S+)""")

# These decide what a whole cell is. The others are one line in a Python cell.
_CELL_MAGICS = {"python", "sql", "sh", "fs", "run", "md", "md-sandbox", "skip"}
_TEXT_MAGICS = {"md", "md-sandbox", "skip"}
# They change how a notebook looks or reloads files, which makes no difference in a job.
_IGNORED_LINE_MAGICS = {"matplotlib", "autoreload"}


def find_notebook(path: Path) -> Optional[Path]:
    """The file of a notebook. Its path can leave out the extension, as on Databricks."""
    for extension in _EXTENSIONS:
        candidate = path.with_name(path.name + extension)
        if candidate.is_file():
            return candidate
    return None


def load_notebook(path: str, data_dir: str) -> List[Step]:
    """The steps of a notebook in their order, with the notebooks of `%run` in their place."""
    return _Loader(data_dir).load(Path(path), ())


def resolve_notebook(reference: str, folder: Path, data_dir: str) -> Optional[Path]:
    """The file of the notebook that `%run` or `dbutils.notebook.run` names."""
    if reference.startswith("/"):
        # On Databricks, /Users/me and /Workspace/Users/me are the same folder.
        root = Path(data_dir) / "workspace"
        candidates = [root / reference.lstrip("/"), root / "Workspace" / reference.lstrip("/")]
    else:
        candidates = [folder / reference]
    allowed = Path(data_dir).resolve()
    for candidate in candidates:
        found = find_notebook(candidate)
        if found is not None and allowed in found.resolve().parents:
            return Path(os.path.normpath(str(found)))
    return None


class _Loader:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.cell = 0

    def load(self, path: Path, parents: Tuple[Path, ...]) -> List[Step]:
        if path.resolve() in parents:
            raise NotebookError(f"The notebook '{path.name}' includes itself with %run.")
        parents = (*parents, path.resolve())
        try:
            source = path.read_bytes().decode("utf-8-sig").replace("\r\n", "\n")
        except UnicodeDecodeError as e:
            raise NotebookError(f"The notebook is not UTF-8 text: {e}") from e

        steps: List[Step] = []
        language, cells = _cells(source, str(path))
        for position, (file, lines) in enumerate(cells, 1):
            self.cell += 1
            for kind, text, line in self._steps(lines, language, position):
                if kind != "run":
                    steps.append(Step(kind, text, file, line, self.cell))
                    continue
                where = f"Cell {position}, line {line}"
                reference, arguments = _run_arguments(text, where)
                included = resolve_notebook(reference, path.parent, self.data_dir)
                if included is None:
                    raise NotebookError(f"{where}: The notebook '{reference}' of %run does not exist.")
                if arguments:
                    steps.append(Step("widgets", json.dumps(arguments), file, line, self.cell))
                try:
                    steps += self.load(included, parents)
                except NotebookError as e:
                    raise NotebookError(f"{where}: In '{reference}': {e}") from e
        return steps

    def _steps(self, lines: List[_Line], language: str, cell: int) -> List[Tuple[str, str, int]]:
        """(kind, text, line) of each part of a cell."""
        first = next((i for i, line in enumerate(lines) if line.magic and line.text.strip()), None)
        if first is None:
            return [_block(language, lines)] if _has_text(lines) else []
        name, rest = _magic(lines[first], cell)
        if name not in _CELL_MAGICS:
            return _python_steps(lines, cell)
        if any(line.text.strip() and not line.text.lstrip().startswith(("#", "--")) for line in lines[:first]):
            raise _unsupported(lines[first], cell, f"%{name}", "It must be the first line of its cell.")
        if name in _TEXT_MAGICS:
            return []
        body = [lines[first]._replace(text=rest, magic=False)]
        body += [line._replace(magic=line.text.startswith(("%", "!"))) for line in lines[first + 1 :]]
        if name == "python":
            return _python_steps(body, cell)
        return [_block(name, body)]


def _cells(source: str, path: str) -> Tuple[str, List[Tuple[str, List[_Line]]]]:
    """The language of a notebook, and (name for error messages, lines) of each cell."""
    if source.lstrip().startswith("{") and '"nbformat"' in source:
        return _jupyter_cells(source, path)
    # Not splitlines(): that also splits at characters that are legal inside a Python string.
    lines = source.split("\n")
    language = _HEADERS.get(lines[0].strip(), "python")
    if language == "scala":
        raise NotebookError("This is a Scala notebook. Only Python and SQL notebooks can run.")
    comment = re.escape(_COMMENTS[language])
    separator = re.compile(comment + r" COMMAND -+\s*")
    magic = re.compile(comment + r" MAGIC\b ?(.*)")
    cells: List[Tuple[str, List[_Line]]] = [(path, [])]
    for number, text in enumerate(lines, 1):
        if separator.fullmatch(text):
            cells.append((path, []))
            continue
        match = magic.fullmatch(text)
        cells[-1][1].append(_Line(number, match.group(1) if match else text, bool(match)))
    return language, cells


def _jupyter_cells(source: str, path: str) -> Tuple[str, List[Tuple[str, List[_Line]]]]:
    try:
        document = json.loads(source)
    except ValueError as e:
        raise NotebookError(f"The notebook is not a valid .ipynb file: {e}") from e
    metadata = document.get("metadata") or {}
    language = (metadata.get("application/vnd.databricks.v1+notebook") or {}).get("language")
    language = language or (metadata.get("language_info") or {}).get("name") or "python"
    if language not in _COMMENTS:
        raise NotebookError(f"This is a notebook in {language}. Only Python and SQL notebooks can run.")
    cells = []
    for position, cell in enumerate(document.get("cells") or [], 1):
        text = cell.get("source") or ""
        text = "".join(text) if isinstance(text, list) else text
        lines = text.split("\n") if cell.get("cell_type") == "code" else []
        file = f"{path} [cell {position}]"
        # So that an error message can show the line, which has another number in the file.
        linecache.cache[file] = (len(text), None, [line + "\n" for line in lines], file)
        cells.append((file, [_Line(n, line, line.startswith(("%", "!"))) for n, line in enumerate(lines, 1)]))
    return language, cells


def _magic(line: _Line, cell: int) -> Tuple[str, str]:
    """(name, text after it) of a magic line."""
    text = line.text
    if text.startswith("!"):
        return "!", text[1:]
    match = _MAGIC_RE.fullmatch(text)
    if not match:
        raise _unsupported(line, cell, text.strip())
    if match.group(1) == "load_ext" and match.group(2).strip() == "autoreload":
        return "autoreload", ""
    if match.group(1) not in _CELL_MAGICS | _IGNORED_LINE_MAGICS | {"pip", "restart_python"}:
        raise _unsupported(line, cell, "%" + match.group(1))
    return match.group(1), match.group(2)


def _unsupported(line: _Line, cell: int, what: str, reason: str = "") -> NotebookError:
    reason = reason or "These magic commands can be used: %python, %sql, %pip, %run, %sh, %fs and %md."
    return NotebookError(f"Cell {cell}, line {line.number}: '{what}' is not supported. {reason}")


def _has_text(lines: List[_Line]) -> bool:
    return any(line.text.strip() for line in lines)


def _block(kind: str, lines: List[_Line]) -> Tuple[str, str, int]:
    return kind, "\n".join(line.text for line in lines), lines[0].number


def _python_steps(lines: List[_Line], cell: int) -> List[Tuple[str, str, int]]:
    """Split a Python cell at its magic lines, such as `%pip install`."""
    steps: List[Tuple[str, str, int]] = []
    code: List[_Line] = []

    def end_code() -> None:
        if _has_text(code):
            steps.append(_block("python", code))
        code.clear()

    remaining = iter(lines)
    for line in remaining:
        if not line.magic or not line.text.strip():
            code.append(line._replace(text="") if line.magic else line)
            continue
        name, rest = _magic(line, cell)
        while rest.endswith("\\"):
            rest = rest[:-1] + " " + next(remaining, _Line(0, "", True)).text
        if name in _CELL_MAGICS:
            raise _unsupported(line, cell, f"%{name}", "It must be the first line of its cell.")
        end_code()
        if name not in _IGNORED_LINE_MAGICS:
            steps.append(({"!": "sh", "restart_python": "restart"}.get(name, name), rest, line.number))
    end_code()
    return steps


def _run_arguments(text: str, where: str) -> Tuple[str, Dict[str, str]]:
    """The path and the arguments of `%run ./path $name="value"`."""
    text = " ".join(text.split("\n")).strip()
    path = _RUN_ARGUMENT_RE.split(text)[0].strip().strip("\"'")
    if not path:
        raise NotebookError(f"{where}: %run needs the path of a notebook.")
    return path, {name: value.strip("\"'") for name, value in _RUN_ARGUMENT_RE.findall(text)}


_SQL_TOKEN_RE = re.compile(
    r"""'(?:[^'\\]|\\.|'')*' | "(?:[^"\\]|\\.|"")*" | `(?:[^`]|``)*`   # text and quoted names
      | --[^\n]* | /\*.*?\*/                                            # comments
      | (?P<end>;) | (?<![:\w]):(?P<parameter>[A-Za-z_]\w*) | (?P<word>[A-Za-z_]\w*) | .""",
    re.VERBOSE | re.DOTALL,
)


def split_sql(text: str) -> List[Tuple[str, List[str]]]:
    """(statement, names of its `:name` parameters) for each statement.

    A SQL script (`BEGIN ... END`) has statements inside, so the rest of the text stays together.
    """
    result = []
    start, parameters, words, script = 0, [], [], False
    for token in _SQL_TOKEN_RE.finditer(text):
        if token.group("word"):
            words.append(token.group("word").upper())
            # `BEGIN TRANSACTION` is a normal statement.
            script = script or (len(words) > 1 and words[-2] == "BEGIN" and words[-1] != "TRANSACTION")
        elif token.group("parameter"):
            parameters.append(token.group("parameter"))
        elif token.group("end") and not script:
            if words:
                result.append((text[start : token.start()].strip(), parameters))
            start, parameters, words = token.end(), [], []
    if words:
        result.append((text[start:].strip().rstrip(";"), parameters))
    return result


# ----------------------------------------------------------------------------------------------
# dbutils
# ----------------------------------------------------------------------------------------------


class ExecutionError(Exception):
    """An error of `dbutils`. Databricks uses this name and puts the Java error in the text."""

    def __init__(self, call: str, java_error: str, message: str):
        super().__init__(f"An error occurred while calling {call}.\n: {java_error}: {message}")


class NotebookExit(Exception):
    """Ends the notebook. `dbutils.notebook.exit` raises it."""


class FileInfo(NamedTuple):
    path: str
    name: str
    size: int
    modificationTime: int

    def isDir(self) -> bool:
        return self.name.endswith("/")

    def isFile(self) -> bool:
        return not self.isDir()


class MountInfo(NamedTuple):
    mountPoint: str
    source: str
    encryptionType: str


class SecretMetadata(NamedTuple):
    key: str


class SecretScope(NamedTuple):
    name: str

    def getName(self) -> str:
        return self.name


class _Utility:
    """One part of `dbutils`. Its help comes from the documentation of its methods."""

    def __init__(self, runtime: "Runtime"):
        self._runtime = runtime

    def help(self, name: Optional[str] = None) -> None:
        for command in [name] if name else [n for n in dir(type(self)) if not n.startswith("_") and n != "help"]:
            print(f"{command}: {' '.join((getattr(type(self), command).__doc__ or '').split())}")


class _Fs(_Utility):
    """Files in volumes, in the DBFS root and in the workspace."""

    def _local(self, path: str, call: str) -> Path:
        """The file on this machine. A path without `file:` starts at the DBFS root."""
        scheme, separator, rest = path.partition(":/")
        if not separator:
            scheme, rest = "dbfs", path
        if scheme not in ("dbfs", "file"):
            raise ExecutionError(
                call,
                "java.lang.UnsupportedOperationException",
                f"{path}: cloud storage is not available here. Use a volume, as in /Volumes/<catalog>/<schema>/<volume>.",
            )
        clean = posixpath.normpath("/" + rest.lstrip("/"))
        data_dir = Path(self._runtime.data_dir)
        parts = clean.strip("/").split("/")
        if parts[0] == "Volumes":
            volume = data_dir.joinpath("volumes", *parts[1:4])
            if len(parts) > 4 and not volume.is_dir():
                raise _not_found(call, f"The volume '{'.'.join(parts[1:4])}' does not exist: {path}")
            return data_dir.joinpath("volumes", *parts[1:])
        if parts[0] == "Workspace":
            return data_dir.joinpath("workspace", *parts)
        return Path(clean) if scheme == "file" else data_dir / "dbfs" / clean.lstrip("/")

    def _find(self, path: str, call: str) -> Path:
        local = self._local(path, call)
        if not local.exists():
            raise _not_found(call, path)
        return local

    def ls(self, path: str) -> List[FileInfo]:
        """Lists the contents of a folder."""
        local = self._find(path, "o.ls")
        prefix, separator, rest = path.partition(":/")
        if not separator:
            prefix, rest = "dbfs", path
        name = f"{prefix}:{posixpath.normpath('/' + rest.lstrip('/')).rstrip('/')}"
        if local.is_file():
            return [_file_info(local, name)]
        return [
            _file_info(child, f"{name}/{child.name}") for child in sorted(local.iterdir()) if not _is_checksum(child)
        ]

    def head(self, file: str, max_bytes: int = 65536, maxBytes: Optional[int] = None) -> str:
        """Returns up to the first 'max_bytes' bytes of a file as text in UTF-8."""
        limit = maxBytes or max_bytes
        with self._find(file, "o.head").open("rb") as stream:
            content = stream.read(limit + 1)
        if len(content) > limit:
            print(f"[Truncated to first {limit} bytes]")
        return content[:limit].decode("utf-8", "replace")

    def put(self, file: str, contents: str, overwrite: bool = False) -> bool:
        """Writes text to a file, encoded in UTF-8."""
        local = self._local(file, "o.put")
        if local.exists() and not overwrite:
            raise ExecutionError("o.put", "org.apache.hadoop.fs.FileAlreadyExistsException", f"{file} already exists")
        local.parent.mkdir(parents=True, exist_ok=True)
        content = contents.encode()
        _remove_checksum(local)
        local.write_bytes(content)
        print(f"Wrote {len(content)} bytes.")
        return True

    def mkdirs(self, path: str) -> bool:
        """Creates a folder, and the folders above it."""
        self._local(path, "o.mkdirs").mkdir(parents=True, exist_ok=True)
        return True

    def cp(self, source: str, destination: str, recurse: bool = False) -> bool:
        """Copies a file or a folder."""
        self._copy(source, destination, recurse, "o.cp")
        return True

    def mv(self, source: str, destination: str, recurse: bool = False) -> bool:
        """Moves a file or a folder."""
        _delete(self._copy(source, destination, recurse, "o.mv"))
        return True

    def _copy(self, source: str, destination: str, recurse: bool, call: str) -> Path:
        local = self._find(source, call)
        target = self._local(destination, call)
        if local.is_dir():
            if not recurse:
                raise ExecutionError(
                    call, "java.io.IOException", f"Cannot copy the folder {source} unless recurse is set to true"
                )
            if local in (target, *target.parents):
                raise ExecutionError(call, "java.io.IOException", f"Cannot copy {source} into itself")
            for child in sorted(local.rglob("*")):
                if _is_checksum(child):
                    continue
                copy = target / child.relative_to(local)
                if child.is_dir():
                    copy.mkdir(parents=True, exist_ok=True)
                else:
                    copy.parent.mkdir(parents=True, exist_ok=True)
                    _remove_checksum(copy)
                    shutil.copyfile(str(child), str(copy))
            target.mkdir(parents=True, exist_ok=True)
            return local
        if target.is_dir() or destination.endswith("/"):
            target = target / local.name
        if target == local:
            raise ExecutionError(call, "java.io.IOException", f"{source} and {destination} are the same file")
        target.parent.mkdir(parents=True, exist_ok=True)
        _remove_checksum(target)
        shutil.copyfile(str(local), str(target))
        return local

    def rm(self, path: str, recurse: bool = False) -> bool:
        """Removes a file or a folder. Returns False if there is nothing to remove."""
        local = self._local(path, "o.rm")
        if not local.exists():
            return False
        if local.is_dir() and not recurse and any(local.iterdir()):
            raise ExecutionError("o.rm", "java.io.IOException", f"Directory {path} is not empty. Use recurse=True")
        _delete(local)
        return True

    def mounts(self) -> List[MountInfo]:
        """Lists the mounts. There are none here, because a mount needs cloud storage."""
        return []

    def refreshMounts(self) -> bool:
        """Does nothing, because there are no mounts."""
        return True

    def mount(self, *args: Any, **kwargs: Any) -> bool:
        """Not available. Use a volume."""
        raise ExecutionError(
            "o.mount", "java.lang.UnsupportedOperationException", "A mount needs cloud storage. Use a volume instead."
        )

    updateMount = unmount = mount


def _not_found(call: str, message: str) -> ExecutionError:
    return ExecutionError(call, "java.io.FileNotFoundException", message)


def _file_info(local: Path, path: str) -> FileInfo:
    status = local.stat()
    end = "/" if local.is_dir() else ""
    size = 0 if end else status.st_size
    return FileInfo(path + end, path.rsplit("/", 1)[1] + end, size, int(status.st_mtime * 1000))


def _delete(local: Path) -> None:
    if local.is_dir():
        shutil.rmtree(str(local))
    else:
        _remove_checksum(local)
        local.unlink()


# Spark writes `.<name>.crc` next to a local file. Databricks has no such files. An old one makes
# Spark refuse the file, so it must go when the content changes.
def _is_checksum(local: Path) -> bool:
    return local.name.startswith(".") and local.name.endswith(".crc")


def _remove_checksum(local: Path) -> None:
    checksum = local.with_name(f".{local.name}.crc")
    if checksum.exists():
        checksum.unlink()


class _Secrets(_Utility):
    """The secrets of MiniLake."""

    def get(
        self,
        scope: Optional[str] = None,
        key: Optional[str] = None,
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
    ) -> str:
        """Returns the text of a secret."""
        return self.getBytes(scope, key, catalog, schema).decode()

    def getBytes(
        self,
        scope: Optional[str] = None,
        key: Optional[str] = None,
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
    ) -> bytes:
        """Returns the bytes of a secret."""
        if catalog or schema or scope is None or key is None:
            raise ValueError("Use dbutils.secrets.get(scope, key). Secrets in Unity Catalog are not supported here.")
        value = base64.b64decode(self._runtime.api("secrets/get", scope=scope, key=key)["value"])
        self._runtime.hide(value.decode("utf-8", "replace"))
        return value

    def list(self, scope: str) -> List[SecretMetadata]:
        """Lists the names of the secrets in a scope."""
        return [SecretMetadata(s["key"]) for s in self._runtime.api("secrets/list", scope=scope).get("secrets") or []]

    def listScopes(self) -> List[SecretScope]:
        """Lists the scopes."""
        return [SecretScope(s["name"]) for s in self._runtime.api("secrets/scopes/list").get("scopes") or []]


class _Widgets(_Utility):
    """The parameters of a notebook. A value that the run sends comes before a default value."""

    def text(self, name: str, defaultValue: str, label: Optional[str] = None) -> None:
        """Creates a widget for text."""
        self._runtime.widgets.setdefault(name, str(defaultValue))

    def combobox(self, name: str, defaultValue: str, choices: List[str], label: Optional[str] = None) -> None:
        """Creates a widget with choices that also takes other values."""
        self.text(name, defaultValue)

    def dropdown(self, name: str, defaultValue: str, choices: List[str], label: Optional[str] = None) -> None:
        """Creates a widget with choices."""
        self._create(name, defaultValue, choices, [defaultValue])

    def multiselect(self, name: str, defaultValue: str, choices: List[str], label: Optional[str] = None) -> None:
        """Creates a widget with choices that can have more than one value. A comma separates them."""
        self._create(name, defaultValue, choices, str(defaultValue).split(","))

    def _create(self, name: str, default: str, choices: List[str], defaults: List[str]) -> None:
        missing = [value for value in defaults if value not in choices]
        if missing:
            raise ValueError(f"The default value '{missing[0]}' of the widget '{name}' is not one of its choices.")
        self.text(name, default)

    def get(self, name: str) -> str:
        """Returns the value of a widget."""
        if name not in self._runtime.widgets:
            raise ExecutionError(
                "o.getArgument",
                "com.databricks.dbutils_v1.InputWidgetNotDefined",
                f"No input widget named {name} is defined",
            )
        return self._runtime.widgets[name]

    def getAll(self) -> Dict[str, str]:
        """Returns the names and values of all widgets."""
        return dict(self._runtime.widgets)

    def getArgument(self, name: str, defaultValue: Optional[str] = None) -> Optional[str]:
        """Returns the value of a widget, or the default value if there is no such widget."""
        return self._runtime.widgets.get(name, defaultValue)

    def remove(self, name: str) -> None:
        """Removes a widget."""
        self._runtime.widgets.pop(name, None)

    def removeAll(self) -> None:
        """Removes all widgets."""
        self._runtime.widgets.clear()


class _Option:
    """A Scala Option, which the notebook context uses for its values."""

    def __init__(self, value: Any):
        self._value = value

    def get(self) -> Any:
        return self._value

    def getOrElse(self, default: Any) -> Any:
        return default if self._value is None else self._value

    def isDefined(self) -> bool:
        return self._value is not None


class _Context:
    """The part of the notebook context that programs use most."""

    def __init__(self, runtime: "Runtime"):
        self._values = {
            "notebookPath": runtime.notebook_path(),
            "apiUrl": runtime.host,
            "apiToken": runtime.token,
        }

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return lambda: _Option(self._values.get(name))

    def toJson(self) -> str:
        extra = {"api_url": self._values["apiUrl"], "notebook_path": self._values["notebookPath"]}
        return json.dumps({"extraContext": extra, "tags": {}})

    safeToJson = toJson


class _Notebook(_Utility):
    """Other notebooks, and the end of this one."""

    def exit(self, value: Any = "") -> None:
        """Ends the notebook with a value."""
        raise NotebookExit(str(value))

    def run(self, path: str, timeout_seconds: int = 0, arguments: Optional[Dict[str, Any]] = None) -> str:
        """Runs another notebook with the same Spark, and returns its exit value. 0 means no time limit."""
        return self._runtime.run_notebook(path, timeout_seconds, arguments or {})

    def getContext(self) -> _Context:
        """Returns the path of the notebook, and the address and token of the API."""
        return _Context(self._runtime)

    @property
    def entry_point(self) -> Any:
        """The way to the context that older programs use."""
        notebook = types.SimpleNamespace(getContext=self.getContext)
        return types.SimpleNamespace(getDbutils=lambda: types.SimpleNamespace(notebook=lambda: notebook))


class _TaskValues(_Utility):
    """Small values that one task of a job gives to the tasks after it."""

    _MAX_BYTES = 48 * 1024

    def set(self, key: str, value: Any) -> None:
        """Sets a value. It does nothing in a notebook that no job runs."""
        if len(json.dumps(value).encode()) > self._MAX_BYTES:
            raise ValueError(f"The task value '{key}' is larger than 48 KiB.")
        if self._runtime.in_job:
            self._runtime.output["task_values"][key] = value
            self._runtime.save_output()

    def get(self, taskKey: str, key: str, default: Any = None, debugValue: Any = None) -> Any:
        """Returns a value of an earlier task. A notebook that no job runs gets debugValue."""
        if not self._runtime.in_job:
            if debugValue is None:
                raise TypeError("Must pass debugValue when calling get outside of a job context.")
            return debugValue
        values = self._runtime.context.get("task_values") or {}
        if key in values.get(taskKey, {}):
            return values[taskKey][key]
        if default is None:
            raise ValueError(f"The task '{taskKey}' has no value '{key}', and there is no default.")
        return default


class _Library(_Utility):
    def restartPython(self) -> None:
        """Starts Python again at the next cell. The Spark session stays, with its temporary views."""
        self._runtime.restart()


class _Data(_Utility):
    def summarize(self, df: Any, precise: bool = False) -> None:
        """Shows statistics of a DataFrame."""
        display(df.summary() if hasattr(df, "summary") else df.describe())


class DBUtils:
    """`dbutils`. Programs also make it with `DBUtils(spark)`, from `pyspark.dbutils`."""

    def __init__(self, spark: Any = None, runtime: Optional["Runtime"] = None):
        runtime = runtime or current_runtime()
        self.fs = _Fs(runtime)
        self.secrets = _Secrets(runtime)
        self.widgets = _Widgets(runtime)
        self.notebook = _Notebook(runtime)
        self.jobs = types.SimpleNamespace(taskValues=_TaskValues(runtime))
        self.library = _Library(runtime)
        self.data = _Data(runtime)

    def help(self) -> None:
        print("fs, secrets, widgets, notebook, jobs.taskValues, library and data. For more: dbutils.fs.help()")


# ----------------------------------------------------------------------------------------------
# The other names that Databricks gives a notebook
# ----------------------------------------------------------------------------------------------


class Unavailable:
    """Stands for a name that does not work here, and says why when a program uses it."""

    def __init__(self, message: str):
        self._message = message

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__"):
            raise AttributeError(name)
        raise RuntimeError(self._message)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        raise RuntimeError(self._message)


NO_SPARK = "There is no Spark when MINILAKE_JOB_EXECUTOR=subprocess. Use the docker job executor."
NO_SPARK_CONTEXT = "sc is not available on serverless compute. Use spark, with DataFrames."


# The names that Databricks gives a notebook or a Python file.
NAMES = frozenset("spark sc sqlContext sql table udf dbutils display displayHTML getArgument".split())


def display(value: Any = None, *args: Any, **kwargs: Any) -> None:
    if callable(getattr(value, "show", None)):
        value.show()
    elif value is not None:
        print(value)


def displayHTML(html: str) -> None:
    print(html)


class UserNamespaceInitializer:
    """The Databricks SDK gets `dbutils`, `spark` and the other names here."""

    @staticmethod
    def getOrCreate() -> "UserNamespaceInitializer":
        return UserNamespaceInitializer()

    def get_namespace_globals(self) -> Dict[str, Any]:
        return current_runtime().names()


# ----------------------------------------------------------------------------------------------
# The run of a notebook
# ----------------------------------------------------------------------------------------------

_runtime: Optional["Runtime"] = None

# Starts Python for a notebook: its `__main__` is empty, so functions of the notebook can go to Spark.
_BOOT = (
    "import sys; sys.dont_write_bytecode = True; sys.path.insert(0, sys.argv[1]); "
    "import dbruntime; dbruntime.main(globals())"
)
_FUTURE_FLAGS = functools.reduce(
    lambda flags, name: flags | getattr(__future__, name).compiler_flag, __future__.all_feature_names, 0
)
_CREATE_WIDGET_RE = re.compile(
    r"""CREATE\s+WIDGET\s+(TEXT|DROPDOWN|COMBOBOX|MULTISELECT)\s+`?([\w.-]+)`?\s+DEFAULT\s+("[^"]*"|'[^']*')"""
    r"(?:\s+CHOICES\s+(.+))?",
    re.IGNORECASE | re.DOTALL,
)
_REMOVE_WIDGET_RE = re.compile(r"REMOVE\s+WIDGET\s+`?([\w.-]+)`?", re.IGNORECASE)


def current_runtime() -> "Runtime":
    """The runtime of the notebook, or a small one for a Python file, a wheel or JupyterLab."""
    global _runtime
    if _runtime is None:
        _runtime = Runtime({})
    return _runtime


class Runtime:
    """What `dbutils` and the cells of one notebook share.

    The context is a JSON object:

        path         the file of the notebook
        data_dir     the folder that MiniLake and its containers share
        spark        "connect" (serverless), "classic", or nothing if there is no Spark
        spark_conf   settings for a classic Spark session
        own_session  True if this Python must join a Spark that already runs
        session_id   the Spark Connect session that a restarted Python joins again
        widgets      the parameters of the run
        in_job       True for the notebook of a task, and not for one that it starts
        task_values  {task: {name: value}} of the earlier tasks
        output       the file for the exit value and the task values
        next_cell    the first cell to run, after a restart of Python
        names        for a Python file and not a notebook: the names such as `spark` that it needs
        secrets      the texts that the output must not show. Only in a file that this user can read
    """

    def __init__(self, context: Dict[str, Any]):
        self.context = context
        self.path = context.get("path")
        self.data_dir = context.get("data_dir") or os.environ.get("MINILAKE_DATA_DIR") or "/data"
        self.in_job = bool(context.get("in_job"))
        self.widgets: Dict[str, str] = dict(context.get("widgets") or {})
        self.output: Dict[str, Any] = {"result": None, "task_values": dict(context.get("own_task_values") or {})}
        self.host = (os.environ.get("DATABRICKS_HOST") or os.environ.get("MINILAKE_HOST") or "").rstrip("/")
        self.token = os.environ.get("DATABRICKS_TOKEN") or "minilake"
        self.arguments = sys.argv[1:]
        self.cell = 0
        self.spark: Any = None
        self._flags = 0
        self._secrets: List[str] = list(context.get("secrets") or [])
        self._names: Optional[Dict[str, Any]] = None
        self.dbutils = DBUtils(runtime=self)

    # Names

    def names(self) -> Dict[str, Any]:
        """The names that Databricks gives a notebook."""
        if self._names is None:
            self.spark = self._get_spark()
            unavailable = isinstance(self.spark, Unavailable)
            classic = self.context.get("spark") == "classic"
            self._names = {
                "spark": self.spark,
                "sc": self.spark.sparkContext
                if classic
                else self.spark
                if unavailable
                else Unavailable(NO_SPARK_CONTEXT),
                "sqlContext": self.spark if unavailable else Unavailable(NO_SPARK_CONTEXT),
                "sql": self.spark if unavailable else self.spark.sql,
                "table": self.spark if unavailable else self.spark.table,
                "dbutils": self.dbutils,
                "display": display,
                "displayHTML": displayHTML,
                "getArgument": self.dbutils.widgets.getArgument,
            }
            if classic:
                from pyspark.sql import SQLContext

                with warnings.catch_warnings():  # Spark calls it deprecated, but Databricks still has it
                    warnings.simplefilter("ignore")
                    self._names["sqlContext"] = SQLContext.getOrCreate(self.spark.sparkContext)
            if not unavailable:
                from pyspark.sql.functions import udf

                self._names["udf"] = udf
        return self._names

    def _get_spark(self) -> Any:
        kind = self.context.get("spark") or ("connect" if os.environ.get("SPARK_REMOTE") else None)
        if kind is None:
            return Unavailable(NO_SPARK)
        from pyspark.sql import SparkSession

        if kind == "connect":
            session_id = self.context.get("session_id")
            if not session_id:
                return SparkSession.builder.getOrCreate()
            url = os.environ["SPARK_REMOTE"].rstrip("/")
            return SparkSession.builder.remote(f"{url}/;session_id={session_id}").getOrCreate()
        if self.context.get("own_session") is not None:
            return _join_spark(new_session=self.context["own_session"])
        builder = SparkSession.builder.appName(os.path.basename(self.path))
        for key, value in (self.context.get("spark_conf") or {}).items():
            builder = builder.config(key, value)
        return builder.getOrCreate()

    def notebook_path(self) -> Optional[str]:
        """The path in the workspace, as Databricks writes it."""
        if not self.path:
            return None
        try:
            parts = Path(self.path).relative_to(Path(self.data_dir) / "workspace").parts
        except ValueError:
            return self.path
        path = "/" + "/".join(parts[1:] if parts[:1] == ("Workspace",) else parts)
        return os.path.splitext(path)[0]

    # The API

    def api(self, path: str, **query: str) -> Dict[str, Any]:
        if not self.host:
            raise RuntimeError("dbutils.secrets needs the address of MiniLake in DATABRICKS_HOST.")
        url = f"{self.host}/api/2.0/{path}?{urllib.parse.urlencode(query)}"
        request = urllib.request.Request(url, headers={"Authorization": f"Bearer {self.token}"})
        # No proxy: the address is always on this machine.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with opener.open(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as e:
            try:
                error = json.load(e)
            except ValueError:
                error = {}
            name = path.rsplit("/", 1)[-1]
            message = error.get("message") or f"HTTP status {e.code}"
            if name == "get" and e.code == 404:
                message = f"Secret does not exist with scope: {query['scope']} and key: {query['key']}"
            raise ExecutionError(
                f"o.{name}", "java.lang.IllegalArgumentException", f"{error.get('error_code', '')} {message}".strip()
            ) from None
        except OSError as e:
            raise RuntimeError(f"Cannot reach MiniLake at {self.host}: {e}") from e

    def hide(self, secret: str) -> None:
        """From now on, the output of the notebook shows [REDACTED] in place of this text."""
        if secret.strip() and secret not in self._secrets:
            self._secrets.append(secret)
            # The longest first: one secret can be a part of another one.
            self._secrets.sort(key=len, reverse=True)

    def redact(self, text: str) -> str:
        for secret in self._secrets:
            text = text.replace(secret, "[REDACTED]")
        return text

    # Output of the run

    def save_output(self) -> None:
        if self.context.get("output"):
            # A new file that replaces the old one, so a reader never sees a part of it.
            temporary = self.context["output"] + ".tmp"
            with open(temporary, "w", encoding="utf-8") as stream:
                json.dump(self.output, stream)
            os.replace(temporary, self.context["output"])

    # Cells

    def run(self, names: Dict[str, Any]) -> None:
        is_file = self.context.get("names") is not None
        steps = [] if is_file else load_notebook(self.path, self.data_dir)
        try:
            if is_file:
                with open(self.path, "rb") as stream:
                    code = compile(stream.read(), self.path, "exec", 0, True)
                exec(code, names)
            for step in steps:
                if step.cell >= self.context.get("next_cell", 0):
                    self.cell = step.cell
                    getattr(self, f"_run_{step.kind}")(step, names)
        except NotebookExit as e:
            self.output["result"] = str(e)
            self.save_output()
            print(f"Notebook exited: {e}")
        self._wait_for_streams()

    def _wait_for_streams(self) -> None:
        """A job on Databricks also runs until its streams end. Their data would be lost without this."""
        if self.spark is not None and not isinstance(self.spark, Unavailable):
            for query in self.spark.streams.active:
                query.awaitTermination()

    def _run_python(self, step: Step, names: Dict[str, Any]) -> None:
        """Run the code, and show the value of its last line if that is an expression."""
        tree = compile("\n" * (step.line - 1) + step.text, step.file, "exec", self._flags | ast.PyCF_ONLY_AST, True)
        last = tree.body.pop() if tree.body and isinstance(tree.body[-1], ast.Expr) else None
        code = compile(tree, step.file, "exec", self._flags, True)
        # `from __future__ import ...` in one cell counts for the cells after it.
        self._flags |= code.co_flags & _FUTURE_FLAGS
        exec(code, names)
        if last is not None:
            value = eval(compile(ast.Expression(last.value), step.file, "eval", self._flags, True), names)
            if value is not None and not step.text.rstrip().endswith(";"):
                print(repr(value))

    def _run_sql(self, step: Step, names: Dict[str, Any]) -> None:
        """Run the statements, and show the result of the last one. `_sqldf` keeps it for Python."""
        result = None
        for statement, parameters in split_sql(step.text):
            created = _CREATE_WIDGET_RE.fullmatch(statement)
            removed = _REMOVE_WIDGET_RE.fullmatch(statement)
            if created:
                kind, name, default, choices = created.groups()
                values = [str(row[0]) for row in self.spark.sql(choices).collect()] if choices else []
                create = getattr(self.dbutils.widgets, kind.lower())
                create(name, default[1:-1], *([] if kind.upper() == "TEXT" else [values]))
            elif removed:
                self.dbutils.widgets.remove(removed.group(1))
            else:
                values = {name: self.widgets[name] for name in parameters if name in self.widgets}
                result = self.spark.sql(statement, args=values) if values else self.spark.sql(statement)
        if result is not None:
            names["_sqldf"] = result
            if result.columns:
                display(result)

    def _run_widgets(self, step: Step, names: Dict[str, Any]) -> None:
        self.widgets.update(json.loads(step.text))

    def _run_sh(self, step: Step, names: Dict[str, Any]) -> None:
        """Run a shell script. As on Databricks, its errors stop the notebook only with `%sh -e`."""
        script = step.text
        stop = re.match(r"\s*-e\b", script)
        script = script[stop.end() :] if stop else script
        code = _run_command([shutil.which("bash") or "sh", *(["-e"] if stop else []), "-c", script])
        if stop and code:
            raise RuntimeError(f"The shell script ended with code {code}.")

    def _run_fs(self, step: Step, names: Dict[str, Any]) -> None:
        command, *arguments = shlex.split(step.text) or ["help"]
        recurse = [a for a in arguments if a in ("-r", "--recurse", "--recurse=true")]
        arguments = [a for a in arguments if a not in recurse]
        if command.startswith("_") or not hasattr(_Fs, command):
            raise ValueError(f"%fs has no command '{command}'.")
        result = getattr(self.dbutils.fs, command)(*arguments, **({"recurse": True} if recurse else {}))
        for line in result if isinstance(result, list) else [result]:
            display(line)

    def _run_pip(self, step: Step, names: Dict[str, Any]) -> None:
        """Install libraries for this run only. Other runs do not see them."""
        arguments = []
        for word in shlex.split(step.text):
            shared = re.match(r"(dbfs:)?/(Volumes|Workspace)/", word) and not os.path.exists(word)
            arguments.append(str(self.dbutils.fs._local(word, "pip")) if shared else word)
        command = [sys.executable, "-m", "pip", *arguments, "--disable-pip-version-check", "--no-input"]
        folder = site.getusersitepackages()
        if arguments[:1] == ["install"]:
            _own_user_folder(site.getuserbase())
            if site.ENABLE_USER_SITE is False:
                command += ["--target", folder, "--upgrade"]  # in a virtual environment
            else:
                command += ["--user", "--no-warn-script-location"]
        elif arguments[:1] == ["uninstall"]:
            command.append("--yes")
        if _run_command(command, {**os.environ, "PIP_BREAK_SYSTEM_PACKAGES": "1"}):
            raise RuntimeError(f"%pip {arguments[0] if arguments else ''} did not succeed.")
        _add_user_folder(folder)

    def _run_restart(self, step: Step, names: Dict[str, Any]) -> None:
        self.restart()

    # Other Python processes

    def restart(self) -> None:
        if not self.path:
            raise RuntimeError(
                "dbutils.library.restartPython() works only in the notebook of a job. In JupyterLab, restart the kernel."
            )
        context = {
            **self.context,
            "next_cell": self.cell + 1,
            "widgets": self.widgets,
            "own_task_values": self.output["task_values"],
            "secrets": self._secrets,
        }
        if self.context.get("spark") == "connect":
            context["session_id"] = self.spark.session_id
        elif self.context.get("spark"):
            # The new Python joins the default session. `notebook.run` can have changed which one that is.
            self.spark._jvm.org.apache.spark.sql.SparkSession.setDefaultSession(self.spark._jsparkSession)
            context["own_session"] = False
        command = _notebook_command(context, self.arguments)
        sys.stdout.flush()
        sys.stderr.flush()
        os.execv(command[0], command)

    def run_notebook(self, reference: str, timeout_seconds: int, arguments: Dict[str, Any]) -> str:
        folder = Path(self.path).parent if self.path else Path.cwd()
        path = resolve_notebook(reference, folder, self.data_dir)
        if path is None:
            raise _workflow_error("RESOURCE_NOT_FOUND", f"The notebook '{reference}' does not exist.")
        output = _temporary_file("")
        widgets = {str(name): str(value) for name, value in arguments.items()}
        kind = self.context.get("spark") or ("connect" if os.environ.get("SPARK_REMOTE") else None)
        context = {"path": str(path), "data_dir": self.data_dir, "spark": kind, "widgets": widgets, "output": output}
        context["secrets"] = self._secrets  # the arguments can hold them
        if kind == "classic":
            context["own_session"] = True
        sys.stdout.flush()
        try:
            process = subprocess.Popen(_notebook_command(context, [f"{k}={v}" for k, v in widgets.items()]))
            try:
                code = process.wait(timeout_seconds or None)
            except subprocess.TimeoutExpired:
                raise _workflow_error("TIMEDOUT", f"'{reference}' ran longer than {timeout_seconds} seconds.") from None
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
            if code:
                raise _workflow_error("FAILED", f"The notebook '{reference}' failed. Its error is in the output.")
            with open(output, encoding="utf-8") as stream:
                return (json.loads(stream.read() or "{}")).get("result") or ""
        finally:
            os.unlink(output)


def _workflow_error(state: str, message: str) -> ExecutionError:
    return ExecutionError(
        "o._run", "com.databricks.WorkflowException", f"com.databricks.NotebookExecutionException: {state}: {message}"
    )


def _temporary_file(content: str) -> str:
    """A new file that only this user can read."""
    handle, path = tempfile.mkstemp(prefix="notebook-", suffix=".json")
    with os.fdopen(handle, "w", encoding="utf-8") as stream:
        stream.write(content)
    return path


def _notebook_command(context: Dict[str, Any], arguments: List[str]) -> List[str]:
    folder = os.path.dirname(os.path.abspath(__file__))
    return [sys.executable, "-c", _BOOT, folder, _temporary_file(json.dumps(context)), *arguments]


def _join_spark(new_session: bool) -> Any:
    """The classic Spark that another Python process started."""
    from pyspark import SparkConf, SparkContext
    from pyspark.java_gateway import launch_gateway
    from pyspark.sql import SparkSession

    gateway = launch_gateway()
    java_session = gateway.jvm.org.apache.spark.sql.SparkSession.getDefaultSession().get()
    if new_session:
        java_session = java_session.newSession()
    java_context = gateway.jvm.org.apache.spark.api.java.JavaSparkContext(java_session.sparkContext())
    conf = SparkConf(_jconf=java_context.getConf())
    return SparkSession(SparkContext(gateway=gateway, jsc=java_context, conf=conf), java_session)


def _run_command(command: List[str], env: Optional[Dict[str, str]] = None) -> int:
    """Run a command, and print its output through Python, which hides the secrets in it."""
    sys.stdout.flush()
    process = subprocess.Popen(
        command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True, errors="replace"
    )
    for line in process.stdout or ():
        sys.stdout.write(line)
    return process.wait()


def _own_user_folder(folder: str) -> None:
    """Serverless tasks with the same dependencies share this folder through a link. Copy it first."""
    if os.path.islink(folder):
        copy = tempfile.mkdtemp(dir=os.path.dirname(folder))
        shutil.copytree(folder, os.path.join(copy, "copy"), symlinks=True)
        os.unlink(folder)
        os.rename(os.path.join(copy, "copy"), folder)
        os.rmdir(copy)


def _add_user_folder(folder: str) -> None:
    """Let this Python import from the folder. It comes before the libraries of the image."""
    if os.path.isdir(folder) and folder not in sys.path:
        known = set(sys.path)
        site.addsitedir(folder)
        added = [path for path in sys.path if path not in known]
        others = [path for path in sys.path if path in known]
        position = next((i for i, p in enumerate(others) if p.endswith(("-packages", "-packages/"))), len(others))
        sys.path[:] = others[:position] + added + others[position:]
    importlib.invalidate_caches()


class _Output:
    """Standard output or standard error, without secrets."""

    def __init__(self, stream: Any, runtime: Runtime):
        self._stream = stream
        self._runtime = runtime

    def write(self, text: str) -> int:
        self._stream.write(self._runtime.redact(text))
        return len(text)

    def writelines(self, lines: Any) -> None:
        for line in lines:
            self.write(line)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._stream, name)


def main(names: Dict[str, Any], context: Optional[Dict[str, Any]] = None) -> None:
    """Run a notebook in this process. `names` are the globals of `__main__`."""
    global _runtime
    for name in [name for name in names if not name.startswith("__")]:
        del names[name]
    if context is None:
        # Python started with `_BOOT`, the folder of this file, and the file with the context.
        path = sys.argv[2]
        del sys.argv[1:3]
        with open(path, encoding="utf-8") as stream:
            context = json.load(stream)
        os.unlink(path)
    if context.get("widgets") is None:
        context["widgets"] = dict(arg.split("=", 1) for arg in sys.argv[1:] if "=" in arg)

    sys.dont_write_bytecode = False
    # Other modules find this one with `import dbruntime`, also after the folder leaves the path.
    sys.modules.setdefault("dbruntime", sys.modules[__name__])
    dbutils_module = types.ModuleType("pyspark.dbutils")
    dbutils_module.DBUtils = DBUtils  # type: ignore[attr-defined]
    sys.modules["pyspark.dbutils"] = dbutils_module

    runtime = _runtime = Runtime(context)
    if context.get("spark"):
        os.umask(0)  # MiniLake and other containers use the files of this one, as other users
    # Python of Spark looks for this folder only at its start, so it must exist before %pip fills it.
    if os.access(os.path.dirname(site.getuserbase()), os.W_OK):
        os.makedirs(site.getusersitepackages(), exist_ok=True)

    # As if Python had started the notebook itself: the modules next to it can be imported.
    folder = os.path.dirname(runtime.path)
    sys.argv[0] = runtime.path
    sys.path[0] = folder
    os.chdir(folder)
    sys.stdout = _Output(sys.stdout, runtime)
    sys.stderr = _Output(sys.stderr, runtime)
    try:
        wanted = runtime.context.get("names")
        names.update({k: v for k, v in runtime.names().items() if wanted is None or k in wanted}, __file__=runtime.path)
        runtime.run(names)
    except SystemExit:
        raise
    except BaseException as e:
        # Only the lines of the notebook and of what it calls, not those of this file.
        trace = e.__traceback__
        while trace is not None and trace.tb_frame.f_code.co_filename == __file__:
            trace = trace.tb_next
        sys.stdout.flush()
        traceback.print_exception(type(e), e, trace or e.__traceback__)
        sys.exit(1)
    if context.get("spark") == "connect":
        runtime.spark.stop()  # the engine keeps a session until its client ends it
