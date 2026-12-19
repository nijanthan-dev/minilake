"""Turn a Databricks Python notebook into a script that `spark-submit` can run.

A notebook in source format is a Python file with two special comments: `# COMMAND ----------`
separates the cells, and `# MAGIC` marks a line that is not plain Python (`# MAGIC %md`).
Databricks also gives the notebook some ready names, such as `spark`. A plain
`spark-submit <file>` knows none of this, so minilake runs a small launcher instead. The
launcher creates those names and then executes the notebook under its own path, so an error
shows the real file and line.

All cells run from top to bottom as one script. What minilake cannot run raises
`UnsupportedNotebookError` before a container starts: a skipped cell would let the job
succeed without its work.
"""

import re
from typing import Dict, List, Optional

_CELL_SEPARATOR_RE = re.compile(r"# COMMAND -+\s*")
_MAGIC_LINE_RE = re.compile(r"# MAGIC\b ?(.*)")
_MAGIC_COMMAND_RE = re.compile(r"\s*%([\w-]+)\s*(.*)")
_OTHER_LANGUAGE_HEADERS = {
    "-- Databricks notebook source": "SQL",
    "// Databricks notebook source": "Scala",
}

# Cells that only hold text. Their lines are already Python comments.
_TEXT_MAGICS = {"md", "md-sandbox"}

_MAGIC_HINTS = {
    "pip": "Add the package to the `libraries` of the task, or to the `dependencies` of its environment.",
    "sql": 'Use spark.sql("...").',
}


class UnsupportedNotebookError(ValueError):
    """A notebook, or a cell in it, that minilake cannot run."""


def to_python(content: bytes) -> str:
    """Return the Python source of a notebook, with the same line numbers."""
    try:
        source = content.decode("utf-8-sig")
    except UnicodeDecodeError as e:
        raise UnsupportedNotebookError(f"The notebook is not UTF-8 text: {e}") from e

    # Not splitlines(): that also splits at characters that are legal inside a Python string.
    lines = source.replace("\r\n", "\n").split("\n")
    language = _OTHER_LANGUAGE_HEADERS.get(lines[0].strip())
    if language:
        raise UnsupportedNotebookError(f"This is a {language} notebook. Only Python notebooks can run.")
    if source.lstrip().startswith("{") and '"nbformat"' in source:
        raise UnsupportedNotebookError(
            "Jupyter (.ipynb) notebooks cannot run. Export the notebook as a Python source file."
        )

    python_lines: List[str] = []
    cell_number = 1
    cell_start = 0
    for index, line in enumerate(lines):
        if _CELL_SEPARATOR_RE.fullmatch(line):
            python_lines += _cell_to_python(lines[cell_start:index], cell_number, cell_start + 1)
            python_lines.append(line)
            cell_number += 1
            cell_start = index + 1
    python_lines += _cell_to_python(lines[cell_start:], cell_number, cell_start + 1)
    return "\n".join(python_lines)


def _cell_to_python(lines: List[str], cell_number: int, first_line_number: int) -> List[str]:
    """Convert one cell. The first magic line with text decides what the cell is."""
    for offset, line in enumerate(lines):
        magic_line = _MAGIC_LINE_RE.fullmatch(line)
        if not magic_line or not magic_line.group(1).strip():
            continue
        text = magic_line.group(1).strip()
        command = _MAGIC_COMMAND_RE.fullmatch(text)
        name = command.group(1) if command else None
        if name in _TEXT_MAGICS:
            return lines
        if name == "python":
            return [_strip_python_magic(cell_line) for cell_line in lines]
        hint = _MAGIC_HINTS.get(name or "")
        raise UnsupportedNotebookError(
            f"Cell {cell_number}, line {first_line_number + offset}: "
            f"'{'%' + name if name else text}' is not supported. Only %md and %python magic commands can be used."
            + (f" {hint}" if hint else "")
        )
    return lines


def _strip_python_magic(line: str) -> str:
    """`# MAGIC x = 1` -> `x = 1`, and `# MAGIC %python x = 1` -> `x = 1`."""
    magic_line = _MAGIC_LINE_RE.fullmatch(line)
    if not magic_line:
        return line
    text = magic_line.group(1)
    command = _MAGIC_COMMAND_RE.fullmatch(text)
    return command.group(2) if command and command.group(1) == "python" else text


# Runs in the job container, so it must work with the Python of the Spark image (3.8 or later).
# Everything is inside one function, so the notebook sees only the names it would expect.
_LAUNCHER_TEMPLATE = """\
def _minilake_launch():
    import os
    import sys

    path = {path!r}
    names = globals()
    del names["_minilake_launch"]

    class Unavailable:
        def __init__(self, message):
            self._message = message

        def __getattr__(self, name):
            if name.startswith("__"):
                raise AttributeError(name)
            raise RuntimeError(self._message)

    def display(value, *args, **kwargs):
        if callable(getattr(value, "show", None)):
            value.show()
        else:
            print(value)

    # As if Python had started the notebook itself: the modules next to it can be imported.
    sys.argv[0] = path
    sys.path[0] = os.path.dirname(path)
    names["__file__"] = path
    names["display"] = display
    names["dbutils"] = Unavailable(
        "dbutils is not supported. The parameters of the task are in sys.argv, as 'name=value'."
    )
    if {with_spark!r}:
        from pyspark.sql import SparkSession

        builder = SparkSession.builder.appName(os.path.basename(path))
        for key, value in {spark_conf!r}.items():
            builder = builder.config(key, value)
        names["spark"] = builder.getOrCreate()
        names["sc"] = (
            Unavailable("sc is not available on serverless compute. Use spark, with DataFrames.")
            if {serverless!r}
            else names["spark"].sparkContext
        )
    else:
        names["spark"] = names["sc"] = Unavailable(
            "There is no Spark when MINILAKE_JOB_EXECUTOR=subprocess. Use the docker job executor."
        )
    exec(compile({source!r}, path, "exec", dont_inherit=True), names)


_minilake_launch()
"""


def build_launcher(
    notebook_path: str,
    source: str,
    with_spark: bool,
    spark_conf: Optional[Dict[str, str]] = None,
    serverless: bool = False,
) -> str:
    """Return the script that runs `source` (from `to_python`) as the notebook at `notebook_path`."""
    return _LAUNCHER_TEMPLATE.format(
        path=notebook_path, source=source, with_spark=with_spark, spark_conf=spark_conf or {}, serverless=serverless
    )
