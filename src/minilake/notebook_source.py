"""Run a Databricks notebook as a script.

`spark-submit` can run a Python file, but not a notebook with its cells and magic commands. So
MiniLake gives it a small launcher, next to a copy of `serverless_image/dbruntime.py`, which
reads the notebook and runs its cells in order.

A notebook that cannot run raises `UnsupportedNotebookError` before a container starts: a
skipped cell would let the job succeed without its work.
"""

import json
import shutil
import symtable
from pathlib import Path
from typing import Any, Dict, List, Optional

from minilake.serverless_image import dbruntime

UnsupportedNotebookError = dbruntime.NotebookError

_RUNTIME = Path(dbruntime.__file__)
_OUTPUT = "output.json"
# As Databricks: more than this is cut.
MAX_RESULT_BYTES = 5 * 1024 * 1024

# No bytecode: another user would own the file, and MiniLake could not delete it.
_LAUNCHER = """\
import json, os, sys
sys.dont_write_bytecode = True
import dbruntime
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "context.json"), encoding="utf-8") as stream:
    context = json.load(stream)
dbruntime.main(globals(), context)
"""


def databricks_names(script: Path) -> List[str]:
    """The names such as `spark` that a Python file uses but does not define. Databricks gives them to it."""
    try:
        top = symtable.symtable(script.read_bytes(), str(script), "exec")
    except (OSError, SyntaxError, ValueError):
        return []  # Python shows the error when it runs the file
    used, defined, tables = set(), set(), [top]
    while tables:
        table = tables.pop()
        tables += table.get_children()
        for symbol in table.get_symbols():
            if table is top or symbol.is_global():
                if symbol.is_assigned() or symbol.is_imported():
                    defined.add(symbol.get_name())
                elif symbol.is_referenced():
                    used.add(symbol.get_name())
    return sorted(used & dbruntime.NAMES - defined)


def write_launcher(
    folder: Path,
    notebook_path: str,
    data_dir: Path,
    spark: Optional[str],
    spark_conf: Optional[Dict[str, str]] = None,
    task_values: Optional[Dict[str, Dict[str, Any]]] = None,
    names: Optional[List[str]] = None,
) -> Path:
    """Check the notebook, and put everything that its run needs into a folder.

    With `names`, `notebook_path` is a Python file that needs only these names.

    `spark` is "connect", "classic" or None. `task_values` come from the earlier tasks of the job.
    """
    if names is None:
        dbruntime.load_notebook(notebook_path, str(data_dir))
    context = {
        "path": notebook_path,
        "data_dir": str(data_dir),
        "spark": spark,
        "spark_conf": spark_conf or {},
        "in_job": True,
        "task_values": task_values or {},
        "output": str(folder / _OUTPUT),
        "names": names,
    }
    (folder / "context.json").write_text(json.dumps(context), encoding="utf-8")
    shutil.copyfile(_RUNTIME, folder / "dbruntime.py")
    launcher = folder / "launcher.py"
    launcher.write_text(_LAUNCHER, encoding="utf-8")
    return launcher


def read_output(folder: Path) -> Optional[Dict[str, Any]]:
    """`result` (the exit value) and `task_values` of a run, or None if it has neither."""
    try:
        return json.loads((folder / _OUTPUT).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
