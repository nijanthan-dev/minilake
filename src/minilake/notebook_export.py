"""Convert a stored notebook for `GET /api/2.0/workspace/export?format=...`.

A notebook is stored as it was imported: as Databricks source, with `# COMMAND ----------`
between the cells and `# MAGIC` before each line that is not in the language of the notebook, or
as a Jupyter file. This module reads the cells from both forms and writes Jupyter or HTML.
"""

import html
import json
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

# First line of a notebook -> its language and the comment sign of that language.
_HEADERS = {
    "# Databricks notebook source": ("python", "#"),
    "-- Databricks notebook source": ("sql", "--"),
    "// Databricks notebook source": ("scala", "//"),
}
_MARKDOWN_RE = re.compile(r"%md(?:-sandbox)?(?=\s|\Z)[ \t]*\n?")


@dataclass
class Cell:
    text: str
    is_markdown: bool = False
    title: Optional[str] = None


def language_of(content: bytes) -> Optional[str]:
    """The language of a notebook by its first line, or None for other files."""
    first_line = content.removeprefix(b"\xef\xbb\xbf").split(b"\n", 1)[0]
    return _HEADERS.get(first_line.decode("utf-8", errors="replace").strip(), (None,))[0]


def has_notebook_header(content: bytes) -> bool:
    return language_of(content) is not None


def to_jupyter(content: bytes) -> bytes:
    """The notebook as an `.ipynb` file. Raises ValueError if the content is not a notebook."""
    text = _decode(content)
    if _parse_jupyter(text) is not None:
        return content
    language, cells = _source_cells(text)
    metadata: Dict[str, Any] = {"language_info": {"name": language}}
    if language == "python":
        metadata["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
    notebook = {
        "cells": [_jupyter_cell(cell) for cell in cells],
        "metadata": metadata,
        "nbformat": 4,
        "nbformat_minor": 0,
    }
    return (json.dumps(notebook, ensure_ascii=False, indent=1) + "\n").encode("utf-8")


def to_html(content: bytes, name: str, output: str = "") -> bytes:
    """The notebook as one HTML page that loads nothing, with the output of a run of it at the end.

    Raises ValueError as `to_jupyter` does.
    """
    text = _decode(content)
    notebook = _parse_jupyter(text)
    cells = _source_cells(text)[1] if notebook is None else _jupyter_cells(notebook)
    body = []
    for cell in cells:
        if cell.title:
            body.append(f"<h2>{html.escape(cell.title)}</h2>")
        kind = "markdown" if cell.is_markdown else "code"
        # The line break after <pre> is not part of the text, so one in the cell would be lost.
        body.append(f'<pre class="{kind}">\n{html.escape(cell.text)}</pre>')
    if output:
        body.append(f'<h2>Output</h2>\n<pre class="code">\n{html.escape(output)}</pre>')
    title = html.escape(name)
    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>{title}</title>
<style>
body {{ font-family: sans-serif; margin: 2rem auto; max-width: 60rem; padding: 0 1rem; }}
h2 {{ font-size: 1rem; }}
pre {{ padding: 0.75rem; white-space: pre-wrap; }}
pre.code {{ background: #f4f4f4; font-family: monospace; }}
pre.markdown {{ font-family: inherit; }}
</style>
</head>
<body>
<h1>{title}</h1>
{chr(10).join(body)}
</body>
</html>
"""
    return page.encode("utf-8")


def _decode(content: bytes) -> str:
    try:
        return content.decode("utf-8-sig").replace("\r\n", "\n")
    except UnicodeDecodeError as e:
        raise ValueError("it is not UTF-8 text") from e


def _parse_jupyter(text: str) -> Optional[Dict[str, Any]]:
    """The content of a Jupyter file, or None if the text is something else."""
    if not text.lstrip().startswith("{"):
        return None
    try:
        notebook = json.loads(text)
    except ValueError:
        return None
    return notebook if isinstance(notebook, dict) and isinstance(notebook.get("cells"), list) else None


def _jupyter_cells(notebook: Dict[str, Any]) -> List[Cell]:
    cells = []
    for cell in notebook["cells"]:
        if not isinstance(cell, dict):
            raise ValueError("a cell of the Jupyter file is not an object")
        source = cell.get("source") or ""
        text = "".join(map(str, source)) if isinstance(source, list) else str(source)
        cells.append(Cell(text, is_markdown=cell.get("cell_type") == "markdown"))
    return cells


def _source_cells(text: str) -> Tuple[str, List[Cell]]:
    # Not splitlines(): that also splits at characters that are legal inside a Python string.
    lines = text.split("\n")
    header = _HEADERS.get(lines[0].strip())
    language, comment = header or ("python", "#")
    separator = re.compile(rf"{comment} COMMAND -+\s*")

    groups: List[List[str]] = [[]]
    for line in lines[1:] if header else lines:
        if separator.fullmatch(line):
            groups.append([])
        else:
            groups[-1].append(line)
    cells = [_source_cell(group, comment) for group in groups]
    # A file that starts with a separator has nothing before it.
    return language, [cell for cell in cells if cell.text or cell.title]


def _source_cell(lines: List[str], comment: str) -> Cell:
    title = None
    text = []
    for line in lines:
        if magic := re.fullmatch(rf"{comment} MAGIC(?: (.*))?", line):
            text.append(magic[1] or "")
        elif title is None and (named := re.fullmatch(rf"{comment} DBTITLE \d+,(.*)", line)):
            title = named[1].strip()
        else:
            text.append(line)
    # Databricks writes an empty line around each separator.
    body = re.sub(r"\A(?:[ \t]*\n)+", "", "\n".join(text)).rstrip()
    if body.strip() == "":
        return Cell("", title=title)
    if markdown := _MARKDOWN_RE.match(body):
        return Cell(body[markdown.end() :], is_markdown=True, title=title)
    return Cell(body, title=title)


def _jupyter_cell(cell: Cell) -> Dict[str, Any]:
    metadata: Dict[str, Any] = {}
    if cell.title:
        metadata["application/vnd.databricks.v1+cell"] = {"title": cell.title, "showTitle": True}
    result: Dict[str, Any] = {
        "cell_type": "markdown" if cell.is_markdown else "code",
        "metadata": metadata,
        "source": re.findall(r"[^\n]*\n|[^\n]+", cell.text),
    }
    if not cell.is_markdown:
        result |= {"execution_count": None, "outputs": []}
    return result
