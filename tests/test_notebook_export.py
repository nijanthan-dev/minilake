"""`GET /api/2.0/workspace/export` returns the format that the caller asks for."""

import base64
import json

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.workspace import ExportFormat, ImportFormat, Language

from minilake import notebook_export

NOTEBOOK = """\
# Databricks notebook source
# MAGIC %md
# MAGIC # Sales <b>report</b>
# MAGIC
# MAGIC Second line

# COMMAND ----------

# DBTITLE 1,Load & count
x = 1

print("a < b", x)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 1
"""


def _import(client: WorkspaceClient, path: str, content: str) -> str:
    client.workspace.import_(
        path=path,
        content=base64.b64encode(content.encode()).decode(),
        format=ImportFormat.SOURCE,
        language=Language.PYTHON,
        overwrite=True,
    )
    return path


def _export(client: WorkspaceClient, path: str, fmt: ExportFormat) -> tuple[str, str]:
    reply = client.workspace.export(path=path, format=fmt)
    return base64.b64decode(reply.content).decode(), reply.file_type


@pytest.mark.workflow
def test_jupyter(workspace_client: WorkspaceClient):
    path = _import(workspace_client, "/Shared/export_me", NOTEBOOK)
    content, file_type = _export(workspace_client, path, ExportFormat.JUPYTER)
    notebook = json.loads(content)

    assert file_type == "ipynb"
    assert (notebook["nbformat"], notebook["metadata"]["language_info"]["name"]) == (4, "python")
    assert [(cell["cell_type"], "".join(cell["source"])) for cell in notebook["cells"]] == [
        ("markdown", "# Sales <b>report</b>\n\nSecond line"),
        ("code", 'x = 1\n\nprint("a < b", x)'),
        ("code", "%sql\nSELECT 1"),
    ]
    title = notebook["cells"][1]["metadata"]["application/vnd.databricks.v1+cell"]["title"]
    assert title == "Load & count"


@pytest.mark.workflow
def test_jupyter_file_is_valid_for_jupyter():
    nbformat = pytest.importorskip("nbformat")
    nbformat.validate(nbformat.reads(notebook_export.to_jupyter(NOTEBOOK.encode()).decode(), as_version=4))


@pytest.mark.workflow
def test_html(workspace_client: WorkspaceClient):
    path = _import(workspace_client, "/Shared/<export>", NOTEBOOK)
    content, file_type = _export(workspace_client, path, ExportFormat.HTML)
    assert file_type == "html" and content.startswith("<!DOCTYPE html>")
    assert "<title>&lt;export&gt;</title>" in content and "Load &amp; count" in content
    assert "print(&quot;a &lt; b&quot;, x)" in content and "<b>report" not in content
    assert "http" not in content and "<script" not in content


@pytest.mark.workflow
@pytest.mark.parametrize("fmt", [ExportFormat.SOURCE, ExportFormat.AUTO, ExportFormat.RAW])
def test_source_is_unchanged(workspace_client: WorkspaceClient, fmt):
    path = _import(workspace_client, "/Shared/export_source.py", NOTEBOOK)
    assert _export(workspace_client, path, fmt) == (NOTEBOOK, "py")


@pytest.mark.error
@pytest.mark.parametrize("fmt", [ExportFormat.DBC, ExportFormat.R_MARKDOWN])
def test_other_formats_are_an_error(workspace_client: WorkspaceClient, fmt):
    path = _import(workspace_client, "/Shared/export_dbc.py", NOTEBOOK)
    with pytest.raises(DatabricksError, match="is not implemented"):
        workspace_client.workspace.export(path=path, format=fmt)


@pytest.mark.error
def test_unknown_format_and_direct_download(workspace_client: WorkspaceClient):
    path = _import(workspace_client, "/Shared/export_raw.py", NOTEBOOK)
    with pytest.raises(DatabricksError, match="Unknown export format"):
        workspace_client.api_client.do("GET", "/api/2.0/workspace/export", query={"path": path, "format": "jupyter"})
    reply = workspace_client.api_client.do(
        "GET",
        "/api/2.0/workspace/export",
        query={"path": path, "format": "JUPYTER", "direct_download": "true"},
        raw=True,
        headers={"Accept": "application/octet-stream"},
    )
    assert len(json.loads(reply["contents"].read())["cells"]) == 3


@pytest.mark.workflow
def test_a_file_is_not_a_notebook(workspace_client: WorkspaceClient):
    body = b'{"state": 1}'
    workspace_client.api_client.do("POST", "/api/2.0/workspace-files/import-file/Shared/x.tfstate", data=body)
    with pytest.raises(DatabricksError, match="it is a file, not a notebook"):
        workspace_client.workspace.export(path="/Shared/x.tfstate", format=ExportFormat.JUPYTER)
    assert _export(workspace_client, "/Shared/x.tfstate", ExportFormat.SOURCE)[0].encode() == body


@pytest.mark.workflow
def test_notebook_that_is_stored_as_jupyter(workspace_client: WorkspaceClient):
    stored = json.dumps({"cells": [{"cell_type": "code", "source": ["a = 1\n", "b < 2"]}], "nbformat": 4})
    path = _import(workspace_client, "/Shared/stored", stored)
    assert _export(workspace_client, path, ExportFormat.JUPYTER) == (stored, "ipynb")
    assert "a = 1\nb &lt; 2" in _export(workspace_client, path, ExportFormat.HTML)[0]


@pytest.mark.workflow
@pytest.mark.parametrize(
    "source, language, cells",
    [
        ("print(1)\n", "python", ["print(1)"]),
        ("", "python", []),
        ("\ufeff# Databricks notebook source\r\na = 1\r\n", "python", ["a = 1"]),
        ("-- Databricks notebook source\nSELECT 1\n\n-- COMMAND ----------\n\n-- MAGIC %python\n-- MAGIC x\n",
         "sql", ["SELECT 1", "%python\nx"]),
        ("// Databricks notebook source\nval a = 1\n", "scala", ["val a = 1"]),
        ("# Databricks notebook source\n  indented = 'a\x0cb'\n", "python", ["  indented = 'a\x0cb'"]),
    ],
)  # fmt: skip
def test_cells(source, language, cells):
    notebook = json.loads(notebook_export.to_jupyter(source.encode()))
    assert notebook["metadata"]["language_info"]["name"] == language
    assert ["".join(cell["source"]) for cell in notebook["cells"]] == cells


@pytest.mark.workflow
def test_content_that_is_not_text():
    with pytest.raises(ValueError, match="UTF-8"):
        notebook_export.to_html(b"\xff\xfe\x00", "x")
