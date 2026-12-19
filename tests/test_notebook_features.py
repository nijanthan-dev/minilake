"""`dbutils` and the magic commands in a notebook task, without Spark.

The notebooks run for real, in their own Python process. Spark has its tests in test_jobs.py, and
serverless in tests/serverless/test_serverless_live.py.
"""

import asyncio
import base64
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from minilake import docker_executor, notebook_source
from minilake.serverless_image.dbruntime import load_notebook, split_sql

HEADER = "# Databricks notebook source\n"
CELL = "\n\n# COMMAND ----------\n\n"


@pytest.fixture
def lake(monkeypatch, tmp_path):
    """Writes notebooks into a workspace, and runs them."""
    monkeypatch.setenv("MINILAKE_JOB_EXECUTOR", "subprocess")
    monkeypatch.setenv("PATH", os.path.dirname(sys.executable) + os.pathsep + os.environ["PATH"])
    monkeypatch.setattr(docker_executor.settings, "data_dir", tmp_path)
    folder = tmp_path / "workspace" / "Shared"
    folder.mkdir(parents=True)

    class Lake:
        data_dir = tmp_path

        def write(self, name, *cells):
            (folder / name).write_text(HEADER + CELL.join(cells))

        def run(self, *cells, args=(), **options):
            self.write("main", *cells)
            return asyncio.run(docker_executor.run_notebook_task(str(folder / "main"), args=list(args), **options))

        def output(self, *cells, **options):
            result = self.run(*cells, **options)
            assert result.exit_code == 0, result.logs
            return result.logs.splitlines()

    return Lake()


@pytest.mark.crud
def test_widgets_have_defaults_and_get_the_parameters_of_the_run(lake):
    cells = [
        "dbutils.widgets.text('day', 'mon')\ndbutils.widgets.dropdown('size', 'S', ['S', 'L'])",
        "print(dbutils.widgets.get('day'), dbutils.widgets.get('size'), dbutils.widgets.getAll())",
    ]
    assert lake.output(*cells) == ["mon S {'day': 'mon', 'size': 'S'}"]
    assert lake.output(*cells, args=["day=tue"]) == ["tue S {'day': 'tue', 'size': 'S'}"]
    missing = lake.run("dbutils.widgets.get('x')")
    assert missing.exit_code == 1 and "InputWidgetNotDefined" in missing.logs


@pytest.mark.workflow
def test_file_commands_use_the_same_files_as_the_apis(lake):
    (lake.data_dir / "volumes/c/s/v").mkdir(parents=True)
    out = lake.output(
        "dbutils.fs.put('/Volumes/c/s/v/in/a.txt', 'hello')\ndbutils.fs.cp('/Volumes/c/s/v/in', 'dbfs:/copy', True)",
        "print([(f.path, f.name, f.size, f.isDir()) for f in dbutils.fs.ls('/Volumes/c/s/v')])",
        "print(dbutils.fs.head('dbfs:/copy/a.txt'), dbutils.fs.rm('/copy', True), dbutils.fs.rm('/copy', True))",
        "try:\n    dbutils.fs.ls('/none')\nexcept Exception as e:\n    print(type(e).__name__, 'FileNotFoundException' in str(e))",
    )
    assert out[-3:] == [
        "[('dbfs:/Volumes/c/s/v/in/', 'in/', 0, True)]",
        "hello True False",
        "ExecutionError True",
    ]
    assert (lake.data_dir / "volumes/c/s/v/in/a.txt").read_text() == "hello"


@pytest.mark.workflow
def test_file_commands_hide_and_remove_the_checksums_of_spark(lake):
    folder = lake.data_dir / "volumes/c/s/v"
    folder.mkdir(parents=True)
    for name in ("a", "b", "c"):
        (folder / name).write_text("old")
        (folder / f".{name}.crc").write_text("checksum")
    out = lake.output(
        "v = '/Volumes/c/s/v'\nprint([f.name for f in dbutils.fs.ls(v)])",
        "dbutils.fs.cp(v, 'dbfs:/copy', True);",
        "dbutils.fs.put(v + '/a', 'new', True);\ndbutils.fs.cp('dbfs:/copy/a', v + '/b');\ndbutils.fs.rm(v + '/c');",
    )
    assert out[0] == "['a', 'b', 'c']"
    assert sorted(path.name for path in folder.iterdir()) == ["a", "b"]
    assert sorted(path.name for path in (lake.data_dir / "dbfs/copy").iterdir()) == ["a", "b", "c"]


@pytest.mark.workflow
def test_file_commands_stay_in_the_data_folder(lake):
    (lake.data_dir.parent / "outside.txt").write_text("not for you")
    result = lake.run("print(dbutils.fs.head('dbfs:/../../outside.txt'))")
    assert result.exit_code == 1 and "not for you" not in result.logs


@pytest.mark.workflow
def test_run_command_shares_names_and_notebook_run_does_not(lake):
    lake.write("lib", "def inc(x):\n    return x + 1")
    lake.write(
        "child",
        "dbutils.widgets.text('n', '0')",
        "shared = 'child'\ndbutils.notebook.exit(dbutils.widgets.get('n') * 2)",
    )
    out = lake.output(
        "# MAGIC %run ./lib",
        "shared = 'parent'\nprint(inc(1), dbutils.notebook.run('child', 60, {'n': 4}), shared)",
    )
    assert out[-1] == "2 44 parent"


@pytest.mark.workflow
def test_run_command_takes_a_jupyter_notebook(lake):
    source = {"cells": [{"cell_type": "code", "source": ["value = 5\n", "value"]}], "metadata": {}, "nbformat": 4}
    (lake.data_dir / "workspace/Shared/lib.ipynb").write_text(json.dumps(source))
    assert lake.output("# MAGIC %run ./lib", "print('from lib', value)") == ["5", "from lib 5"]


@pytest.mark.workflow
def test_exit_gives_the_result_and_skips_the_rest(lake):
    result = lake.run("dbutils.notebook.exit('done')", "print('not here')")
    assert result.exit_code == 0 and "not here" not in result.logs
    assert result.notebook_output["result"] == "done"


@pytest.mark.workflow
def test_value_of_the_last_line_is_shown_unless_it_ends_with_a_semicolon(lake):
    assert lake.output("x = []\nx.append(1)\nx", "x.append(2);", "len(x);", "len(x)") == ["[1]", "2"]


@pytest.mark.error
def test_error_names_the_line_of_the_notebook(lake):
    result = lake.run("x = 1", "def f():\n    raise ValueError('broken')\nf()")
    assert result.exit_code == 1
    assert 'Shared/main", line 7, in f' in result.logs and "ValueError: broken" in result.logs
    assert "dbruntime" not in result.logs


@pytest.mark.error
def test_error_in_a_child_notebook_reaches_the_parent(lake):
    lake.write("child", "1 / 0")
    result = lake.run("dbutils.notebook.run('child', 60)")
    assert result.exit_code == 1
    assert "ZeroDivisionError" in result.logs and "NotebookExecutionException" in result.logs


@pytest.mark.workflow
def test_restart_continues_at_the_next_cell_with_new_names(lake):
    out = lake.output(
        "dbutils.widgets.text('a', '1')\nx = 1",
        "dbutils.library.restartPython()",
        "print('x' in globals(), dbutils.widgets.get('a'))",
    )
    assert out == ["False 1"]


@pytest.mark.workflow
def test_shell_and_file_magic_commands(lake):
    out = lake.output(
        "# MAGIC %sh\n# MAGIC echo one; exit 3",
        "# MAGIC %fs put /a.txt two",
        "# MAGIC %fs head /a.txt",
        "# MAGIC %md\n# MAGIC text",
    )
    assert out[0] == "one" and "two" in out[-1]
    assert lake.run("# MAGIC %sh -e\n# MAGIC false").exit_code == 1


@pytest.mark.workflow
def test_task_values_go_to_the_result(lake):
    result = lake.run(
        "dbutils.jobs.taskValues.set('rows', 5)\nprint(dbutils.jobs.taskValues.get('a', 'n', 0))",
        task_values={"a": {"n": 7}},
    )
    assert result.logs.strip() == "7"
    assert result.notebook_output["task_values"] == {"rows": 5}


@pytest.mark.workflow
def test_secret_comes_from_the_api_and_is_hidden_in_the_output(lake, monkeypatch):
    class Api(BaseHTTPRequestHandler):
        def do_GET(self):
            found = "key=pw" in self.path
            body = (
                {"key": "pw", "value": base64.b64encode(b"synthetic-secret").decode()} if found else {"message": "no"}
            )
            self.send_response(200 if found else 404)
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def log_message(self, *_):
            pass

    lake.write("child", "print('child', dbutils.widgets.get('p'))")
    server = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    Thread(target=server.serve_forever, daemon=True).start()
    try:
        env = {"DATABRICKS_HOST": f"http://127.0.0.1:{server.server_port}", "HTTP_PROXY": "http://127.0.0.1:9"}
        result = lake.run(
            "value = dbutils.secrets.get('app', 'pw')\nprint(len(value), value)",
            "# MAGIC %sh echo synthetic-secret",
            "dbutils.notebook.run('child', 60, {'p': value})",
            "dbutils.widgets.text('kept', value)\ndbutils.library.restartPython()",
            "print('restarted', dbutils.widgets.get('kept'))",
            "dbutils.secrets.get('app', 'none')",
            env=env,
        )
    finally:
        server.shutdown()
    for line in ("16 [REDACTED]", "child [REDACTED]", "restarted [REDACTED]"):
        assert line in result.logs, result.logs
    assert "synthetic-secret" not in result.logs
    assert result.exit_code == 1 and "Secret does not exist with scope: app and key: none" in result.logs


@pytest.mark.workflow
def test_the_databricks_sdk_finds_the_same_dbutils(lake):
    code = "from databricks.sdk.runtime import dbutils as other\nprint(other is dbutils)"
    assert lake.output(code)[-1] == "True"


@pytest.mark.error
def test_spark_says_why_it_is_missing(lake):
    result = lake.run("spark.range(1)")
    assert result.exit_code == 1 and "There is no Spark when" in result.logs


@pytest.mark.workflow
def test_no_files_stay_after_a_run(lake):
    lake.run("dbutils.notebook.exit('x')")
    assert list((lake.data_dir / docker_executor._NOTEBOOK_RUNS_DIRNAME).iterdir()) == []


@pytest.mark.error
@pytest.mark.parametrize(
    ("source", "message"),
    [
        (
            HEADER + "x = 1\n\n# COMMAND ----------\n\n# MAGIC %scala\n# MAGIC val x = 1\n",
            "Cell 2, line 6: '%scala' is not supported",
        ),
        (HEADER + "# MAGIC %run ./other\n", "The notebook './other' of %run does not exist"),
        (HEADER + "# MAGIC %run ./main\n", "includes itself"),
        ("// Databricks notebook source\nval x = 1\n", "This is a Scala notebook"),
        ('{"cells": [], "metadata": {"language_info": {"name": "r"}}, "nbformat": 4}', "This is a notebook in r"),
    ],
)
def test_notebook_that_cannot_run_says_why(tmp_path, source, message):
    path = tmp_path / "main"
    path.write_text(source)
    with pytest.raises(ValueError, match=message.replace("%", ".").replace("(", ".")):
        load_notebook(path, tmp_path)


@pytest.mark.workflow
def test_sql_is_split_at_the_right_semicolons():
    assert split_sql("SELECT ';', `a;b` -- c;\n; SELECT :day, x::int") == [
        ("SELECT ';', `a;b` -- c;", []),
        ("SELECT :day, x::int", ["day"]),
    ]


@pytest.mark.crud
@pytest.mark.parametrize(
    "source, names",
    [
        ("print(spark.range(3).count())", ["spark"]),
        ("def load(spark):\n    return sql('SELECT 1')\nload(spark)", ["spark", "sql"]),
        ("spark = make()\nspark.range(1)\ndisplay(1)", ["display"]),
        ("from pyspark.sql.functions import udf\nudf(len)", []),
        ("def f():\n    global spark\n    spark = 1\nprint(spark)", []),
        ("def f(sql):\n    return sql", []),
        ("print(", []),
    ],
)
def test_names_that_a_python_file_gets(tmp_path, source, names):
    script = tmp_path / "main.py"
    script.write_text(source)
    assert notebook_source.databricks_names(script) == names


@pytest.mark.crud
def test_python_file_gets_dbutils(lake):
    script = lake.data_dir / "workspace" / "Shared" / "main.py"
    script.write_text(
        "import sys\nfrom lib import answer\nif __name__ == '__main__':\n"
        "    display(answer)\n    print(sys.argv[1:], __file__ == sys.argv[0])\n"
        "    dbutils.notebook.exit('done')\n"
    )
    (script.parent / "lib.py").write_text("answer = 42\n")
    names = notebook_source.databricks_names(script)
    result = asyncio.run(docker_executor.run_notebook_task(str(script), args=["a", "b=1"], names=names))
    assert result.logs.splitlines() == ["42", "['a', 'b=1'] True", "Notebook exited: done"]
    assert result.notebook_output["result"] == "done"
    script.write_text("x = 1\nraise ValueError(dbutils and 'broken')\n")
    result = asyncio.run(docker_executor.run_notebook_task(str(script), names=["dbutils"]))
    assert result.exit_code == 1 and 'main.py", line 2' in result.logs and "dbruntime" not in result.logs
