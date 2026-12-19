"""Real serverless containers: an instance, and jobs, in one environment version.

Off by default, because the images are large. Build one first:

    docker build --build-arg ENVIRONMENT=6 -t minilake-serverless:6 src/minilake/serverless_image
    MINILAKE_TEST_SERVERLESS=6 docker compose -f docker-compose.test.yml up --build
"""

import base64
import io
import json
import os
import textwrap
import time
import uuid
import zipfile

import docker
import httpx
import pytest

VERSION = os.getenv("MINILAKE_TEST_SERVERLESS")
pytestmark = pytest.mark.skipif(not VERSION, reason="MINILAKE_TEST_SERVERLESS names no environment version")

INSTANCES = "/_minilake/serverless/instances"


@pytest.fixture(autouse=True)
def reset_state_sync():
    """The tests of this file share one instance, and a reset removes it."""


@pytest.fixture(scope="module")
def api(minilake_server):
    with httpx.Client(base_url=minilake_server, timeout=60, headers={"Authorization": "Bearer x"}) as client:

        def call(method, path, expect=200, **kwargs):
            response = client.request(method, path, **kwargs)
            assert response.status_code == expect, response.text
            return response.json() if response.content else {}

        call("POST", "/_minilake/reset")
        yield call
        call("POST", "/_minilake/reset")


@pytest.fixture(scope="module")
def schema(api):
    """A catalog and a schema, as `catalog.schema`."""
    catalog = f"sl_{uuid.uuid4().hex[:6]}"
    api("POST", "/api/2.1/unity-catalog/catalogs", json={"name": catalog})
    api("POST", "/api/2.1/unity-catalog/schemas", json={"name": "s", "catalog_name": catalog})
    yield f"{catalog}.s"
    api("DELETE", f"/api/2.1/unity-catalog/catalogs/{catalog}", params={"force": "true"})


def start(api, **fields):
    """Create an instance and wait until it runs."""
    created = api("POST", INSTANCES, json={"environment_version": VERSION, **fields})
    assert created["state"] == "PENDING"
    deadline = time.monotonic() + 300
    while created["state"] == "PENDING" and time.monotonic() < deadline:
        time.sleep(0.5)
        created = api("GET", f"{INSTANCES}/{created['name']}")
    assert created["state"] == "RUNNING", created
    return created


@pytest.fixture(scope="module")
def instance(api):
    created = start(api)
    assert created["name"] == f"serverless-{VERSION}"
    return docker.from_env().containers.get(created["container_name"])


@pytest.fixture(scope="module")
def python(instance):
    """Run Python code in the instance, as `docker exec` does. Returns what it printed."""

    def run(code, setup="from pyspark.sql import SparkSession\nspark = SparkSession.builder.getOrCreate()\n"):
        result = instance.exec_run(["python", "-W", "ignore", "-c", setup + textwrap.dedent(code)], demux=True)
        out, err = (part.decode() if part else "" for part in result.output)
        assert result.exit_code == 0, err[-3000:]
        return out.strip()

    return run


def sql(api, statement):
    warehouses = api("GET", "/api/2.0/sql/warehouses").get("warehouses")
    warehouse = warehouses[0] if warehouses else api("POST", "/api/2.0/sql/warehouses", json={"name": "w"})
    body = {"statement": statement, "warehouse_id": warehouse["id"]}
    return api("POST", "/api/2.0/sql/statements", json=body)["result"]["data_array"]


# An instance


def test_engine_behaves_as_on_databricks(python):
    out = python("""
        import sys
        print(sys.version_info[:2], spark.sql("SELECT current_timezone()").first()[0], type(spark).__module__)
        try:
            spark.sql("SELECT CAST('x' AS INT)").collect()
        except Exception as e:
            print(e.getCondition())
        try:
            spark.sparkContext
        except Exception as e:
            print("no sparkContext")
    """)
    assert out.splitlines() == [
        "(3, 12) Etc/UTC pyspark.sql.connect.session",
        "CAST_INVALID_INPUT",
        "no sparkContext",
    ]


def test_databricks_session_and_python_functions(python):
    """A UDF runs in the engine, so the engine must have the same Python and libraries."""
    out = python(
        """
        import pandas as pd
        from pyspark.sql.functions import col, pandas_udf, udf
        spark = DatabricksSession.builder.serverless(True).getOrCreate()
        plus = udf(lambda n: n + 1, "long")

        @pandas_udf("double")
        def half(n: pd.Series) -> pd.Series:
            return n / 2

        rows = spark.range(3).select(plus(col("id")), half(col("id"))).collect()
        print([tuple(row) for row in rows], len(spark.range(5).toPandas()))
        """,
        setup="from databricks.connect import DatabricksSession\n",
    )
    assert out == "[(1, 0.0), (2, 0.5), (3, 1.0)] 5"


def test_listed_libraries_are_installed(python):
    from minilake.serverless import _IMAGE_SOURCE

    lines = (_IMAGE_SOURCE / f"requirements-{VERSION}.txt").read_text().splitlines()
    wanted = dict(line.split("==") for line in lines if line and not line.startswith("#"))
    assert len(wanted) > 200
    out = python(
        f"""
        from importlib.metadata import version
        wanted = {wanted!r}
        print({{name: version(name) for name in wanted if version(name) != wanted[name]}})
        import numpy, pandas, pyarrow, databricks.sdk, requests, delta
        """,
        setup="",
    )
    assert out == "{}"


def test_libraries_send_no_usage_data(python):
    """MLflow 3 and Hugging Face send it unless a variable turns it off."""
    out = python(
        """
        import importlib.util, os
        print(os.environ["DO_NOT_TRACK"], os.environ["HF_HUB_DISABLE_TELEMETRY"])
        if importlib.util.find_spec("mlflow.telemetry"):
            from mlflow.telemetry.utils import is_telemetry_disabled
            assert is_telemetry_disabled()
        """,
        setup="",
    )
    assert out == "1 1"


def test_tables_by_name(api, python, schema):
    """Spark creates, changes and replaces tables, and MiniLake SQL sees the same rows."""
    out = python(f"""
        import os
        spark.sql("USE CATALOG {schema.split(".")[0]}")
        spark.sql("USE SCHEMA s")
        spark.sql("CREATE TABLE people (id INT, name STRING)")
        spark.sql("INSERT INTO people VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql("UPDATE people SET name = 'B' WHERE id = 2")
        spark.sql("DELETE FROM people WHERE id = 3")
        spark.sql('''MERGE INTO people t USING (SELECT 1 AS id, 'A' AS name UNION ALL SELECT 4, 'D') s ON t.id = s.id
                     WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *''')
        spark.sql("CREATE TABLE copy AS SELECT * FROM people")
        spark.sql("CREATE OR REPLACE TABLE copy AS SELECT id * 10 AS ten FROM people")
        df = spark.range(4)
        df.write.saveAsTable("{schema}.numbers")
        df.write.mode("append").saveAsTable("{schema}.numbers")
        df.selectExpr("id", "id + 1 AS next").write.mode("overwrite").option("overwriteSchema", True).saveAsTable("numbers")
        df.writeTo("{schema}.numbers2").createOrReplace()
        df.limit(1).writeTo("{schema}.numbers2").createOrReplace()
        print(spark.table("numbers2").count(), spark.table("{schema}.numbers").columns)
        print(spark.sql("SELECT count(*) FROM numbers VERSION AS OF 1").first()[0])
    """)
    assert out.splitlines() == ["1 ['id', 'next']", "8"]
    assert sql(api, f"SELECT * FROM {schema}.people ORDER BY id") == [[1, "A"], [2, "B"], [4, "D"]]
    assert sql(api, f"SELECT * FROM {schema}.copy ORDER BY 1") == [[10], [20], [40]]

    info = api("GET", f"/api/2.1/unity-catalog/tables/{schema}.numbers")
    assert (info["table_type"], info["data_source_format"]) == ("MANAGED", "DELTA")
    assert [(c["name"], c["type_text"]) for c in info["columns"]] == [("id", "bigint"), ("next", "bigint")]


def test_drop_deletes_the_files_of_a_managed_table(api, python, schema):
    location = f"""
        from pathlib import Path
        folder = Path(os.environ["MINILAKE_DATA_DIR"], "managed-tables", *"{schema}".split("."))
        print(sorted(path.name.split("-")[0] for path in folder.iterdir() if path.name.startswith("gone")))
    """
    out = python(f"""
        import os
        spark.sql("CREATE TABLE {schema}.gone1 AS SELECT 1 AS a")
        spark.sql("CREATE TABLE {schema}.gone2 AS SELECT 1 AS a")
        {location.strip()}
    """)
    assert out == "['gone1', 'gone2']"
    api("DELETE", f"/api/2.1/unity-catalog/tables/{schema}.gone1")
    out = python(f"""
        import os
        spark.sql("DROP TABLE {schema}.gone2")
        print(spark.catalog.tableExists("{schema}.gone2"))
        {location.strip()}
    """)
    assert out.splitlines() == ["False", "[]"]


def test_external_table_and_volume_paths(api, python, schema):
    catalog, name = schema.split(".")
    volume = {"catalog_name": catalog, "schema_name": name, "name": "files", "volume_type": "MANAGED"}
    api("POST", "/api/2.1/unity-catalog/volumes", json=volume)
    api("PUT", f"/api/2.0/fs/files/Volumes/{catalog}/{name}/files/in/data.csv", content=b"a\n1\n", expect=204)
    assert (
        python(f"""
        path = "/Volumes/{catalog}/{name}/files/in/data.csv"
        with open(path, "a") as f:
            f.write("2\\n")
        print(spark.read.option("header", True).csv(path).count())
    """)
        == "2"
    )
    out = python(f"""
        import os
        path = "/Volumes/{catalog}/{name}/files/data.csv"
        with open(path, "w") as f:
            f.write("a,b\\n1,x\\n2,y\\n")
        print(spark.read.option("header", True).csv(path).count())
        location = os.environ["MINILAKE_DATA_DIR"] + "/delta/{catalog}/events"
        spark.range(7).write.format("delta").mode("overwrite").save(location)
        print(location)
    """)
    count, location = out.splitlines()
    assert count == "2"
    table = {
        "catalog_name": catalog,
        "schema_name": name,
        "name": "events",
        "table_type": "EXTERNAL",
        "data_source_format": "DELTA",
        "storage_location": location,
        "columns": [{"name": "id", "type_text": "bigint", "type_name": "LONG", "position": 0}],
    }
    api("POST", "/api/2.1/unity-catalog/tables", json=table)
    assert python(f'print(spark.table("{schema}.events").count())') == "7"
    # Terraform compares the location with its own, so other clients get it back unchanged.
    assert api("GET", f"/api/2.1/unity-catalog/tables/{schema}.events")["storage_location"] == location

    native = {**table, "name": "native", "table_type": "MANAGED", "storage_location": None}
    api("POST", "/api/2.1/unity-catalog/tables", json=native)
    assert "Spark cannot read" in python(f"""
        try:
            spark.table("{schema}.native").count()
        except Exception as e:
            print(e)
    """)


def test_catalog_made_after_the_start(api, python):
    catalog = f"late_{uuid.uuid4().hex[:6]}"
    api("POST", "/api/2.1/unity-catalog/catalogs", json={"name": catalog})
    time.sleep(3)  # the engine looks every 2 seconds
    out = python(f"""
        spark.sql("CREATE SCHEMA {catalog}.s")
        spark.sql("CREATE TABLE {catalog}.s.t AS SELECT 'here' AS a")
        print(spark.table("{catalog}.s.t").first()[0])
    """)
    assert out == "here"
    assert sql(api, f"SELECT * FROM {catalog}.s.t") == [["here"]]
    api("DELETE", f"/api/2.1/unity-catalog/catalogs/{catalog}", params={"force": "true"})


def test_instance_listens_only_on_this_machine(instance):
    assert instance.ports["15002/tcp"] == [{"HostIp": "127.0.0.1", "HostPort": "15002"}]


def test_second_instance_with_a_dependency(api):
    filename, content = wheel()
    path = f"/Workspace/sl/{filename}"
    upload(api, path, content)
    second = start(api, name="second", dependencies=[path])
    assert second["port"] != 15002
    container = docker.from_env().containers.get(second["container_name"])
    # `docker exec` finds the library too, and the engine can use it in a function.
    code = """
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
def name(_):
    import sl_demo
    return sl_demo.__name__
print(SparkSession.builder.getOrCreate().range(1).select(udf(name)("id")).first()[0])
"""
    assert container.exec_run(["python", "-W", "ignore", "-c", code]).output.decode().strip() == "sl_demo"

    api("DELETE", f"{INSTANCES}/second")
    api("GET", f"{INSTANCES}/second", expect=404)
    assert "minilake-second" not in {c.name for c in docker.from_env().containers.list(all=True)}


def test_stopped_engine_is_reported(api):
    third = start(api, name="third")
    docker.from_env().containers.get(third["container_name"]).kill()
    assert api("GET", f"{INSTANCES}/third")["state"] == "FAILED"
    api("DELETE", f"{INSTANCES}/third")


# Jobs


def upload(api, path, content):
    folder = path.rpartition("/")[0]
    api("POST", "/api/2.0/workspace/mkdirs", json={"path": folder})
    body = {"path": path, "format": "AUTO", "overwrite": True, "content": base64.b64encode(content).decode()}
    api("POST", "/api/2.0/workspace/import", json=body)


def run_job(api, task, dependencies=(), **settings):
    """Create a job with one serverless task, run it, and return the run and its output."""
    environment = {"environment_key": "default"}
    environment["spec"] = {"environment_version": VERSION, "dependencies": list(dependencies)}
    if "notebook_task" not in task:
        task = {"environment_key": "default", **task}
    job = {"name": "j", "tasks": [{"task_key": "t", **task}], "environments": [environment], **settings}
    job_id = api("POST", "/api/2.2/jobs/create", json=job)["job_id"]
    run_id = api("POST", "/api/2.2/jobs/run-now", json={"job_id": job_id})["run_id"]
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        run = api("GET", "/api/2.2/jobs/runs/get", params={"run_id": run_id})
        if run["state"]["life_cycle_state"] not in ("PENDING", "RUNNING"):
            break
        time.sleep(0.5)
    output = api("GET", "/api/2.2/jobs/runs/get-output", params={"run_id": run["tasks"][0]["run_id"]})
    return run, output


def wheel(name="sl_demo", version="1.0"):
    """A small wheel with one entry point. A build tool would need a download."""
    info = f"{name}-{version}.dist-info"
    files = {
        f"{name}/__init__.py": (
            "import sys\n\ndef main():\n    from pyspark.sql import SparkSession\n"
            "    n = SparkSession.builder.getOrCreate().range(3).count()\n    print('wheel', n, sys.argv[1:])\n"
        ),
        f"{info}/METADATA": f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n",
        f"{info}/WHEEL": "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
        f"{info}/entry_points.txt": f"[console_scripts]\nrun-demo = {name}:main\n",
    }
    record = "".join(f"{path},,\n" for path in [*files, f"{info}/RECORD"])
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        for path, text in {**files, f"{info}/RECORD": record}.items():
            archive.writestr(path, text)
    return f"{name}-{version}-py3-none-any.whl", data.getvalue()


def test_python_file_task(api, schema):
    script = f"""
import sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
spark.range(int(sys.argv[1])).write.mode("overwrite").saveAsTable("{schema}.from_job")
print("rows", spark.table("{schema}.from_job").count())
"""
    upload(api, "/Workspace/sl/job.py", script.encode())
    task = {"spark_python_task": {"python_file": "/Workspace/sl/job.py", "parameters": ["12"]}}
    run, output = run_job(api, task)
    assert run["state"]["result_state"] == "SUCCESS", output
    assert output["logs"].strip() == "rows 12"  # the log of the engine is not in the output
    assert sql(api, f"SELECT count(*) FROM {schema}.from_job") == [[12]]


def test_failed_task(api):
    upload(api, "/Workspace/sl/bad.py", b"raise ValueError('my error')")
    run, output = run_job(api, {"spark_python_task": {"python_file": "/Workspace/sl/bad.py"}})
    assert run["state"]["result_state"] == "FAILED"
    assert "ValueError: my error" in output["logs"]


def test_wheel_task(api):
    """The wheel comes from a workspace path in `dependencies`, so the test needs no network."""
    filename, content = wheel()
    path = f"/Workspace/sl/{filename}"
    upload(api, path, content)
    task = {"package_name": "sl_demo", "entry_point": "run-demo", "named_parameters": {"day": "1"}}
    for _ in range(2):  # the second run uses the libraries that the first one installed
        run, output = run_job(api, {"python_wheel_task": task}, dependencies=[path])
        assert run["state"]["result_state"] == "SUCCESS", output
        assert output["logs"].strip() == "wheel 3 ['--day=1']"


def test_dependency_that_does_not_install(api):
    upload(api, "/Workspace/sl/job.py", b"print('not here')")
    task = {"spark_python_task": {"python_file": "/Workspace/sl/job.py"}}
    run, output = run_job(api, task, dependencies=["/Workspace/sl/missing-1.0-py3-none-any.whl"])
    assert run["state"]["result_state"] == "FAILED"
    assert "Could not install the dependencies" in output["logs"]
    assert "not here" not in output["logs"]


def test_notebook_with_its_own_environment(api, schema):
    notebook = f"""# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "{VERSION}"
# ///
import os
print("version", os.environ["MINILAKE_ENVIRONMENT_VERSION"])

# COMMAND ----------

spark.sql("CREATE OR REPLACE TABLE {schema}.from_notebook AS SELECT 42 AS answer")

# COMMAND ----------

display(spark.table("{schema}.from_notebook"))
try:
    sc.parallelize([1])
except Exception as e:
    print(e)
"""
    upload(api, "/Workspace/sl/nb.py", notebook.encode())
    run, output = run_job(api, {"notebook_task": {"notebook_path": "/Workspace/sl/nb"}})
    assert run["state"]["result_state"] == "SUCCESS", output
    assert f"version {VERSION}" in output["logs"]
    assert "42" in output["logs"]
    assert "not available on serverless" in output["logs"]
    assert json.dumps(sql(api, f"SELECT * FROM {schema}.from_notebook")) == "[[42]]"
