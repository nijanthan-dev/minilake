"""Job tools, including real Spark execution via run_python_script.

Marked serial: these spawn sibling Docker containers and are slow, so running them
alongside other tests would contend on the Docker socket and the shared data volume.
"""

import asyncio
import time

import pytest

from minilake.mcp.tools.jobs import _shape_logs

pytestmark = [pytest.mark.anyio, pytest.mark.serial]


async def test_job_crud_and_run_via_tools(mcp):
    """A job can be defined, listed and triggered through the tool surface."""
    await mcp.call(
        "put_workspace_file",
        {"path": "/Shared/job_ok.py", "content": "print('MARKER_OK')\n"},
    )

    created = await mcp.call(
        "create_job",
        {
            "name": "mcp-job",
            "tasks": [{"task_key": "main", "spark_python_task": {"python_file": "/Shared/job_ok.py"}}],
        },
    )
    job_id = created["job_id"]

    listing = await mcp.call("list_jobs", {})
    assert any(j["job_id"] == job_id for j in listing["jobs"])

    triggered = await mcp.call("run_job", {"job_id": job_id})
    assert triggered["run_id"]

    await mcp.call("delete_job", {"job_id": job_id})


SPARK_NOISE = """\
++ id -u
+ myuid=185
+ exec /usr/bin/tini -s -- /opt/spark/bin/spark-submit /data/job.py
:: loading settings :: url = jar:file:/opt/spark/jars/ivy-2.5.1.jar!/org/apache/ivy/core/settings/ivysettings.xml
:: resolving dependencies :: org.apache.spark#spark-submit-parent-1;1.0
\tfound io.delta#delta-spark_2.12;3.2.0 in central
downloading https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar ...
\t[SUCCESSFUL ] io.delta#delta-spark_2.12;3.2.0!delta-spark_2.12.jar (812ms)
:: retrieving :: org.apache.spark#spark-submit-parent-1
26/01/02 03:04:05 INFO SparkContext: Running Spark version 3.5.0
"""

SCRIPT_OUTPUT = """\
found 3 bad rows
downloading the orders file
:: step 2 ::
+ added row
++ added column
total 45"""


def test_log_filter_keeps_the_output_of_the_script():
    """Only lines with the exact shape of Spark or Ivy go away."""
    assert _shape_logs(SPARK_NOISE + SCRIPT_OUTPUT)["logs"] == SCRIPT_OUTPUT
    assert _shape_logs(SCRIPT_OUTPUT) == {"logs": SCRIPT_OUTPUT, "logs_truncated": False}
    diff = "+ added row\ntotal 45"
    assert _shape_logs(diff)["logs"] == diff


async def test_run_python_script_executes_real_spark(mcp):
    """The flagship composite tool runs PySpark for real and returns its stdout.

    The minilake image has no pyspark, so a successful `import pyspark` here proves the
    script really ran inside a sibling Spark container.
    """
    script = """\
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "name"])
print("TOTAL_ROWS", df.count())
spark.stop()
"""
    result = await mcp.call(
        "run_python_script",
        {"script": script, "name": "spark-count", "timeout_seconds": 600},
    )

    assert result["succeeded"] is True, f"run failed: {result}"
    assert "TOTAL_ROWS 3" in (result["logs"] or "")

    # Spark's own logging dwarfs the script's output: a run like this produces >100k
    # characters raw, which alone can exhaust an agent's context. What comes back must be
    # a small fraction of that, and must still contain the print above.
    assert result["logs_truncated"] is True
    assert len(result["logs"]) < 20_000, "job logs were not filtered"


async def test_run_python_script_writes_delta_readable_by_sql(mcp):
    """The documented loop: Spark writes Delta by path, SQL reads it by three-part name.

    This is the pattern minilake://pyspark-guide tells agents to use, so it needs a test.
    """
    storage_location = "/data/delta/mcpcat/sch/events"

    await mcp.call("create_catalog", {"name": "mcpcat"})
    await mcp.call("create_schema", {"name": "sch", "catalog_name": "mcpcat"})
    await mcp.call(
        "create_table",
        {
            "name": "events",
            "catalog_name": "mcpcat",
            "schema_name": "sch",
            "columns": [
                {"name": "id", "type_text": "INTEGER"},
                {"name": "name", "type_text": "VARCHAR"},
            ],
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": storage_location,
        },
    )

    script = f"""\
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
df = spark.createDataFrame([(1, "x"), (2, "y")], ["id", "name"])
df.write.format("delta").mode("overwrite").save("{storage_location}")
print("WROTE_DELTA")
spark.stop()
"""
    run = await mcp.call(
        "run_python_script",
        # delta=True adds the Delta jars: the base Spark image ships none, so without it
        # format("delta") fails with DATA_SOURCE_NOT_FOUND.
        {"script": script, "name": "delta-write", "delta": True, "timeout_seconds": 900},
    )
    assert run["succeeded"] is True, f"spark write failed: {run}"

    counted = await mcp.call("run_sql", {"statement": "SELECT COUNT(*) FROM mcpcat.sch.events"})
    assert counted["rows"][0][0] == 2


async def test_parquet_files_of_spark_are_readable_by_sql(mcp):
    """Spark writes a partitioned Parquet table, with its `_SUCCESS` and `.crc` files."""
    storage_location = "/data/parquet/pqcat/sch/sales"
    table = {"name": "sales", "catalog_name": "pqcat", "schema_name": "sch", "table_type": "EXTERNAL"}
    table |= {"data_source_format": "PARQUET", "storage_location": storage_location}
    names = {"id": "BIGINT", "sold_at": "TIMESTAMP", "price": "DECIMAL(10,2)", "day": "STRING"}
    table["columns"] = [{"name": name, "type_text": text} for name, text in names.items()]
    await mcp.call("create_catalog", {"name": "pqcat"})
    await mcp.call("create_schema", {"name": "sch", "catalog_name": "pqcat"})
    await mcp.call("create_table", table)

    script = f"""\
from pyspark.sql import SparkSession

spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
df = spark.sql(
    "SELECT id, TIMESTAMP '2026-01-31 10:00:00' AS sold_at, CAST(1.5 AS DECIMAL(10,2)) AS price, "
    "concat('0', id % 2) AS day FROM range(4)"
)
df.write.mode("overwrite").partitionBy("day").parquet("{storage_location}")
spark.stop()
"""
    run = await mcp.call("run_python_script", {"script": script, "name": "parquet-write", "timeout_seconds": 900})
    assert run["succeeded"] is True, f"spark write failed: {run}"

    statement = (
        "SELECT day, count(*), sum(price) = 3, min(sold_at) = TIMESTAMPTZ '2026-01-31 10:00:00+00' FROM pqcat.sch.sales"
    )
    found = await mcp.call("run_sql", {"statement": f"{statement} GROUP BY day ORDER BY day"})
    assert found["rows"] == [["00", 2, True, True], ["01", 2, True, True]]


async def test_spark_resolves_a_table_by_three_part_name(mcp):
    """`spark.table("catalog.schema.table")` against minilake, with no path anywhere.

    This is the whole point of implementing the Unity Catalog protocol: the job's code is
    the code that would run on Databricks. It works only if minilake serves the catalog
    listing, the table (with `table_id` and columns) *and* the two credential endpoints:
    Spark asks for all of them before it reads a byte.
    """
    storage_location = "/data/delta/ucspark/sch/pedidos"

    await mcp.call("create_catalog", {"name": "ucspark"})
    await mcp.call("create_schema", {"name": "sch", "catalog_name": "ucspark"})
    await mcp.call(
        "create_table",
        {
            "name": "pedidos",
            "catalog_name": "ucspark",
            "schema_name": "sch",
            "columns": [
                {"name": "id", "type_text": "BIGINT"},
                {"name": "cliente", "type_text": "STRING"},
            ],
            "table_type": "EXTERNAL",
            "data_source_format": "DELTA",
            "storage_location": storage_location,
        },
    )

    script = f'''\
from pyspark.sql import SparkSession

UC = "http://minilake-test-server:8000"
spark = (
    SparkSession.builder
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    # Both catalogs must be UC-backed: the named one resolves three-part names, and
    # spark_catalog must agree or Delta refuses the operation outright.
    .config("spark.sql.catalog.spark_catalog", "io.unitycatalog.spark.UCSingleCatalog")
    .config("spark.sql.catalog.spark_catalog.uri", UC)
    .config("spark.sql.catalog.spark_catalog.token", "")
    .config("spark.sql.catalog.ucspark", "io.unitycatalog.spark.UCSingleCatalog")
    .config("spark.sql.catalog.ucspark.uri", UC)
    .config("spark.sql.catalog.ucspark.token", "")
    .getOrCreate()
)

# Seed the files by path, the way the pyspark-guide describes...
spark.createDataFrame([(1, "Ana"), (2, "Bruno")], ["id", "cliente"]) \\
    .write.format("delta").mode("overwrite").save("{storage_location}")

# ...then do everything else by name, with no path in sight.
spark.sql("INSERT INTO ucspark.sch.pedidos VALUES (3, 'Carla')")
print("BY_NAME_COUNT", spark.table("ucspark.sch.pedidos").count())
spark.stop()
'''
    run = await mcp.call(
        "run_python_script",
        {
            "script": script,
            "name": "uc-by-name",
            "delta": True,
            "timeout_seconds": 900,
            "packages": ["io.unitycatalog:unitycatalog-spark_2.12:0.2.1"],
        },
    )

    assert run["succeeded"] is True, f"spark run failed: {run}"
    assert "BY_NAME_COUNT 3" in (run["logs"] or ""), run["logs"]

    # And minilake's own SQL sees the row Spark inserted through the catalog.
    counted = await mcp.call("run_sql", {"statement": "SELECT COUNT(*) FROM ucspark.sch.pedidos"})
    assert counted["rows"][0][0] == 3


@pytest.mark.workflow
async def test_job_that_starts_by_itself(mcp):
    """The schedule of a job reaches the trigger list, with the time of the next start."""
    job = await mcp.call(
        "create_job",
        {
            "name": "nightly",
            "tasks": [{"task_key": "t", "spark_python_task": {"python_file": "/Shared/t.py"}}],
            "triggers": [{"schedule": {"quartz_cron_expression": "0 0 2 * * ?", "timezone_id": "UTC"}}],
        },
    )
    trigger = {}
    end = time.monotonic() + 30
    while "next_time" not in trigger and time.monotonic() < end:  # the next look at the triggers sets it
        await asyncio.sleep(0.2)
        listed = (await mcp.call("list_job_triggers"))["triggers"]
        (trigger,) = [entry for entry in listed if entry["job_id"] == job["job_id"]]
    assert trigger["next_time"] % 86_400_000 == 2 * 3_600_000, trigger
