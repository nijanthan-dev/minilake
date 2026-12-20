# Using the Databricks SDK (Python)

Point `WorkspaceClient` at minilake and any dummy token. Everything else is the SDK you
already know.

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient(host="http://localhost:8000", token="dev")
```

There is no authentication: the token is ignored, and each request acts as the same user. You can create
users, groups and service principals, but they are records and change no access.

## Unity Catalog

```python
from databricks.sdk.service.catalog import (
    ColumnInfo, ColumnTypeName, DataSourceFormat, TableType,
)

w.catalogs.create(name="vendas", comment="Local sandbox")
w.schemas.create(name="loja", catalog_name="vendas")

table = w.tables.create(
    name="pedidos",
    catalog_name="vendas",
    schema_name="loja",
    table_type=TableType.MANAGED,
    data_source_format=DataSourceFormat.DELTA,
    storage_location="/data/vendas/loja/pedidos",
    columns=[
        ColumnInfo(name="id", type_name=ColumnTypeName.LONG),
        ColumnInfo(name="cliente", type_text="STRING", comment="nome do cliente"),
        ColumnInfo(name="valor", type_text="DECIMAL(10,2)"),
        ColumnInfo(name="tags", type_text="ARRAY<STRING>"),
    ],
    properties={"team": "data"},
)
```

Two things worth knowing:

**Types are translated.** Databricks spellings map to DuckDB: `STRING`→`VARCHAR`,
`LONG`→`BIGINT`, `BYTE`→`TINYINT`, `TIMESTAMP_NTZ`→`TIMESTAMP`, and the complex types
`ARRAY<T>`, `MAP<K,V>`, `STRUCT<a:T,...>` recursively. DuckDB's own spellings work too. An
unsupported type is rejected with `INVALID_REQUEST` listing what is accepted, rather than
surfacing a raw parser error. Either `type_text` or `type_name` is enough; you do not have
to send both.

**Metadata round-trips.** `w.tables.get(...)` returns the full `ColumnInfo` contract:
`type_name`, `type_text`, `type_precision`/`type_scale`, `type_json`, `position`, `nullable`,
`comment`, plus the table's `comment`, `properties` and stable timestamps.

```python
fetched = w.tables.get(full_name="vendas.loja.pedidos")
for column in fetched.columns:
    print(column.name, column.type_name, column.type_text)
# id      ColumnTypeName.LONG     bigint
# cliente ColumnTypeName.STRING   string
# valor   ColumnTypeName.DECIMAL  decimal(10,2)
# tags    ColumnTypeName.ARRAY    array<string>
```

The types reported are the **physical** ones: read from `information_schema` for MANAGED
tables and from the Delta log for EXTERNAL ones. A declared type that disagrees with the
files loses, so the mismatch is visible instead of believed.

### SDK signature quirks

- `tables.create()` requires `table_type`, `data_source_format` and `storage_location` as
  positional arguments even for MANAGED tables, where the last two mean nothing here.
- `tables.create()` has no `comment` parameter, and `tables.update()` exposes only `owner`.
  minilake's REST endpoints accept `comment` and `properties` on both: use `requests` if
  you need them.
- Import `ColumnInfo` from `databricks.sdk.service.catalog`, not `...service.sql`. The
  latter is the statement-execution column type; it happens to serialize compatibly, which
  makes the mistake hard to notice.

## SQL

```python
warehouse = w.warehouses.create(name="dev", cluster_size="Small")

w.statement_execution.execute_statement(
    warehouse_id=warehouse.id,
    statement="INSERT INTO vendas.loja.pedidos VALUES (1, 'Ana', 459.90, ['novo'])",
)

result = w.statement_execution.execute_statement(
    warehouse_id=warehouse.id,
    statement="SELECT cliente, valor FROM vendas.loja.pedidos ORDER BY valor DESC",
    catalog="vendas",      # optional defaults for unqualified names
    schema="loja",
)
print(result.result.data_array)
```

Statements run on real DuckDB. `cluster_size` is decorative, and start/stop are state flags:
statements run regardless.

- The call waits for the result, for 50 seconds at most. A statement that takes longer, such as a large
  `MERGE` in Spark, returns `RUNNING` and goes on. Ask for it with `get_statement`, or stop it with
  `cancel_execution`.
- `wait_timeout="10s"` sets another time, from 5 to 50 seconds. With `0s` the call returns `PENDING` at once.
  With `on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL` MiniLake stops a statement that is too slow.
- `row_limit` and `byte_limit` cut the result, and then `manifest.truncated` is true.
- `parameters` fills named markers: `SELECT * FROM t WHERE id = :id`.
- Values arrive as text, as from Databricks: `[["1", "Ana"]]`. A program without the SDK can send the
  header `X-MiniLake-Values: typed` to get numbers and booleans.

> **This is DuckDB, not Spark SQL.** See [Troubleshooting](mcp/troubleshooting.md#sql-that-works-on-databricks-fails-here)
> for the translation table, or set
> [`MINILAKE_SQL_DIALECT=databricks`](configuration.md#sql-dialect) to write Databricks SQL.

## Jobs

```python
from databricks.sdk.service.jobs import Task, SparkPythonTask

w.workspace.upload(
    "/Shared/count.py",
    b"from pyspark.sql import SparkSession\n"
    b"spark = SparkSession.builder.getOrCreate()\n"
    b"print('ROWS', spark.createDataFrame([(1,)], ['x']).count())\n",
    overwrite=True,
)

job = w.jobs.create(
    name="contagem",
    tasks=[Task(task_key="main", spark_python_task=SparkPythonTask(python_file="/Shared/count.py"))],
)

run = w.jobs.run_now(job_id=job.job_id).result()  # waits for the end of the run
output = w.jobs.get_run_output(run_id=run.tasks[0].run_id)
print(output.logs)
```

That runs real `spark-submit` in a sibling container. `depends_on` and `run_if` are honoured,
and independent branches run in parallel.

| Task | What happens |
|---|---|
| `notebook_task`, `spark_python_task` | Real Spark in a container. With an `environment_key`: [serverless compute](serverless.md) |
| `python_wheel_task` | Runs with an `environment_key`. Without one: `SKIPPED` |
| `sql_task` | Runs the file, saved query, alert or dashboard on DuckDB |
| `alert_task`, `dashboard_task` | Evaluates the alert, or runs the query of each dataset |
| `condition_task`, `for_each_task`, `run_job_task` | Control the flow, also with values such as `{{tasks.a.values.x}}` |
| `pipeline_task`, `dbt_task` | Runs [a pipeline or the real dbt](pipelines-and-dbt.md) in a serverless container |
| Others | `SKIPPED`, with a message |

These calls work too:

- `jobs.submit`: run tasks once, without a job.
- `jobs.repair_run`: run the failed tasks of a finished run again.
- `jobs.run_now(only=[...])`: run only these tasks.
- `jobs.cancel_run` and `jobs.cancel_all_runs`.

### Python libraries and calling minilake from a job

The Spark image only ships PySpark. A task declares what else it imports with `libraries`, as
on Databricks:

```python
from databricks.sdk.service.compute import Library, PythonPyPiLibrary

Task(
    task_key="main",
    spark_python_task=SparkPythonTask(python_file="/Shared/uses_sdk.py"),
    libraries=[Library(pypi=PythonPyPiLibrary(package="databricks-sdk"))],
)
```

Each requirement (`package` is any pip spec: `requests>=2.31`, `pkg[extra]==1.0`) is installed
with `pip install --target` inside the job container and put on `PYTHONPATH`. The install is
cached on the data volume by the set of libraries, so only the first run with that set pays for
it. `repo` selects a package index (`http(s)` URL). A failed install fails the task, with pip's
output in the run logs.

Every job also gets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`, so a script can talk back to the
minilake that launched it without any arguments:

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()          # inside a job: no host or token needed
print([j.settings.name for j in w.jobs.list()])
```

Variables set in the task's `spark_env_vars` take precedence. See `MINILAKE_JOB_API_URL` and
`MINILAKE_JOB_TOKEN` in [Configuration](configuration.md).

## Errors

minilake returns the Databricks error shape (`{"error_code": ..., "message": ...}`) so the
SDK raises its normal typed exceptions:

```python
from databricks.sdk.errors import NotFound, AlreadyExists

try:
    w.catalogs.create(name="vendas")
except AlreadyExists as e:      # 409
    print(e)

try:
    w.tables.get(full_name="vendas.loja.nao_existe")
except NotFound as e:           # 404
    print(e)
```

A malformed request body returns `400 INVALID_PARAMETER_VALUE`, not FastAPI's untyped 422.

## Dashboards and alerts

`w.lakeview` creates, changes, publishes and trashes dashboards. The content is the text in
`serialized_dashboard`, also from a bundle. MiniLake draws nothing, but a refresh runs the query of each
dataset, so a broken query makes the task fail. The [web UI](ui.md) shows the data.

`w.alerts_v2`, and the older `w.alerts`, keep alerts. Alerts have no scheduler of their own: an alert is evaluated when an
`alert_task` or a `sql_task` runs it.

## Clusters: libraries and commands

A cluster has no Spark, but two things on it are real:

```python
from databricks.sdk.service.compute import Language, Library, PythonPyPiLibrary

cluster = w.clusters.create_and_wait(spark_version="13.3.x-scala2.12", cluster_name="dev", num_workers=0)

# A job task with existing_cluster_id=cluster.cluster_id gets these libraries.
w.libraries.install(cluster.cluster_id, [Library(pypi=PythonPyPiLibrary(package="six==1.17.0"))])

# A Python process that keeps its variables. Language.SQL runs on DuckDB. There is no `spark`.
context = w.command_execution.create(cluster_id=cluster.cluster_id, language=Language.PYTHON).result()
done = w.command_execution.execute(
    cluster_id=cluster.cluster_id, context_id=context.id, language=Language.PYTHON, command="print(1 + 1)"
).result()
print(done.results.data)  # 2
```

## APIs that keep records

These calls store what you give them, check it as Databricks does, and give it back. They have no other
effect on your machine:

| Area | Calls |
|---|---|
| Unity Catalog | `registered_models`, `model_versions`, `connections`, `credentials`, `storage_credentials`, `external_locations`, `metastores`, `table_constraints`, `quality_monitors`, `entity_tag_assignments`, `tag_policies`, `policies`, `workspace_bindings`, `resource_quotas` |
| Delta Sharing | `shares`, `recipients`, `providers` |
| Access | `users`, `groups`, `service_principals`, `tokens`, `token_management`, `permissions`, `grants` |
| Workspace | `settings`, `workspace_conf`, `ip_access_lists`, `git_credentials`, `global_init_scripts`, `cluster_policies`, `policy_compliance_for_clusters`, `policy_compliance_for_jobs`, `instance_pools` |

[The coverage map](CLI_COVERAGE.md) lists each route, with the ones that answer 501.
