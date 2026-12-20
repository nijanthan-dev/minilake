<p align="center">
  <img src="https://raw.githubusercontent.com/dmux/minilake/main/minilake_logo.png" alt="minilake" width="240"/>
</p>

<h1 align="center">MiniLake</h1>

<p align="center">
  <a href="https://github.com/nijanthan-dev/minilake/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/nijanthan-dev/minilake/ci.yml?branch=main&label=CI" alt="CI"></a>
  <a href="https://github.com/nijanthan-dev/minilake/tags"><img src="https://img.shields.io/github/v/tag/nijanthan-dev/minilake?label=version" alt="Version"></a>
  <a href="https://github.com/dmux/minilake/blob/main/LICENSE"><img src="https://img.shields.io/github/license/dmux/minilake" alt="License"></a>
</p>

MiniLake is a local emulator of the Databricks REST API, for developing and testing
`databricks-sdk`, CLI and Terraform code without a workspace.

SQL statements run on DuckDB. EXTERNAL Delta tables are Parquet files with a `_delta_log/`,
and writes to them go through a generated Spark job. Jobs run `spark-submit` in a sibling
Docker container. [Pipelines, dbt and Git folders](https://github.com/nijanthan-dev/minilake/blob/main/docs/pipelines-and-dbt.md) run for real too, and the
[MLflow and AI Search clients](https://github.com/nijanthan-dev/minilake/blob/main/docs/mlflow-and-search.md) work. Everything else in the API is either stored and read back, or answers
`501 NOT_IMPLEMENTED`. It is meant for one developer on localhost, not as a shared server.

Website of the original project: <https://dmux.github.io/minilake/>

> This is a fork of [dmux/minilake](https://github.com/dmux/minilake). It adds the
> [Databricks account API](#account-level-resources): workspaces, credentials, metastores,
> account users and everything else that `AccountClient` calls. It can also
> [read Databricks SQL](#databricks-sql) and run [serverless compute](#serverless-compute) locally.

## Run it

```bash
docker run -p 127.0.0.1:8000:8000 \
  -e MINILAKE_ACCOUNT_HOSTS=127.0.0.1 \
  -e MINILAKE_SQL_DIALECT=databricks \
  ghcr.io/nijanthan-dev/minilake:1.19.0

curl http://localhost:8000/_minilake/health
```

The image needs Docker 23 or later, or [Podman](https://github.com/nijanthan-dev/minilake/blob/main/docs/podman.md). `pip install minilake` installs the original
project, without the account API and without `MINILAKE_SQL_DIALECT`.
Versions 1.10.0 and later of this fork are the original 1.9.3 plus the changes in the
[changelog](https://github.com/nijanthan-dev/minilake/blob/main/CHANGELOG.md).

The web SQL editor is at <http://localhost:8000/ui/>. Any token is accepted, so keep the
`127.0.0.1` in `-p`: without it, other machines on your network can run code in the notebook.

## Use it

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient(host="http://localhost:8000", token="dev")
w.catalogs.create(name="sales")
w.schemas.create(name="store", catalog_name="sales")
wh = w.warehouses.create(name="dev", cluster_size="Small")

def sql(statement):
    return w.statement_execution.execute_statement(warehouse_id=wh.id, statement=statement)

sql("CREATE TABLE sales.store.orders (id BIGINT, customer VARCHAR)")
sql("INSERT INTO sales.store.orders VALUES (1, 'Ana')")
print(sql("SELECT * FROM sales.store.orders").result.data_array)  # [['1', 'Ana']]
```

## Databricks SQL

SQL runs on DuckDB. Set `MINILAKE_SQL_DIALECT=databricks` to write Databricks SQL, which
MiniLake then translates with [sqlglot](https://github.com/tobymao/sqlglot):

```sql
SELECT date_format(day, 'EEEE'), tags[0], explode_outer(items) AS item FROM sales.store.orders;
INSERT OVERWRITE sales.store.daily SELECT day, count(*) FROM sales.store.orders GROUP BY day;
```

The [test suite](https://github.com/nijanthan-dev/minilake/blob/main/tests/test_sql_dialect.py) compares 476 statements with the results of real
Apache Spark 4.0; 466 give the same result. On queries that were not used to build the
translation, about 85% did. A statement with no safe translation fails with an error.

Without the setting, SQL is DuckDB's dialect, as in the original project.
[Details and limits](https://github.com/nijanthan-dev/minilake/blob/main/docs/configuration.md#sql-dialect).

## Serverless compute

Start a real serverless environment on your machine, version 4, 5 or 6. It is optional: MiniLake downloads
a version (about 0.5 GB) only when you first use it, or when you click **Set up** on the **Serverless** page of the
web UI. MiniLake needs the socket of Docker (or [Podman](https://github.com/nijanthan-dev/minilake/blob/main/docs/podman.md)) for it, so run it with a name and a volume:

```bash
docker run -d --name minilake -p 127.0.0.1:8000:8000 \
  -v /var/run/docker.sock:/var/run/docker.sock -v minilake_data:/data \
  ghcr.io/nijanthan-dev/minilake:1.19.0

docker exec minilake minilake serverless create --version 6
docker exec -it minilake-serverless-6 python
```

```python
from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().getOrCreate()
spark.sql("SELECT 1").show()
```

Jobs with an `environment_key` run in the same images.
[More about serverless](https://github.com/nijanthan-dev/minilake/blob/main/docs/serverless.md).

### Compared with Databricks serverless

| | MiniLake | Databricks |
|---|---|---|
| Python, and the libraries of each version | The same, with a few newer versions in 5 | |
| Job definition with `environment_key` and `dependencies` | The same | |
| Engine | Open source Spark 4.3 and Delta Lake 4.5, in one container | Databricks engine with Photon, scales by itself |
| `dbutils`, `%sql`, `%pip`, `%run`, `%sh` in notebooks | Available, without `fs.mount` and `credentials` | Available |
| Permanent views | Available, also from MiniLake SQL | Available |
| Auto Loader (`cloudFiles`) | Finds new files by a folder list. No cloud notifications, no `rescue` mode | Complete |
| `ai_query` | Uses a model server that you run. Off by default | Uses the models of Databricks |
| `CACHE TABLE`, global temporary views, `processingTime` streams, most Spark settings | Refused, with the same error class | Refused |
| Access | No password, only from your machine | Unity Catalog permissions |

Test your logic here, and run it once on Databricks before you depend on it.

### Connect from VS Code in WSL

1. In the WSL terminal, check that `docker ps` works. With Docker Desktop, turn on its WSL integration.
2. Start MiniLake and create an instance, with the commands above.
3. In your project folder, install the client. Then run `code .` and select `.venv` as the interpreter.

   ```bash
   uv venv --python 3.12 && uv pip install "pyspark-client==4.3.0"
   ```

4. Connect:

   ```python
   from pyspark.sql import SparkSession

   spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
   ```

If `localhost` does not answer, use "Dev Containers: Attach to Running Container" in VS Code, and choose
`minilake-serverless-6`. The same steps work on Linux and macOS without WSL.

## Data engineering

| Area | What you get |
|---|---|
| [Delta SQL](https://github.com/nijanthan-dev/minilake/blob/main/docs/delta-sql.md) | `MERGE`, time travel, `RESTORE`, `OPTIMIZE`, `read_files` and `COPY INTO` |
| [Kafka](https://github.com/nijanthan-dev/minilake/blob/main/docs/kafka.md) | A real local broker for Spark streams, pipelines and SQL |
| [Job triggers](https://github.com/nijanthan-dev/minilake/blob/main/docs/job-triggers.md) | Schedules, new files, table updates, continuous jobs, retries |
| [Pipelines](https://github.com/nijanthan-dev/minilake/blob/main/docs/pipelines-and-dbt.md) | Python and SQL pipelines on open source Spark |
| [dbt](https://github.com/nijanthan-dev/minilake/blob/main/docs/dbt.md) | The real dbt, from a terminal, a job or a bundle |
| [Lineage](https://github.com/nijanthan-dev/minilake/blob/main/docs/lineage-and-quality.md) | The tables and columns that SQL, serverless jobs and pipelines read and write |
| [Data quality](https://github.com/nijanthan-dev/minilake/blob/main/docs/lineage-and-quality.md#data-quality) | Monitors that compute the metrics and the drift of a table |

## Account-level resources

With `MINILAKE_ACCOUNT_HOSTS=127.0.0.1`, one server is a workspace at `http://localhost:8000`
and an account console at `http://127.0.0.1:8000`:

```python
from databricks.sdk import AccountClient

a = AccountClient(host="http://127.0.0.1:8000", account_id="any-value", token="dev")
a.groups.create(display_name="platform")
print([w.workspace_name for w in a.workspaces.list()])
```

Every call of `AccountClient` has an answer:

| Area | What works |
|---|---|
| Workspaces | workspaces, credentials, storage configurations, customer-managed keys, networks, VPC endpoints, private access settings |
| Unity Catalog | metastores, workspace assignments, storage credentials |
| Identity | users, groups, service principals, secrets, workspace permissions, rule sets, federation policies, app integrations |
| Serverless | network connectivity configurations, private endpoint rules, network policies |
| Account | settings, IP access lists, budgets, budget policies, log delivery, usage, failover groups |

The same host works for account-level Terraform resources
([setup](https://github.com/nijanthan-dev/minilake/blob/main/docs/terraform.md#account-level-resources)).

These are records. MiniLake builds nothing in a cloud and makes no network. It does check that a
record names other records that exist, and that a record in use is not deleted.
[Details and limits](https://github.com/nijanthan-dev/minilake/blob/main/FEATURES.md#17a-2-account-api-).

## Telemetry

**None.** MiniLake does not collect or send usage data, crash reports or traces. Logs stay on your
machine. The update check and the news feed of the built-in JupyterLab are off.

MiniLake can still make these connections, and none of them is telemetry:

- **Automatic downloads:** the Spark image at startup, if MiniLake can reach Docker
  (`MINILAKE_SPARK_PREWARM=0` stops it). Outside the image, also DuckDB's `delta` extension.
- **Connections that you ask for:** the image of the Kafka broker, the images and libraries of serverless compute, the libraries of a job, dbt and its packages,
  the repository of a Git folder, your own model server, a URL in your SQL, and anything that
  your own notebook or job code contacts.

How this was checked: a trace of the image's network calls during startup, the web UI, a SQL query,
a notebook, an MCP call and a Python job without Spark showed no outside connection. Spark jobs and
their downloads were not traced. The `pip` package is the original project, so this section does not
cover it.
[All connections and how to stop them](https://github.com/nijanthan-dev/minilake/blob/main/docs/configuration.md#privacy-and-outside-connections).

## Documentation

- [Getting started](https://github.com/nijanthan-dev/minilake/blob/main/docs/getting-started.md)
- [Configuration](https://github.com/nijanthan-dev/minilake/blob/main/docs/configuration.md): environment variables, persistence, TLS
- [Databricks SDK](https://github.com/nijanthan-dev/minilake/blob/main/docs/databricks-sdk.md)
- [Databricks CLI and bundles](https://github.com/nijanthan-dev/minilake/blob/main/docs/databricks-cli.md)
- [Podman instead of Docker, also with VS Code](https://github.com/nijanthan-dev/minilake/blob/main/docs/podman.md)
- [VS Code extension](https://github.com/nijanthan-dev/minilake/blob/main/docs/vscode.md)
- [Terraform](https://github.com/nijanthan-dev/minilake/blob/main/docs/terraform.md)
- [Spark and Delta Lake](https://github.com/nijanthan-dev/minilake/blob/main/docs/spark-and-delta.md)
- [Serverless compute](https://github.com/nijanthan-dev/minilake/blob/main/docs/serverless.md)
- [dbt](https://github.com/nijanthan-dev/minilake/blob/main/docs/dbt.md): run your dbt project on local Spark
- [Delta SQL and files](https://github.com/nijanthan-dev/minilake/blob/main/docs/delta-sql.md)
- [Kafka streaming](https://github.com/nijanthan-dev/minilake/blob/main/docs/kafka.md)
- [Job triggers](https://github.com/nijanthan-dev/minilake/blob/main/docs/job-triggers.md): schedules, new files, table updates, continuous jobs
- [Git folders and pipelines](https://github.com/nijanthan-dev/minilake/blob/main/docs/pipelines-and-dbt.md)
- [Data lineage and data quality](https://github.com/nijanthan-dev/minilake/blob/main/docs/lineage-and-quality.md)
- [MLflow and AI Search](https://github.com/nijanthan-dev/minilake/blob/main/docs/mlflow-and-search.md)
- [Web UI](https://github.com/nijanthan-dev/minilake/blob/main/docs/ui.md)
- [MCP server](https://github.com/nijanthan-dev/minilake/blob/main/docs/mcp/index.md): optional, `MINILAKE_MCP=1`, for LLM agents
- [Testing and development](https://github.com/nijanthan-dev/minilake/blob/main/docs/testing.md)
- [FEATURES.md](https://github.com/nijanthan-dev/minilake/blob/main/FEATURES.md): status of every service, with design notes
- [API coverage](https://github.com/nijanthan-dev/minilake/blob/main/docs/CLI_COVERAGE.md): every SDK endpoint probed through the `databricks` CLI
- [Emulation roadmap](https://github.com/nijanthan-dev/minilake/blob/main/docs/EMULATION_ROADMAP.md)

## Known Gaps

These are deliberate. MiniLake targets one developer running it locally.

- **No authentication.** Any token is accepted. SCIM users and personal access tokens are
  records, not credentials.
- **No access control.** The Permissions and Grants APIs store and return what you give
  them, and nothing is enforced. A test that passes here says nothing about grants in a
  real workspace.
- **The account API stores records only.** MiniLake emulates Databricks, not a cloud: it creates
  no workspace, network or key, and it checks no AWS ID. A new workspace is `RUNNING` at once, and
  its URL is the same local server with the same data. The GCP and Azure forms return 501.
- **`AccountClient.get_workspace_client()` can leave your machine.** The Python SDK builds the host
  from the deployment name and ignores the local URL. Use `WorkspaceClient(host=...)`.
- **Databricks SQL is a setting, and it is not complete.** With `MINILAKE_SQL_DIALECT=databricks`,
  identity columns, `GRANT`, and some functions fail with an error.
  A decimal division can return more digits. Without the setting, the dialect is DuckDB's: most
  Spark-only syntax fails, and `arr[0]`, `ORDER BY` with NULLs, and `split` give other results.
- **External locations and storage credentials are records.** MiniLake checks names, overlaps and use, as Databricks
  does, but it never connects to a cloud. A location can be a local folder.
- **Clusters are a state machine.** There is no Spark on them; Spark runs through Jobs and serverless
  instances. A command on a cluster runs in a Python process without Spark, or as SQL in DuckDB. A
  job gets the libraries of the cluster that it names.
- **Dashboards have no drawing.** MiniLake stores them and runs the query of each dataset. The web UI
  shows the results as tables and simple charts, not the layout that Databricks draws.
- **Delta Sharing, connections and registered models are records.** There is no sharing server, no
  query on another database and no model serving.
- **Notebook jobs run Python and SQL.** `%scala` and `%r` cells fail the task with a message. `dbutils`
  has no `fs.mount` and no `credentials`.
- **The built-in JupyterLab has `dbutils` but no Spark.** `%sql` cells work in notebook jobs, not there.
- **MANAGED tables that SQL creates are DuckDB tables with no files**, so they have no versions and Spark cannot see
  them. Use
  EXTERNAL Delta tables, or create the table in serverless Spark.
- **Single process.** DuckDB is single-writer, so concurrent load serializes on a lock.
- **Pipelines, dbt and Kafka need Docker or Podman.** Pipelines run on open source Spark, without managed connectors.
- **Job triggers work only while MiniLake runs.** A start that it missed is not made up for. Alerts and dashboards
  have no scheduler of their own.
- **AI Search is exact, not approximate.** It compares the query with every row.
- **Not implemented, returns 501:** model serving, feature store, Genie, Marketplace, clean rooms, apps
  and Lakebase. Scala and R notebooks do not run.

MiniLake does not reproduce every quirk of the real service. Tests here run against the
real `databricks-sdk`, and the Terraform provider and `databricks bundle` are exercised
end to end, but a green run locally is not a substitute for a run against Databricks.

## Contributing

See [CONTRIBUTING.md](https://github.com/nijanthan-dev/minilake/blob/main/CONTRIBUTING.md).

## License

MIT. See [LICENSE](https://github.com/dmux/minilake/blob/main/LICENSE). The images also contain open source software of
other projects. See [THIRD_PARTY.md](https://github.com/nijanthan-dev/minilake/blob/main/THIRD_PARTY.md).
