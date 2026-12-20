# Serverless compute

MiniLake runs Databricks serverless environments on your machine. Versions **4, 5 and 6** are
available. Each one is a container with a real Spark engine and the Python libraries of that
environment, in the same versions. MiniLake needs Docker for it.

Use it in two ways:

- **An instance** keeps running. Connect to it to try code.
- **A job** with an `environment_key` gets its own engine for each task, as on Databricks.

## Create an instance

```bash
docker exec minilake minilake serverless create --version 6
```

`minilake` is the name of your MiniLake container. With a `pip` install, leave out `docker exec minilake`.
`--url` names a MiniLake server at another address. An agent can do the same with the
[MCP tools](mcp/tools.md#serverless).

Serverless is optional, and its images are not part of the MiniLake image. MiniLake downloads a version when
you first use it, or when you click **Set up** on the **Serverless** page of the web UI. After that, an
instance starts in seconds.

Open Python in it, with nothing to install:

```bash
docker exec -it minilake-serverless-6 python
```

```python
from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().getOrCreate()
spark.range(5).write.mode("overwrite").saveAsTable("sales.store.numbers")
```

Or connect from your own editor, with Python 3.12 and `pip install "pyspark-client==4.3.0"`:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
```

Python functions (UDFs) run in the engine, so your Python must have the same minor version, 3.12.

### VS Code in WSL

With Podman, use `podman` in place of `docker` here, and read [its guide](podman.md) first.

1. In the WSL terminal, check that `docker ps` works. Use Docker in that distribution, or turn on its
   WSL integration in Docker Desktop.
2. Start MiniLake and create an instance, with the commands above.
3. Open your project with `code .` in the same terminal, so that VS Code runs in WSL.
4. Make a Python 3.12 environment, install `pyspark-client==4.3.0`, and select it as the interpreter.
5. Connect to `sc://localhost:15002`.

If the address does not answer, work in the container: "Dev Containers: Attach to Running Container"
in VS Code, then choose `minilake-serverless-6`. All libraries are there.

| Command | Purpose |
|---|---|
| `minilake serverless create --version 5 --name test --port 15010` | Choose the version, the name and the port |
| `minilake serverless create --dependency six==1.17.0` | Add a library. Repeat the option for more |
| `minilake serverless list` | Show the instances and their addresses |
| `minilake serverless delete serverless-6` | Stop and remove an instance |

The web UI has the same on its **Serverless** page. The endpoints are `GET` and `POST
/_minilake/serverless/instances`, and `GET` and `DELETE /_minilake/serverless/instances/{name}`. `GET
/_minilake/serverless/environments` shows which versions are set up, and `POST
/_minilake/serverless/environments/{version}/setup` gets one.

An instance listens on `127.0.0.1` only. It has no password, and who connects can run any code.
Instances end when MiniLake stops or resets.

## Run a job

Use the same job definition as on Databricks:

```json
{
  "name": "daily",
  "tasks": [{
    "task_key": "load",
    "environment_key": "default",
    "spark_python_task": {"python_file": "/Workspace/Shared/load.py"}
  }],
  "environments": [{
    "environment_key": "default",
    "spec": {"environment_version": "6", "dependencies": ["/Workspace/Shared/mylib-1.0-py3-none-any.whl"]}
  }]
}
```

- `spark_python_task`, `notebook_task` and `python_wheel_task` work. A wheel task needs an environment.
- `dependencies` has the format of a requirements file. MiniLake installs them once and keeps them.
- Without `environment_version`, MiniLake takes the newest version.
- A notebook can have its environment in its source, as a `# /// script` block at the top. The
  environment of the job comes first, and a cluster on the task turns serverless off.
- [Pipelines and dbt](pipelines-and-dbt.md) run in environment 6.
- Versions 1 to 3 have no image here. Those tasks run with classic Spark, without the dependencies, and
  the server log says so.

## Notebooks

A `notebook_task` can be a Python or SQL source notebook, or an `.ipynb` file. These work as on Databricks:

| In a cell | Notes |
|---|---|
| `dbutils.fs`, `%fs` | Paths in `/Volumes`, `/Workspace` and `dbfs:/`. There is no `mount` |
| `dbutils.secrets` | The output shows `[REDACTED]` in place of a value |
| `dbutils.widgets` | The parameters of the task give the values |
| `dbutils.notebook.run` and `exit` | The other notebook has its own Python and its own Spark session |
| `dbutils.jobs.taskValues` | Later tasks can also use `{{tasks.<name>.values.<key>}}` in their parameters |
| `%sql` | `:name` gets the value of a widget. The last result is in `_sqldf` |
| `%pip`, `dbutils.library.restartPython()` | The Spark session and its temporary views stay |
| `%run`, `%sh`, `%md`, `%python` | `%run ./other $name="value"` also works |

Notebooks in classic Spark have the same commands. In the built-in JupyterLab, `dbutils` is ready in each
notebook, but there is no Spark.

A Python file of a `spark_python_task` has the same names ready: `spark`, `dbutils`, `sql`, `display` and the others.

In your own code, `from databricks.sdk.runtime import dbutils` and `DBUtils(spark)` work too.

## Tables

`spark.table("catalog.schema.table")` works without any setting, also for a catalog that you create
after the engine starts. `CREATE TABLE AS`, `saveAsTable`, `MERGE`, `UPDATE`, `DELETE`, `CREATE OR REPLACE`
and `USE CATALOG` work too. A table that Spark creates without a `LOCATION` is `MANAGED`: MiniLake SQL reads it, and
its files go away when you drop it.

With `MINILAKE_PERSIST=1`, these tables are still there after a restart of MiniLake, like all other tables.

`CREATE VIEW` makes a permanent view. MiniLake SQL can read it, if DuckDB can run its query. If not, the error
gives the reason, and Spark can still read the view. A view that MiniLake SQL creates also works in Spark.

Spark cannot read a managed table that MiniLake SQL created, because DuckDB holds its rows. Create the
table in Spark, or make it an EXTERNAL table.

## Auto Loader

```python
(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/sales/store/landing/_schema")
    .load("/Volumes/sales/store/landing/in")
    .writeStream.option("checkpointLocation", "/Volumes/sales/store/landing/_checkpoint")
    .option("mergeSchema", "true").trigger(availableNow=True).toTable("sales.store.orders"))
```

- It reads each file once, finds the schema, and keeps it in `schemaLocation`. A new column stops the stream with
  `UNKNOWN_FIELD_EXCEPTION`, and the next start has the column, as on Databricks.
- `inferColumnTypes`, `schemaHints`, `maxFilesPerTrigger`, partition folders, and the modes `addNewColumns`,
  `failOnNewColumns` and `none` work.
- MiniLake finds files by a list of the folder. It ignores the options for cloud notifications.
- The `rescue` mode, `includeExistingFiles=false`, `allowOverwrites=true` and `cleanSource` give an error.
- `_rescued_data` holds the whole record that did not parse, not only the wrong fields.

## ai_query

Databricks has its own models. MiniLake has none, so `ai_query` is off until you name a model server that you run.
It must have the API format of OpenAI:

```bash
docker run ... -e MINILAKE_AI_URL=http://host.docker.internal:11434/v1 -e MINILAKE_AI_MODEL=<model> ...
```

```sql
SELECT ai_query('my-endpoint', concat('Summarize: ', text), responseFormat => 'STRUCT<title: STRING>') FROM notes
```

- Without `MINILAKE_AI_MODEL`, the endpoint name is the model name.
- `modelParameters`, `responseFormat`, `returnType` and `failOnError` work.
- MiniLake refuses an address outside this machine and private networks, so your data does not go to the
  internet. What the model server does with it is up to that server.
- It works in Spark on serverless compute, not in MiniLake SQL or classic Spark.
- The same model server can make the embeddings of an [AI Search index](mlflow-and-search.md#ai-search-vector-search).

## What serverless refuses

Code that Databricks serverless refuses also fails here, with the same error class: RDDs, `CACHE TABLE` and
`REFRESH TABLE`, `DataFrame.checkpoint`, global temporary views, streams with another trigger than `availableNow` or
`once`, `${name}` in SQL, and Spark settings other than the six that serverless has. `DataFrame.cache` and `persist`
fail in version 4 and work from version 5.

`MINILAKE_SERVERLESS_STRICT=0` turns these checks off.

## Differences from Databricks

- The engine is open source Spark 4.3 with Delta Lake 4.5. Photon and other features that only Databricks has
  are not there.
- `databricks.connect` is a small replacement on the open source Spark client. The real
  `databricks-connect` and `databricks-agents` packages are not in the images, because their licence
  allows use only with Databricks.
- In version 5, `protobuf`, `grpcio`, `grpcio-status`, `googleapis-common-protos` and `zstandard` are newer
  than on Databricks. The Spark client needs that.
- `project_environment`, `base_environment`, `java_dependencies`, `%scala`, `%r`, `dbutils.fs.mount` and `dbutils.credentials` do not work.
- There are no limits on memory or time as on real serverless, and no usage costs.
- The engine can accept code that Databricks refuses for a reason that is not in the list above. Run your code once
  on Databricks before you depend on it.

## Images

| Setting | Default |
|---|---|
| `MINILAKE_SERVERLESS_IMAGE` | `ghcr.io/nijanthan-dev/minilake:serverless-{version}-<version of MiniLake>` |

`{version}` becomes 4, 5 or 6. If the download fails, MiniLake builds the image on your machine, which
takes some minutes and needs a network. To prepare a machine that will be offline, pull the image before:

```bash
docker pull ghcr.io/nijanthan-dev/minilake:serverless-6-1.17.0
```

Usage data is off in the images for the libraries that send it by default, such as MLflow.

On Linux, run MiniLake itself in Docker. A `pip` install listens on `127.0.0.1`, which a container
cannot reach, so `catalog.schema.table` names and calls to the MiniLake API do not work from there.
