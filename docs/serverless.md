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
- Versions 1 to 3 have no image here. Those tasks run with classic Spark, without the dependencies, and
  the server log says so.

## Tables

`spark.table("catalog.schema.table")` works without any setting, also for a catalog that you create
after the engine starts. `CREATE TABLE AS`, `saveAsTable`, `MERGE`, `UPDATE`, `DELETE`, `CREATE OR REPLACE`
and `USE CATALOG` work too. A table that Spark creates without a `LOCATION` is `MANAGED`: MiniLake SQL reads it, and
its files go away when you drop it.

With `MINILAKE_PERSIST=1`, these tables are still there after a restart of MiniLake, like all other tables.

Spark cannot read a managed table that MiniLake SQL created, because DuckDB holds its rows. Create the
table in Spark, or make it an EXTERNAL table.

## Differences from Databricks

- The engine is open source Spark 4.3 with Delta Lake 4.5. Features that only Databricks has are not
  there, such as Photon, `ai_query` and Auto Loader.
- `databricks.connect` is a small replacement on the open source Spark client. The real
  `databricks-connect` and `databricks-agents` packages are not in the images, because their licence
  allows use only with Databricks.
- In version 5, `protobuf`, `grpcio`, `grpcio-status`, `googleapis-common-protos` and `zstandard` are newer
  than on Databricks. The Spark client needs that.
- `%pip`, `%sql`, permanent views, `project_environment` and `base_environment` do not work.
- There is no ready `dbutils` name. `WorkspaceClient().dbutils` from the Databricks SDK works for `fs` and
  for the lists of `secrets`, but not for `secrets.get`, `notebook` and `fs.mounts`.
- There are no limits on memory or time as on real serverless, and no usage costs.
- The local engine accepts some code that Databricks refuses: `CACHE TABLE`, global temporary views, and
  streams with a `processingTime` trigger. A local pass does not prove that such code works there.

## Images

| Setting | Default |
|---|---|
| `MINILAKE_SERVERLESS_IMAGE` | `ghcr.io/nijanthan-dev/minilake:serverless-{version}-<version of MiniLake>` |

`{version}` becomes 4, 5 or 6. If the download fails, MiniLake builds the image on your machine, which
takes some minutes and needs a network. To prepare a machine that will be offline, pull the image before:

```bash
docker pull ghcr.io/nijanthan-dev/minilake:serverless-6-1.12.1
```

Usage data is off in the images for the libraries that send it by default, such as MLflow.

On Linux, run MiniLake itself in Docker. A `pip` install listens on `127.0.0.1`, which a container
cannot reach, so `catalog.schema.table` names and calls to the MiniLake API do not work from there.
