# Configuration

Everything is set through environment variables. Nothing needs a config file.

## Reference

### Core

An empty variable means the default.

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_PORT` | `8000` | HTTP port |
| `MINILAKE_BIND_HOST` | `127.0.0.1` | Bind address. `MINILAKE_HOST` is another name for it. MiniLake has no authentication, so with `0.0.0.0` outside Docker your whole network can use it. The Docker image sets `0.0.0.0` so the port is reachable from outside the container |
| `MINILAKE_DATA_DIR` | `./data` | Where catalogs, workspace files, DBFS and Delta data live |
| `MINILAKE_VERBOSE` | unset | `1` for full `INFO` logs (per-request access logs, SQL and job traces). Off by default, only the startup banner and warnings appear |
| `MINILAKE_SERVICES` | (all) | Comma-separated allowlist, e.g. `unity_catalog,sql_statements,sql_warehouses` |
| `MINILAKE_DUCKDB_MEMORY_LIMIT` | `4GB` | DuckDB `memory_limit`, applied to every connection. Each database (the shared Unity Catalog one and each warehouse) gets its own limit. An invalid value stops startup |
| `MINILAKE_SQL_DIALECT` | `duckdb` | `databricks` translates each SQL statement from Databricks SQL ([SQL dialect](#sql-dialect)). Any other value stops startup |
| `MINILAKE_STATEMENT_CACHE_SIZE` | `500` | How many executed statements to keep. Backs both `GET /statements/{id}` and query history; the oldest lose their rows first, then their metadata |
| `MINILAKE_DEV_CORS` | unset | `1` allows cross-origin API access, for running the web UI's Next.js dev server on another port. Leave off otherwise: minilake has no authentication ([Web UI](ui.md#development)) |
| `MINILAKE_CORS_ORIGINS` | unset | Comma-separated browser origins allowed to call the API cross-origin, e.g. `http://localhost:3000` (`*` allows any). Also answers Chrome Private Network Access preflights. Use it to let an external web app such as OpenArchFlow reach minilake. minilake has no authentication, so only list origins you trust |
| `MINILAKE_ACCOUNT_HOSTS` | unset | Comma-separated hosts (`name` or `name:port`) that answer as a Databricks account console, in addition to any `accounts.*` name. Needed for account-level Terraform resources ([Terraform](terraform.md#account-level-resources)) |
| `MINILAKE_DUCKDB_EXTENSION_DIR` | unset (`/opt/duckdb-extensions` in the image) | Directory of pre-installed DuckDB extensions. When set, the server only `LOAD`s the `delta` extension and never downloads it, which is what makes the image work with no internet access |

### SQL dialect

`MINILAKE_SQL_DIALECT=duckdb` (the default) runs SQL as DuckDB SQL, with only backticks and the
Databricks `CREATE TABLE` clauses removed.

`MINILAKE_SQL_DIALECT=databricks` translates every statement first:

- **Functions and syntax:** dates, strings, arrays, maps, structs, JSON, lambdas, window
  functions, `explode`, `LATERAL VIEW`, `QUALIFY`, `PIVOT`, `js:path`.
- **Meaning:** `arr[0]` is the first item, NULLs sort first, `1/0` is an error, a timestamp is in
  UTC, and an unnamed column gets its Databricks name, such as `count(1)`.
- **Statements:** `INSERT OVERWRITE`, `MERGE`, `CLONE`, SQL functions, `ALTER TABLE`,
  `SHOW TABLES` and `SHOW SCHEMAS`. `OPTIMIZE`, `VACUUM` and `ANALYZE` only check that the table exists.

These differ from Databricks:

- **Not available, and fail with an error:** time travel, `DESCRIBE HISTORY`, identity and generated
  columns, `INSERT OVERWRITE ... PARTITION`, `GRANT`, `array_sort` with a comparator, `split`
  with a limit, `xxhash64`.
- `hash()` returns other numbers than Databricks does.
- A decimal division keeps more digits: `10.25 / 3` is `3.416666667`, not `3.416667`.
- `date - date` is a number of days, not an interval.
- An `INSERT` of a decimal value into an integer column rounds it: `1.5` becomes 2. Databricks
  cuts the fraction, so use `CAST(1.5 AS INT)`, which cuts it here too.
- An unnamed column with a long expression can get a slightly different name. Use `AS`.
- `UPDATE` and `DELETE` on an EXTERNAL Delta table run in real Spark, so they need no translation.
- A view keeps the translated SQL. Do not change the setting for a data folder that has views.

### Persistence

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_PERSIST` | unset | `1` to snapshot state as JSON on shutdown and restore it on startup |
| `MINILAKE_SNAPSHOT_PATH` | under `MINILAKE_DATA_DIR` | Explicit snapshot location |

MiniLake does not overwrite a snapshot that it cannot read. It renames the file to
`snapshot.json.bad-<number>`, logs the new path and starts with no saved state. The file can
hold secrets as plain text, and a reset does not delete it, so delete it when you do not need it.
If only one service cannot restore its part, the snapshot keeps the old entry of that service.
Changes to that service are not saved until a reset.

### Job execution

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_JOB_EXECUTOR` | `docker` | `subprocess` runs task scripts locally instead of in a Spark container |
| `MINILAKE_JOB_TRIGGERS` | `1` | `0` stops all [schedules and triggers](job-triggers.md) of jobs. `run-now` still works |
| `MINILAKE_SPARK_IMAGE` | `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` | Image used for `notebook_task` / `spark_python_task` |
| `MINILAKE_DELTA_PACKAGE` | `io.delta:delta-spark_2.12:3.2.1` | Maven coordinate for the Delta jars. Must match the Spark version in the image |
| `MINILAKE_JOB_API_URL` | derived | Address job tasks use to reach this minilake. Injected into every task as `DATABRICKS_HOST`, so `WorkspaceClient()` works with no arguments. Derived from minilake's own address on the job container's network (`http://127.0.0.1:<port>` with `MINILAKE_JOB_EXECUTOR=subprocess`); on the default network of rootless Podman, tasks share the network of minilake and use `127.0.0.1`; when minilake runs outside a container, tasks use `host.docker.internal`. Set it when minilake sits behind a different address |
| `MINILAKE_JOB_TOKEN` | `dapi-minilake` | Value injected into tasks as `DATABRICKS_TOKEN`. minilake has no auth, so any value works |
| `MINILAKE_DOCKER_VOLUME` | unset | Named volume backing `MINILAKE_DATA_DIR`, shared with spawned job containers. Falls back to introspecting minilake's own mounts |
| `MINILAKE_DOCKER_NETWORK` | unset | Network to attach job containers to, so a task can call back into the API. Falls back to introspection when minilake is on exactly one network |
| `MINILAKE_IVY_SEED` | unset (`/opt/ivy-cache` in the image) | Pre-resolved Delta / Unity Catalog jars, copied onto the shared data volume on first job run so `spark-submit --packages` resolves without Maven Central |
| `MINILAKE_SERVERLESS_IMAGE` | `ghcr.io/nijanthan-dev/minilake:serverless-{version}-<version of MiniLake>` | Image of a [serverless environment](serverless.md). `{version}` becomes 4, 5 or 6 |
| `MINILAKE_SERVERLESS_STRICT` | `1` | `0` allows code in serverless compute that [Databricks refuses](serverless.md#what-serverless-refuses) |
| `MINILAKE_AI_URL` | unset | OpenAI-compatible model server for [`ai_query`](serverless.md#ai_query), such as `http://host.docker.internal:11434/v1`. Only this machine and private networks |
| `MINILAKE_AI_MODEL` | unset | Model for every endpoint name. Unset sends the endpoint name as the model |
| `MINILAKE_AI_EMBEDDING_MODEL` | unset | Model for the embeddings of an [AI Search index](mlflow-and-search.md#ai-search-vector-search), on the same server. Unset sends the name of the embedding endpoint as the model |
| `MINILAKE_SPARK_PREWARM` | unset | `0` skips the best-effort `docker pull` of the Spark image at startup: worth setting on a machine with no network, where the attempt only costs a timeout. Also silences the "Docker is not reachable" warning on a machine without Docker |

### Kafka

[Kafka streaming](kafka.md) says how to use the broker.

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_KAFKA` | unset | `1` starts the local broker together with MiniLake |
| `MINILAKE_KAFKA_PORT` | `9092` | Its port on this machine, on `127.0.0.1` only |
| `MINILAKE_KAFKA_IMAGE` | `apache/kafka-native:4.4.0` | Its image |
| `MINILAKE_KAFKA_BOOTSTRAP_SERVERS` | unset | Your own broker. MiniLake starts none |

### TLS

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_TLS` | unset | `1` to serve HTTPS *in addition to* HTTP |
| `MINILAKE_HTTPS_PORT` | `8443` | HTTPS port |
| `MINILAKE_SSL_CERTFILE` / `MINILAKE_SSL_KEYFILE` | unset | Bring your own certificate |
| `MINILAKE_TLS_SAN` | `localhost,127.0.0.1,0.0.0.0` | SANs baked into the auto-generated certificate |

### Clusters

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_CLUSTER_START_DELAY` | `1` | Seconds a cluster spends in `PENDING` |
| `MINILAKE_CLUSTER_TERMINATE_DELAY` | `0.5` | Seconds a cluster spends in `TERMINATING` |

### Notebooks

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_NOTEBOOK` | `1` | `0` disables the embedded JupyterLab and unmounts `/jupyter` |
| `MINILAKE_NOTEBOOK_PATH` | `/jupyter` | Where the notebook server is proxied. Must stay same-origin, see below |
| `MINILAKE_NOTEBOOK_PORT` | `0` (any free port) | Loopback port for the JupyterLab process. Pin it only to make debugging easier |
| `MINILAKE_NOTEBOOK_DIR` | `<MINILAKE_DATA_DIR>/notebooks` | Where JupyterLab opens. Seeded once with the bundled quickstart, which is never overwritten afterwards |

JupyterLab runs as a child process bound to **127.0.0.1** and is reachable only through
minilake's own proxy, so it is exposed exactly as far as minilake is and no further. It
needs the `notebook` extra; the Docker image bundles it. Serving it same-origin is load-bearing, not cosmetic: jupyter-server sends
`Content-Security-Policy: frame-ancestors 'self'`, so the UI could not embed a notebook
server running on its own port without weakening that policy.

Two cells inside a notebook get their bearings from the environment minilake injects:
`MINILAKE_HOST` (the server that launched it) and `MINILAKE_DATA_DIR`. `DATABRICKS_HOST` and
`DATABRICKS_TOKEN` also name this server, so `WorkspaceClient()` needs no arguments, and `dbutils` is ready.

### MCP

Covered in [MCP overview](mcp/index.md#configuration).

## Privacy and outside connections

MiniLake has no telemetry: no usage data, crash reports or traces go to the authors of this fork,
to the original project or to anyone else. Logs stay on your machine. JupyterLab's update check,
news feed and PyPI extension list are off, and so is FastAPI's OpenTelemetry export, even when
your environment has `OTEL_*` variables. The optional `delta-writer` extra installs delta-rs, which can
export traces, but only after a call to its `init_tracing()`. MiniLake does not call it.

These connections are downloads. As with any download, the server sees your IP address and the
version that you ask for:

| When | Destination | How to stop it |
|---|---|---|
| **Automatic.** Each start of a `pip` install, until the extension is there. Not in the image | `extensions.duckdb.org`, for the `delta` extension | Set `MINILAKE_DUCKDB_EXTENSION_DIR` |
| **Automatic.** Each start, if Docker is reachable | The registry of the Spark image (Docker Hub) | `MINILAKE_SPARK_PREWARM=0` |
| You run a Spark job and the image is not there | The same registry | Pull the image before |
| You use a serverless environment and its image is not there | `ghcr.io`. If that fails, a build on your machine: Docker Hub, `ghcr.io`, the Ubuntu archive, PyPI and Maven Central, or Google's copy of it | Pull the image before |
| A serverless environment has `dependencies` | PyPI, or what the lines name | Use wheels in `/Workspace` or `/Volumes` |
| You run a job with libraries | PyPI or your package index, Maven Central | Do not add libraries |
| You run SQL that reads a URL or needs a DuckDB extension | That URL. In a `pip` install, also `extensions.duckdb.org` | Do not run it |
| You run code in a notebook or a job | Whatever the code contacts | Your code decides |
| You make or update a Git folder, or run a job with a `git_source` | The address of the repository, with the token that you saved for it | Do not use Git folders |
| You run dbt | PyPI for dbt, and what `dbt deps` names | Use wheels in `/Workspace`, and no `dbt deps` |
| You start Kafka and its image is not there | Docker Hub | Pull the image before |
| You set `MINILAKE_KAFKA_BOOTSTRAP_SERVERS` | That broker | Leave it unset |
| You set `MINILAKE_AI_URL`, and use `ai_query` or an index that makes its own embeddings | That model server, which must be local or in a private network | Leave `MINILAKE_AI_URL` unset |

`MINILAKE_VERBOSE=1` logs the image and the task of a job, not its command, its parameters or the
credentials in a package index URL. The output of your own job is not changed. With
`MINILAKE_PERSIST=1`, the snapshot file holds job definitions and secrets as plain text.

## Surviving a restart

By default every piece of metadata (catalogs, jobs, secrets, clusters) lives in memory
and is gone when the process stops. Real files always survive; the metadata describing them
does not. `MINILAKE_PERSIST=1` closes that gap, provided `MINILAKE_DATA_DIR` also points at
something durable:

```bash
docker run -p 127.0.0.1:8000:8000 \
  -e MINILAKE_PERSIST=1 \
  -v minilake_data:/data \
  ghcr.io/nijanthan-dev/minilake:1.17.0
```

## Running fewer services

`MINILAKE_SERVICES` restricts what gets mounted. Anything left out returns
`501 NOT_IMPLEMENTED`, exactly like an API minilake never emulated:

```bash
docker run -p 127.0.0.1:8000:8000 \
  -e MINILAKE_SERVICES=unity_catalog,sql_statements,sql_warehouses \
  ghcr.io/nijanthan-dev/minilake:1.17.0
```

The MCP server honours the same filter: the tools of a disabled service are not registered. The admin tools and
the composite tools stay.

## Job execution modes

`notebook_task` and `spark_python_task` run for real in a **sibling** Docker container from
an Apache Spark image: the same pattern LocalStack uses for Lambda. That needs the host's
Docker socket:

```bash
docker run -p 127.0.0.1:8000:8000 \
  -v /var/run/docker.sock:/var/run/docker.sock \
  ghcr.io/nijanthan-dev/minilake:1.17.0
```

Where no socket is available (restricted CI runners, mostly) `MINILAKE_JOB_EXECUTOR=subprocess`
runs task scripts as plain local subprocesses instead. No Docker needed, at the cost of not
being a real Spark runtime: there is no `pyspark` in the minilake image, so anything
importing it fails fast rather than pretending.

The spawned container inherits two things from minilake automatically: its **data volume**,
so the task sees workspace files and Delta data; and its **Docker network**, so the task can
call minilake's own API back, which is what makes `spark.table("cat.sch.tbl")` resolvable.
See [Spark & Delta Lake](spark-and-delta.md#reading-by-name-with-unity-catalog).

## Native HTTPS

HTTPS is optional. The Databricks CLI accepts the default `http://` address, but some tools, such as the
[VS Code extension](vscode.md), accept only `https://`. minilake can serve TLS itself, without caddy or
nginx in front:

```bash
docker run -p 127.0.0.1:8000:8000 -p 127.0.0.1:8443:8443 \
  -e MINILAKE_TLS=1 \
  -v minilake_data:/data \
  ghcr.io/nijanthan-dev/minilake:1.17.0
```

Two certificate modes:

| Mode | How | Trusting it on the client |
|---|---|---|
| **Auto self-signed** (default with TLS on) | Generated once at `<data_dir>/certs/minilake.crt` | **macOS:** import into the keychain: `security add-trusted-cert -r trustRoot -k ~/Library/Keychains/login.keychain-db <cert>`. **Linux:** `export SSL_CERT_FILE=<data_dir>/certs/minilake.crt` |
| **Bring your own** | `MINILAKE_SSL_CERTFILE` + `MINILAKE_SSL_KEYFILE` | Nothing extra, if the issuing CA is already trusted |

The generated certificate is kept under 398 days so macOS accepts it, and is regenerated
automatically as it nears expiry.

> **macOS:** the Databricks CLI is written in Go and ignores `SSL_CERT_FILE` there: it
> trusts only the system keychain. Use the keychain import or bring your own cert;
> `SSL_CERT_FILE` is the Linux/CI route.

Then point your profile at it:

```ini
[minilake]
host  = https://localhost:8443
token = dev
```
