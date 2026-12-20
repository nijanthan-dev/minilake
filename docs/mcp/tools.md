# Tool reference

84 tools across fourteen modules. Tools for a service disabled by `MINILAKE_SERVICES` are not
registered at all.

Start with the [composites](#composites): they are the reason this beats handing an agent
`curl`.

## Composites

Always available, except `run_python_script`, which needs the `jobs` service. The others need the Unity
Catalog and SQL services to do their work. Each replaces a sequence that would
otherwise cost several turns and a lot of context.

| Tool | Replaces | Notes |
|---|---|---|
| `setup_fixture(catalog, schema="default", reset=False)` | create_catalog + create_schema + create_warehouse | Returns `qualified_prefix` ready to interpolate. Idempotent. `reset=True` wipes everything first |
| `seed_table(full_name, columns, rows, recreate=False)` | create_catalog + create_schema + create_table + INSERT | The table ends up containing *exactly* `rows`: pre-existing contents are cleared, so re-seeding cannot double your data. `recreate=True` when the column list changed |
| `describe_catalog_tree(catalog, include_columns=True)` | list_schemas + list_tables + describe_table, per table | One request instead of dozens. Surfaces `storage_location` for EXTERNAL tables, which is what PySpark needs |
| `run_python_script(script, name, timeout_seconds, delta, packages)` | workspace/import + jobs/create + run-now + poll + get-output | Stages the script, runs it on real Spark in a sibling container, waits, returns stdout. `delta=True` adds the Delta jars |

## Any API call

Always available. A tool for each of the 875 calls would fill the context of an agent, so these tools find a call,
describe it and make it. The names are those of the Databricks SDK for Python, such as `alerts_v2.create_alert`.
Calls of the account API start with `account.`.

| Tool | Purpose |
|---|---|
| `find_api(query, include_not_served=False, max_results=25)` | Find calls by words, such as "repair run". It shows only what minilake serves, also its own routes under `/_minilake` |
| `describe_api(call, depth=2)` | The fields of the path, the query and the body, with their types. `*` marks a field that is necessary |
| `call_api(call, arguments)` | Make the call. `arguments` has all values together. `call` can also be a method and a path: `GET /_minilake/services` |
| `read_docs(page, search)` | List the guides of minilake, read one, or search them all |

`call_api` changes data as the call itself does. It refuses to read the value of a secret, so that the value does not
reach the model. It checks the names of the fields before it sends them, and an error has the correct names. An answer of
more than 40,000 characters is cut.

## SQL

| Tool | Purpose |
|---|---|
| `run_sql(statement, catalog, schema, warehouse_id, max_rows)` | Executes on DuckDB. Auto-provisions and reuses a warehouse if none is given. Rows are capped; a dialect hint is appended to parser errors |
| `get_statement(statement_id)` | Fetch a previous statement's status and results |
| `cancel_statement(statement_id)` | Cancel a statement that still runs in the background |

## Unity Catalog

| Tool | Purpose |
|---|---|
| `create_catalog` `list_catalogs` `get_catalog` `delete_catalog` | Catalogs: each is its own DuckDB database file |
| `create_schema` `list_schemas` `delete_schema` | Schemas |
| `create_table` `list_tables` `delete_table` | Tables. MANAGED is a real DuckDB table; EXTERNAL + DELTA is metadata over real Delta files |
| `describe_table(full_name)` | Columns and types, read from the *physical* schema: `information_schema` for MANAGED, the Delta log for EXTERNAL. Use before writing SQL against a table you have not seen |
| `table_exists(full_name)` | Existence check that does not raise |
| `create_volume` `list_volumes` `delete_volume` | Volumes (directories on disk) |

## Warehouses

`create_warehouse` · `list_warehouses` · `get_warehouse` · `start_warehouse` ·
`stop_warehouse` · `delete_warehouse`

Start/stop are state flags; statements execute regardless.

## Jobs

| Tool | Purpose |
|---|---|
| `create_job(name, tasks, environments, triggers, more_settings)` | Define a job. These tasks run: `notebook_task`, `spark_python_task`, `sql_task` (file, query, alert, dashboard), `alert_task`, `dashboard_task`, `condition_task`, `for_each_task`, `run_job_task`, `pipeline_task`, and `dbt_task` and `python_wheel_task` with a serverless environment. An unknown type reports SKIPPED rather than being faked |
| `list_job_triggers()` | The next start of each job, and why a trigger cannot work. [More](../job-triggers.md) |
| `run_job(job_id, python_params, notebook_params)` | Trigger; returns `run_id` immediately |
| `get_run` `list_runs` `cancel_run` `get_job` `list_jobs` `delete_job` | The rest of the lifecycle |
| `get_run_output(run_id)` | Real captured stdout/stderr and the error: **untruncated**, unlike `run_python_script` |
| `run_python_script(...)` | See [Composites](#composites) |

`depends_on` and `run_if` are honoured, and independent branches run in parallel.

## Workspace

`put_workspace_file` · `get_workspace_file` · `list_workspace` · `get_workspace_status` ·
`make_workspace_dirs` · `delete_workspace_object`

## Files

`upload_file` · `download_file` · `delete_file` · `list_directory` · `create_directory`

## DBFS

`dbfs_put` · `dbfs_read` · `dbfs_list` · `dbfs_delete` · `dbfs_mkdirs`

## Secrets

`create_secret_scope` · `list_secret_scopes` · `delete_secret_scope` · `put_secret` ·
`list_secrets` · `delete_secret`

There is deliberately **no `get_secret`**, so that values do not reach the model. A job reads them with
`dbutils.secrets.get`, or through `{{secrets/scope/key}}` in its environment variables.

## Clusters

`create_cluster` · `list_clusters` · `get_cluster` · `start_cluster` · `terminate_cluster`

A lifecycle state machine with no Spark behind it. For real compute, use Jobs or serverless.

## Serverless

| Tool | Purpose |
|---|---|
| `list_serverless_environments()` | Which of the versions 4, 5 and 6 are on this machine |
| `set_up_serverless_environment(environment_version)` | Download a version, about 0.5 GB. Nothing downloads before this or the first use |
| `create_serverless_instance(environment_version, name, dependencies)` | Start an engine that programs connect to with Spark Connect |
| `list_serverless_instances()` | State and address of each instance |
| `delete_serverless_instance(name)` | Stop and remove an instance |

The tools that start work return at once. Ask the list tools for the state. A job with `environments` needs no
instance. [More about serverless](../serverless.md).

## Kafka

| Tool | Purpose |
|---|---|
| `get_kafka()` | State, addresses and topics of the local broker |
| `start_kafka()` `stop_kafka()` | The first start downloads about 60 MB. A start returns at once |
| `create_kafka_topic(name, partitions, configs)` `delete_kafka_topic(name)` | Topics |
| `send_kafka_messages(topic, messages)` | Send texts, with a key and headers if you want |
| `read_kafka_messages(topic, limit=20)` | The newest messages first |

[More about Kafka](../kafka.md).

## Lineage and data quality

| Tool | Purpose |
|---|---|
| `get_lineage(full_name, column)` | What a table or a column comes from, and what uses it |
| `create_table_monitor(full_name, output_schema_name, timestamp_column, granularity, slicing_exprs)` | Compute the metrics of each column |
| `refresh_table_monitor(full_name)` | Compute them again |
| `get_table_monitor(full_name)` `delete_table_monitor(full_name)` | The monitor with its refreshes |

[More about lineage and data quality](../lineage-and-quality.md).

## Admin

| Tool | Purpose |
|---|---|
| `health()` | Is minilake up |
| `list_services()` | Which services are enabled in this instance: check before assuming an API exists |
| `reset_state()` | Wipe everything. Destructive |
