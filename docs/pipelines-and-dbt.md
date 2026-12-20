# Git folders, pipelines and dbt

Three ways to bring a project to MiniLake and run it. Pipelines and dbt need Docker or [Podman](podman.md). They run
in [serverless environment 6](serverless.md), so the first run downloads its image.

The examples use the catalog `demo` with the schema `default`. Create them first. MiniLake cannot have a catalog with
the name `main`, because DuckDB uses that name.

## Git folders

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient(host="http://localhost:8000", token="dev")
repo = w.repos.create(url="https://github.com/<owner>/<repository>", provider="gitHub")
w.repos.update(repo.id, branch="main")  # gets the newest commit of the branch
```

- MiniLake clones the repository for real, and its files are in the workspace. A sparse checkout works.
- For a private repository, save a token first with `w.git_credentials.create`. MiniLake does not read the Git
  settings or passwords of your machine.
- A job with a `git_source` runs notebooks, files, SQL and dbt projects from the repository.
- MiniLake only reads a repository. It has no commit and no push.

## Pipelines

A pipeline runs on the Declarative Pipelines of open source Spark, in Python or SQL:

```sql
-- /Workspace/Shared/sales/orders.sql
CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT has_id EXPECT (id IS NOT NULL) ON VIOLATION DROP ROW
) AS SELECT * FROM STREAM read_files('/Volumes/demo/default/raw', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW by_day AS
SELECT day, sum(amount) AS total FROM orders GROUP BY day;
```

```python
from databricks.sdk.service.pipelines import FileLibrary, PipelineLibrary

pipeline = w.pipelines.create(
    name="sales", catalog="demo", schema="default", serverless=True,
    libraries=[PipelineLibrary(file=FileLibrary(path="/Workspace/Shared/sales/orders.sql"))],
)
w.pipelines.start_update(pipeline.pipeline_id)
w.pipelines.wait_get_pipeline_idle(pipeline.pipeline_id)
for event in w.pipelines.list_pipeline_events(pipeline.pipeline_id):
    print(event.level, event.message)
```

A job runs a pipeline with a `pipeline_task`, and a bundle deploys one. The results are Delta tables in Unity Catalog,
so SQL, notebooks and jobs read them.

These parts work: `pyspark.pipelines` and the older `dlt` module, expectations, `AUTO CDC`, Auto Loader, `read_files`,
parameters, a full refresh, a refresh of some tables, and `validate_only`. These parts work too, with these rules:

- **`create_auto_cdc_from_snapshot_flow`** and `AUTO CDC ... FROM SNAPSHOT`. The source is a table, a dataset of the
  pipeline or, in Python, a function that returns each snapshot and its version. SQL has no `WITH VERSION`.
- **Flows that run once**: `append_flow(once=True)` and `INSERT INTO ONCE`. They run before the tables, so they read
  files and tables from outside of the pipeline. A full refresh runs them again.
- **`foreach_batch_sink`**. Its flows run after the tables of the update are ready.
- **A continuous pipeline** runs until you stop it. It looks for new data every 10 seconds. Set another time with
  `pipelines.trigger.interval` in the configuration, such as `1 minute`. A job or `validate_only` reads all data once.

These parts do not:

- Managed connectors and gateways (`ingestion_definition`, `gateway_definition`), and an update with
  `reset_checkpoint_selection`, `rewind_spec`, `replace_where_overrides`, `test_only` or `repair_requests`. They
  return `501`.
- An Auto CDC flow with `once=True`.
- Libraries of the type `jar`, `whl` or `maven`. Use the `environment` of the pipeline for Python packages.
- `df.groupBy().sum("x")` in a dataset fails with `ATTEMPT_ANALYSIS_IN_PIPELINE_QUERY_FUNCTION`. Write
  `df.agg(F.sum("x"))`. This limit comes from open source Spark.

## dbt

MiniLake runs the real dbt, from a terminal, in a job and in a bundle. [The dbt guide](dbt.md) has the steps.
