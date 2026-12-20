# Data lineage and data quality

MiniLake keeps track of where the data of a table comes from, and computes the quality metrics of a table. Both work
without any setup, and all of it stays on your machine.

## Lineage

Each of these reports which tables and columns it reads and writes:

- SQL statements, from the web UI, the SQL API, dbt, alerts and dashboards.
- Jobs on serverless compute, and notebooks that use a serverless instance.
- Pipelines.

Make two tables to try it:

```sql
CREATE TABLE demo.default.orders AS SELECT 1 AS id, 20 AS amount;
CREATE TABLE demo.default.totals AS SELECT sum(amount) AS total FROM demo.default.orders;
```

### In the web UI

Open **Data catalog**, select the table and choose **Lineage**. It shows what the table comes from and what uses it, with
the job, notebook or pipeline. Select a column to see its source columns.

### With the API

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient(host="http://localhost:8000", token="dev")
path = "/api/2.0/lineage-tracking"
tables = w.api_client.do(
    "GET", f"{path}/table-lineage",
    query={"table_name": "demo.default.totals", "include_entity_lineage": "true"},
)
columns = w.api_client.do(
    "GET", f"{path}/column-lineage",
    query={"table_name": "demo.default.totals", "column_name": "total"},
)
print(tables["upstreams"], columns["upstream_cols"])
```

Each call goes one step in each direction. The SDK has no method for this API, and Databricks does not publish the fields
of its answers. MiniLake uses the fields that public clients read: `tableInfo`, `notebookInfos`, `upstream_cols` and
`downstream_cols`. The fields `jobInfos`, `pipelineInfos`, `dashboardInfos` and `fileInfo` are a guess, so check them on
Databricks before your code depends on them.

### With SQL

The system tables have the columns that Databricks documents:

```sql
SELECT source_table_full_name, target_table_full_name, entity_type, entity_id, event_time
FROM system.access.table_lineage
ORDER BY event_time DESC;

SELECT source_table_full_name, source_column_name, target_column_name
FROM system.access.column_lineage
WHERE target_table_full_name = 'demo.default.totals';
```

### What is different

- A job on a classic cluster reports no lineage. Use an `environment_key`, so the job runs on
  [serverless compute](serverless.md).
- The system tables work in SQL on a warehouse. Spark cannot read them.
- MiniLake keeps the newest 5,000 events. With `MINILAKE_PERSIST=1` they stay after a restart. A query that only reads
  becomes an event when you ask for lineage, so a restart before that loses it.
- When you delete a table, its lineage is gone too.
- Columns that only filter or join do not count as sources.

## Data quality

A monitor computes metrics for each column of a table, and how they changed. It writes them to two tables:

| Table | What it has |
|---|---|
| `<table>_profile_metrics` | Count, nulls, distinct values, minimum, maximum, average, quantiles, frequent values |
| `<table>_drift_metrics` | The change since the window before or the baseline, with tests such as Kolmogorov-Smirnov |

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import MonitorTimeSeries

w = WorkspaceClient(host="http://localhost:8000", token="dev")
w.quality_monitors.create(
    "demo.default.events",
    output_schema_name="demo.default",
    assets_dir="/Shared/monitors",
    time_series=MonitorTimeSeries(timestamp_col="at", granularities=["1 day"]),
)
w.quality_monitors.run_refresh("demo.default.events")
```

The table needs a column `at` with a time. A monitor has exactly one of these:

- `snapshot` looks at the whole table, and keeps the metrics of each refresh.
- `time_series` computes the metrics for each window of time.
- `inference_log` also computes how good the predictions of a model are.

`slicing_exprs` adds the metrics of parts of the table, `baseline_table_name` compares with another table, and `schedule`
refreshes by itself. A new monitor refreshes once.

In the web UI, open the table in **Data catalog** and choose **Quality**. The newer API, `w.data_quality`, shows the same
monitors.

```sql
SELECT "window".start, column_name, percent_null, distinct_count
FROM demo.default.events_profile_metrics
WHERE column_name = 'amount';
```

### What is different

- These metrics stay empty: `log_loss`, `roc_auc_score` and the fairness metrics.
- MiniLake does not compute `custom_metrics`. The refresh says so in its message.
- A monitor of a whole schema is only a record.
- There is no dashboard and no email.

To stop bad rows before they reach a table, use the [expectations of a pipeline](pipelines-and-dbt.md) or the
[tests of dbt](dbt.md).
