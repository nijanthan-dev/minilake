# Start jobs by themselves

A job can start at a time, when files arrive, when a table changes, when another job ends, or again and again.
MiniLake starts these jobs while it runs. It does not make up for a start that it missed while it was off.

## Choose a trigger

Put one of these into the settings of the job. Use `triggers` for more than one, at most five:

| Start | Setting |
|---|---|
| At a time | `"schedule": {"quartz_cron_expression": "0 0 9 ? * MON-FRI", "timezone_id": "Europe/Berlin"}` |
| Each hour, day or week | `"trigger": {"periodic": {"interval": 2, "unit": "HOURS"}}` |
| New files | `"trigger": {"file_arrival": {"url": "/Volumes/demo/default/files/in/"}}` |
| A table has new data | `"trigger": {"table_update": {"table_names": ["demo.default.orders"]}}` |
| Always again | `"continuous": {"pause_status": "UNPAUSED"}` |

For example, a job that looks for new files and also runs each night:

```json
{
  "name": "load orders",
  "triggers": [
    {"file_arrival": {"url": "/Volumes/demo/default/files/in/"}},
    {"schedule": {"quartz_cron_expression": "0 0 2 * * ?", "timezone_id": "UTC"}}
  ],
  "tasks": [{"task_key": "load", "spark_python_task": {"python_file": "/Workspace/Shared/load.py"}}]
}
```

- `pause_status: PAUSED` stops a trigger. The development mode of a bundle pauses all of them.
- A `sql_condition` starts the job only if its query returns rows, or if its value changes.
- `{{job.trigger.type}}` and `{{job.trigger.time.iso_datetime}}` give the trigger to a task.

## See what starts next

The page **Jobs** in the web UI shows the next start of each job, and why a trigger cannot work.
`GET /_minilake/jobs/triggers` gives the same as JSON.

## Runs at the same time, and retries

- `max_concurrent_runs` is 1 by default. A start above this limit is `SKIPPED`, as on Databricks. With
  `"queue": {"enabled": true}` it waits instead.
- `max_retries`, `min_retry_interval_millis` and `retry_on_timeout` of a task run it again after an error.
- A continuous job starts again when it ends. After errors it waits longer each time, from 10 seconds to 1 hour.

## Turn it off

`MINILAKE_JOB_TRIGGERS=0` stops all triggers. `run-now` still works.

## Differences from Databricks

- MiniLake looks for a start two times in a second. Files and tables still wait for the times in the settings.
- A trigger on a model (`trigger.model`) returns `501`.
- MiniLake keeps the newest 200 runs that triggers started for each job.
