# Emulation roadmap

What MiniLake does not have yet, and why. Every number here is measured. See
[CLI_COVERAGE.md](CLI_COVERAGE.md) for the generated map. `scripts/cli_coverage.py` makes it again:

```bash
uv run python scripts/cli_coverage.py --host http://localhost:8123
```

This file is written by hand. `CLI_COVERAGE.md` is generated, so do not edit it.
[CHANGELOG.md](../CHANGELOG.md) says what each version added, and [FEATURES.md](../FEATURES.md) how it works.

## Where we stand

MiniLake answers **750 of the 1261 endpoints** that the `databricks-sdk` 0.178.0 calls: 59.5%. That includes
every call of `AccountClient`.

In the API groups that MiniLake has, it answers **750 of 777, 97%**. The other 484 endpoints are in groups that
it does not have at all.

An answered endpoint is not always a real effect. Many are records: MiniLake checks them, stores them and gives
them back. `FEATURES.md` says so for each of them.

## Next

| Area | What is missing | Notes |
|---|---|---|
| `dbt_task` in Jobs | The task is `SKIPPED` | dbt Core is open source, so a container can run it |
| `pipeline_task` and `/api/2.0/pipelines` | 13 endpoints | Spark 4.1 and later have open source declarative pipelines |
| Refresh of a monitor | It returns 501 | Needs a job that computes the metrics of a table |
| `repos` | 5 endpoints | Needs `git` in the image |

## Holes in the groups that exist

| Area | Missing | Why |
|---|---:|---|
| Unity Catalog | 20 | MCP services, model services, model providers, skills and software artifacts, the assets of a sharing provider, user credentials of a connection, and the undrop of a metastore |
| Identity v2 | 6 | Direct members and parent groups |
| Dashboards | 1 | The token of an embedded dashboard |

## Not planned

| Group | Missing | Why not |
|---|---:|---|
| MLflow | 74 | Real MLflow runs on your machine without MiniLake |
| Genie, agents, assistants, custom LLMs | 67 | They need a language model |
| Lakebase (`postgres`, `database`) | 54 | A real Postgres does this better |
| Marketplace | 50 | It shares with other companies |
| Feature store and feature engineering | 46 | |
| Apps and app spaces | 26 | |
| Clean rooms | 21 | They need a second account |
| Vector search, AI search | 33 | |
| Model serving | 16 | |
