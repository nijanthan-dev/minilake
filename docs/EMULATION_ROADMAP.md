# Emulation roadmap

What MiniLake does not have yet, and why. Every number here is measured. See
[CLI_COVERAGE.md](CLI_COVERAGE.md) for the generated map. `scripts/cli_coverage.py` makes it again:

```bash
uv run python scripts/cli_coverage.py --host http://localhost:8123
```

This file is written by hand. `CLI_COVERAGE.md` is generated, so do not edit it.
[CHANGELOG.md](../CHANGELOG.md) says what each version added, and [FEATURES.md](../FEATURES.md) how it works.

## Where we stand

MiniLake answers **875 of the 1264 endpoints** that the `databricks-sdk` 0.178.0 calls: 69.2%. That includes
every call of `AccountClient`.

In the API groups that MiniLake has, it answers **875 of 905, 97%**. The other 359 endpoints are in groups that
it does not have at all.

An answered endpoint is not always a real effect. Many are records: MiniLake checks them, stores them and gives
them back. `FEATURES.md` says so for each of them.

## Next

| Area | What is missing | Notes |
|---|---|---|
| Lineage of classic Spark jobs | Only serverless jobs report it | The classic images have Spark 3.5, and need their own listener |
| Custom metrics of a monitor | The refresh says that it skips them | They are Spark expressions with templates |
| Commit and push in a Git folder | Databricks has no public API for it | The web UI would need it |
| SQL function `vector_search()` | MiniLake SQL and Spark do not have it | The search itself is there |
| Metrics of an AI Search endpoint | The lists are empty | |

## Holes in the groups that exist

| Area | Missing | Why |
|---|---:|---|
| Unity Catalog | 20 | MCP services, model services, model providers, skills and software artifacts, the assets of a sharing provider, user credentials of a connection, and the undrop of a metastore |
| Identity v2 | 6 | Direct members and parent groups |
| MLflow | 3 | The automatic detection of issues needs a model of Databricks |
| Dashboards | 1 | The token of an embedded dashboard |

## Not planned

| Group | Missing | Why not |
|---|---:|---|
| Genie, agents, assistants, custom LLMs | 67 | They need a language model |
| Lakebase (`postgres`, `database`) | 54 | A real Postgres does this better |
| Marketplace | 50 | It shares with other companies |
| Feature store and feature engineering | 46 | |
| Apps and app spaces | 26 | |
| Clean rooms | 21 | They need a second account |
| Model serving | 16 | |
