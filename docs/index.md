# minilake documentation

A local Databricks API emulator: real SQL, real Delta Lake, real Spark job execution, on
your machine, with no account and no cloud bill.

Start at [Getting Started](getting-started.md) if you just want it running. If you already
know what you need, use the map below.

## Setup

| Page | What's in it |
|---|---|
| [Getting Started](getting-started.md) | Install (pip, Docker, source), first catalog and query, the internal health/reset endpoints |
| [Configuration](configuration.md) | Every environment variable, persistence, service filtering, job execution modes, HTTPS/TLS |

## Using minilake

| Page | What's in it |
|---|---|
| [Web UI](ui.md) | The built-in SQL workspace at `/ui`: query editor, data catalog, saved queries, history |
| [Databricks SDK](databricks-sdk.md) | Python `WorkspaceClient` against minilake: Unity Catalog, warehouses, SQL, jobs |
| [Databricks CLI & bundles](databricks-cli.md) | The official CLI against minilake, and `bundle deploy` / `bundle run` end to end |
| [Podman](podman.md) | MiniLake without Docker, also with Compose and VS Code |
| [VS Code extension](vscode.md) | The official Databricks extension for VS Code against minilake: connect, deploy, run files |
| [Terraform](terraform.md) | The `databricks` provider, for a workspace and for an account |
| [dbt](dbt.md) | Run your dbt project on local Spark: from a terminal, in a job, with a bundle |
| [Delta SQL and files](delta-sql.md) | `MERGE`, time travel, `OPTIMIZE`, `read_files` and `COPY INTO` |
| [Kafka streaming](kafka.md) | A local Kafka broker for jobs, notebooks, pipelines and SQL |
| [Job triggers](job-triggers.md) | Schedules, new files, table updates, continuous jobs, retries and the queue |
| [Git folders and pipelines](pipelines-and-dbt.md) | Clone a repository, run a declarative pipeline |
| [Data lineage and data quality](lineage-and-quality.md) | Where the data of a table comes from, and monitors that compute its metrics |
| [MLflow and AI Search](mlflow-and-search.md) | Experiments, runs, models, traces, and vector indexes |
| [Serverless compute](serverless.md) | Local serverless environments 4, 5 and 6: instances, jobs, tables, differences |
| [Spark & Delta Lake](spark-and-delta.md) | EXTERNAL Delta tables, the write-with-Spark/read-with-SQL loop, `spark.table()` by name, JupyterLab |

## MCP server

Exposing minilake to LLM agents is the part of this project you are most likely to want.
It has its own section:

| Page | What's in it |
|---|---|
| [MCP overview](mcp/index.md) | What it is, enabling it, registering with an agent, security |
| [Tool reference](mcp/tools.md) | All 89 tools, grouped, with the four composites called out |
| [Resources & prompts](mcp/resources-and-prompts.md) | The context an agent should load before acting |
| [Examples](mcp/examples.md) | Complete walkthroughs, from a seeded table to a real Spark job |
| [Troubleshooting](mcp/troubleshooting.md) | The mistakes agents actually make here, and the errors they produce |

## Project

| Page | What's in it |
|---|---|
| [Testing & development](testing.md) | Running the suite (Docker is not optional), adding a feature |
| [Releases & CI/CD](releases.md) | How a tag becomes a published image |
| [Feature status](../FEATURES.md) | Endpoint-by-endpoint status and design rationale |
| [API coverage map](CLI_COVERAGE.md) | Generated: every SDK endpoint probed through the real `databricks` CLI, answered vs 501 |
| [Emulation roadmap](EMULATION_ROADMAP.md) | What to build next and why, with measured gap counts |
| [Contributing](../CONTRIBUTING.md) | Project structure and the PR checklist |

## What minilake is not

Worth reading before you invest in it. These are deliberate, not a backlog:

- **No authentication.** Any token is accepted, and each request acts as the same user. Users, groups
  and service principals are records.
- **No access control.** The Permissions API is real CRUD and always allows everything, so
  a test that passes here says nothing about grants in a real workspace.
- **No Spark compute for Clusters.** The cluster lifecycle is a state machine; real Spark
  happens through Jobs, in sibling containers.
- **One process.** DuckDB is single-writer, so concurrent load serializes on a lock.

See [Known Gaps](../README.md#known-gaps) for the full list.
