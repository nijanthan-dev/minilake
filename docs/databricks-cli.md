# Databricks CLI and bundles

Use the official `databricks` CLI with MiniLake. You do not need a special version. Give it the address
of MiniLake and any token:

```bash
export DATABRICKS_HOST=http://localhost:8000
export DATABRICKS_TOKEN=dev
databricks current-user me
```

These two variables apply only to that terminal, and the CLI uses them before a profile. In a new terminal
without them, the CLI uses your `DEFAULT` profile again, which can be a real workspace.

For a permanent setup, add this to `~/.databrickscfg`:

```ini
[minilake]
host  = http://localhost:8000
token = dev
```

Then add `--profile minilake` to each command:

```bash
databricks current-user me --profile minilake
```

### HTTP or HTTPS

Use `http://` for MiniLake on your own computer. It is the default, and the CLI accepts it. A real Databricks
workspace always uses `https://`.

MiniLake can also serve HTTPS, with `MINILAKE_TLS=1`: see [Native HTTPS](configuration.md#native-https). The
[VS Code extension](vscode.md) needs it, because it accepts only `https://`.

The CLI is not a part of MiniLake. Databricks publishes it under its own license, which you accept when
you install it. The tests of MiniLake use version 1.28.0.

## Commands that work

| Area | Commands |
|---|---|
| Compute | `clusters`, `cluster-policies`, `instance-pools`, `warehouses`. A cluster is only a record with a state: no Spark runs on it |
| Jobs | `jobs create`, `run-now`, `list-runs`, `get-run-output` and the others. Tasks run for real |
| Unity Catalog | `catalogs`, `schemas`, `tables`, `volumes`, `functions`, `grants`, `storage-credentials`, `external-locations` |
| Files | `fs`, `workspace`, `sync`, `secrets` |
| SQL | `experimental aitools tools query "SELECT 1"` |
| Bundles | `bundle validate`, `plan`, `deploy`, `summary`, `run`, `destroy` |

A command for an API that MiniLake does not have fails with a `501` error, for example `repos` and
`pipelines list-pipeline-events`. [The coverage map](CLI_COVERAGE.md) lists each API call.

## Bundles

Declarative Automation Bundles (DABs, before: Databricks Asset Bundles) work with the same CLI. Put the
address of MiniLake in a target of your `databricks.yml`:

```yaml
bundle:
  name: demo

resources:
  jobs:
    demo:
      name: demo
      tasks:
        - task_key: main
          environment_key: default
          spark_python_task: {python_file: ./src/main.py}
      environments:
        - {environment_key: default, spec: {environment_version: "6"}}

targets:
  local:
    default: true
    mode: development
    workspace: {host: "http://localhost:8000"}
```

```bash
export DATABRICKS_TOKEN=dev
export DATABRICKS_BUNDLE_ENGINE=direct
databricks bundle validate
databricks bundle deploy
databricks bundle run demo
```

`DATABRICKS_BUNDLE_ENGINE=direct` deploys without Terraform. Without it, the CLI can download Terraform
from the internet first.

Jobs run for real: in [serverless compute](serverless.md) with an `environment_key`, else on Spark 3.5 in
a container. Catalogs, schemas, volumes, external locations, secret scopes, clusters and SQL warehouses
are created too. Pipelines, dashboards, apps and model serving need APIs that MiniLake does not have.
