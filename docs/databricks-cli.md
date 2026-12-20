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

Port 8000 is HTTP and port 8443 is HTTPS. It is the same MiniLake with the same data, and both can be on at
the same time.

| Address | Use it for | Setup |
|---|---|---|
| `http://localhost:8000` | The CLI, Terraform and the browser | None: this is the default |
| `https://localhost:8443` | A tool that accepts only `https://` | Off until you start MiniLake with `MINILAKE_TLS=1` |

Use port 8000 for the CLI. HTTPS gives no more features, and the traffic stays on your computer in both cases.
To use HTTPS:

1. Start MiniLake with both ports:

   ```bash
   docker run -d --name minilake -p 127.0.0.1:8000:8000 -p 127.0.0.1:8443:8443 \
     -e MINILAKE_TLS=1 \
     -v /var/run/docker.sock:/var/run/docker.sock -v minilake_data:/data \
     ghcr.io/nijanthan-dev/minilake:1.18.0
   ```

2. Use this profile. MiniLake makes its own certificate, so `skip_verify` turns off the certificate check, only for
   this profile:

   ```ini
   [minilake]
   host        = https://localhost:8443
   token       = dev
   skip_verify = true
   ```

To keep the check on, trust the certificate: see [Native HTTPS](configuration.md#native-https). The
[VS Code extension](vscode.md) needs port 443 instead of 8443.

The CLI is not a part of MiniLake. Databricks publishes it under its own license, which you accept when
you install it. The tests of MiniLake use version 1.28.0.

## Commands that work

| Area | Commands |
|---|---|
| Compute | `clusters`, `libraries`, `cluster-policies`, `instance-pools`, `warehouses`. A cluster is only a record with a state: no Spark runs on it |
| Jobs | `jobs create`, `run-now`, `submit`, `repair-run`, `cancel-all-runs`, `list-runs`, `get-run-output` and the others. Tasks run for real |
| Unity Catalog | `catalogs`, `schemas`, `tables`, `volumes`, `functions`, `grants`, `credentials`, `storage-credentials`, `external-locations`, `metastores`, `registered-models`, `connections` |
| Sharing | `shares`, `recipients`, `providers`. Records only: there is no sharing server |
| Files | `fs`, `workspace`, `sync`, `secrets` |
| SQL | `experimental aitools tools query "SELECT 1"`, `queries`, `alerts`, `alerts-v2`, `lakeview` (dashboards) |
| Git folders and pipelines | `repos`, `pipelines`. [They run for real](pipelines-and-dbt.md) |
| MLflow and AI Search | `experiments`, `model-registry`, `vector-search-endpoints`, `vector-search-indexes`. [Details](mlflow-and-search.md) |
| Bundles | `bundle validate`, `plan`, `deploy`, `summary`, `run`, `destroy` |

A command for an API that MiniLake does not have fails with a `501` error, for example `apps` and
`serving-endpoints`. [The coverage map](CLI_COVERAGE.md) lists each API call.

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
a container. [Pipelines](pipelines-and-dbt.md) run for real too. Catalogs, schemas, volumes, external locations,
secret scopes, clusters, SQL warehouses, dashboards, experiments and registered models are created. Apps and model
serving need APIs that MiniLake does not have.
