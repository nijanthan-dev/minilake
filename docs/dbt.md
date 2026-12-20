# dbt

MiniLake runs the real `dbt-databricks` on local Spark. Models, seeds, snapshots, tests, incremental models and the
documentation work, and the tables are Delta tables in Unity Catalog. You need no Databricks account.

dbt runs in a [serverless container](serverless.md) of MiniLake, so MiniLake needs Docker or [Podman](podman.md). The
first run downloads the image of environment 6, about 0.5 GB, and dbt from PyPI.

## Run dbt from your terminal

1. Start MiniLake with the socket of Docker and a volume:

   ```bash
   docker run -d --name minilake -p 127.0.0.1:8000:8000 \
     -v /var/run/docker.sock:/var/run/docker.sock -v minilake_data:/data \
     ghcr.io/nijanthan-dev/minilake:1.18.0
   ```

2. Make a short command. It sees only the folder that you are in:

   ```bash
   mdbt() {
     docker run --rm -v "$PWD:/project" -w /project --user "$(id -u):$(id -g)" \
       --network container:minilake ghcr.io/nijanthan-dev/minilake:1.18.0 minilake dbt "$@"
   }
   ```

   To keep it, put it into `~/.bashrc` or `~/.zshrc`.

3. Make a catalog for the tables:

   ```bash
   curl -X POST http://localhost:8000/api/2.1/unity-catalog/catalogs \
     -H 'Content-Type: application/json' -d '{"name": "demo"}'
   ```

4. Go to the folder with your `dbt_project.yml`, and use dbt as usual:

   ```bash
   mdbt --catalog demo --schema shop build
   mdbt --catalog demo --schema shop run --select orders+ --vars '{day: 2026-01-01}'
   ```

5. Look at the tables in the data catalog of the web UI, at <http://localhost:8000/ui/catalog/>.

`minilake dbt` copies the project into MiniLake, runs dbt there, and puts the files of dbt into your folder `target`.
Its options come before the dbt command:

| Option | Purpose |
|---|---|
| `--catalog`, `--schema` | Where the tables go. Without `--catalog`, a `profiles.yml` in the project decides |
| `--project` | The folder of the project, if you are not in it |
| `--version` | The serverless environment: 4, 5 or 6. The default is 6 |
| `--dependency` | The packages to install. The default is `dbt-databricks>=1.10,<2` |
| `--url` | The address of MiniLake |

- `packages.yml`: `dbt deps` runs by itself before each command. Packages that are already in `dbt_packages` are used.
- Documentation: `mdbt --catalog demo docs generate --static` writes `target/static_index.html`. Open it in a browser.
  `docs serve` is not available.
- MiniLake never reads `~/.dbt`, where your real passwords are.

### Why not a plain `dbt run`

`dbt-databricks` speaks the Thrift protocol with a SQL warehouse, and MiniLake has no Thrift. So a `profiles.yml` with
`host: localhost` cannot connect. Keep your normal profile for Databricks, and use `minilake dbt` for local tests.

## Run dbt in a job

Put the project into the workspace, or use a `git_source`:

```json
{
  "name": "shop",
  "tasks": [{
    "task_key": "dbt",
    "environment_key": "dbt",
    "dbt_task": {
      "project_directory": "/Workspace/Shared/shop",
      "commands": ["dbt deps", "dbt build"],
      "warehouse_id": "<id of a warehouse>",
      "catalog": "demo",
      "schema": "default"
    }
  }],
  "environments": [{
    "environment_key": "dbt",
    "spec": {"environment_version": "6", "dependencies": ["dbt-databricks>=1.10,<2"]}
  }]
}
```

- A task has at most 10 commands, and each starts with `dbt`.
- With a `profiles_directory` in the place of `warehouse_id`, dbt reads your profile.
- `jobs.get_run_output` has the link to the folder `target`, in `dbt_output.artifacts_link`.
- A [trigger](job-triggers.md) starts the job by itself, for example each night or after new data.

## Run dbt with a bundle

This `databricks.yml` deploys the project next to it, and its job, with the normal
[Databricks CLI](databricks-cli.md):

```yaml
bundle:
  name: shop

targets:
  local:
    default: true
    workspace:
      host: http://localhost:8000

resources:
  jobs:
    shop:
      name: shop
      tasks:
        - task_key: dbt
          environment_key: dbt
          dbt_task:
            project_directory: ${workspace.file_path}
            commands: ["dbt build"]
            warehouse_id: minilake
            catalog: demo
            schema: shop
      environments:
        - environment_key: dbt
          spec:
            environment_version: "6"
            dependencies: ["dbt-databricks>=1.10,<2"]
```

```bash
databricks bundle deploy
databricks bundle run shop
```

## Differences from Databricks

- The SQL runs on the Spark in the container of the run, not in a SQL warehouse. A `warehouse_id` can have any value.
- The connection stays local, also when the profile names a real workspace.
- Streaming tables and materialized views from dbt fail with a message. Use `table` or `incremental`, or a
  [pipeline](pipelines-and-dbt.md#pipelines).
- dbt sends no usage statistics: MiniLake turns them off.
