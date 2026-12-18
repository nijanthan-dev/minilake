<p align="center">
  <img src="https://raw.githubusercontent.com/dmux/minilake/main/minilake_logo.png" alt="minilake" width="240"/>
</p>

<h1 align="center">MiniLake</h1>

<p align="center">
  <a href="https://github.com/dmux/minilake/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/dmux/minilake/ci.yml?branch=main&label=CI" alt="CI"></a>
  <a href="https://github.com/dmux/minilake/releases"><img src="https://img.shields.io/github/v/release/dmux/minilake" alt="Release"></a>
  <a href="https://github.com/dmux/minilake/blob/main/LICENSE"><img src="https://img.shields.io/github/license/dmux/minilake" alt="License"></a>
</p>

MiniLake is a local emulator of the Databricks REST API, for developing and testing
`databricks-sdk`, CLI and Terraform code without a workspace.

SQL statements run on DuckDB. EXTERNAL Delta tables are Parquet files with a `_delta_log/`,
and writes to them go through a generated Spark job. Jobs run `spark-submit` in a sibling
Docker container. Everything else in the API is either stored and read back, or answers
`501 NOT_IMPLEMENTED`. It is meant for one developer on localhost, not as a shared server.

Website: <https://dmux.github.io/minilake/>

> This is a fork of [dmux/minilake](https://github.com/dmux/minilake). It adds the
> [account API](#account-level-resources): users, groups, service principals and AWS
> PrivateLink networking.

## Run it

```bash
docker run -p 8000:8000 -e MINILAKE_ACCOUNT_HOSTS=127.0.0.1 ghcr.io/nijanthan-dev/minilake:1.9.3-account.1

curl http://localhost:8000/_minilake/health
```

`pip install minilake` installs the original project, without the account API.

The web SQL editor is at <http://localhost:8000/ui/>. Any token is accepted. The image
downloads nothing at runtime, so it also works offline
([details](https://github.com/nijanthan-dev/minilake/blob/main/docs/getting-started.md#offline-use)).

## Use it

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient(host="http://localhost:8000", token="dev")
w.catalogs.create(name="sales")
w.schemas.create(name="store", catalog_name="sales")
wh = w.warehouses.create(name="dev", cluster_size="Small")

def sql(statement):
    return w.statement_execution.execute_statement(warehouse_id=wh.id, statement=statement)

sql("CREATE TABLE sales.store.orders (id BIGINT, customer VARCHAR)")
sql("INSERT INTO sales.store.orders VALUES (1, 'Ana')")
print(sql("SELECT * FROM sales.store.orders").result.data_array)  # [[1, 'Ana']]
```

## Account-level resources

With `MINILAKE_ACCOUNT_HOSTS=127.0.0.1`, one server is a workspace at `http://localhost:8000`
and an account console at `http://127.0.0.1:8000`:

```python
from databricks.sdk import AccountClient

a = AccountClient(host="http://127.0.0.1:8000", account_id="any-value", token="dev")
a.groups.create(display_name="platform")
```

The same host works for account-level Terraform resources
([setup](https://github.com/nijanthan-dev/minilake/blob/main/docs/terraform.md#account-level-resources)).

## Documentation

- [Getting started](https://github.com/nijanthan-dev/minilake/blob/main/docs/getting-started.md)
- [Configuration](https://github.com/nijanthan-dev/minilake/blob/main/docs/configuration.md): environment variables, persistence, TLS
- [Databricks SDK](https://github.com/nijanthan-dev/minilake/blob/main/docs/databricks-sdk.md)
- [Terraform and Asset Bundles](https://github.com/nijanthan-dev/minilake/blob/main/docs/terraform.md)
- [Spark and Delta Lake](https://github.com/nijanthan-dev/minilake/blob/main/docs/spark-and-delta.md)
- [Web UI](https://github.com/nijanthan-dev/minilake/blob/main/docs/ui.md)
- [MCP server](https://github.com/nijanthan-dev/minilake/blob/main/docs/mcp/index.md): optional, `MINILAKE_MCP=1`, for LLM agents
- [Testing and development](https://github.com/nijanthan-dev/minilake/blob/main/docs/testing.md)
- [FEATURES.md](https://github.com/nijanthan-dev/minilake/blob/main/FEATURES.md): status of every service, with design notes
- [API coverage](https://github.com/nijanthan-dev/minilake/blob/main/docs/CLI_COVERAGE.md): every SDK endpoint probed through the `databricks` CLI
- [Emulation roadmap](https://github.com/nijanthan-dev/minilake/blob/main/docs/EMULATION_ROADMAP.md)

## Known Gaps

These are deliberate. MiniLake targets one developer running it locally.

- **No authentication.** Any token is accepted. SCIM users and personal access tokens are
  records, not credentials.
- **No access control.** The Permissions and Grants APIs store and return what you give
  them, and nothing is enforced. A test that passes here says nothing about grants in a
  real workspace.
- **The account API is partial.** Users, groups, service principals, networks, VPC endpoints
  and private access settings work, as records only: no VPC or PrivateLink connection is
  made. Workspaces, credentials, storage configurations, metastore assignment, and the GCP
  and Azure variants return 501.
- **The SQL dialect is DuckDB's**, not Spark SQL. Most Spark-only syntax and functions fail
  with an error. A few statements run but give a different result: `arr[0]` counts from 1,
  `ORDER BY` puts NULLs last, and `split` does not read its separator as a regular expression.
- **Clusters are a state machine.** There is no Spark on them; Spark runs through Jobs.
- **MANAGED tables are DuckDB tables with no files**, so Spark cannot see them. Use EXTERNAL
  Delta tables when Spark has to read the data.
- **Single process.** DuckDB is single-writer, so concurrent load serializes on a lock.
- **Not implemented, returns 501:** Repos, DLT, Model Registry, Vector Search, Lakeview and
  Genie, Delta Sharing, and non-Python notebook languages.
- **Uneven test coverage.** `jobs.py`, `sql_statements.py` and `unity_catalog.py` are
  tested mostly on the happy path.

MiniLake does not reproduce every quirk of the real service. Tests here run against the
real `databricks-sdk`, and the Terraform provider and `databricks bundle` are exercised
end to end, but a green run locally is not a substitute for a run against Databricks.

## Contributing

See [CONTRIBUTING.md](https://github.com/nijanthan-dev/minilake/blob/main/CONTRIBUTING.md).

## License

MIT. See [LICENSE](https://github.com/dmux/minilake/blob/main/LICENSE).
