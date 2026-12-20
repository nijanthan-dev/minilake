"""Data lineage: what SQL, jobs and the Spark engine report, the API, and the system tables."""

import io
import re

import httpx
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound
from databricks.sdk.service import jobs
from databricks.sdk.service.catalog import VolumeType
from databricks.sdk.service.workspace import ImportFormat

from minilake import sql_lineage

API = "/api/2.0/lineage-tracking"


@pytest.fixture
def sql(workspace_client: WorkspaceClient):
    """Run SQL in a schema with the tables `orders` and `customers`."""
    workspace_client.catalogs.create(name="lin")
    workspace_client.schemas.create(name="s", catalog_name="lin")
    warehouse = workspace_client.warehouses.create(name="lin", cluster_size="Small").id

    def run(statement: str) -> list:
        api = workspace_client.statement_execution
        answer = api.execute_statement(statement, warehouse, catalog="lin", schema="s")
        assert answer.status.error is None, answer.status.error
        return (answer.result.data_array if answer.result else None) or []

    run.warehouse = warehouse
    run("CREATE TABLE orders (id INT, customer INT, amount INT)")
    run("CREATE TABLE customers (id INT, name STRING)")
    return run


def tables(client: WorkspaceClient, name: str, **more) -> dict:
    """The names before and after a table. The SDK has no method for this API."""
    answer = client.api_client.do("GET", f"{API}/table-lineage", query={"table_name": f"lin.s.{name}", **more})
    return {
        side: sorted((node.get("tableInfo") or {}).get("name") or node["fileInfo"]["path"] for node in nodes)
        for side, nodes in answer.items()
    }


def columns(client: WorkspaceClient, table: str, column: str) -> dict:
    query = {"table_name": f"lin.s.{table}", "column_name": column}
    answer = client.api_client.do("GET", f"{API}/column-lineage", query=query)
    return {side: sorted(f"{c['table_name']}.{c['name']}" for c in found) for side, found in answer.items()}


@pytest.mark.workflow
def test_lineage_of_tables_and_columns(workspace_client: WorkspaceClient, sql):
    sql("CREATE TABLE spend AS SELECT c.name, sum(o.amount) AS total FROM orders o JOIN customers c ON true GROUP BY 1")
    sql("CREATE VIEW best AS SELECT name FROM spend WHERE total > 10")
    sql("SELECT * FROM spend")
    assert tables(workspace_client, "spend") == {"upstreams": ["customers", "orders"], "downstreams": ["best"]}
    assert tables(workspace_client, "orders") == {"upstreams": [], "downstreams": ["spend"]}
    assert columns(workspace_client, "spend", "total") == {"upstream_cols": ["orders.amount"], "downstream_cols": []}
    assert columns(workspace_client, "spend", "name") == {
        "upstream_cols": ["customers.name"],
        "downstream_cols": ["best.name"],
    }
    info = workspace_client.api_client.do("GET", f"{API}/table-lineage", query={"table_name": "lin.s.spend"})
    expected = {"name": "best", "catalog_name": "lin", "schema_name": "s", "table_type": "VIEW"}
    assert info["downstreams"] == [{"tableInfo": expected}]

    # The examples of Databricks send the parameters as a JSON body with GET.
    body = {"table_name": "lin.s.best", "include_entity_lineage": True}
    answer = workspace_client.api_client.do("GET", f"{API}/table-lineage", body=body)
    assert [node["tableInfo"]["name"] for node in answer["upstreams"]] == ["spend"]


@pytest.mark.workflow
def test_the_system_tables(workspace_client: WorkspaceClient, sql):
    sql("INSERT INTO customers SELECT id, 'x' FROM orders")
    sql("SELECT name FROM customers")
    found = sql(
        "SELECT source_table_name, target_table_full_name, source_type, entity_type, statement_id IS NOT NULL "
        "FROM system.access.table_lineage ORDER BY event_time"
    )
    assert found == [
        ["orders", "lin.s.customers", "TABLE", None, "true"],
        ["customers", None, "TABLE", None, "true"],
    ]
    pairs = "SELECT source_column_name, target_column_name FROM system.access.column_lineage AS c"
    assert sql(f"{pairs} WHERE c.target_table_name = 'customers'") == [["id", "id"]]
    assert sql("SELECT count(*) FROM system.access.table_lineage WHERE event_date = current_date") == [["2"]]


@pytest.mark.workflow
def test_files_and_gone_tables(workspace_client: WorkspaceClient, sql):
    folder = "/Volumes/lin/s/raw"
    workspace_client.volumes.create("lin", "s", "raw", VolumeType.MANAGED)
    workspace_client.files.upload(f"{folder}/in.csv", io.BytesIO(b"id,name\n1,a\n"))
    sql(
        f"COPY INTO customers FROM '{folder}' FILEFORMAT = CSV FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')"
    )
    assert tables(workspace_client, "customers")["upstreams"] == [folder]
    sql("CREATE TABLE copy AS SELECT * FROM customers")
    workspace_client.tables.delete("lin.s.copy")
    assert tables(workspace_client, "customers")["downstreams"] == []
    sql("CREATE TABLE copy (id INT)")
    assert tables(workspace_client, "copy")["upstreams"] == []
    sql("INSERT INTO copy SELECT id FROM customers")
    sql("DROP TABLE copy")
    assert tables(workspace_client, "customers")["downstreams"] == []


@pytest.mark.workflow
def test_a_job_is_the_entity(workspace_client: WorkspaceClient, sql):
    path = "/Shared/load.sql"
    workspace_client.workspace.mkdirs("/Shared")
    text = b"INSERT INTO lin.s.customers SELECT id, 'j' FROM lin.s.orders"
    workspace_client.workspace.upload(path, text, format=ImportFormat.RAW)
    task = jobs.SqlTask(warehouse_id=sql.warehouse, file=jobs.SqlTaskFile(path=path))
    job = workspace_client.jobs.create(name="load", tasks=[jobs.Task(task_key="load", sql_task=task)]).job_id
    run = workspace_client.jobs.run_now(job).result()
    query = {"table_name": "lin.s.customers", "include_entity_lineage": "true"}
    answer = workspace_client.api_client.do("GET", f"{API}/table-lineage", query=query)
    assert [entry["job_id"] for entry in answer["upstreams"][0]["jobInfos"]] == [str(job)]
    found = sql(
        "SELECT entity_type, entity_id, entity_run_id, entity_metadata.job_info.job_id FROM system.access.table_lineage"
    )
    assert found == [["JOB", str(job), str(run.run_id), str(job)]]


@pytest.mark.workflow
def test_spark_reports(workspace_client: WorkspaceClient, sql):
    """The engine of serverless sends this. `test_spark_lineage.py` has the same with a real engine."""
    host = workspace_client.config.host
    flow = {
        "sources": [{"name": "LIN.s.orders"}, {"path": "file:/data/in"}],
        "target": {"name": "lin.s.customers"},
        "columns": [[0, "ID", "id"], [1, "n", "name"]],
    }
    origin = {"type": "PIPELINE", "id": "p1", "run_id": "u1", "metadata": {}}
    assert httpx.post(f"{host}/_minilake/lineage", json={"origin": origin, "flows": [flow]}).status_code == 200
    assert tables(workspace_client, "customers")["upstreams"] == ["file:/data/in", "orders"]
    assert columns(workspace_client, "orders", "id")["downstream_cols"] == ["customers.id"]


@pytest.mark.workflow
def test_auto_cdc_is_one_step(workspace_client: WorkspaceClient, sql):
    """Its hidden table does not show."""
    host, hidden = workspace_client.config.host, {"name": "lin.s.__apply_changes_storage_customers"}
    sql("CREATE TABLE __apply_changes_storage_customers (data STRING, sequence INT)")
    flows = [
        {
            "sources": [{"name": "lin.s.orders"}],
            "target": hidden,
            "columns": [[0, "id", "data"], [0, "id", "sequence"]],
        },
        {"sources": [hidden], "target": {"name": "lin.s.customers"}, "columns": [[0, "data", "id"]]},
    ]
    assert httpx.post(f"{host}/_minilake/lineage", json={"origin": None, "flows": flows}).status_code == 200
    assert tables(workspace_client, "customers") == {"upstreams": ["orders"], "downstreams": []}
    assert tables(workspace_client, "orders") == {"upstreams": [], "downstreams": ["customers"]}
    assert columns(workspace_client, "customers", "id")["upstream_cols"] == ["orders.id"]


@pytest.mark.error
def test_wrong_requests(workspace_client: WorkspaceClient, sql):
    with pytest.raises(NotFound):
        tables(workspace_client, "nope")
    with pytest.raises(NotFound, match="nope"):
        columns(workspace_client, "orders", "nope")
    with pytest.raises(BadRequest, match="table_name"):
        workspace_client.api_client.do("GET", f"{API}/table-lineage")
    with pytest.raises(BadRequest, match="column_name"):
        workspace_client.api_client.do("GET", f"{API}/column-lineage", query={"table_name": "lin.s.orders"})
    answer = httpx.request("GET", f"{workspace_client.config.host}{API}/table-lineage", content=b"{")
    assert answer.status_code == 400


SHAPES = {"c.s.o": ["id", "customer", "amount"], "c.s.c": ["id", "name"], "c.s.out": ["id", "name", "total"]}


def found(statement: str, dialect: str = "databricks") -> str:
    """`sources > target: source.column>target column, ...` for each flow of a statement."""
    flows = sql_lineage.find(statement, dialect, "c", "s", lambda name: SHAPES.get(name, []))
    short = lambda place: re.sub(r"^c\.s\.", "", place.name) if place else "-"  # noqa: E731
    return "; ".join(
        f"{' '.join(map(short, flow.sources))} > {short(flow.target)}: "
        + " ".join(sorted(f"{short(c.source)}.{c.column}>{c.target_column}" for c in flow.columns))
        for flow in flows
    )


@pytest.mark.workflow
@pytest.mark.parametrize(
    "statement, expected",
    [
        ("CREATE VIEW v (a, b, x) AS SELECT * FROM o", "o > v: o.amount>x o.customer>b o.id>a"),
        (
            "INSERT INTO out (id, total) WITH big AS (SELECT id, amount * 2 AS t FROM o) SELECT id, t FROM big",
            "o > out: o.amount>total o.id>id",
        ),
        (
            "INSERT INTO out SELECT id, name, 1 FROM c UNION ALL SELECT customer, 'x', amount FROM o",
            "c o > out: c.id>id c.name>name o.amount>total o.customer>id",
        ),
        (
            "MERGE INTO out t USING o s ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.total = s.amount + t.total "
            "WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'x')",
            "o > out: o.amount>total o.id>id",
        ),
        (
            "MERGE INTO out USING c ON out.id = c.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            "c > out: c.id>id c.name>name",
        ),
        ("UPDATE out SET total = (SELECT max(amount) FROM o WHERE o.id = out.id)", "o > out: o.amount>total"),
        ("CREATE TABLE out AS SELECT * FROM read_files('/Volumes/a/b/c')", "/Volumes/a/b/c > out: "),
        ("SELECT id FROM delta.`/data/x`", "/data/x > -: "),
        ("CREATE TABLE k SHALLOW CLONE c", "c > k: c.id>id c.name>name"),
        ("SELECT name FROM c VERSION AS OF 3", "c > -: c.name>None"),
        ("WITH RECURSIVE r AS (SELECT id FROM o UNION ALL SELECT id + 1 FROM r) SELECT * FROM r", "o > -: o.id>None"),
        ("UPDATE out SET total = 1", ""),
        ("INSERT INTO out VALUES (1, 'a', 2)", ""),
        ("CREATE TEMP VIEW q AS SELECT * FROM o", ""),
        ("SELECT * FROM system.information_schema.tables", ""),
        ("SELECT broken FROM FROM", ""),
    ],
)
def test_the_text_of_a_statement(statement, expected):
    assert found(statement) == expected


@pytest.mark.workflow
def test_a_statement_in_the_dialect_of_duckdb():
    statement = "WITH a AS (SELECT * FROM o) INSERT INTO c.s.out SELECT id, 'x', amount FROM a"
    assert found(statement, "duckdb") == "o > out: o.amount>total o.id>id"
    assert found("FROM o SELECT id", "duckdb") == "o > -: o.id>None"
