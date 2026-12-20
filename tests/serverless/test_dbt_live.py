"""A dbt_task with the real dbt, in a real container.

It needs the image of environment 6 and the internet, because dbt comes from PyPI.
`test_serverless_live.py` says how to build the image.
"""

import io
import os
import tarfile
import urllib.request
import uuid

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute, jobs
from databricks.sdk.service.workspace import ImportFormat

pytestmark = pytest.mark.skipif(
    os.getenv("MINILAKE_TEST_SERVERLESS") != "6", reason="dbt needs MINILAKE_TEST_SERVERLESS=6"
)

ROOT = "/Workspace/Users/dbt@example.com"
FILES = {
    "dbt_project.yml": """
name: shop
version: "1.0"
profile: shop
model-paths: [models]
seed-paths: [seeds]
snapshot-paths: [snapshots]
models:
  shop:
    +persist_docs: {relation: true, columns: true}
""",
    "seeds/orders.csv": "id,customer,amount,day\n1,ada,10.5,2026-01-01\n2,it's me,20,2026-01-02\n3,ada,,2026-01-03\n",
    "models/schema.yml": """
version: 2
models:
  - name: big_orders
    description: "Orders of ten or more"
    columns:
      - name: id
        description: "The key"
        data_tests: [unique, not_null]
  - name: totals
    columns:
      - name: customer
        data_tests: [not_null]
""",
    "models/big_orders.sql": "select id, customer, amount from {{ ref('orders') }} where amount >= 10",
    "models/totals.sql": "{{ config(materialized='table', databricks_tags={'team': 'shop'}) }}\n"
    "select customer, sum(amount) as total from {{ ref('big_orders') }} group by customer",
    "models/log.sql": "{{ config(materialized='incremental', unique_key='id') }}\n"
    "select id, '{{ var(\"run\", \"first\") }}' as run from {{ ref('orders') }}\n"
    "{% if is_incremental() %} where id > 1 {% endif %}",
    "snapshots/history.sql": "{% snapshot history %}{{ config(unique_key='id', strategy='check', check_cols=['amount'],"
    " target_schema=target.schema) }}\nselect * from {{ ref('orders') }}{% endsnapshot %}",
    "broken/models/wrong.sql": "select no_such_column from {{ ref('orders') }}",
}


@pytest.fixture(autouse=True)
def reset_state_sync():
    """The tests of this file share one catalog."""


@pytest.fixture(scope="module")
def w(minilake_server):
    return WorkspaceClient(host=minilake_server, token="x")


@pytest.fixture(scope="module")
def catalog(w):
    name = f"dbt_{uuid.uuid4().hex[:6]}"
    w.catalogs.create(name)
    for path, text in FILES.items():
        w.workspace.mkdirs(os.path.dirname(f"{ROOT}/shop/{path}"))
        w.workspace.upload(f"{ROOT}/shop/{path}", io.BytesIO(text.encode()), format=ImportFormat.AUTO, overwrite=True)
    yield name
    w.catalogs.delete(name, force=True)


@pytest.fixture(scope="module")
def sql(w):
    warehouse = w.warehouses.create(name="dbt").id

    def run(statement):
        result = w.statement_execution.execute_statement(statement, warehouse)
        assert result.status.error is None, result.status.error
        return result.result.data_array or []

    run.warehouse = warehouse
    yield run
    w.warehouses.delete(warehouse)


def dbt(w, *commands, **settings):
    """Run the commands in a job. The result has the state, the output and the files that dbt wrote."""
    environment = compute.Environment(environment_version="6", dependencies=["dbt-databricks>=1.10,<2"])
    task = jobs.SubmitTask(
        task_key="dbt",
        environment_key="dbt",
        dbt_task=jobs.DbtTask(commands=list(commands), project_directory=f"{ROOT}/shop", **settings),
    )
    environments = [jobs.JobEnvironment(environment_key="dbt", spec=environment)]
    started = w.jobs.submit(run_name="dbt", tasks=[task], environments=environments)
    run = w.jobs.get_run(started.run_id)
    while run.state.life_cycle_state.value not in ("TERMINATED", "INTERNAL_ERROR"):
        run = w.jobs.get_run(started.run_id)
    output = w.jobs.get_run_output(run.tasks[0].run_id)
    files = {}
    if output.dbt_output:
        with urllib.request.urlopen(output.dbt_output.artifacts_link) as response:
            with tarfile.open(fileobj=io.BytesIO(response.read())) as archive:
                files = {m.name: archive.extractfile(m).read() for m in archive.getmembers() if m.isfile()}
    return run.state.result_state.value, f"{output.logs}\n{output.error}", files


@pytest.mark.workflow
def test_a_dbt_project_on_a_warehouse(w, catalog, sql):
    target = {"warehouse_id": sql.warehouse, "catalog": catalog, "schema": "shop"}
    state, output, files = dbt(w, "dbt debug", "dbt build", "dbt docs generate", **target)
    assert state == "SUCCESS", output[-5000:]
    assert {"target/manifest.json", "target/run_results.json", "target/catalog.json"} <= set(files)
    assert sql(f"SELECT customer, total FROM {catalog}.shop.totals ORDER BY customer") == [
        ["ada", "10.5"],
        ["it's me", "20.0"],
    ]
    assert sql(f"SELECT id, run FROM {catalog}.shop.log ORDER BY id") == [
        ["1", "first"],
        ["2", "first"],
        ["3", "first"],
    ]
    tables = {t.name: t for t in w.tables.list(catalog, "shop")}
    assert tables["big_orders"].table_type.value == "VIEW"
    assert w.tables.get(f"{catalog}.shop.big_orders").comment == "Orders of ten or more"
    tags = list(w.entity_tag_assignments.list("tables", f"{catalog}.shop.totals"))
    assert [(tag.tag_key, tag.tag_value) for tag in tags] == [("team", "shop")]

    # The second run changes only what is new in an incremental model.
    state, output, _ = dbt(w, "dbt run --select log --vars '{run: second}'", "dbt snapshot", **target)
    assert state == "SUCCESS", output[-5000:]
    assert sql(f"SELECT id, run FROM {catalog}.shop.log ORDER BY id") == [
        ["1", "first"],
        ["2", "second"],
        ["3", "second"],
    ]
    assert sql(f"SELECT count(*) FROM {catalog}.shop.history") == [["3"]]


@pytest.mark.workflow
def test_a_profile_for_a_real_workspace_stays_local(w, catalog, sql):
    profile = f"""
shop:
  target: prod
  outputs:
    prod: {{type: databricks, host: example.cloud.databricks.com, http_path: /sql/1.0/warehouses/1, token: none,
           catalog: {catalog}, schema: prod, threads: 2}}
"""
    w.workspace.mkdirs(f"{ROOT}/shop/profiles")
    w.workspace.upload(f"{ROOT}/shop/profiles/profiles.yml", io.BytesIO(profile.encode()), format=ImportFormat.AUTO)
    state, output, _ = dbt(w, "dbt seed", "dbt run --select big_orders", profiles_directory="profiles")
    assert state == "SUCCESS", output[-5000:]
    assert sql(f"SELECT count(*) FROM {catalog}.prod.big_orders") == [["2"]]


@pytest.mark.error
def test_a_wrong_model_fails_the_task(w, catalog, sql):
    state, output, files = dbt(
        w,
        "dbt run --vars '{x: 1}' --select no_such_model",
        "dbt seed --select nothing",
        "dbt run-operation no_such_macro",
        "dbt debug",
        warehouse_id=sql.warehouse,
        catalog=catalog,
        schema="shop",
    )
    assert state == "FAILED"
    assert "The command 'dbt run-operation no_such_macro' failed." in output
    assert "+ dbt debug" not in output
