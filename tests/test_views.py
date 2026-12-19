"""Permanent views: MiniLake SQL and Spark read the views of each other."""

import pytest
from fastapi.testclient import TestClient

from minilake.app import create_app
from minilake.config import settings

UC = "/api/2.1/unity-catalog"


@pytest.fixture(params=["duckdb", "databricks"])
def lake(request, tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "data_dir", tmp_path)
    monkeypatch.setattr(settings, "persist_state", False)
    monkeypatch.setattr(settings, "notebook_enabled", False)
    monkeypatch.setattr(settings, "sql_dialect", request.param)
    with TestClient(create_app()) as client:
        client.post("/_minilake/reset")
        client.post(f"{UC}/catalogs", json={"name": "lake"})
        client.post(f"{UC}/schemas", json={"name": "s", "catalog_name": "lake"})
        warehouse = client.post("/api/2.0/sql/warehouses", json={"name": "w"}).json()["id"]

        def sql(statement, **options):
            body = {"warehouse_id": warehouse, "statement": statement, **options}
            return client.post("/api/2.0/sql/statements", json=body)

        assert sql("CREATE TABLE lake.s.t AS SELECT 1 AS id UNION ALL SELECT 2").status_code == 200
        client.sql = sql
        yield client
        client.post("/_minilake/reset")


def rows(lake, statement):
    reply = lake.sql(statement)
    assert reply.status_code == 200, reply.text
    return reply.json()["result"]["data_array"]


# What the Unity Catalog connector of Spark sends for CREATE VIEW.
def spark_view(definition, name="v", column="id"):
    json_type = f'{{"name":"{column}","type":"integer","nullable":true,"metadata":{{"k":"v"}}}}'
    return {
        "name": name,
        "catalog_name": "lake",
        "schema_name": "s",
        "table_type": "VIEW",
        "view_definition": definition,
        "view_dependencies": {"dependencies": [{"table": {"table_full_name": "lake.s.t"}}]},
        "columns": [{"name": column, "type_text": "int", "type_name": "INT", "type_json": json_type, "position": 0}],
        "properties": {
            "view.catalogAndNamespace.numParts": "2",
            "view.catalogAndNamespace.part.0": "lake",
            "view.catalogAndNamespace.part.1": "s",
        },
    }


@pytest.mark.workflow
def test_view_of_spark(lake):
    """The table name in the query has no schema. The properties say where Spark was."""
    view = spark_view("SELECT id FROM t WHERE id > 1")
    reply = lake.post(f"{UC}/tables", json=view)
    assert reply.status_code == 200, reply.text
    found = lake.get(f"{UC}/tables/lake.s.v").json()
    assert found["table_type"] == "VIEW"
    for field in ("view_definition", "view_dependencies", "properties"):
        assert found[field] == view[field]
    assert found["columns"][0]["type_json"] == view["columns"][0]["type_json"]
    assert rows(lake, "SELECT * FROM lake.s.v") == [["2"]]
    assert lake.post(f"{UC}/tables", json=view).status_code == 409
    assert lake.delete(f"{UC}/tables/lake.s.v").status_code == 200
    assert lake.get(f"{UC}/tables/lake.s.v").status_code == 404
    assert lake.sql("SELECT * FROM lake.s.v").status_code == 400


@pytest.mark.workflow
def test_view_that_only_spark_can_read(lake):
    assert lake.post(f"{UC}/tables", json=spark_view("SELECT no_such_function(id) AS id FROM t")).status_code == 200
    names = [table["name"] for table in lake.get(f"{UC}/tables?catalog_name=lake&schema_name=s").json()["tables"]]
    assert sorted(names) == ["t", "v"]
    error = lake.sql("SELECT * FROM lake.s.v").json()["message"]
    assert "Spark can read it" in error and "no_such_function" in error
    assert lake.delete(f"{UC}/tables/lake.s.v").status_code == 200


@pytest.mark.workflow
def test_view_of_minilake_sql_keeps_its_query_for_spark(lake):
    assert lake.sql("CREATE VIEW lake.s.one AS SELECT id AS n FROM lake.s.t WHERE id = 1").status_code == 200
    assert lake.sql("CREATE OR REPLACE VIEW two AS SELECT n FROM one", catalog="lake", schema="s").status_code == 200
    assert rows(lake, "SELECT * FROM lake.s.two") == [["1"]]
    one, two = (lake.get(f"{UC}/tables/lake.s.{name}").json() for name in ("one", "two"))
    assert (one["table_type"], one["view_definition"]) == ("VIEW", "SELECT id AS n FROM lake.s.t WHERE id = 1")
    assert [(c["name"], c["type_text"]) for c in two["columns"]] == [("n", "int")]
    spark = lake.get("/_minilake/serverless/catalog/api/2.1/unity-catalog/tables/lake.s.one")
    assert spark.status_code == 200, spark.text
    assert lake.sql("DROP VIEW lake.s.two").status_code == 200
    assert lake.get(f"{UC}/tables/lake.s.two").status_code == 404


@pytest.mark.workflow
def test_view_of_minilake_sql_with_column_names(lake):
    assert lake.sql("CREATE VIEW lake.s.v (a, `b c`) AS SELECT id, id + 1 FROM lake.s.t").status_code == 200
    definition = lake.get(f"{UC}/tables/lake.s.v").json()["view_definition"]
    assert definition == "SELECT * FROM (SELECT id, id + 1 FROM lake.s.t) AS `view`(`a`, `b c`)"


@pytest.mark.workflow
def test_view_keeps_the_schema_of_its_short_names(lake):
    """Spark must look for `t` in the schema that was current, and not in the schema of the view."""
    lake.post(f"{UC}/schemas", json={"name": "other", "catalog_name": "lake"})
    made = lake.sql("CREATE VIEW lake.other.v AS SELECT id FROM t", catalog="lake", schema="s")
    assert made.status_code == 200, made.text
    properties = lake.get(f"{UC}/tables/lake.other.v").json()["properties"]
    assert [properties[f"view.catalogAndNamespace.part.{i}"] for i in (0, 1)] == ["lake", "s"]


@pytest.mark.crud
def test_create_view_if_not_exists_keeps_the_old_query(lake):
    for number in (1, 2):
        sql = f"CREATE VIEW IF NOT EXISTS lake.s.v AS SELECT {number} AS n"
        assert lake.sql(sql).status_code == 200
    assert rows(lake, "SELECT * FROM lake.s.v") == [["1"]]
    assert lake.get(f"{UC}/tables/lake.s.v").json()["view_definition"] == "SELECT 1 AS n"


@pytest.mark.workflow
def test_view_needs_a_query(lake):
    view = spark_view("")
    assert lake.post(f"{UC}/tables", json=view).status_code == 400


@pytest.mark.workflow
def test_ai_query_says_where_it_works(lake):
    if settings.sql_dialect == "databricks":
        assert "serverless compute" in lake.sql("SELECT ai_query('m', 'x')").json()["message"]
