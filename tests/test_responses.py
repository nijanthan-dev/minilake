"""Databricks leaves out a field without a value. Newer clients refuse a `null`."""

import json

import httpx
import pytest

from minilake.responses import DatabricksJSONResponse


@pytest.mark.error
def test_only_fields_without_a_value_go():
    body = {"a": None, "b": 0, "c": [{"d": None, "e": ""}], "rows": [["1", None], [None, "x"]], "f": [None, 1], "g": {}}
    sent = json.loads(DatabricksJSONResponse(body).body)
    assert sent == {"b": 0, "c": [{"e": ""}], "rows": [["1", None], [None, "x"]], "f": [None, 1], "g": {}}


@pytest.mark.workflow
def test_no_answer_has_a_null_field(minilake_server):
    def nulls(value, path=""):
        if isinstance(value, dict):
            return [
                x
                for key, item in value.items()
                for x in ([f"{path}.{key}"] if item is None else nulls(item, f"{path}.{key}"))
            ]
        return [x for item in value for x in nulls(item, path + "[]")] if isinstance(value, list) else []

    with httpx.Client(base_url=minilake_server, timeout=30) as client:

        def call(method, url, **body):
            reply = client.request(method, url, json=body or None)
            assert reply.status_code == 200, reply.text
            assert nulls(reply.json()) == [], url
            return reply.json()

        uc = "/api/2.1/unity-catalog"
        call("POST", f"{uc}/catalogs", name="no_nulls")
        call("POST", f"{uc}/schemas", name="s", catalog_name="no_nulls")
        call("POST", f"{uc}/volumes", name="v", catalog_name="no_nulls", schema_name="s", volume_type="MANAGED")
        warehouse = call("POST", "/api/2.0/sql/warehouses", name="w")["id"]
        call(
            "POST",
            "/api/2.0/sql/statements",
            warehouse_id=warehouse,
            statement="CREATE TABLE no_nulls.s.t AS SELECT 1 AS id",
        )
        statement = call(
            "POST", "/api/2.0/sql/statements", warehouse_id=warehouse, statement="SELECT * FROM no_nulls.s.t"
        )
        call("GET", f"/api/2.0/sql/statements/{statement['statement_id']}")
        cluster = call(
            "POST", "/api/2.1/clusters/create", cluster_name="c", spark_version="15.4.x-scala2.12", num_workers=1
        )
        call("GET", f"/api/2.1/clusters/get?cluster_id={cluster['cluster_id']}")
        job = call(
            "POST", "/api/2.2/jobs/create", name="j", tasks=[{"task_key": "a", "sql_task": {"warehouse_id": warehouse}}]
        )
        call("GET", f"/api/2.2/jobs/get?job_id={job['job_id']}")
        call("POST", "/api/2.0/workspace/mkdirs", path="/no_nulls")
        listed = ("catalogs", "schemas?catalog_name=no_nulls", "tables?catalog_name=no_nulls&schema_name=s")
        listed += ("tables/no_nulls.s.t", "volumes?catalog_name=no_nulls&schema_name=s")
        for path in [f"{uc}/{name}" for name in listed] + [
            "/api/2.1/clusters/list",
            "/api/2.2/jobs/list",
            "/api/2.0/workspace/get-status?path=/no_nulls",
            "/api/2.0/preview/scim/v2/Me",
            "/api/2.0/sql/history/queries",
        ]:
            call("GET", path)
