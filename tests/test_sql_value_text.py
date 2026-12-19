"""Databricks sends every value of a result as text, and its Go clients refuse a number."""

import json

import httpx
import pytest

VALUES = {
    "42": "42",
    "1.5::DOUBLE": "1.5",
    "CAST(1.5 AS DECIMAL(10,2))": "1.50",
    "true": "true",
    "'it''s'": "it's",
    "NULL": None,
    "DATE '2026-01-31'": "2026-01-31",
}


@pytest.fixture
def run(minilake_server):
    with httpx.Client(base_url=minilake_server, timeout=30) as client:
        warehouse = client.post("/api/2.0/sql/warehouses", json={"name": "w"}).json()["id"]

        def run(statement, headers=None, **fields):
            body = {"statement": statement, "warehouse_id": warehouse, **fields}
            reply = client.post("/api/2.0/sql/statements", json=body, headers=headers)
            assert reply.status_code == 200, reply.text
            return reply.json()

        run.client = client
        yield run


@pytest.mark.workflow
def test_every_value_is_text(run):
    done = run(f"SELECT {', '.join(VALUES)}")
    expected = [list(VALUES.values())]
    assert done["result"]["data_array"] == expected
    path = f"/api/2.0/sql/statements/{done['statement_id']}"
    assert run.client.get(path).json()["result"]["data_array"] == expected
    assert run.client.get(f"{path}/result/chunks/0").json()["data_array"] == expected
    linked = run(f"SELECT {', '.join(VALUES)}", disposition="EXTERNAL_LINKS")
    assert run.client.get(linked["result"]["external_links"][0]["external_link"]).json() == expected


@pytest.mark.workflow
def test_nested_values_are_json(run):
    row = run("SELECT {'a': 1, 'b': 'it''s'}, [1, NULL], [{'d': DATE '2026-01-31'}]")["result"]["data_array"][0]
    assert [json.loads(value) for value in row] == [{"a": 1, "b": "it's"}, [1, None], [{"d": "2026-01-31"}]]


@pytest.mark.workflow
def test_the_ui_and_the_mcp_tools_can_ask_for_numbers(run):
    typed = {"X-MiniLake-Values": "typed"}
    done = run("SELECT 42, 1.5::DOUBLE, true, 'x'", headers=typed)
    assert done["result"]["data_array"] == [[42, 1.5, True, "x"]]
    again = run.client.get(f"/api/2.0/sql/statements/{done['statement_id']}", headers=typed)
    assert again.json()["result"]["data_array"] == [[42, 1.5, True, "x"]]
