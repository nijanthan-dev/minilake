"""Unity Catalog: wrong requests, objects that raw SQL made, and functions without SQL."""

import httpx
import pytest

UC = "/api/2.1/unity-catalog"


class Catalog:
    """The API as plain JSON, with the catalog `edge` and its schema `s`."""

    def __init__(self, client: httpx.Client):
        self.client = client
        self.call("POST", "catalogs", {"name": "edge"})
        self.call("POST", "schemas", {"name": "s", "catalog_name": "edge"})
        self.warehouse = client.post("/api/2.0/sql/warehouses", json={"name": "edge"}).json()["id"]

    def call(self, method: str, path: str, body=None, status: int = 200, **query) -> dict:
        answer = self.client.request(method, f"{UC}/{path}", json=body, params=query or None)
        assert answer.status_code == status, answer.text
        return answer.json()

    def table(self, name: str, status: int = 200, **fields) -> dict:
        body = {"name": name, "catalog_name": "edge", "schema_name": "s", "table_type": "MANAGED", **fields}
        return self.call("POST", "tables", body, status)

    def sql(self, statement: str, status: int = 200) -> dict:
        body = {"warehouse_id": self.warehouse, "statement": statement}
        answer = self.client.post("/api/2.0/sql/statements", json=body)
        assert answer.status_code == status, answer.text
        return answer.json()


@pytest.fixture
def uc(minilake_server):
    with httpx.Client(base_url=minilake_server, timeout=30) as client:
        found = Catalog(client)
        yield found
        client.delete(f"{UC}/catalogs/edge", params={"force": "true"})


@pytest.mark.error
@pytest.mark.parametrize(
    "method, path, body",
    [
        ("GET", "catalogs/none", None),
        ("PATCH", "catalogs/none", {"comment": "x"}),
        ("DELETE", "catalogs/none", None),
        ("GET", "schemas/edge.none", None),
        ("PATCH", "schemas/edge.none", {"comment": "x"}),
        ("DELETE", "schemas/edge.none", None),
        ("GET", "tables/edge.s.none", None),
        ("PATCH", "tables/edge.s.none", {"owner": "x"}),
        ("DELETE", "tables/edge.s.none", None),
        ("GET", "volumes/edge.s.none", None),
        ("GET", "volumes/edge.none.none", None),
        ("PATCH", "volumes/edge.s.none", {"comment": "x"}),
        ("PATCH", "volumes/edge.none.none", {"comment": "x"}),
        ("DELETE", "volumes/edge.s.none", None),
        ("GET", "functions/edge.s.none", None),
        ("PATCH", "functions/edge.s.none", {"owner": "x"}),
        ("DELETE", "functions/edge.s.none", None),
    ],
)
def test_objects_that_do_not_exist(uc, method, path, body):
    assert "none" in uc.call(method, path, body, 404)["message"]


@pytest.mark.error
@pytest.mark.parametrize(
    "fields, status, message",
    [
        ({"table_type": "METRIC_VIEW"}, 501, "METRIC_VIEW"),
        ({"table_type": "VIEW"}, 400, "needs view_definition"),
        ({"table_type": "EXTERNAL", "data_source_format": "ORC", "storage_location": "/x"}, 501, "'ORC'"),
        ({"table_type": "EXTERNAL", "data_source_format": "DELTA"}, 400, "require storage_location"),
        ({"columns": []}, 400, "at least one column"),
        ({"schema_name": "none", "columns": [{"name": "i", "type_text": "int"}]}, 400, "none"),
        ({"columns": [{"name": "i", "type_text": "int"}, {"name": "I", "type_text": "int"}]}, 400, "create table"),
        ({"columns": [{"name": "i", "type_text": "no_type"}]}, 400, "no_type"),
    ],
)
def test_a_wrong_table_is_refused(uc, fields, status, message):
    assert message in uc.table("wrong", status, **fields)["message"]
    assert uc.call("GET", "tables", catalog_name="edge", schema_name="s").get("tables", []) == []


@pytest.mark.error
def test_names_are_unique_without_case(uc):
    columns = [{"name": "i", "type_text": "int"}]
    uc.table("one", columns=columns)
    assert "already exists" in uc.table("ONE", 409, columns=columns)["message"]
    assert "already exists" in uc.call("POST", "catalogs", {"name": "EDGE"}, 409)["message"]
    assert "already exists" in uc.call("POST", "schemas", {"name": "S", "catalog_name": "edge"}, 409)["message"]
    assert "reserved" in uc.call("POST", "catalogs", {"name": "temp"}, 400)["message"]


@pytest.mark.workflow
def test_tables_and_views_of_raw_sql_are_in_the_catalog(uc):
    uc.sql("CREATE TABLE edge.s.raw AS SELECT 1 AS i, 'a' AS t")
    uc.sql("CREATE VIEW edge.s.seen AS SELECT i FROM edge.s.raw")
    tables = {
        t["name"]: t["table_type"] for t in uc.call("GET", "tables", catalog_name="edge", schema_name="s")["tables"]
    }
    assert tables == {"raw": "MANAGED", "seen": "VIEW"}
    assert [c["name"] for c in uc.call("GET", "tables/edge.s.raw")["columns"]] == ["i", "t"]

    assert "not empty" in uc.call("DELETE", "schemas/edge.s", None, 409)["message"]
    assert "not empty" in uc.call("DELETE", "catalogs/edge", None, 409)["message"]
    uc.call("DELETE", "tables/edge.s.seen")
    uc.call("DELETE", "tables/edge.s.raw")
    uc.sql("SELECT * FROM edge.s.raw", 400)
    uc.call("DELETE", "schemas/edge.s")
    uc.call("DELETE", "catalogs/edge")


@pytest.mark.crud
def test_a_type_without_a_databricks_name_shows_its_own_name(uc):
    uc.sql("CREATE TABLE edge.s.odd AS SELECT 1 AS i")
    # Databricks has no 128-bit integer. The sum of BIGINT values has this type in DuckDB.
    uc.sql("CREATE TABLE edge.s.wide AS SELECT sum(i) AS total FROM edge.s.odd")
    column = uc.call("GET", "tables/edge.s.wide")["columns"][0]
    assert column["name"] == "total" and column["type_text"]


@pytest.mark.error
def test_a_volume_and_its_location(uc):
    def make(status: int = 200, **fields) -> dict:
        body = {"name": "v", "catalog_name": "edge", "schema_name": "s", "volume_type": "MANAGED", **fields}
        return uc.call("POST", "volumes", body, status)

    assert "cannot have a storage_location" in make(400, storage_location="s3://x/y")["message"]
    assert "needs a storage_location" in make(400, volume_type="EXTERNAL")["message"]
    assert "does not exist" in make(400, schema_name="none")["message"]
    make()
    assert "already exists" in make(409)["message"]
    make(name="other")
    assert "already exists" in uc.call("PATCH", "volumes/edge.s.other", {"new_name": "v"}, 409)["message"]
    uc.client.put("/api/2.0/fs/files/Volumes/edge/s/v/a.txt", content=b"kept").raise_for_status()
    assert uc.call("PATCH", "volumes/edge.s.v", {"new_name": "w"})["full_name"] == "edge.s.w"
    assert uc.client.get("/api/2.0/fs/files/Volumes/edge/s/w/a.txt").content == b"kept"


@pytest.mark.workflow
def test_functions_with_and_without_sql(uc):
    def make(name: str, status: int = 200, **fields) -> dict:
        info = {"name": name, "catalog_name": "edge", "schema_name": "s", "data_type": "INT", **fields}
        return uc.call("POST", "functions", {"function_info": info}, status)

    # The position gives the order of the parameters, not the place in the list.
    parameters = [
        {"name": "b", "type_text": "int", "type_name": "INT", "position": 1},
        {"name": "a", "type_text": "int", "type_name": "INT", "position": 0},
    ]
    make("minus", routine_body="SQL", routine_definition="a - b", input_params={"parameters": parameters})
    assert uc.sql("SELECT edge.s.minus(9, 2)")["result"]["data_array"] == [["7"]]
    assert "already exists" in make("minus", 409, routine_body="SQL", routine_definition="1")["message"]

    # MiniLake keeps a function that it cannot run, and the call of it fails.
    make("python_one", routine_body="EXTERNAL", external_language="PYTHON", routine_definition="return 1")
    make("broken", routine_body="SQL", routine_definition="SELECT FROM WHERE (")
    make("empty", routine_body="SQL", routine_definition="")
    for name in ("python_one", "broken", "empty"):
        assert uc.call("GET", f"functions/edge.s.{name}")["name"] == name
        uc.sql(f"SELECT edge.s.{name}()", 400)

    assert "required" in make("", 400)["message"]
    assert "does not exist" in make("lost", 400, schema_name="none")["message"]
    assert uc.call("PATCH", "functions/edge.s.minus", {"owner": "someone"})["owner"] == "someone"

    listed = {"catalog_name": "edge", "schema_name": "s"}
    page = uc.call("GET", "functions", max_results=3, **listed)
    rest = uc.call("GET", "functions", page_token=page["next_page_token"], **listed)
    assert sorted(f["name"] for f in page["functions"] + rest["functions"]) == [
        "broken",
        "empty",
        "minus",
        "python_one",
    ]
    for wrong in ("x", "-1"):
        assert "Invalid page_token" in uc.call("GET", "functions", None, 400, page_token=wrong, **listed)["message"]

    uc.call("DELETE", "functions/edge.s.minus")
    uc.sql("SELECT edge.s.minus(9, 2)", 400)


@pytest.mark.crud
def test_the_kind_of_a_catalog(uc):
    connection = {"name": "edge_pg", "connection_type": "POSTGRESQL", "options": {"host": "db.example.com"}}
    uc.call("POST", "connections", connection)
    uc.call("POST", "catalogs", {"name": "edge_foreign", "connection_name": "edge_pg"})
    assert uc.call("GET", "catalogs/edge_foreign")["catalog_type"] == "FOREIGN_CATALOG"
    assert uc.call("GET", "catalogs/edge")["catalog_type"] == "MANAGED_CATALOG"
    assert uc.call("GET", "schemas/edge.s")["catalog_type"] == "MANAGED_CATALOG"
    uc.call("DELETE", "catalogs/edge_foreign", force="true")
