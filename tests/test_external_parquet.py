"""EXTERNAL Parquet tables read the files in their folder, as Databricks does."""

import json

import duckdb
import httpx
import pytest
from fastapi.testclient import TestClient

from minilake import external_tables
from minilake.app import create_app
from minilake.config import settings

UC = "/api/2.1/unity-catalog"


def write(path, select: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    duckdb.sql(f"COPY ({select}) TO {external_tables.sql_string(path)} (FORMAT PARQUET)")


class Lake:
    def __init__(self, client):
        self.client = client
        self.client.post(f"{UC}/catalogs", json={"name": "lake"})
        self.client.post(f"{UC}/schemas", json={"name": "s", "catalog_name": "lake"})
        self.warehouse = self.client.post("/api/2.0/sql/warehouses", json={"name": "w"}).json()["id"]

    def create(self, location, columns=(("a", "INT"),), name="t", **options) -> httpx.Response:
        table = {"name": name, "catalog_name": "lake", "schema_name": "s", "table_type": "EXTERNAL"}
        table |= {"data_source_format": "PARQUET", "storage_location": str(location)}
        table["columns"] = [{"name": column, "type_text": text} for column, text in columns]
        return self.client.post(f"{UC}/tables", json=table | options)

    def sql(self, statement: str, **options) -> httpx.Response:
        body = {"warehouse_id": self.warehouse, "statement": statement, **options}
        return self.client.post("/api/2.0/sql/statements", json=body)

    def rows(self, statement: str, **options) -> list:
        reply = self.sql(statement, **options)
        assert reply.status_code == 200, reply.text
        return reply.json()["result"]["data_array"]

    def columns(self, name="t") -> list:
        table = self.client.get(f"{UC}/tables/lake.s.{name}").json()
        return [(column["name"], column["type_text"]) for column in table["columns"]]


@pytest.fixture
def quiet_settings(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    monkeypatch.setattr(settings, "data_dir", data_dir)
    monkeypatch.setattr(settings, "persist_state", False)
    monkeypatch.setattr(settings, "spark_prewarm", False, raising=False)
    monkeypatch.setattr(settings, "notebook_enabled", False)
    return settings


@pytest.fixture(params=["duckdb", "databricks"])
def lake(request, quiet_settings, monkeypatch):
    monkeypatch.setattr(settings, "sql_dialect", request.param)
    with TestClient(create_app()) as client:
        yield Lake(client)
        client.post("/_minilake/reset?full=true")


@pytest.mark.workflow
def test_table_reads_its_files(lake, tmp_path):
    write(tmp_path / "t/part-0.snappy.parquet", "SELECT * FROM range(2) t(a)")
    assert lake.create(tmp_path / "t").status_code == 200

    assert lake.rows("SELECT count(*) FROM lake.s.t") == [["2"]]
    assert lake.rows("SELECT t.a FROM T WHERE t.a = 1", catalog="lake", schema="s") == [["1"]]
    assert [row[:2] for row in lake.rows("DESCRIBE TABLE lake.s.t")] == [["a", "BIGINT"]]
    assert lake.columns() == [("a", "bigint")]

    write(tmp_path / "t/part-1.snappy.parquet", "SELECT 7 AS a, 'new' AS b")
    assert lake.rows("SELECT a, b FROM lake.s.t ORDER BY a") == [["0", None], ["1", None], ["7", "new"]]


@pytest.mark.workflow
def test_hidden_files_and_other_folders_are_not_data(lake, tmp_path):
    write(tmp_path / "t/no-extension", "SELECT 1 AS a")
    for other in ("_temporary/0/x.parquet", ".part-1.parquet.tmp", "old/y.parquet"):
        write(tmp_path / "t" / other, "SELECT 9 AS a")
    (tmp_path / "t/_SUCCESS").touch()
    lake.create(tmp_path / "t")
    assert lake.rows("SELECT a FROM lake.s.t") == [["1"]]


@pytest.mark.workflow
def test_partitions_are_columns_with_their_declared_types(lake, tmp_path):
    write(tmp_path / "t/year=2024/code=01/f.parquet", "SELECT 1 AS a")
    write(tmp_path / "t/year=2025/code=02/f.parquet", "SELECT 2 AS a")
    write(tmp_path / "t/year=__HIVE_DEFAULT_PARTITION__/code=a%20b/f.parquet", "SELECT 3 AS a")
    write(tmp_path / "t/_tmp/year=1/code=1/f.parquet", "SELECT 9 AS a")
    lake.create(tmp_path / "t", [("a", "INT"), ("code", "STRING"), ("year", "INT")])

    rows = lake.rows("SELECT a, year, code FROM lake.s.t ORDER BY a")
    assert rows == [["1", "2024", "01"], ["2", "2025", "02"], ["3", None, "a b"]]
    assert dict(lake.columns()) == {"a": "int", "code": "string", "year": "int"}


@pytest.mark.workflow
def test_folder_names_with_an_equals_sign_above_the_table_are_not_partitions(lake, tmp_path):
    write(tmp_path / "env=dev/t/f.parquet", "SELECT 1 AS a")
    lake.create(tmp_path / "env=dev/t")
    assert lake.rows("SELECT * FROM lake.s.t") == [["1"]]


@pytest.mark.workflow
def test_declared_columns_set_the_order(lake, tmp_path):
    write(tmp_path / "t/1.parquet", "SELECT 'x' AS extra, 1::BIGINT AS N, 'one' AS name")
    lake.create(tmp_path / "t", [("name", "STRING"), ("n", "INT"), ("later", "DATE")])
    assert [name for name, _ in lake.columns()] == ["name", "n", "later", "extra"]
    assert lake.rows("SELECT * FROM lake.s.t") == [["one", "1", None, "x"]]
    assert lake.rows("INSERT INTO lake.s.t VALUES ('two', 2, '2026-01-31', 'y')") == [["1"]]
    assert lake.rows("INSERT INTO lake.s.t (n, name) VALUES (3, 'three')") == [["1"]]
    assert lake.rows("SELECT * FROM lake.s.t WHERE n > 1 ORDER BY n") == [
        ["two", "2", "2026-01-31", "y"],
        ["three", "3", None, None],
    ]


@pytest.mark.workflow
@pytest.mark.parametrize(
    "declared, stored, expected",
    [
        ("STRING", "1", "1"),
        ("BIGINT", "1::INTEGER", "1"),
        ("STRUCT<x:INT>", "{'x': 1, 'y': 2}", {"x": 1, "y": 2}),
        ("ARRAY<INT>", "[1, 2]::BIGINT[]", [1, 2]),
        ("TIMESTAMP", "TIMESTAMPTZ '2026-01-31 10:00:00+00'", None),
        ("DECIMAL(10,2)", "1.5::DOUBLE", "1.5"),
    ],
)
def test_declared_type_is_not_the_type_in_the_file(lake, tmp_path, declared, stored, expected):
    write(tmp_path / "t/1.parquet", f"SELECT {stored} AS a")
    lake.create(tmp_path / "t", [("a", declared)])
    value = lake.rows("SELECT a FROM lake.s.t")[0][0]
    if isinstance(value, str) and value[:1] in "[{":
        value = json.loads(value)
    assert value is not None if expected is None else value == expected


@pytest.mark.workflow
@pytest.mark.parametrize("name", ["it's", "b[x]", "b*c", "b?d", "sp ace", "r\u00e9sum\u00e9"])
def test_special_characters_in_the_location(lake, tmp_path, name):
    write(tmp_path / name / "f.parquet", "SELECT 1 AS a")
    lake.create(tmp_path / name)
    assert lake.rows("SELECT a FROM lake.s.t") == [["1"]]


@pytest.mark.workflow
def test_location_can_be_a_file_or_a_file_url(lake, tmp_path):
    write(tmp_path / "my data/one.parquet", "SELECT 1 AS a")
    assert lake.create(tmp_path / "my data/one.parquet", name="one").status_code == 200
    assert lake.create(f"file://{tmp_path}/my%20data", name="url").status_code == 200
    assert lake.rows("SELECT a FROM lake.s.one") == lake.rows("SELECT a FROM lake.s.url") == [["1"]]
    assert lake.sql("INSERT INTO lake.s.one VALUES (2)").status_code == 501


@pytest.mark.error
def test_table_without_files_is_empty_with_its_declared_columns(lake, tmp_path):
    lake.create(tmp_path / "new", [("a", "INT"), ("b", "STRUCT<x:STRING>")])
    assert (tmp_path / "new").is_dir()
    assert lake.rows("SELECT * FROM lake.s.t") == []
    assert lake.columns() == [("a", "int"), ("b", "struct<x:string>")]
    # A view would keep "no files" for ever.
    view = lake.sql("CREATE VIEW lake.s.v AS SELECT a FROM lake.s.t")
    assert view.status_code == 400 and "no Parquet files" in view.text


@pytest.mark.workflow
def test_view_sees_files_that_arrive_later(lake, tmp_path):
    write(tmp_path / "t/1.parquet", "SELECT 1 AS a")
    lake.create(tmp_path / "t")
    assert lake.sql("CREATE VIEW lake.s.v AS SELECT a FROM lake.s.t").status_code == 200
    write(tmp_path / "t/2.parquet", "SELECT 2 AS a")
    assert lake.rows("SELECT a FROM lake.s.v ORDER BY a") == [["1"], ["2"]]


@pytest.mark.workflow
def test_insert_writes_a_parquet_file(lake, tmp_path):
    lake.create(tmp_path / "t", [("a", "INT"), ("b", "STRING")])
    assert lake.rows("INSERT INTO lake.s.t VALUES (1, 'x'), (2, 'y')") == [["2"]]
    assert lake.rows("INSERT INTO lake.s.t (b) SELECT 'only b'") == [["1"]]
    assert lake.rows("INSERT INTO lake.s.t SELECT a + 10, b FROM lake.s.t WHERE a = 1") == [["1"]]
    expected = [(1, "x"), (2, "y"), (11, "x"), (None, "only b")]
    assert lake.rows("SELECT a, b FROM lake.s.t ORDER BY a NULLS LAST") == [[a and str(a), b] for a, b in expected]

    # The rows are in the files, with the types of the table, and nothing else is left there.
    files = sorted(tmp_path.joinpath("t").iterdir())
    assert len(files) == 3 and all(f.name.startswith("part-") and f.suffix == ".parquet" for f in files)
    stored = duckdb.sql(f"SELECT * FROM read_parquet('{tmp_path}/t/*') ORDER BY a NULLS LAST")
    assert [str(t) for t in stored.types] == ["INTEGER", "VARCHAR"] and stored.fetchall() == expected


@pytest.mark.error
@pytest.mark.parametrize(
    "statement, status, message",
    [
        ("INSERT INTO lake.s.t VALUES (1, 2)", 400, "2 values for 1 columns"),
        ("INSERT INTO lake.s.t (nope) VALUES (1)", 400, "no column 'nope'"),
        ("INSERT INTO lake.s.t (a, A) VALUES (1, 2)", 400, "more than once"),
        ("INSERT INTO lake.s.t VALUES ('text')", 400, "INSERT failed"),
        ("UPDATE lake.s.t SET a = 5", 400, "only on Delta tables"),
        ("DELETE FROM lake.s.t WHERE a = 1", 400, "only on Delta tables"),
    ],
)
def test_refused_writes_change_nothing(lake, tmp_path, statement, status, message):
    write(tmp_path / "t/1.parquet", "SELECT 1 AS a")
    lake.create(tmp_path / "t")
    reply = lake.sql(statement)
    assert reply.status_code == status and message in reply.text
    assert [f.name for f in (tmp_path / "t").iterdir()] == ["1.parquet"]
    assert lake.rows("SELECT a FROM lake.s.t") == [["1"]]


@pytest.mark.error
def test_insert_into_partitions_is_refused(lake, tmp_path):
    write(tmp_path / "t/year=2024/f.parquet", "SELECT 1 AS a")
    lake.create(tmp_path / "t")
    reply = lake.sql("INSERT INTO lake.s.t VALUES (1, 2)")
    assert reply.status_code == 501 and "partitions (year)" in reply.text


@pytest.mark.crud
@pytest.mark.parametrize("drop", ["sql", "api"])
def test_drop_keeps_the_files(lake, tmp_path, drop):
    write(tmp_path / "t/1.parquet", "SELECT 1 AS a")
    lake.create(tmp_path / "t")
    if drop == "sql":
        assert lake.sql("DROP TABLE lake.s.t").status_code == 200
    else:
        assert lake.client.delete(f"{UC}/tables/lake.s.t").status_code == 200
    assert lake.client.get(f"{UC}/tables/lake.s.t").status_code == 404
    assert (tmp_path / "t/1.parquet").exists()


@pytest.mark.workflow
def test_remote_location_is_registered_but_not_read(lake):
    assert lake.create("s3://bucket/folder").status_code == 200
    assert lake.columns() == [("a", "int")]
    reply = lake.sql("SELECT * FROM lake.s.t")
    assert reply.status_code == 400 and "only from local folders" in reply.text


@pytest.mark.error
def test_other_formats_are_an_error_and_not_an_empty_table(lake, tmp_path):
    reply = lake.create(tmp_path / "c", data_source_format="CSV")
    assert reply.status_code == 501 and "DELTA and PARQUET" in reply.text
    assert lake.client.get(f"{UC}/tables/lake.s.t").status_code == 404
    assert not (tmp_path / "c").exists()
    assert lake.create(tmp_path / "d", data_source_format=None).json()["data_source_format"] == "DELTA"
    assert lake.create(tmp_path / "p", name="p", data_source_format="parquet").json()["data_source_format"] == "PARQUET"
    assert lake.create(None, name="n", storage_location=None).status_code == 400


@pytest.mark.workflow
@pytest.mark.parametrize("inserted", [False, True])
def test_saved_table_of_an_older_version(quiet_settings, tmp_path, monkeypatch, caplog, inserted):
    """Before 1.12.1, the table was an empty DuckDB table beside its files."""
    monkeypatch.setattr(settings, "persist_state", True)
    write(tmp_path / "t/1.parquet", "SELECT 1 AS a")
    with TestClient(create_app()) as client:
        Lake(client).create(tmp_path / "t")
    snapshot = settings.resolved_snapshot_path
    saved = json.loads(snapshot.read_text())
    del saved["modules"]["unity_catalog"]["external_tables"]["lake.s.t"]
    snapshot.write_text(json.dumps(saved))
    with duckdb.connect(str(settings.data_dir / "catalogs/lake.duckdb")) as old:
        old.execute("CREATE TABLE s.t (a INTEGER)")
        if inserted:
            old.execute("INSERT INTO s.t VALUES (42)")

    with TestClient(create_app()) as client:
        lake = Lake(client)
        assert lake.rows("SELECT a FROM lake.s.t") == [["42" if inserted else "1"]]
        assert ("has rows from an older version" in caplog.text) is inserted
        assert client.delete(f"{UC}/tables/lake.s.t").status_code == 200
        assert client.get(f"{UC}/tables/lake.s.t").status_code == 404
        client.post("/_minilake/reset?full=true")
