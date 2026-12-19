"""Appends to EXTERNAL Delta tables through delta-rs, without Spark."""

import datetime as dt
import shutil
from decimal import Decimal

import deltalake
import pyarrow as pa
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.catalog import DataSourceFormat, TableType
from deltalake import DeltaTable, Field, Schema, write_deltalake
from deltalake.schema import ArrayType
from persistence_helpers import _free_port, _start_minilake, _stop_minilake

from minilake import delta_writer
from minilake.config import settings

PEOPLE = pa.table({"id": pa.array([1], pa.int64()), "name": ["Alice"], "city": ["Perth"]})


class Lake:
    """A server of its own, so that it can restart and its data folder is known."""

    def __init__(self, data_dir) -> None:
        self.data_dir, self._process = data_dir, None
        self.start()
        self.client.catalogs.create(name="lake")
        self.client.schemas.create(name="s", catalog_name="lake")
        self.warehouse = self.client.warehouses.create(name="w", cluster_size="Small").id

    def start(self) -> None:
        port = _free_port()
        self._process = _start_minilake(port, str(self.data_dir))
        self.client = WorkspaceClient(host=f"http://127.0.0.1:{port}", token="dev", auth_type="pat")

    def stop(self) -> None:
        _stop_minilake(self._process)

    def table(self, name: str, data: pa.Table, **options) -> str:
        location = str(self.data_dir / "delta" / name)
        write_deltalake(location, data, **options)
        self.client.tables.create(
            name=name,
            catalog_name="lake",
            schema_name="s",
            table_type=TableType.EXTERNAL,
            data_source_format=DataSourceFormat.DELTA,
            storage_location=location,
        )
        return location

    def sql(self, statement: str):
        return self.client.statement_execution.execute_statement(
            statement=statement, warehouse_id=self.warehouse
        ).result.data_array


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    server = Lake(tmp_path_factory.mktemp("lake"))
    yield server
    server.stop()


def _last_commit(location: str) -> tuple[int, str]:
    table = DeltaTable(location)
    return table.version(), next(iter(table.history(1)))["engineInfo"].split(":")[0]


@pytest.mark.workflow
@pytest.mark.parametrize(
    "insert, added",
    [
        pytest.param("VALUES (2, 'Bob', 'Hobart')", [["2", "Bob", "Hobart"]], id="values"),
        pytest.param("VALUES (2, 'Bob', 'Hobart');", [["2", "Bob", "Hobart"]], id="semicolon"),
        pytest.param("(city, id, name) VALUES ('Hobart', 2, 'Bob')", [["2", "Bob", "Hobart"]], id="other-order"),
        pytest.param("(ID, Name) VALUES (2, NULL)", [["2", None, None]], id="other-case-and-missing-column"),
        pytest.param("SELECT 2, 'Bob', 'Hobart'", [["2", "Bob", "Hobart"]], id="select-without-names"),
        pytest.param(
            "SELECT 2 AS id, 'Hobart' AS city, 'Bob' AS name", [["2", "Hobart", "Bob"]], id="select-by-position"
        ),
        pytest.param("(name, id) SELECT 'Bob', 2", [["2", "Bob", None]], id="columns-and-select"),
        pytest.param("SELECT * FROM {table}", [["1", "Alice", "Perth"]], id="from-itself"),
        pytest.param("SELECT * FROM {table} WHERE false", [], id="no-rows"),
    ],
)
def test_insert_appends_in_one_native_commit(lake, request, insert, added):
    name = "t_" + request.node.callspec.id.replace("-", "_")
    location, table = lake.table(name, PEOPLE), f"lake.s.{name}"

    assert lake.sql(f"INSERT INTO {table} {insert.format(table=table)}") == [[str(len(added))]]

    assert _last_commit(location) == (1, "delta-rs")
    assert sorted(lake.sql(f"SELECT * FROM {table}"), key=str) == sorted([["1", "Alice", "Perth"], *added], key=str)


@pytest.mark.workflow
def test_insert_keeps_the_types_of_the_table(lake):
    row = {
        "b": pa.array([1], pa.int8()), "i": pa.array([2], pa.int32()), "f": pa.array([1.5], pa.float32()),
        "de": pa.array([Decimal("12.34")], pa.decimal128(10, 2)), "bi": pa.array([b"ab"]), "bo": pa.array([True]),
        "da": pa.array([dt.date(2024, 2, 29)]),
        "ts": pa.array([dt.datetime(2024, 1, 1, 1, 2, 3, 456, dt.timezone.utc)], pa.timestamp("us", "UTC")),
        "ar": pa.array([[1, None]], pa.list_(pa.int64())), "st": pa.array([{"a": 1, "b": "z"}]),
        "ma": pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64())),
    }  # fmt: skip
    location = lake.table("types", pa.table(row))
    before = DeltaTable(location)

    lake.sql("INSERT INTO lake.s.types SELECT * FROM lake.s.types")
    lake.sql(f"INSERT INTO lake.s.types VALUES ({', '.join(['NULL'] * len(row))})")

    after = DeltaTable(location)
    assert after.version() == 2
    assert after.schema().to_json() == before.schema().to_json()
    assert (after.protocol(), after.metadata().configuration) == (before.protocol(), before.metadata().configuration)
    rows = after.to_pyarrow_table().to_pylist()
    assert sorted(rows, key=str) == sorted([*before.to_pyarrow_table().to_pylist() * 2, dict.fromkeys(row)], key=str)


@pytest.mark.workflow
def test_insert_into_a_partitioned_table(lake):
    location = lake.table("parts", PEOPLE, partition_by=["city"])
    lake.sql("INSERT INTO lake.s.parts VALUES (2, 'Bob', 'Perth'), (3, 'Cy', NULL)")
    assert _last_commit(location) == (1, "delta-rs")
    assert lake.sql("SELECT id, city FROM lake.s.parts ORDER BY id") == [["1", "Perth"], ["2", "Perth"], ["3", None]]


@pytest.mark.error
@pytest.mark.parametrize(
    "insert, message",
    [
        ("VALUES ('no number', 'Bob', 'Hobart')", "Could not convert"),
        ("VALUES (2, 'Bob')", "2 values for 3 columns"),
        ("(id, name) SELECT 2, 'Bob', 'Hobart'", "3 values for 2 columns"),
        ("SELECT * FROM lake.s.missing", "missing"),
    ],
)
def test_failed_insert_changes_nothing(lake, insert, message):
    name = f"bad_{abs(hash(insert))}"
    location = lake.table(name, PEOPLE)
    with pytest.raises(DatabricksError, match=message):
        lake.sql(f"INSERT INTO lake.s.{name} {insert}")
    assert DeltaTable(location).version() == 0
    # The shared connection still works and has no temporary table left.
    assert lake.sql("SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE 'delta_write_%'") == [["0"]]


@pytest.mark.serial
@pytest.mark.workflow
def test_rows_are_there_after_a_restart(lake):
    location = lake.table("restart", PEOPLE)
    lake.sql("INSERT INTO lake.s.restart VALUES (2, 'Bob', 'Hobart')")
    lake.stop()
    lake.start()
    lake.sql("INSERT INTO lake.s.restart VALUES (3, 'Cy', 'Darwin')")
    assert lake.sql("SELECT count(*), sum(id) FROM lake.s.restart") == [["3", "6"]]
    assert _last_commit(location) == (2, "delta-rs")


@pytest.fixture
def local_table(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "data_dir", tmp_path)
    location = str(tmp_path / "t")
    write_deltalake(location, PEOPLE)
    return location


@pytest.mark.error
def test_error_after_the_commit_does_not_lead_to_a_second_write(local_table, monkeypatch):
    def commit_then_fail(*args, **kwargs):
        write_deltalake(*args, **kwargs)
        raise OSError("synthetic error after the commit")

    monkeypatch.setattr(deltalake, "write_deltalake", commit_then_fail)
    delta_writer.append(local_table, PEOPLE, "write-1")
    assert DeltaTable(local_table).version() == 1


@pytest.mark.error
def test_error_is_raised_when_only_another_writer_committed(local_table, monkeypatch):
    def other_writer_then_fail(location, rows, **kwargs):
        write_deltalake(location, rows, mode="append")
        raise OSError("synthetic error before the commit")

    monkeypatch.setattr(deltalake, "write_deltalake", other_writer_then_fail)
    with pytest.raises(OSError, match="before the commit"):
        delta_writer.append(local_table, PEOPLE, "write-1")


@pytest.mark.error
def test_error_is_clear_when_the_table_cannot_be_read_after_it(local_table, monkeypatch):
    def break_the_log_then_fail(location, rows, **kwargs):
        shutil.rmtree(f"{location}/_delta_log")
        raise OSError("synthetic error")

    monkeypatch.setattr(deltalake, "write_deltalake", break_the_log_then_fail)
    with pytest.raises(RuntimeError, match="not known"):
        delta_writer.append(local_table, PEOPLE, "write-1")


@pytest.mark.workflow
@pytest.mark.parametrize("installed, usable", [("1.6.1", False), ("1.6.2", True), ("1.10.0", True), (None, False)])
def test_old_versions_are_not_used(monkeypatch, installed, usable):
    def version(_name):
        if installed is None:
            raise delta_writer.PackageNotFoundError
        return installed

    monkeypatch.setattr(delta_writer, "version", version)
    assert delta_writer.is_available() is usable


@pytest.mark.workflow
def test_plain_table_is_supported(local_table):
    assert delta_writer.unsupported_reason(local_table) is None


@pytest.mark.workflow
@pytest.mark.parametrize(
    "fields, configuration, reason",
    [
        ([Field("id", "long")], {"delta.enableChangeDataFeed": "true"}, "protocol 1/4"),
        ([Field("id", "long")], {"delta.enableDeletionVectors": "true"}, "protocol 3/7"),
        ([Field("id", "long")], {"delta.dataSkippingNumIndexedCols": "1"}, "table settings"),
        ([Field("id", "long", nullable=False)], {}, "column constraints"),
        ([Field("s", "string", metadata={"__CHAR_VARCHAR_TYPE_STRING": "varchar(3)"})], {}, "column constraints"),
        ([Field("id", ArrayType("long", contains_null=False))], {}, "column constraints"),
    ],
)
def test_other_tables_stay_with_spark(tmp_path, monkeypatch, fields, configuration, reason):
    monkeypatch.setattr(settings, "data_dir", tmp_path)
    location = str(tmp_path / "t")
    DeltaTable.create(location, Schema(fields), configuration=configuration)
    assert reason in delta_writer.unsupported_reason(location)


@pytest.mark.error
def test_table_outside_the_data_folder_or_without_data_stays_with_spark(local_table, tmp_path, monkeypatch):
    assert "no data yet" in delta_writer.unsupported_reason(str(tmp_path / "new"))
    for uri in ("s3://bucket/t", "relative/t"):
        assert "data folder" in delta_writer.unsupported_reason(uri)
    monkeypatch.setattr(settings, "data_dir", tmp_path / "other")
    assert "data folder" in delta_writer.unsupported_reason(local_table)
