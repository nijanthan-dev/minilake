"""Tests for `MINILAKE_SQL_DIALECT=databricks`.

`spark_sql_reference.json` holds statements with the result that real Apache Spark 4.0 gives
(ANSI mode, UTC). The few statements that only Databricks accepts, such as `QUALIFY`, have the
documented result.
"""

import datetime
import decimal
import json
import os
import subprocess
import sys
import zlib
from pathlib import Path

import duckdb
import httpx
import pytest
from persistence_helpers import _free_port, _start_minilake, _stop_minilake

from minilake import sql_dialect

REFERENCE = json.loads((Path(__file__).parent / "spark_sql_reference.json").read_text())

# Statements that fail, or differ, for a known reason. Remove a line here when it starts to work.
KNOWN_GAPS = {
    "SELECT d - DATE'2024-03-01' = INTERVAL '4' DAY FROM t WHERE id=1": "date - date is a number of days",
    "SELECT price / 3 FROM t WHERE id=1": "a decimal division keeps more digits",
    "SELECT to_char(1234, '9999')": "to_char() of a number",
    "SELECT histogram_numeric(id, 2) IS NOT NULL FROM t": "no such function",
    "SELECT soundex('Robert'), ascii('A'), url_encode('a b')": "no soundex()",
    "SELECT schema_of_json('{\"a\":1}')": "no such function",
    "SELECT split('a1b2c', '\\\\d'), split('a,b,c', ',', 2)": "split() with a limit",
    "SELECT cast(ts AS BIGINT), cast(ts AS DOUBLE) FROM t WHERE id = 1": "timestamp to double",
    "SELECT array_sort(array(3, 1, 2), (a, b) -> CASE WHEN a < b THEN 1 WHEN a > b THEN -1 ELSE 0 END)": "comparator",
    "SELECT aggregate(array(1, 2, 3), named_struct('s', 0, 'c', 0), (a, x) -> "
    "named_struct('s', a.s + x, 'c', a.c + 1), a -> a.s / a.c)": "the start value has another type than the items",
}


def column_types(conn):
    def lookup(table):
        try:
            return {row[0]: row[1] for row in conn.execute(f"DESCRIBE SELECT * FROM {table}").fetchall()}
        except duckdb.Error:
            return {}

    return lookup


def run(conn, sql):
    for statement in sql_dialect.translate(sql, column_types(conn)) or [sql]:
        cursor = conn.execute(statement)
    return cursor


def plain(value):
    """The form of a value in the reference file. A map and a struct both become a list of values."""
    if isinstance(value, dict):
        if set(value) == {"map"}:
            return [plain(item[1]) for item in value["map"]]
        if set(value) == {"struct"}:
            return [plain(item) for item in value["struct"]]
        if set(value) == {"bytes"}:
            return value["bytes"]
        return [plain(item) for item in value.values()]
    if isinstance(value, (list, tuple)):
        return [plain(item) for item in value]
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, (int, float, decimal.Decimal)):
        return "NaN" if value != value else round(float(value), 9)
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    if isinstance(value, datetime.datetime):
        return "ts:" + value.isoformat(" ")
    if isinstance(value, datetime.date):
        return "date:" + value.isoformat()
    return str(value)


@pytest.fixture(scope="module")
def conn():
    conn = duckdb.connect()
    sql_dialect.prepare_connection(conn)
    for statement in REFERENCE["setup"]:
        run(conn, statement)
    yield conn
    conn.close()


@pytest.mark.workflow
@pytest.mark.parametrize("case", REFERENCE["statements"], ids=lambda case: case["sql"][:80])
def test_same_result_as_spark(conn, case):
    sql = case["sql"]
    if sql in KNOWN_GAPS:
        pytest.xfail(KNOWN_GAPS[sql])
    if "error" in case:
        with pytest.raises(duckdb.Error):
            run(conn, sql).fetchall()
        return
    rows, expected = plain(run(conn, sql).fetchall()), plain(case["rows"])
    if "ORDER BY" not in sql:
        rows, expected = sorted(rows, key=str), sorted(expected, key=str)
    assert rows == expected


@pytest.mark.workflow
def test_functions_written_in_sql(conn):
    """DuckDB has no such functions, and a Python one would need numpy, which is not installed."""
    sql = "SELECT crc32('Spark'), crc32('é'), crc32(''), crc32(NULL), conv('ff', 16, 2), conv('100', 2, 10)"
    values = [zlib.crc32(b"Spark"), zlib.crc32("é".encode()), 0, None, "11111111", "4"]
    assert list(run(conn, sql).fetchone()) == values


@pytest.mark.error
@pytest.mark.parametrize(
    "sql, row",
    [
        (
            "CAST(CAST(9007199254740993 AS DECIMAL(20, 0)) AS BIGINT), CAST(CAST(-1.9 AS DECIMAL(5, 2)) AS INT)",
            (9007199254740993, -1),
        ),
        ("pmod(7, -3), pmod(-7, 3), pmod(-7, -3)", (1, 2, -1)),
        ("find_in_set(NULL, 'a,b'), find_in_set('c', 'a,b'), find_in_set('b', 'a,b')", (None, 0, 2)),
        ("TRY_CAST(v AS INT), TRY_CAST('1.9' AS INT), CAST(' +12 ' AS INT) FROM VALUES ('abc') s(v)", (None, None, 12)),
        ("array_except(array(1, 2, NULL), array(2)), array_except(NULL, array(1))", ([1, None], None)),
        ("arrays_overlap(array(1, NULL), array(2)), arrays_overlap(array(1), array(2))", (None, False)),
        ("arrays_overlap(array(1, NULL), array(1)), arrays_overlap(array(), array(NULL))", (True, False)),
    ],
)
def test_odd_values(conn, sql, row):
    """NULL, a negative number, a large number and text that is not a number. The rows are the Spark rules."""
    assert run(conn, f"SELECT {sql}").fetchone() == row


@pytest.mark.error
@pytest.mark.parametrize("value", ["'1.9'", "'1e2'", "'abc'", "v"])
def test_text_that_is_not_a_whole_number_is_an_error(conn, value):
    with pytest.raises(duckdb.Error, match="CAST_INVALID_INPUT"):
        run(conn, f"SELECT CAST({value} AS INT) FROM VALUES ('1.9') s(v)").fetchall()


@pytest.mark.workflow
@pytest.mark.parametrize(
    "sql, names",
    [
        ("SELECT count(*), sum(amt), max(name) FROM t", ["count(1)", "sum(amt)", "max(name)"]),
        ("SELECT sum(amt) / count(*) FROM t", ["(sum(amt) / count(1))"]),
        ("SELECT id + 1, name IS NOT NULL FROM t", ["(id + 1)", "(name IS NOT NULL)"]),
        ("SELECT arr[0], m['x'], st.a FROM t WHERE id = 1", ["arr[0]", "m[x]", "a"]),
        ("SELECT CAST(id AS STRING), date_format(d, 'yyyy') FROM t", ["CAST(id AS STRING)", "date_format(d, yyyy)"]),
        ("SELECT upper(name) AS n, id FROM t", ["n", "id"]),
    ],
)
def test_column_names(conn, sql, names):
    assert [column[0] for column in run(conn, sql).description] == names


@pytest.mark.error
@pytest.mark.parametrize(
    "sql, message",
    [
        ("SELECT * FROM t VERSION AS OF 1", "Time travel"),
        ("SELECT * FROM t@v1", "Time travel"),
        ("DESCRIBE HISTORY t", "history"),
        ("INSERT OVERWRITE t PARTITION (d = '2024-01-01') SELECT 1", "PARTITION"),
        ("CREATE TABLE x (id BIGINT GENERATED ALWAYS AS IDENTITY)", "Identity"),
        ("CREATE TABLE x (id INT) USING PARQUET LOCATION '/tmp/x'", "LOCATION"),
        ("SELECT array_sort(arr, (a, b) -> b - a) FROM t", "comparator"),
        ("SELECT xxhash64(id) FROM t", "xxhash64"),
        ("SELEC 1", "PARSE_SYNTAX_ERROR"),
    ],
)
def test_unsupported_sql_is_an_error(conn, sql, message):
    """A statement never runs with a part left out."""
    with pytest.raises(sql_dialect.UnsupportedSQLError, match=message):
        run(conn, sql)


@pytest.mark.error
def test_unknown_dialect_stops_startup():
    env = {**os.environ, "MINILAKE_SQL_DIALECT": "spark"}
    result = subprocess.run([sys.executable, "-c", "import minilake.config"], env=env, capture_output=True, text=True)
    assert result.returncode != 0
    assert "sql_dialect" in result.stderr


@pytest.fixture(scope="module", params=["databricks", "duckdb"])
def server(request, tmp_path_factory):
    """Returns the dialect and a function that runs SQL through the statement API."""
    port = _free_port()
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("MINILAKE_SQL_DIALECT", request.param)
        proc = _start_minilake(port, str(tmp_path_factory.mktemp(request.param)))
    with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=60) as client:
        warehouse = client.post("/api/2.0/sql/warehouses", json={"name": "w", "cluster_size": "Small"}).json()["id"]
        client.post("/api/2.1/unity-catalog/catalogs", json={"name": "dev"})
        client.post("/api/2.1/unity-catalog/schemas", json={"name": "raw", "catalog_name": "dev"})

        def execute(sql):
            body = {"statement": sql, "warehouse_id": warehouse, "catalog": "dev", "schema": "raw"}
            response = client.post("/api/2.0/sql/statements", json=body).json()
            if response.get("status", {}).get("state") != "SUCCEEDED":
                return json.dumps(response)
            return response.get("result", {}).get("data_array") or []

        execute.client = client
        yield request.param, execute
    _stop_minilake(proc)


@pytest.mark.workflow
def test_statements_through_the_api(server):
    dialect, execute = server
    if dialect == "duckdb":
        # The default has not changed: an array index counts from 1, as in DuckDB.
        assert execute("SELECT [10, 20][1] AS x") == [["10"]]
        assert "does not exist" in execute("SELECT date_format(DATE '2024-03-05', 'yyyy') AS x")
        return

    for sql in (
        "CREATE TABLE dev.raw.events (id BIGINT NOT NULL COMMENT 'the id', day DATE, tags ARRAY<STRING>, "
        "attrs MAP<STRING, INT>) USING DELTA PARTITIONED BY (day) TBLPROPERTIES ('a' = 'b')",
        "INSERT INTO events VALUES (1, '2024-03-05', array('x', 'y'), map('k', 1)), (2, NULL, array(), map())",
        "CREATE VIEW first_tags AS SELECT id, tags[0] AS tag, date_add(day, 1) AS next FROM events WHERE size(tags) > 0",
        "CREATE TABLE copy CLUSTER BY (id) AS SELECT id, size(tags) AS n FROM events",
        "MERGE INTO copy t USING (SELECT 1 AS id, 9 AS n) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *",
        "INSERT OVERWRITE copy SELECT id + 100, n FROM copy",
        "OPTIMIZE copy ZORDER BY (id)",
        "VACUUM copy RETAIN 168 HOURS",
        "ALTER TABLE copy ADD COLUMNS (a INT, b STRING)",
        "ALTER TABLE copy SET TBLPROPERTIES ('a' = 'b')",
        "CREATE FUNCTION twice(x INT) RETURNS INT RETURN x * 2",
        "CREATE TABLE deep DEEP CLONE copy",
    ):
        assert isinstance(execute(sql), list), (sql, execute(sql))
    assert execute("SELECT * FROM first_tags") == [["1", "x", "2024-03-06"]]
    assert execute("SELECT id, k, v FROM events LATERAL VIEW OUTER explode(attrs) e AS k, v ORDER BY id") == [
        ["1", "k", "1"],
        ["2", None, None],
    ]
    assert execute("SELECT `id`, n, b FROM deep ORDER BY id") == [["101", "9", None], ["102", "0", None]]
    assert execute("SELECT twice(4)") == [["8"]]
    assert [row[1] for row in execute("SHOW TABLES IN dev.raw")] == ["copy", "deep", "events", "first_tags"]
    # A statement that fails changes nothing, and the next statement runs.
    assert "DIVIDE_BY_ZERO" in execute("INSERT OVERWRITE copy SELECT id / 0, n, a, b FROM copy")
    assert execute("SELECT count(*) FROM copy") == [["2"]]
    assert "does not exist" in execute("OPTIMIZE no_such_table")


@pytest.mark.workflow
def test_function_from_the_catalog_api_uses_the_dialect(server):
    dialect, execute = server
    function = {
        "name": "first_item",
        "catalog_name": "dev",
        "schema_name": "raw",
        "input_params": {"parameters": [{"name": "x", "type_text": "array<int>", "type_name": "ARRAY", "position": 0}]},
        "data_type": "INT",
        "full_data_type": "INT",
        "routine_body": "SQL",
        "routine_definition": "x[0]",
    }
    response = execute.client.post("/api/2.1/unity-catalog/functions", json={"function_info": function})
    assert response.status_code == 200, response.text
    # An index counts from 0 on Databricks, and from 1 on DuckDB.
    if dialect == "databricks":
        assert execute("SELECT dev.raw.first_item(array(5, 6))") == [["5"]]
    else:
        assert execute("SELECT dev.raw.first_item([5, 6])") == [[None]]


@pytest.mark.workflow
@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t VALUES (1, 'a b', NULL, -2.5, DATE '2024-01-31'), (2, '', true, 0, null)",
        "insert into c.s.t (a, b)\n  values (1, '--x'), (2, 'y;');",
    ],
)
def test_insert_of_plain_values_skips_the_parser(sql):
    assert sql_dialect.translate(sql, lambda table: {}) is None


@pytest.mark.workflow
@pytest.mark.parametrize(
    "values",
    [
        r"('a\\nb')",  # a backslash is an escape only in Databricks
        "('it''s')",
        "('a' 'b')",  # Databricks joins the strings
        "(1 / 0)",
        "(1) -- comment",
        "(current_date())",
        "(TIMESTAMP '2024-01-31')",
        '("a")',
        "(1); DROP TABLE t",
    ],
)
def test_other_inserts_go_to_the_parser(values):
    assert sql_dialect.translate(f"INSERT INTO t VALUES {values}", lambda table: {}) is not None


@pytest.mark.workflow
def test_tables_are_read_only_when_a_column_type_matters():
    read = []

    def lookup(table):
        read.append(table)
        return {"m": "MAP(VARCHAR, INTEGER)"}

    sql_dialect.translate("SELECT a FROM t WHERE ts > current_timestamp() - INTERVAL 7 DAYS", lookup)
    assert read == []
    sql_dialect.translate("SELECT cardinality(m), size(m) FROM t", lookup)
    assert read == ['"t"']
