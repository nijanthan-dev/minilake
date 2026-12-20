"""The Pipelines API, without an update on Spark. `serverless/test_pipelines_live.py` has the updates."""

import pytest
from databricks.sdk.errors import BadRequest, DatabricksError, NotFound, ResourceConflict
from databricks.sdk.service import pipelines as p
from pipeline_helpers import pipelines, update

from minilake.errors import DatabricksError as MiniLakeError
from minilake.pipeline_sql import translate


@pytest.fixture
def make(workspace_client):
    with pipelines(workspace_client) as make:
        yield make


@pytest.mark.crud
def test_create_get_change_list_and_delete(workspace_client, make):
    w = workspace_client
    pipeline_id = make({"a.py": ""}, "orders", configuration={"a": "b"}, tags={"team": "x"})
    found = w.pipelines.get(pipeline_id)
    assert (found.name, found.state, found.spec.configuration) == ("orders", p.PipelineState.IDLE, {"a": "b"})
    assert found.spec.id == pipeline_id and found.creator_user_name
    w.pipelines.update(pipeline_id, name="orders 2", catalog="main", schema="other", libraries=found.spec.libraries)
    changed = w.pipelines.get(pipeline_id).spec
    assert (changed.name, changed.schema, changed.configuration) == ("orders 2", "other", None)
    copy = w.pipelines.clone(pipeline_id, name="orders 3").pipeline_id
    assert w.pipelines.get(copy).spec.schema == "other"
    names = [found.name for found in w.pipelines.list_pipelines(filter="name LIKE 'orders%'", max_results=1)]
    assert sorted(names) == ["orders 2", "orders 3"]
    w.pipelines.delete(copy)
    with pytest.raises(NotFound):
        w.pipelines.get(copy)


@pytest.mark.error
def test_errors_of_the_api(workspace_client, make):
    w = workspace_client
    pipeline_id = make({"a.py": ""}, "one")
    with pytest.raises(ResourceConflict, match="already used"):
        w.pipelines.create(name="one")
    with pytest.raises(BadRequest, match="name is required"):
        w.pipelines.create()
    with pytest.raises(BadRequest, match="not both"):
        w.pipelines.create(name="x", schema="a", target="b")
    with pytest.raises(DatabricksError, match="Lakeflow Connect"):
        w.pipelines.create(name="x", ingestion_definition=p.IngestionPipelineDefinition(connection_name="c"))
    with pytest.raises(BadRequest, match="name LIKE"):
        list(w.pipelines.list_pipelines(filter="state = 'IDLE'"))
    with pytest.raises(ResourceConflict, match="has changed"):
        w.pipelines.update(pipeline_id, name="one", expected_last_modified=1)
    with pytest.raises(NotFound):
        w.pipelines.get_update(pipeline_id, "nope")
    with pytest.raises(NotFound):
        w.pipelines.start_update("nope")
    with pytest.raises(BadRequest, match="conditions on level"):
        list(w.pipelines.list_pipeline_events(pipeline_id, filter="color = 'red'"))


@pytest.mark.error
@pytest.mark.parametrize(
    "library, message",
    [
        ([], "no source code"),
        ([p.PipelineLibrary(notebook=p.NotebookLibrary(path="/Shared/nope"))], "does not exist"),
        ([p.PipelineLibrary(file=p.FileLibrary(path="/Shared/nope.py"))], "does not exist"),
        ([p.PipelineLibrary(whl="a.whl")], "environment.dependencies"),
    ],
)
def test_an_update_without_usable_sources_fails(workspace_client, make, library, message):
    pipeline_id = make({}, "empty", libraries=library)
    state, messages = update(workspace_client, pipeline_id)
    assert state == "FAILED" and message in messages
    assert workspace_client.pipelines.get(pipeline_id).latest_updates[0].state.value == "FAILED"
    errors = list(workspace_client.pipelines.list_pipeline_events(pipeline_id, filter="level in ('ERROR')"))
    assert message in errors[-1].error.exceptions[0].message


# The SQL of Databricks, in the words of open source Spark


def one(sql, **parameters):
    (entry,) = translate(sql, "a.sql", parameters)
    return entry


@pytest.mark.workflow
@pytest.mark.schema
@pytest.mark.parametrize(
    "sql, expected",
    [
        ("CREATE OR REFRESH STREAMING TABLE a AS SELECT 1", "CREATE STREAMING TABLE a AS"),
        ("create streaming live table a as select 1", "CREATE STREAMING TABLE a as"),
        ("CREATE LIVE TABLE a AS SELECT 1", "CREATE MATERIALIZED VIEW a AS"),
        ("CREATE OR REFRESH PRIVATE MATERIALIZED VIEW a AS SELECT 1", "CREATE MATERIALIZED VIEW a AS"),
        ("CREATE LIVE VIEW a AS SELECT 1", "CREATE TEMPORARY VIEW a AS"),
        (
            "CREATE MATERIALIZED VIEW a CLUSTER BY AUTO COMMENT 'b' AS SELECT 1",
            "CREATE MATERIALIZED VIEW a  COMMENT 'b' AS",
        ),
        ("CREATE MATERIALIZED VIEW a SCHEDULE EVERY 1 HOUR AS SELECT 1", "CREATE MATERIALIZED VIEW a  AS"),
        ("CREATE MATERIALIZED VIEW a CLUSTER BY (b) AS SELECT 1", "CREATE MATERIALIZED VIEW a CLUSTER BY (b) AS"),
    ],
)
def test_sql_that_only_databricks_has_changes(sql, expected):
    entry = one(sql)
    assert entry["sql"] == expected
    assert entry["query"].upper() == "SELECT 1"


@pytest.mark.workflow
@pytest.mark.schema
def test_sql_expectations_parameters_and_live():
    entry = one(
        "CREATE STREAMING TABLE a (id INT, CONSTRAINT ok EXPECT (id IN (1, 2)) ON VIOLATION DROP ROW, "
        "CONSTRAINT all_ok EXPECT (id > 0) ON VIOLATION FAIL UPDATE, CONSTRAINT w EXPECT (true)) "
        "AS SELECT * FROM STREAM(LIVE.b) WHERE id > ${low}",
        low="3",
    )
    assert entry["sql"] == "CREATE STREAMING TABLE a (id INT) AS"
    assert entry["query"] == "SELECT * FROM STREAM(b) WHERE id > 3"
    assert [(e["name"], e["condition"], e["action"]) for e in entry["expectations"]] == [
        ("ok", "id IN (1, 2)", "drop"),
        ("all_ok", "id > 0", "fail"),
        ("w", "true", "warn"),
    ]
    entries = translate("SET x = 5; CREATE VIEW a AS SELECT '${x}; -- no comment'; -- the end", "a.sql", {})
    assert [e["query"] for e in entries] == ["SELECT '5; -- no comment'"]


@pytest.mark.workflow
@pytest.mark.schema
def test_sql_auto_cdc_becomes_arguments():
    entry = one(
        "CREATE FLOW f AS AUTO CDC INTO t FROM STREAM(LIVE.s) KEYS (a, `b`) IGNORE NULL UPDATES "
        "APPLY AS DELETE WHEN op = 'D' SEQUENCE BY struct(ts, id) COLUMNS * EXCEPT (op) "
        "STORED AS SCD TYPE 2 TRACK HISTORY ON * EXCEPT (c)"
    )
    assert entry["cdc"] == {
        "target": "t",
        "name": "f",
        "source": "s",
        "keys": ["a", "b"],
        "ignore_null_updates": True,
        "apply_as_deletes": "op = 'D'",
        "sequence_by": "struct(ts, id)",
        "except_column_list": ["op"],
        "stored_as_scd_type": "2",
        "track_history_except_column_list": ["c"],
    }
    short = one("APPLY CHANGES INTO LIVE.t FROM STREAM s KEYS (a) SEQUENCE BY ts COLUMNS (a, b)")["cdc"]
    assert (short["target"], short["source"], short["column_list"]) == ("t", "s", ["a", "b"])


@pytest.mark.workflow
@pytest.mark.schema
def test_sql_files_become_views():
    entry = one(
        "CREATE STREAMING TABLE a AS SELECT * FROM STREAM read_files('/Volumes/x', format => 'csv', header => true)"
    )
    files = entry["files"][0]
    assert (files["path"], files["options"], files["stream"]) == (
        "/Volumes/x",
        {"inferColumnTypes": "true", "format": "csv", "header": "true"},
        True,
    )
    assert entry["query"] == f"SELECT * FROM STREAM {files['view']}"
    old = one('CREATE STREAMING LIVE TABLE a AS SELECT * FROM cloud_files("/Volumes/x", "json", map("a", "b"))')
    assert old["files"][0]["options"] == {"format": "json", "a": "b"}
    assert old["query"] == f"SELECT * FROM STREAM({old['files'][0]['view']})"


@pytest.mark.workflow
@pytest.mark.schema
@pytest.mark.parametrize("words", ["INTO ONCE t", "ONCE INTO t"])
def test_sql_flow_that_runs_once(words):
    entry = one(f"CREATE FLOW f AS INSERT {words} BY NAME SELECT * FROM read_files('/Volumes/x')")
    assert (entry["once"], entry["target"], entry["name"]) == (True, "t", "f")
    assert entry["query"] == f"SELECT * FROM {entry['files'][0]['view']}"


@pytest.mark.workflow
@pytest.mark.schema
@pytest.mark.parametrize(
    "start, kind, sql",
    [
        ("CREATE FLOW f AS AUTO CDC INTO t", "CDC", None),
        ("CREATE OR REFRESH STREAMING TABLE t COMMENT 'c' FLOW AUTO CDC", "STREAMING TABLE", "t COMMENT 'c'"),
    ],
)
def test_sql_auto_cdc_from_snapshots(start, kind, sql):
    entry = one(f"{start} FROM SNAPSHOT (SELECT * FROM read_files('/Volumes/x')) KEYS (a) STORED AS SCD TYPE 2")
    cdc = entry["cdc"]
    assert (entry["kind"], cdc["target"], cdc["keys"], cdc["stored_as_scd_type"]) == (kind, "t", ["a"], "2")
    assert cdc["snapshot"] == f"SELECT * FROM {entry['files'][0]['view']}" and len(entry["files"]) == 1
    assert sql is None or entry["sql"] == f"CREATE STREAMING TABLE {sql}"


@pytest.mark.error
@pytest.mark.parametrize(
    "sql, message",
    [
        ("CREATE VIEW a AS SELECT ${nope}", "no value for 'nope'"),
        ("CREATE VIEW a (b AS SELECT 1", "no end"),
        ("APPLY CHANGES INTO t FROM STREAM s KEYS (a)", "SEQUENCE BY"),
        ("APPLY CHANGES INTO t USING s", "does not have the clause 'USING'"),
        ("CREATE FLOW f AS AUTO CDC ONCE INTO t FROM s KEYS (a) SEQUENCE BY b", "ONCE"),
        ("CREATE FLOW f AS AUTO CDC INTO t FROM SNAPSHOT (SELECT 1) KEYS (a) SEQUENCE BY b", "no SEQUENCE BY"),
        ("CREATE FLOW f AS AUTO CDC INTO t FROM SNAPSHOT (SELECT 1) WITH VERSION (SELECT 1) KEYS (a)", "WITH VERSION"),
        ("SELECT 'open", "a.sql"),
    ],
)
def test_sql_errors_name_the_file(sql, message):
    with pytest.raises(MiniLakeError) as error:
        translate(sql, "a.sql", {})
    assert error.value.message.startswith("a.sql: ") and message in error.value.message
