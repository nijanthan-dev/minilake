"""Vector Search: endpoints, indexes, the copy of the source table, and queries."""

import http.server
import json
import threading

import httpx
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, DatabricksError, NotFound, ResourceAlreadyExists
from databricks.sdk.service import vectorsearch as vs

from minilake import text_search, vector_filter

API = "/api/2.0/vector-search"


@pytest.fixture
def w(minilake_server):
    return WorkspaceClient(host=minilake_server, token="x")


@pytest.fixture
def client(minilake_server):
    with httpx.Client(base_url=minilake_server) as client:
        yield client


@pytest.fixture
def sql(w):
    warehouse = w.warehouses.create(name="vs").id

    def run(statement):
        result = w.statement_execution.execute_statement(statement, warehouse)
        assert result.status.error is None, result.status.error
        return result.result.data_array or []

    return run


@pytest.fixture
def docs(w, sql):
    """An endpoint of each type, and a source table with a vector, a text, and other columns."""
    w.catalogs.create("vec")
    w.schemas.create("s", "vec")
    sql(
        "CREATE TABLE vec.s.docs AS SELECT * FROM (VALUES "
        "(1, 'red apple pie', 'fruit', 3.5, DATE '2024-01-01', [1.0, 0.0]), "
        "(2, 'green pineapple', 'fruit', 9.0, DATE '2025-01-01', [0.0, 1.0]), "
        "(3, 'a fast red car', 'car', 100.0, DATE '2026-01-01', [0.8, 0.6])) "
        "AS t(id, body, kind, price, day, emb)"
    )
    w.vector_search_endpoints.create_endpoint("std", vs.EndpointType.STANDARD)
    w.vector_search_endpoints.create_endpoint("big", vs.EndpointType.STORAGE_OPTIMIZED)
    return "vec.s.docs"


def delta_index(w, name="vec.s.idx", endpoint="std", pipeline=vs.PipelineType.TRIGGERED, **spec):
    spec = spec or {"embedding_vector_columns": [vs.EmbeddingVectorColumn(name="emb", embedding_dimension=2)]}
    return w.vector_search_indexes.create_index(
        name,
        endpoint,
        "id",
        vs.VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=vs.DeltaSyncVectorIndexSpecRequest(
            source_table="vec.s.docs", pipeline_type=pipeline, **spec
        ),
    )


def direct_index(w, name="vec.s.direct"):
    schema = {"id": "string", "text": "string", "n": "long", "emb": "array<float>"}
    return w.vector_search_indexes.create_index(
        name,
        "std",
        "id",
        vs.VectorIndexType.DIRECT_ACCESS,
        direct_access_index_spec=vs.DirectAccessVectorIndexSpec(
            embedding_vector_columns=[vs.EmbeddingVectorColumn(name="emb", embedding_dimension=2)],
            schema_json=json.dumps(schema),
        ),
    )


def ids(response):
    return [int(float(row[0])) for row in response.result.data_array or []]


def ask(w, index="vec.s.idx", columns=("id",), **query):
    return w.vector_search_indexes.query_index(index, list(columns), **query)


@pytest.mark.crud
def test_endpoints(w):
    made = w.vector_search_endpoints.create_endpoint_and_wait("one.two-3", vs.EndpointType.STANDARD, target_qps=50)
    assert made.endpoint_status.state == vs.EndpointStatusState.ONLINE
    assert (made.num_indexes, made.scaling_info.requested_target_qps) == (0, 50)
    assert [e.name for e in w.vector_search_endpoints.list_endpoints()] == ["one.two-3"]
    assert w.vector_search_endpoints.patch_endpoint("one.two-3", target_qps=-1).scaling_info is None
    tags = [vs.CustomTag(key="team", value="a")]
    assert w.vector_search_endpoints.update_endpoint_custom_tags("one.two-3", tags).custom_tags == tags
    w.vector_search_endpoints.update_endpoint_budget_policy("one.two-3", "p1")
    assert w.vector_search_endpoints.get_endpoint("one.two-3").effective_budget_policy_id == "p1"
    with pytest.raises(ResourceAlreadyExists):
        w.vector_search_endpoints.create_endpoint("one.two-3", vs.EndpointType.STANDARD)
    with pytest.raises(BadRequest, match="not a name for an endpoint"):
        w.vector_search_endpoints.create_endpoint("Upper", vs.EndpointType.STANDARD)
    with pytest.raises(BadRequest, match="Only a STANDARD endpoint"):
        w.vector_search_endpoints.create_endpoint("so", vs.EndpointType.STORAGE_OPTIMIZED, target_qps=5)
    w.vector_search_endpoints.delete_endpoint("one.two-3")
    with pytest.raises(NotFound):
        w.vector_search_endpoints.get_endpoint("one.two-3")


@pytest.mark.workflow
def test_a_delta_sync_index(w, docs, sql):
    index = delta_index(w)
    assert index.status.ready and index.status.indexed_row_count == 3
    assert index.delta_sync_index_spec.pipeline_id

    found = ask(w, columns=["id", "body", "day"], query_vector=[1.0, 0.0], num_results=2)
    assert [c.name for c in found.manifest.columns] == ["id", "body", "day", "score"]
    assert found.manifest.columns[1].type_text == "string"
    first, second = found.result.data_array
    assert first == [1.0, "red apple pie", "2024-01-01", 1.0]
    # The score is 1 / (1 + the square of the distance).
    assert second[0] == 3.0 and second[3] == pytest.approx(1 / 1.4, abs=1e-5)
    assert ids(ask(w, query_vector=[1.0, 0.0], score_threshold=0.9)) == [1]

    # The index is a table for SQL. New rows need a sync.
    assert sql("SELECT count(*) FROM vec.s.idx") == [["3"]]
    sql("INSERT INTO vec.s.docs VALUES (4, 'new', 'car', 1.0, DATE '2026-02-01', [1.0, 0.0])")
    assert ids(ask(w, query_vector=[1.0, 0.0])) == [1, 3, 2]
    w.vector_search_indexes.sync_index("vec.s.idx")
    assert ids(ask(w, query_vector=[1.0, 0.0])) == [1, 4, 3, 2]
    assert [i.name for i in w.vector_search_indexes.list_indexes("std")] == ["vec.s.idx"]
    with pytest.raises(DatabricksError, match="has indexes"):
        w.vector_search_endpoints.delete_endpoint("std")
    with pytest.raises(BadRequest, match="Change its source table"):
        w.vector_search_indexes.upsert_data_vector_index("vec.s.idx", "[]")

    w.vector_search_indexes.delete_index("vec.s.idx")
    with pytest.raises(NotFound):
        w.vector_search_indexes.get_index("vec.s.idx")
    assert [t.name for t in w.tables.list("vec", "s")] == ["docs"]


@pytest.mark.workflow
def test_a_continuous_index_has_new_rows_without_a_sync(w, docs, sql):
    delta_index(w, pipeline=vs.PipelineType.CONTINUOUS)
    sql("DELETE FROM vec.s.docs WHERE id = 1")
    assert ids(ask(w, query_vector=[1.0, 0.0])) == [3, 2]
    with pytest.raises(BadRequest, match="CONTINUOUS"):
        w.vector_search_indexes.sync_index("vec.s.idx")


@pytest.mark.workflow
def test_chosen_columns(w, docs):
    vector = [vs.EmbeddingVectorColumn(name="emb", embedding_dimension=2)]
    delta_index(w, embedding_vector_columns=vector, columns_to_sync=["kind"])
    assert ask(w, columns=["id", "kind"], query_vector=[1.0, 0.0]).result.row_count == 3
    with pytest.raises(BadRequest, match="no column 'body'"):
        ask(w, columns=["body"], query_vector=[1.0, 0.0])


@pytest.mark.workflow
@pytest.mark.parametrize(
    "filters, expected",
    [
        ({"id": 2}, [2]),
        ({"id": [1, 2]}, [1, 2]),
        ({"id NOT": 2}, [1, 3]),
        ({"id NOT": [1, 2]}, [3]),
        ({"price <": 9}, [1]),
        ({"price >=": 9, "kind": "fruit"}, [2]),
        ({"day >": "2024-06-01"}, [3, 2]),
        ({"kind OR id": ["car", 1]}, [1, 3]),
        # LIKE compares whole words.
        ({"body LIKE": "apple"}, [1]),
        ({"body NOT LIKE": "apple"}, [3, 2]),
        ({"kind": "it's"}, []),
    ],
)
def test_filters_of_a_standard_endpoint(w, docs, filters, expected):
    delta_index(w)
    assert ids(ask(w, query_vector=[1.0, 0.0], filters_json=json.dumps(filters))) == expected


@pytest.mark.workflow
@pytest.mark.parametrize(
    "filters, expected",
    [
        ("id = 2", [2]),
        ("id IN (1, 2) AND kind = 'fruit'", [1, 2]),
        ('kind != "fruit" OR id = 1', [1, 3]),
        ("body LIKE '%apple'", [2]),
        ("day > TO_TIMESTAMP('2024-06-01')", [3, 2]),
        ("NOT (price BETWEEN 1 AND 10)", [3]),
    ],
)
def test_filters_of_a_storage_optimized_endpoint(client, w, docs, filters, expected):
    delta_index(w, endpoint="big")
    body = {"columns": ["id"], "query_vector": [1.0, 0.0], "filter_string": filters}
    answer = client.post(f"{API}/indexes/vec.s.idx/query", json=body).json()
    assert [row[0] for row in answer["result"]["data_array"]] == expected


@pytest.mark.error
def test_wrong_filters(client, w, docs):
    delta_index(w)
    delta_index(w, "vec.s.other", "big")

    def message(index, **body):
        body |= {"columns": ["id"], "query_vector": [1.0, 0.0]}
        response = client.post(f"{API}/indexes/{index}/query", json=body)
        assert response.status_code == 400
        return response.json()["message"]

    assert "no column 'nope'" in message("vec.s.idx", filters_json='{"nope": 1}')
    assert "one value for each" in message("vec.s.idx", filters_json='{"id OR kind": [1]}')
    assert "JSON object" in message("vec.s.idx", filters_json="[1]")
    assert "needs a filter in the form of a JSON object" in message("vec.s.idx", filter_string="id = 1")
    assert "in the form of SQL" in message("vec.s.other", filters_json='{"id": 1}')
    assert "A filter cannot have" in message("vec.s.other", filter_string="id IN (SELECT 1)")
    assert "not a SQL condition" in message("vec.s.other", filter_string="id =")


@pytest.mark.workflow
def test_keyword_and_hybrid_search(w, docs):
    delta_index(w)
    found = ask(w, query_type="FULL_TEXT", query_text="Red car!")
    assert ids(found) == [3, 1]
    assert ids(ask(w, query_type="FULL_TEXT", query_text="car", query_columns=["kind"])) == [3]
    assert ids(ask(w, query_type="FULL_TEXT", query_text="nothing")) == []
    both = ask(w, query_type="HYBRID", query_text="car", query_vector=[0.8, 0.6])
    # The first row of both lists has the score 1.
    assert both.result.data_array[0] == [3.0, 1.0]
    assert len(ids(both)) == 3
    sorted_by = ask(w, query_type="FULL_TEXT", query_text="red", sort_columns=["price ASC"])
    assert ids(sorted_by) == [1, 3]
    facets = ["kind", "price BUCKETS [[0, 10], [11, 200]]"]
    counted = ask(w, query_type="FULL_TEXT", query_text="red", facets=facets, num_results=1)
    assert counted.facet_result.facet_array == [
        ["kind", "car", "1"],
        ["kind", "fruit", "1"],
        ["price", "[0, 10]", "1"],
        ["price", "[11, 200]", "1"],
    ]


@pytest.mark.workflow
def test_a_full_text_index(w, docs):
    w.vector_search_indexes.create_index(
        "vec.s.words",
        "big",
        "id",
        vs.VectorIndexType.DELTA_SYNC,
        index_subtype=vs.IndexSubtype.FULL_TEXT,
        delta_sync_index_spec=vs.DeltaSyncVectorIndexSpecRequest(source_table=docs),
    )
    assert ids(ask(w, "vec.s.words", query_text="pineapple")) == [2]
    with pytest.raises(BadRequest, match="no vectors"):
        ask(w, "vec.s.words", query_text="pineapple", query_type="ANN")


@pytest.mark.error
@pytest.mark.parametrize(
    "query, message",
    [
        ({"query_vector": [1.0]}, "has 1 values, and the index has 2"),
        ({}, "needs query_vector"),
        ({"query_text": "a"}, "no embedding model"),
        ({"query_vector": [1.0, 0.0], "query_type": "HYBRID"}, "needs query_text"),
        ({"query_vector": [1.0, 0.0], "query_type": "X"}, "is not ANN, HYBRID or FULL_TEXT"),
        ({"query_vector": [1.0, 0.0], "num_results": 10_001}, "between 1 and 10000"),
        ({"query_vector": [1.0, 0.0], "query_text": "a", "query_type": "HYBRID", "num_results": 201}, "1 and 200"),
        ({"query_vector": [1.0, 0.0], "sort_columns": ["id; DROP"]}, "not a sort clause"),
        ({"query_vector": [1.0, 0.0], "facets": ["id TOP 0"]}, "not a facet"),
        ({"query_text": "a", "query_type": "FULL_TEXT", "query_columns": ["id"]}, "not a text column"),
    ],
)
def test_wrong_queries(w, docs, query, message):
    delta_index(w)
    with pytest.raises(BadRequest, match=message):
        ask(w, **query)


@pytest.mark.workflow
def test_a_direct_access_index(w, docs, client):
    index = direct_index(w)
    assert index.status.detailed_state == vs.IndexStatus.ONLINE_DIRECT_ACCESS
    rows = [{"id": str(n), "text": f"row {n}", "n": n, "emb": [n, 0]} for n in range(5)]
    done = w.vector_search_indexes.upsert_data_vector_index("vec.s.direct", json.dumps(rows))
    assert (done.status, done.result.success_row_count) == (vs.UpsertDataStatus.SUCCESS, 5)

    # One wrong row does not stop the others. The same key replaces the row.
    rows = [{"id": "1", "text": "changed", "emb": [9, 9]}, {"id": "9", "emb": [1]}, {"text": "no key", "emb": [1, 1]}]
    done = w.vector_search_indexes.upsert_data_vector_index("vec.s.direct", json.dumps(rows))
    assert done.status == vs.UpsertDataStatus.PARTIAL_SUCCESS
    assert done.result.failed_primary_keys == ["9", "None"]
    found = ask(w, "vec.s.direct", ["id", "text", "n"], query_vector=[9.0, 9.0], num_results=1)
    assert found.result.data_array == [["1", "changed", None, 1.0]]

    page = w.vector_search_indexes.scan_index("vec.s.direct", num_results=2)
    assert [row.fields[0].value.string_value for row in page.data] == ["0", "1"]
    page = w.vector_search_indexes.scan_index("vec.s.direct", num_results=2, last_primary_key=page.last_primary_key)
    assert [row.fields[0].value.string_value for row in page.data] == ["2", "3"]
    assert page.data[0].fields[2].value.number_value == 2
    assert len(page.data[0].fields[3].value.list_value.values) == 2

    gone = w.vector_search_indexes.delete_data_vector_index("vec.s.direct", ["0", "1", "no"])
    assert gone.result.success_row_count == 2
    # The Python client sends the keys in the body.
    client.request("DELETE", f"{API}/indexes/vec.s.direct/delete-data", json={"primary_keys": ["2"]})
    assert w.vector_search_indexes.get_index("vec.s.direct").status.indexed_row_count == 2
    with pytest.raises(BadRequest, match="no column 'x'"):
        w.vector_search_indexes.upsert_data_vector_index("vec.s.direct", '[{"id": "1", "emb": [1, 1], "x": 1}]')
    with pytest.raises(BadRequest, match="JSON list"):
        w.vector_search_indexes.upsert_data_vector_index("vec.s.direct", "{}")


@pytest.mark.workflow
def test_more_results_than_one_page(w, docs):
    direct_index(w)
    rows = [{"id": f"{n:04}", "emb": [n, 0]} for n in range(1500)]
    w.vector_search_indexes.upsert_data_vector_index("vec.s.direct", json.dumps(rows))
    first = ask(w, "vec.s.direct", query_vector=[0.0, 0.0], num_results=1200)
    assert first.result.row_count == 1000
    rest = w.vector_search_indexes.query_next_page("vec.s.direct", page_token=first.next_page_token)
    assert (rest.result.row_count, rest.next_page_token) == (200, None)
    assert rest.result.data_array[0][0] == "1000"
    with pytest.raises(BadRequest, match="page_token"):
        w.vector_search_indexes.query_next_page("vec.s.direct", page_token=first.next_page_token)


@pytest.mark.error
def test_wrong_indexes(w, docs, sql):
    def refused(message, error=BadRequest, **changes):
        spec = {"source_table": docs, "embedding_vector_columns": [{"name": "emb", "embedding_dimension": 2}]}
        body = {"name": "vec.s.i", "endpoint_name": "std", "primary_key": "id", "index_type": "DELTA_SYNC"}
        body |= {"delta_sync_index_spec": spec | changes.pop("spec", {})} | changes
        with pytest.raises(error, match=message):
            w.api_client.do("POST", f"{API}/indexes", body=body)

    refused("not the name of an index", name="i")
    refused("does not exist", NotFound, name="vec.no.i")
    refused("does not exist", NotFound, endpoint_name="no")
    refused("already exists", ResourceAlreadyExists, name=docs)
    refused("primary_key is required", primary_key=None)
    refused("is not DELTA_SYNC or DIRECT_ACCESS", index_type="X")
    refused("is not HYBRID or FULL_TEXT", index_subtype="VECTOR")
    refused("source_table is required", spec={"source_table": None})
    refused("is not TRIGGERED or CONTINUOUS", spec={"pipeline_type": "X"})
    refused("only TRIGGERED", endpoint_name="big", spec={"pipeline_type": "CONTINUOUS"})
    refused("Give one", spec={"embedding_vector_columns": []})
    refused("an embedding_dimension", spec={"embedding_vector_columns": [{"name": "emb"}]})
    refused("has no embedding columns", index_subtype="FULL_TEXT")
    vector = {"embedding_vector_columns": [{"name": "emb", "embedding_dimension": 2}]}
    direct = {"index_type": "DIRECT_ACCESS"}
    refused("Only a STANDARD", endpoint_name="big", **direct)
    refused("needs one embedding_vector_columns", **direct)
    refused("with the type array<float>", direct_access_index_spec=vector | {"schema_json": '{"id": "int"}'}, **direct)
    refused("is not supported", direct_access_index_spec=vector | {"schema_json": '{"id": "map<int,int>"}'}, **direct)
    refused("JSON object with the type", direct_access_index_spec=vector | {"schema_json": "x"}, **direct)
    assert [e.num_indexes for e in w.vector_search_endpoints.list_endpoints()] == [0, 0]


@pytest.mark.error
def test_a_copy_that_fails(w, docs, sql):
    """The index keeps its old rows and says what is wrong."""
    wrong = delta_index(
        w, "vec.s.bad", embedding_vector_columns=[vs.EmbeddingVectorColumn(name="emb", embedding_dimension=3)]
    )
    assert wrong.status.detailed_state == vs.IndexStatus.OFFLINE_FAILED and not wrong.status.ready
    with pytest.raises(DatabricksError, match="is not ready"):
        ask(w, "vec.s.bad", query_vector=[1.0, 0.0, 0.0])
    delta_index(w)
    sql("INSERT INTO vec.s.docs VALUES (1, 'again', 'car', 1.0, DATE '2026-02-01', [1.0, 0.0])")
    w.vector_search_indexes.sync_index("vec.s.idx")
    status = w.vector_search_indexes.get_index("vec.s.idx").status
    assert status.detailed_state == vs.IndexStatus.ONLINE_PIPELINE_FAILED and status.ready
    assert "more than once" in status.failed_status.error_message
    assert ask(w, query_vector=[1.0, 0.0]).result.row_count == 3


@pytest.mark.error
def test_a_stopped_endpoint(client, w, docs):
    delta_index(w)
    assert client.post(f"{API}/endpoints/std/stop").json()["endpoint_status"]["state"] == "STOPPED"
    assert w.vector_search_indexes.get_index("vec.s.idx").status.detailed_state == vs.IndexStatus.OFFLINE
    with pytest.raises(DatabricksError, match="is stopped"):
        ask(w, query_vector=[1.0, 0.0])
    client.post(f"{API}/endpoints/std/start")
    assert ask(w, query_vector=[1.0, 0.0]).result.row_count == 3


@pytest.mark.workflow
def test_a_deleted_table_schema_or_catalog_removes_the_index(w, docs):
    delta_index(w)
    w.tables.delete("vec.s.idx")
    assert list(w.vector_search_indexes.list_indexes("std")) == []
    delta_index(w)
    w.catalogs.delete("vec", force=True)
    assert list(w.vector_search_indexes.list_indexes("std")) == []
    w.vector_search_endpoints.delete_endpoint("std")


@pytest.mark.error
def test_managed_embeddings_need_a_model_server(w, docs):
    source = vs.EmbeddingSourceColumn(name="body", embedding_model_endpoint_name="databricks-gte-large-en")
    index = delta_index(w, embedding_source_columns=[source])
    assert index.status.detailed_state == vs.IndexStatus.OFFLINE_FAILED
    assert "MINILAKE_AI_URL" in index.status.message


@pytest.mark.workflow
def test_managed_embeddings(monkeypatch, tmp_path):
    """The texts go to the model server of the user. A text that did not change is not sent again."""
    from fastapi.testclient import TestClient

    from minilake.app import create_app
    from minilake.config import settings

    asked = []

    class Model(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            asked.append((self.path, body["model"], sorted(body["input"])))
            vectors = [[float(text.count("red")), float(len(text))] for text in body["input"]]
            data = [{"index": n, "embedding": vector} for n, vector in enumerate(vectors)]
            answer = json.dumps({"data": data[::-1]}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(answer)))
            self.end_headers()
            self.wfile.write(answer)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(settings, "ai_url", f"http://127.0.0.1:{server.server_port}/v1")
    monkeypatch.setattr(settings, "data_dir", tmp_path)
    try:
        with TestClient(create_app()) as client:

            def post(path, body):
                response = client.post(path, json=body)
                assert response.status_code == 200, response.text
                return response.json()

            def sql(statement):
                done = post("/api/2.0/sql/statements", {"statement": statement, "warehouse_id": warehouse})
                assert done["status"]["state"] == "SUCCEEDED", done

            warehouse = post("/api/2.0/sql/warehouses", {"name": "x"})["id"]
            post("/api/2.1/unity-catalog/catalogs", {"name": "emb"})
            post("/api/2.1/unity-catalog/schemas", {"name": "s", "catalog_name": "emb"})
            sql("CREATE TABLE emb.s.t AS SELECT 1 AS id, 'red' AS body UNION ALL SELECT 2, 'blue sky'")
            post(f"{API}/endpoints", {"name": "e", "endpoint_type": "STANDARD"})
            source = {"name": "body", "embedding_model_endpoint_name": "m1", "model_endpoint_name_for_query": "m2"}
            spec = {"source_table": "emb.s.t", "pipeline_type": "TRIGGERED", "embedding_source_columns": [source]}
            body = {"name": "emb.s.i", "primary_key": "id", "index_type": "DELTA_SYNC", "delta_sync_index_spec": spec}
            assert post(f"{API}/endpoints/e/indexes", body)["status"]["ready"]
            sql("INSERT INTO emb.s.t VALUES (3, 'red red')")
            post(f"{API}/indexes/emb.s.i/sync", {})
            found = post(f"{API}/indexes/emb.s.i/query", {"columns": ["id"], "query_text": "red", "num_results": 1})
            assert found["result"]["data_array"] == [[1.0, 1.0]]
            client.delete("/api/2.1/unity-catalog/catalogs/emb?force=true")
    finally:
        server.shutdown()
    assert asked == [
        ("/v1/embeddings", "m1", ["blue sky", "red"]),
        ("/v1/embeddings", "m1", ["red red"]),
        ("/v1/embeddings", "m2", ["red"]),
    ]


@pytest.mark.workflow
def test_fields_of_a_struct_and_a_map():
    found = vector_filter.from_json({"profile.age": 18, "attrs['it'] <": 9}, ["profile", "attrs"])
    assert found == """coalesce("profile"['age'] = 18, FALSE) AND coalesce("attrs"['it'] < 9, FALSE)"""
    assert '"profile"."age" = 18' in vector_filter.from_sql("profile.age = 18 AND attrs['v'] = 9", ["profile", "attrs"])
    with pytest.raises(ValueError, match="is not a column"):
        vector_filter.from_json({"a b": 1}, ["a"])


@pytest.mark.workflow
def test_scores_of_keyword_search():
    documents = [(1, "red red car"), (2, "red car with many other words in it"), (3, "boat")]
    found = text_search.bm25("RED", documents)
    assert [key for key, _ in found] == [1, 2]
    assert found[0][1] > found[1][1] > 0
    fused = dict(text_search.fuse([("a", 9.0), ("b", 1.0)], [("a", 0.5)]))
    assert fused["a"] == 1.0 and fused["b"] == pytest.approx(61 / 2 / 62)
