"""AI Search, the newer form of the Vector Search API: its names, its paging and its fields."""

import json

import httpx
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import InvalidParameterValue, NotFound
from databricks.sdk.service import aisearch as ais
from databricks.sdk.service import vectorsearch as vs
from google.protobuf.timestamp_pb2 import Timestamp

HOME = "workspaces/1"


@pytest.fixture
def w(minilake_server):
    return WorkspaceClient(host=minilake_server, token="x")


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


@pytest.mark.crud
def test_ai_search_endpoints(w, docs):
    api = w.ai_search
    made = api.create_endpoint(HOME, ais.Endpoint(ais.EndpointType.STANDARD, target_qps=5), endpoint_id="new")
    assert (made.name, made.index_count, made.scaling_info.requested_target_qps) == (f"{HOME}/endpoints/new", 0, 5)
    assert {e.name.rsplit("/", 1)[1] for e in api.list_endpoints(HOME, page_size=1)} == {"std", "big", "new"}
    tags = ais.Endpoint(ais.EndpointType.STANDARD, custom_tags=[ais.CustomTag("a", "b")], budget_policy_id="p")
    changed = api.update_endpoint(made.name, tags, FieldMask(["custom_tags", "budget_policy_id"]))
    assert (changed.custom_tags, changed.effective_budget_policy_id) == ([ais.CustomTag("a", "b")], "p")
    assert changed.scaling_info.requested_target_qps == 5
    assert api.update_endpoint(made.name, tags, FieldMask(["target_qps"])).scaling_info is None
    with pytest.raises(InvalidParameterValue, match="cannot change"):
        api.update_endpoint(made.name, tags, FieldMask(["creator"]))
    assert w.vector_search_endpoints.get_endpoint("new").name == "new"
    metrics = api.metrics_endpoint(made.name, Timestamp(seconds=1), [ais.EndpointMetric("qps")])
    assert list(metrics) == []
    api.delete_endpoint(made.name)
    with pytest.raises(NotFound):
        api.get_endpoint(made.name)


@pytest.mark.workflow
def test_ai_search_delta_sync_index(w, sql, docs):
    api, parent = w.ai_search, f"{HOME}/endpoints/big"
    columns = [ais.EmbeddingVectorColumn(name="emb", embedding_dimension=2)]
    spec = ais.DeltaSyncIndexSpec(ais.PipelineType.TRIGGERED, source_table=docs, embedding_vector_columns=columns)
    index = ais.Index("id", ais.IndexType.DELTA_SYNC, delta_sync_index_spec=spec)
    made = api.create_index(parent, index, index_id="vec.s.ai")
    assert made.name == f"{parent}/indexes/vec.s.ai"
    assert (made.status.ready, made.status.indexed_row_count, made.endpoint) == (True, 3, "big")
    assert [one.name for one in api.list_indexes(parent)] == [made.name]
    found = api.query_index(made.name, ["id"], query_vector=[1, 0], max_results=2, filters_json='{"kind": "fruit"}')
    assert [row[0] for row in found.result.data_array] == [1.0, 2.0]
    assert [column.name for column in found.manifest.columns] == ["id", "score"]
    faceted = api.query_index(made.name, ["id"], query_vector=[1, 0], facets=["kind"])
    assert faceted.facet_result.facet_array == [["kind", "fruit", "2"], ["kind", "car", "1"]]
    sql(f"INSERT INTO {docs} SELECT 4, 'new', 'car', 1.0, DATE '2026-01-01', [1.0, 1.0]")
    api.sync_index(made.name)
    assert api.get_index(made.name).status.indexed_row_count == 4
    first = api.scan_index(made.name, page_size=3)
    rest = api.scan_index(made.name, page_size=3, page_token=first.next_page_token)
    assert [row["id"] for row in first.data + rest.data] == [1, 2, 3, 4]
    assert not rest.next_page_token
    with pytest.raises(NotFound, match="on the endpoint 'std'"):
        api.get_index(f"{HOME}/endpoints/std/indexes/vec.s.ai")
    api.delete_index(made.name)
    assert list(api.list_indexes(parent)) == []


@pytest.mark.workflow
def test_ai_search_direct_access_index(w, docs):
    api, parent = w.ai_search, f"{HOME}/endpoints/std"
    columns = [ais.EmbeddingVectorColumn(name="v", embedding_dimension=2)]
    schema = json.dumps({"id": "string", "v": "array<float>"})
    spec = ais.DirectAccessIndexSpec(embedding_vector_columns=columns, schema_json=schema)
    index = ais.Index("id", ais.IndexType.DIRECT_ACCESS, direct_access_index_spec=spec)
    name = api.create_index(parent, index, index_id="vec.s.rows").name
    written = api.upsert_data(name, json.dumps([{"id": "a", "v": [1, 0]}, {"id": "b", "v": [0, 1]}, {"id": "c"}]))
    assert written.status is ais.DataModificationStatus.PARTIAL_SUCCESS
    assert written.result.failed_primary_keys == ["c"]
    assert api.remove_data(name, ["a"]).result.success_row_count == 1
    assert [row["id"] for row in api.scan_index(name).data] == ["b"]


@pytest.mark.workflow
def test_ai_search_names_the_embedding_model_in_its_own_way(minilake_server, docs):
    source = {"name": "body", "embedding_model_endpoint": "none"}
    spec = {"source_table": docs, "pipeline_type": "TRIGGERED", "embedding_source_columns": [source]}
    body = {"primary_key": "id", "index_type": "DELTA_SYNC", "delta_sync_index_spec": spec}
    url = f"/api/2.0/ai-search/{HOME}/endpoints/std/indexes"
    made = httpx.post(minilake_server + url, params={"index_id": "vec.s.text"}, json=body).json()
    assert made["delta_sync_index_spec"]["embedding_source_columns"] == [source]
    assert made["status"]["detailed_state"] == "OFFLINE_FAILED"
    old = httpx.get(f"{minilake_server}/api/2.0/vector-search/indexes/vec.s.text").json()["delta_sync_index_spec"][
        "embedding_source_columns"
    ]
    assert old == [{"name": "body", "embedding_model_endpoint_name": "none"}]
