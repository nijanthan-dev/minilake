"""Visualizations of a saved query, through the real SDK."""

import json

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import sql


@pytest.fixture
def warehouse_id(workspace_client: WorkspaceClient):
    created = workspace_client.warehouses.create(name="visualizations", cluster_size="Small").id
    yield created
    workspace_client.warehouses.delete(created)


@pytest.mark.crud
def test_visualizations_of_a_query(workspace_client, warehouse_id):
    query = workspace_client.queries.create(
        query=sql.CreateQueryRequestQuery(display_name="q", warehouse_id=warehouse_id, query_text="SELECT 1")
    )
    api = workspace_client.query_visualizations
    made = api.create(
        visualization=sql.CreateVisualizationRequestVisualization(
            query_id=query.id, display_name="bars", type="CHART", serialized_options=json.dumps({"a": 1})
        )
    )
    changed = api.update(
        made.id, "display_name", visualization=sql.UpdateVisualizationRequestVisualization(display_name="lines")
    )
    assert (changed.display_name, json.loads(changed.serialized_options)) == ("lines", {"a": 1})
    assert [v.id for v in workspace_client.queries.list_visualizations(query.id)] == [made.id]
    api.delete(made.id)
    assert list(workspace_client.queries.list_visualizations(query.id)) == []
