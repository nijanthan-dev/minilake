"""Policies for serverless compute, through the real SDK."""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import BadRequest, NotFound, ResourceAlreadyExists
from databricks.sdk.service.compute import ComputePolicy


@pytest.mark.crud
def test_compute_policy(workspace_client: WorkspaceClient):
    api = workspace_client.serverless_compute_service
    made = api.create_compute_policy(ComputePolicy(display_name="small", tags={"team": "data"}))
    key = made.compute_policy_id
    changed = api.update_compute_policy(key, ComputePolicy(display_name="tiny", tags={}), FieldMask(["display_name"]))
    assert (changed.compute_policy_id, changed.display_name, changed.tags) == (key, "tiny", {"team": "data"})
    assert [p.compute_policy_id for p in api.list_compute_policies()] == [key]
    assert not list(api.list())
    api.delete_compute_policy(key)
    with pytest.raises(NotFound):
        api.get_compute_policy(key)


@pytest.mark.error
def test_compute_policy_errors(workspace_client: WorkspaceClient):
    api = workspace_client.serverless_compute_service
    with pytest.raises(BadRequest):
        api.create_compute_policy(ComputePolicy())
    api.create_compute_policy(ComputePolicy(display_name="one"))
    with pytest.raises(ResourceAlreadyExists):
        api.create_compute_policy(ComputePolicy(display_name="one"))
