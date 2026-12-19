"""Registered models, versions and aliases, through the real SDK."""

from pathlib import Path

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound, ResourceConflict


@pytest.fixture
def model(workspace_client: WorkspaceClient) -> str:
    workspace_client.catalogs.create(name="ml")
    workspace_client.schemas.create(name="prod", catalog_name="ml")
    made = workspace_client.registered_models.create(catalog_name="ml", schema_name="prod", name="churn", comment="a")
    return made.full_name


def add_version(client: WorkspaceClient, **fields) -> dict:
    """The route of open source Unity Catalog: the SDK leaves this step to MLflow."""
    body = {"catalog_name": "ml", "schema_name": "prod", "model_name": "churn", **fields}
    return client.api_client.do("POST", "/api/2.1/unity-catalog/models/versions", body=body)


@pytest.mark.workflow
def test_versions_and_aliases(workspace_client: WorkspaceClient, model: str):
    first, second = add_version(workspace_client, comment="one"), add_version(workspace_client, source="runs:/x/model")
    assert (first["version"], second["version"]) == (1, 2)
    workspace_client.registered_models.set_alias(model, "champion", 2)
    assert workspace_client.model_versions.get_by_alias(model, "champion").version == 2
    assert [a.alias_name for a in workspace_client.registered_models.get(model).aliases] == ["champion"]
    with pytest.raises(ResourceConflict, match="champion"):
        workspace_client.model_versions.delete(model, 2)
    workspace_client.registered_models.delete_alias(model, "champion")
    workspace_client.model_versions.delete(model, 2)
    assert workspace_client.model_versions.update(model, 1, comment="new").comment == "new"
    assert [v.version for v in workspace_client.model_versions.list(model)] == [1]
    assert add_version(workspace_client)["version"] == 3, "a number is never used again"


@pytest.mark.crud
def test_rename_keeps_versions(workspace_client: WorkspaceClient, model: str):
    folder = Path(add_version(workspace_client)["storage_location"])
    assert folder.name == "1"
    assert workspace_client.registered_models.update(model, new_name="churn2").full_name == "ml.prod.churn2"
    assert workspace_client.model_versions.get("ml.prod.churn2", 1).model_name == "churn2"
    with pytest.raises(NotFound):
        workspace_client.registered_models.get(model)


@pytest.mark.workflow
def test_deleted_schema_takes_its_models(workspace_client: WorkspaceClient, model: str):
    add_version(workspace_client)
    assert len(list(workspace_client.registered_models.list(catalog_name="ml", schema_name="prod"))) == 1
    workspace_client.schemas.delete("ml.prod", force=True)
    assert not list(workspace_client.registered_models.list())


@pytest.mark.error
def test_model_errors(workspace_client: WorkspaceClient, model: str):
    with pytest.raises(NotFound):
        workspace_client.registered_models.create(catalog_name="ml", schema_name="no_such", name="m")
    with pytest.raises(NotFound):
        workspace_client.registered_models.set_alias(model, "champion", 9)
    add_version(workspace_client)
    with pytest.raises(BadRequest, match="reserved"):
        workspace_client.registered_models.set_alias(model, "latest", 1)
