"""The model registry of a workspace, which is older than the models of Unity Catalog."""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import InvalidParameterValue, NotFound, ResourceAlreadyExists
from databricks.sdk.service import ml


@pytest.fixture
def versions(workspace_client: WorkspaceClient) -> list:
    api = workspace_client.model_registry
    api.create_model("churn", description="d", tags=[ml.ModelTag("team", "a")])
    return [api.create_model_version("churn", source=f"dbfs:/m/{i}").model_version.version for i in (1, 2, 3)]


@pytest.mark.workflow
def test_models(workspace_client: WorkspaceClient, versions: list):
    api = workspace_client.model_registry
    api.create_model("other")
    model = api.get_model("churn").registered_model_databricks
    assert (model.name, model.description) == ("churn", "d")
    assert [v.version for v in model.latest_versions] == ["3"]
    with pytest.raises(ResourceAlreadyExists):
        api.create_model("churn")
    assert [m.name for m in api.list_models()] == ["churn", "other"]
    assert [m.name for m in api.search_models(filter="name LIKE 'ch%'")] == ["churn"]
    assert [m.name for m in api.search_models(filter="tags.team = 'a'")] == ["churn"]
    api.update_model("churn", description="new")
    api.set_model_tag("churn", "x", "1")
    api.delete_model_tag("churn", "team")
    renamed = api.rename_model("churn", new_name="left").registered_model
    assert renamed.description == "new" and [t.key for t in renamed.tags] == ["x"]
    assert api.get_model_version("left", "2").model_version.source == "dbfs:/m/2"
    with pytest.raises(NotFound):
        api.get_model("churn")
    api.delete_model("left")
    assert list(api.search_model_versions()) == []


@pytest.mark.workflow
def test_versions_and_stages(workspace_client: WorkspaceClient, versions: list):
    api = workspace_client.model_registry
    assert versions == ["1", "2", "3"]
    api.transition_stage("churn", "1", "Production", archive_existing_versions=False)
    moved = api.transition_stage("churn", "2", "production", archive_existing_versions=True)
    assert moved.model_version_databricks.current_stage == "Production"
    assert api.get_model_version("churn", "1").model_version.current_stage == "Archived"
    assert [v.version for v in api.get_latest_versions("churn", stages=["Production"])] == ["2"]
    api.update_model_version("churn", "2", description="good")
    api.set_model_version_tag("churn", "2", "a", "b")
    version = api.get_model_version("churn", "2").model_version
    assert version.description == "good" and version.tags[0].value == "b"
    api.delete_model_version_tag("churn", "2", "a")
    assert api.get_model_version_download_uri("churn", "2").artifact_uri == "dbfs:/m/2"
    found = api.search_model_versions(filter="name = 'churn'", order_by=["version_number ASC"])
    assert [v.version for v in found] == ["1", "2", "3"]

    with pytest.raises(InvalidParameterValue, match="Production"):
        api.delete_model_version("churn", "2")
    with pytest.raises(InvalidParameterValue, match="active stage"):
        api.delete_model("churn")
    with pytest.raises(InvalidParameterValue, match="Invalid Model Version stage"):
        api.transition_stage("churn", "2", "Live", archive_existing_versions=False)
    with pytest.raises(InvalidParameterValue, match="only for the stages"):
        api.transition_stage("churn", "2", "None", archive_existing_versions=True)
    # A deleted number never comes back.
    api.delete_model_version("churn", "3")
    assert api.create_model_version("churn", source="dbfs:/m/4").model_version.version == "4"


@pytest.mark.workflow
def test_transition_requests_and_comments(workspace_client: WorkspaceClient, versions: list):
    api = workspace_client.model_registry
    api.create_transition_request("churn", "1", "Staging", comment="please")
    with pytest.raises(ResourceAlreadyExists):
        api.create_transition_request("churn", "1", "Staging")
    assert [r.to_stage for r in api.list_transition_requests("churn", "1")] == ["Staging"]
    activity = api.approve_transition_request("churn", "1", "Staging", archive_existing_versions=False).activity
    assert (activity.from_stage, activity.to_stage) == ("None", "Staging")
    assert api.get_model_version("churn", "1").model_version.current_stage == "Staging"
    for close in (api.reject_transition_request, None):
        api.create_transition_request("churn", "1", "Production")
        if close:
            close("churn", "1", "Production")
        else:
            api.delete_transition_request("churn", "1", "Production", creator="x")
        assert list(api.list_transition_requests("churn", "1")) == []
    with pytest.raises(NotFound):
        api.reject_transition_request("churn", "1", "Production")

    comment = api.create_comment("churn", "1", "nice").comment
    assert api.update_comment(comment.id, "very nice").comment.comment == "very nice"
    api.delete_comment(comment.id)
    with pytest.raises(NotFound):
        api.update_comment(comment.id, "x")


@pytest.mark.crud
def test_webhooks_are_records(workspace_client: WorkspaceClient, versions: list):
    api = workspace_client.model_registry
    event = ml.RegistryWebhookEvent.MODEL_VERSION_CREATED
    url = ml.HttpUrlSpec("https://example.com/hook", authorization="Bearer synthetic", secret="synthetic")
    hook = api.create_webhook([event], model_name="churn", http_url_spec=url).webhook
    assert hook.http_url_spec.url == "https://example.com/hook"
    assert "synthetic" not in str(hook.as_dict())
    assert [w.id for w in api.list_webhooks(model_name="churn", events=[event])] == [hook.id]
    assert list(api.list_webhooks(events=[ml.RegistryWebhookEvent.COMMENT_CREATED])) == []
    api.update_webhook(hook.id, status=ml.RegistryWebhookStatus.DISABLED)
    assert next(iter(api.list_webhooks())).status == ml.RegistryWebhookStatus.DISABLED
    assert "no request" in api.test_registry_webhook(hook.id).body
    api.delete_webhook(hook.id)
    with pytest.raises(InvalidParameterValue, match="one of"):
        api.create_webhook([event])
