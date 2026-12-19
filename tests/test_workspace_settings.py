"""The settings of the workspace, through the real SDK."""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, ResourceConflict
from databricks.sdk.service import settings, settingsv2


@pytest.mark.workflow
def test_a_setting_needs_its_current_etag(workspace_client: WorkspaceClient):
    api = workspace_client.settings.restrict_workspace_admins
    first = api.get()
    assert first.restrict_workspace_admins.status.value == "ALLOW_ALL"
    strict = settings.RestrictWorkspaceAdminsMessage(
        status=settings.RestrictWorkspaceAdminsMessageStatus.RESTRICT_TOKENS_AND_JOB_RUN_AS
    )
    wanted = settings.RestrictWorkspaceAdminsSetting(strict, etag=first.etag)
    changed = api.update(True, wanted, "restrict_workspace_admins.status")
    assert changed.restrict_workspace_admins.status == strict.status and changed.etag != first.etag
    with pytest.raises(ResourceConflict):
        api.update(True, wanted, "restrict_workspace_admins.status")
    api.delete(etag=changed.etag)
    assert api.get().restrict_workspace_admins.status.value == "ALLOW_ALL"


@pytest.mark.crud
def test_the_default_namespace_is_not_set_at_first(workspace_client: WorkspaceClient):
    api = workspace_client.settings.default_namespace
    with pytest.raises(NotFound):
        api.get()
    wanted = settings.DefaultNamespaceSetting(settings.StringMessage("main"))
    with pytest.raises(ResourceConflict) as conflict:
        api.update(True, wanted, "namespace.value")
    wanted.etag = conflict.value.get_error_info()[0].metadata["etag"]
    assert api.update(True, wanted, "namespace.value").namespace.value == "main"
    assert api.get().namespace.value == "main"


@pytest.mark.crud
def test_notebook_settings_have_no_etag(workspace_client: WorkspaceClient):
    api = workspace_client.settings.enable_export_notebook
    wanted = settings.EnableExportNotebook(boolean_val=settings.BooleanMessage(False))
    assert api.patch_enable_export_notebook(True, wanted, "boolean_val").boolean_val.value is False
    assert api.get_enable_export_notebook().boolean_val.value is False


@pytest.mark.crud
def test_named_setting(workspace_client: WorkspaceClient):
    api = workspace_client.workspace_settings_v2
    with pytest.raises(NotFound):
        api.get_public_workspace_setting("llm")
    setting = settingsv2.Setting(name="llm", boolean_val=settingsv2.BooleanMessage(True))
    assert api.patch_public_workspace_setting("llm", setting).effective_boolean_val.value is True
    assert [s.name for s in api.list_workspace_settings_metadata()] == ["llm"]
