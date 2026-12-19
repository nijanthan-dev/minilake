"""The newer identity API of a workspace (`w.workspace_iam_v2`), through the real SDK."""

import pytest
from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import NotFound
from databricks.sdk.service import iamv2


@pytest.mark.crud
def test_workspace_identity_is_the_workspace_directory(workspace_client):
    api = workspace_client.workspace_iam_v2
    group = api.create_group_proxy(iamv2.Group(group_name="data-team"))
    group_id = group.name.removeprefix("groups/")
    assert workspace_client.groups.get(group_id).display_name == "data-team"

    user = workspace_client.users.create(user_name="ada@example.com")
    assert api.get_user_proxy(f"users/{user.id}").username == "ada@example.com"
    api.create_direct_group_member_proxy(group.name, iamv2.DirectGroupMember(principal_id=int(user.id)))
    assert [m.principal_id for m in api.list_direct_group_members_proxy(group.name)] == [int(user.id)]
    assert [m.value for m in workspace_client.groups.get(group_id).members] == [user.id]
    parents = api.list_transitive_parent_groups_proxy(f"principals/{user.id}").transitive_parent_groups
    assert len(parents) == 1

    detail = f"principals/{user.id}/workspace-identity-detail"
    off = iamv2.WorkspaceIdentityDetail(workspace_identity_status=iamv2.State.INACTIVE)
    api.update_workspace_identity_detail(detail, off, FieldMask(["workspace_identity_status"]))
    assert api.get_workspace_identity_detail(detail).workspace_identity_status is off.workspace_identity_status
    assert workspace_client.users.get(user.id).active is False

    api.delete_group_proxy(group.name)
    with pytest.raises(NotFound):
        workspace_client.groups.get(group_id)
