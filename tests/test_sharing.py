"""Shares, recipients and providers of Delta Sharing, through the real SDK."""

import json

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound, ResourceAlreadyExists
from databricks.sdk.service import sharing

Action = sharing.SharedDataObjectUpdateAction
Kind = sharing.SharedDataObjectDataObjectType
Auth = sharing.AuthenticationType


@pytest.fixture
def table(workspace_client: WorkspaceClient) -> str:
    workspace_client.catalogs.create(name="sh")
    workspace_client.schemas.create(name="s", catalog_name="sh")
    warehouse = workspace_client.warehouses.create(name="sh", cluster_size="Small").id
    workspace_client.statement_execution.execute_statement("CREATE TABLE sh.s.t (id INT)", warehouse)
    workspace_client.tables.get("sh.s.t")
    return "sh.s.t"


def change(action: Action, name: str) -> sharing.SharedDataObjectUpdate:
    return sharing.SharedDataObjectUpdate(action, sharing.SharedDataObject(name=name, data_object_type=Kind.TABLE))


@pytest.mark.workflow
def test_share_a_table_with_a_recipient(workspace_client: WorkspaceClient, table: str):
    workspace_client.shares.create("news", comment="daily")
    workspace_client.shares.update("news", updates=[change(Action.ADD, table)])
    assert not workspace_client.shares.get("news").objects
    shared = workspace_client.shares.get("news", include_shared_data=True).objects
    assert [(o.name, o.shared_as) for o in shared] == [(table, "s.t")]
    with pytest.raises(ResourceAlreadyExists):
        workspace_client.shares.update("news", updates=[change(Action.ADD, table)])

    workspace_client.recipients.create("partner", Auth.TOKEN)
    grant = sharing.PermissionsChange(principal="partner", add=["SELECT"])
    workspace_client.shares.update_permissions("news", changes=[grant])
    assert workspace_client.shares.share_permissions("news").privilege_assignments[0].principal == "partner"
    workspace_client.recipients.update("partner", new_name="friend")
    shares = workspace_client.recipients.share_permissions("friend").permissions_out
    assert [s.share_name for s in shares] == ["news"]
    workspace_client.recipients.delete("friend")
    assert not workspace_client.shares.share_permissions("news").privilege_assignments

    workspace_client.shares.update("news", updates=[change(Action.REMOVE, table)])
    workspace_client.shares.delete("news")
    assert not list(workspace_client.shares.list_shares())


@pytest.mark.workflow
def test_an_activation_link_works_once(workspace_client: WorkspaceClient):
    made = workspace_client.recipients.create("partner", Auth.TOKEN)
    assert made.activated is False
    link = made.tokens[0].activation_url.rsplit("/", 1)[-1]
    credential = workspace_client.recipient_activation.retrieve_token(link)
    assert credential.share_credentials_version == 1 and credential.bearer_token
    assert workspace_client.recipients.get("partner").activated is True
    with pytest.raises(NotFound, match="already used"):
        workspace_client.recipient_activation.retrieve_token(link)
    rotated = workspace_client.recipients.rotate_token("partner", existing_token_expire_in_seconds=60)
    assert len(rotated.tokens) == 2 and rotated.tokens[1].activation_url not in (made.activation_url, None)


@pytest.mark.crud
def test_federation_policies(workspace_client: WorkspaceClient):
    workspace_client.recipients.create("idp", Auth.OIDC_FEDERATION)
    oidc = sharing.OidcFederationPolicy(issuer="https://idp.example", subject="me", subject_claim="sub")
    api = workspace_client.recipient_federation_policies
    made = api.create("idp", sharing.FederationPolicy(name="p1", oidc_policy=oidc))
    assert made.id and [p.name for p in api.list("idp")] == ["p1"]
    api.delete("idp", "p1")
    with pytest.raises(NotFound):
        api.get_federation_policy("idp", "p1")


@pytest.mark.crud
def test_provider_does_not_show_its_token(workspace_client: WorkspaceClient):
    profile = {"shareCredentialsVersion": 1, "endpoint": "https://share.example", "bearerToken": "synthetic"}
    made = workspace_client.providers.create("vendor", Auth.TOKEN, recipient_profile_str=json.dumps(profile))
    assert made.recipient_profile.endpoint == "https://share.example" and made.recipient_profile_str is None
    assert workspace_client.providers.update("vendor", comment="c").comment == "c"
    assert not list(workspace_client.providers.list_shares("vendor"))
    workspace_client.providers.delete("vendor")


@pytest.mark.error
def test_sharing_errors(workspace_client: WorkspaceClient):
    with pytest.raises(BadRequest, match="JSON"):
        workspace_client.providers.create("bad", Auth.TOKEN, recipient_profile_str="not json")
    with pytest.raises(BadRequest, match="global_metastore_id"):
        workspace_client.recipients.create("dbx", Auth.DATABRICKS)
    workspace_client.shares.create("s")
    with pytest.raises(NotFound):
        workspace_client.shares.update("s", updates=[change(Action.ADD, "no.such.table"), change(Action.REMOVE, "x")])
