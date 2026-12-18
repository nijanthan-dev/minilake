"""Account-level API tests for everything that is not a principal or a network record.

Driven through the real `AccountClient`, one test for each area of `services/accounts/`.
"""

import json
import urllib.request
from types import SimpleNamespace

import pytest
from databricks.sdk import AccountClient
from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import BadRequest, DatabricksError, NotFound, ResourceConflict
from databricks.sdk.service import (
    billing,
    catalog,
    disasterrecovery,
    iam,
    networking,
    oauth2,
    provisioning,
    settings,
    settingsv2,
)
from starlette.requests import Request

from minilake.services.accounts import host as host_module

A = "11111111-2222-3333-4444-555555555555"  # the account of the `account_client` fixture
BUILT_IN_WORKSPACE = 1234567890123456

pytestmark = pytest.mark.crud


@pytest.fixture
def acct(account_client: AccountClient) -> AccountClient:
    return account_client


def _credentials(acct: AccountClient) -> str:
    role = provisioning.CreateCredentialStsRole(role_arn="arn:aws:iam::123456789012:role/cross-account")
    return acct.credentials.create("creds", provisioning.CreateCredentialAwsCredentials(sts_role=role)).credentials_id


def _storage(acct: AccountClient) -> str:
    return acct.storage.create("root", provisioning.RootBucketInfo("my-root-bucket")).storage_configuration_id


def _workspace(acct: AccountClient, name: str = "dev", **fields) -> provisioning.Workspace:
    defaults = {
        "workspace_name": name,
        "aws_region": "us-east-1",
        "credentials_id": _credentials(acct),
        "storage_configuration_id": _storage(acct),
    }
    return acct.workspaces.create_and_wait(**{**defaults, **fields})


def _v2(acct: AccountClient, method: str, path: str, body: dict | None = None, **query) -> dict:
    """A call of the v2 identity API. Its Python methods differ between SDK versions, but not its paths."""
    return acct.api_client.do(method, f"/api/2.0/identity/accounts/{A}/{path}", query=query, body=body)


def _get(server: str, path: str, host: str) -> dict:
    with urllib.request.urlopen(urllib.request.Request(server + path, headers={"Host": host}), timeout=5) as response:
        return json.load(response)


# ---------------------------------------------------------------------------- workspaces


def test_workspace_lifecycle(acct: AccountClient):
    key = acct.encryption_keys.create(
        use_cases=[provisioning.KeyUseCase.MANAGED_SERVICES, provisioning.KeyUseCase.STORAGE],
        aws_key_info=provisioning.CreateAwsKeyInfo(key_arn="arn:aws:kms:us-east-1:123456789012:key/abc"),
    )
    assert key.aws_key_info.key_region == "us-east-1"
    network = acct.networks.create(
        network_name="n", vpc_id="vpc-1", subnet_ids=["subnet-1", "subnet-2"], security_group_ids=["sg-1"]
    )
    assert network.vpc_status == provisioning.VpcStatus.UNATTACHED

    workspace = _workspace(
        acct,
        network_id=network.network_id,
        storage_customer_managed_key_id=key.customer_managed_key_id,
        custom_tags={"env": "dev"},
    )
    assert workspace.workspace_status == provisioning.WorkspaceStatus.RUNNING
    assert workspace.workspace_id > 0 and workspace.deployment_name
    assert acct.networks.get(network.network_id).workspace_id == workspace.workspace_id
    assert {w.workspace_name for w in acct.workspaces.list()} == {"minilake", "dev"}

    updated = acct.workspaces.update_and_wait(
        workspace.workspace_id, provisioning.Workspace(custom_tags={"env": "test"}), update_mask="custom_tags"
    )
    assert updated.custom_tags == {"env": "test"}
    assert updated.network_id == network.network_id

    acct.workspaces.delete(workspace.workspace_id)
    with pytest.raises(NotFound):
        acct.workspaces.get(workspace.workspace_id)
    acct.networks.delete(network.network_id)
    acct.encryption_keys.delete(key.customer_managed_key_id)


def test_records_of_a_workspace_cannot_be_deleted(acct: AccountClient):
    workspace = _workspace(acct)
    with pytest.raises(ResourceConflict, match="in use"):
        acct.credentials.delete(workspace.credentials_id)
    with pytest.raises(ResourceConflict, match="in use"):
        acct.storage.delete(workspace.storage_configuration_id)
    acct.workspaces.delete(workspace.workspace_id)
    acct.credentials.delete(workspace.credentials_id)
    assert list(acct.credentials.list()) == []


def test_workspace_rejects_what_does_not_exist(acct: AccountClient):
    with pytest.raises(BadRequest, match="does not exist"):
        _workspace(acct, credentials_id="nope")
    with pytest.raises(BadRequest, match="required"):
        acct.workspaces.create(workspace_name="x", aws_region="us-east-1")
    with pytest.raises(DatabricksError, match="only the AWS form"):
        _workspace(acct, location="europe-west1")
    with pytest.raises(BadRequest, match="cannot be deleted"):
        acct.workspaces.delete(BUILT_IN_WORKSPACE)


@pytest.mark.parametrize(
    ("host", "url"),
    [
        ("accounts.example.com:8000", "http://example.com:8000"),
        ("localhost:8000", "http://localhost:8000"),
        # A real Databricks address never goes back to a client.
        ("accounts.cloud.databricks.com", "http://localhost"),
    ],
)
def test_workspace_url_is_always_this_server(minilake_server: str, host: str, url: str):
    workspaces = _get(minilake_server, f"/api/2.0/accounts/{A}/workspaces", host)
    assert [w["workspace_url"] for w in workspaces] == [url]


@pytest.mark.parametrize(
    ("account_hosts", "host", "url"),
    [
        ({"localhost:9000"}, "localhost:9000", "http://127.0.0.1:9000"),
        ({"127.0.0.1"}, "127.0.0.1:8000", "http://localhost:8000"),
    ],
)
def test_workspace_url_is_not_the_account_console(monkeypatch: pytest.MonkeyPatch, account_hosts, host, url):
    monkeypatch.setattr(host_module, "settings", SimpleNamespace(account_host_set=account_hosts))
    scope = {"type": "http", "scheme": "http", "path": "/", "headers": [(b"host", host.encode())]}
    assert host_module.workspace_url(Request(scope)) == url


def test_workspace_can_be_sent_back_whole(acct: AccountClient):
    workspace = _workspace(acct)
    path = f"/api/2.0/accounts/{A}/workspaces/{workspace.workspace_id}"
    body = acct.api_client.do("GET", path)
    assert body["workspace_url"]
    body["credentials_id"] = _credentials(acct)
    acct.api_client.do("PATCH", path, body=body)
    assert acct.workspaces.get(workspace.workspace_id).credentials_id == body["credentials_id"]
    with pytest.raises(BadRequest, match="workspace_name"):
        acct.api_client.do("PATCH", path, body=body | {"workspace_name": "other"})


# ---------------------------------------------------------------------------- metastores


def test_metastore_assignment_and_storage_credential(acct: AccountClient):
    workspace = _workspace(acct)
    metastore = acct.metastores.create(
        metastore_info=catalog.CreateAccountsMetastore(name="primary", region="us-east-1", storage_root="s3://b/p")
    ).metastore_info
    assert metastore.global_metastore_id == f"aws:us-east-1:{metastore.metastore_id}"

    with pytest.raises(NotFound):
        acct.metastore_assignments.get(workspace.workspace_id)
    acct.metastore_assignments.create(workspace.workspace_id, metastore.metastore_id)
    assignment = acct.metastore_assignments.get(workspace.workspace_id).metastore_assignment
    assert (assignment.metastore_id, assignment.workspace_id) == (metastore.metastore_id, workspace.workspace_id)
    assert list(acct.metastore_assignments.list(metastore.metastore_id)) == [workspace.workspace_id]

    credential = acct.storage_credentials.create(
        metastore.metastore_id,
        credential_info=catalog.CreateAccountsStorageCredential(
            name="root", aws_iam_role=catalog.AwsIamRoleRequest(role_arn="arn:aws:iam::123456789012:role/uc")
        ),
    ).credential_info
    assert credential.aws_iam_role.external_id
    updated = acct.metastores.update(
        metastore.metastore_id,
        metastore_info=catalog.UpdateAccountsMetastore(storage_root_credential_id=credential.id),
    ).metastore_info
    assert (updated.name, updated.storage_root_credential_name) == ("primary", "root")

    with pytest.raises(DatabricksError, match="not empty"):
        acct.metastores.delete(metastore.metastore_id)
    acct.metastores.delete(metastore.metastore_id, force=True)
    with pytest.raises(NotFound):
        acct.metastore_assignments.get(workspace.workspace_id)


def test_built_in_workspace_has_the_built_in_metastore(acct: AccountClient):
    assignment = acct.metastore_assignments.get(BUILT_IN_WORKSPACE).metastore_assignment
    assert acct.metastores.get(assignment.metastore_id).metastore_info.name == "minilake-metastore"
    with pytest.raises(BadRequest, match="cannot be deleted"):
        acct.metastores.delete(assignment.metastore_id, force=True)


# ------------------------------------------------------------------------------- access


def test_both_access_apis_show_one_assignment(acct: AccountClient):
    group = acct.groups.create(display_name="admins")
    group_id = int(group.id)
    acct.workspace_assignment.update(BUILT_IN_WORKSPACE, group_id, permissions=[iam.WorkspacePermission.ADMIN])
    [assignment] = acct.workspace_assignment.list(BUILT_IN_WORKSPACE)
    assert assignment.principal.group_name == "admins"
    assert assignment.permissions == [iam.WorkspacePermission.ADMIN]
    workspace = f"workspaces/{BUILT_IN_WORKSPACE}"
    for name in ("workspace-assignments", "workspace-assignment-details"):
        assert _v2(acct, "GET", f"{workspace}/{name}/{group_id}")["entitlements"] == ["WORKSPACE_ADMIN"]
    with pytest.raises(BadRequest, match="cannot be empty"):
        _v2(acct, "PATCH", f"{workspace}/workspace-assignments/{group_id}", {"entitlements": []})

    user = acct.users.create(user_name="ada@example.com")
    _v2(acct, "POST", f"groups/{group_id}/direct-members", {"principal_id": int(user.id)})
    assert _v2(acct, "GET", f"{workspace}/workspace-access-details/{user.id}")["access_type"] == "INDIRECT"

    acct.workspace_assignment.delete(BUILT_IN_WORKSPACE, group_id)
    assert list(acct.workspace_assignment.list(BUILT_IN_WORKSPACE)) == []
    with pytest.raises(NotFound):
        acct.workspace_assignment.update(BUILT_IN_WORKSPACE, 42, permissions=[iam.WorkspacePermission.USER])


def test_v2_principals_are_the_scim_principals(acct: AccountClient):
    group_id = _v2(acct, "POST", "groups", {"group_name": "platform", "external_id": "ext-1"})["group_id"]
    assert acct.groups.get(group_id).display_name == "platform"
    assert acct.iam_v2.resolve_group("ext-1").group.group_id == group_id
    renamed = _v2(acct, "PATCH", f"groups/{group_id}", {"group_name": "data"}, update_mask="group_name")
    assert (renamed["group_name"], renamed["external_id"]) == ("data", "ext-1")

    name = {"given_name": "Grace", "family_name": "Hopper"}
    user = {"username": "grace@example.com", "account_user_status": "ACTIVE", "full_name": name}
    user_id = _v2(acct, "POST", "users", user)["user_id"]
    assert acct.users.get(user_id).name.family_name == "Hopper"
    found = _v2(acct, "GET", "users", filter='username eq "grace@example.com"')["users"]
    assert [u["user_id"] for u in found] == [user_id]
    _v2(acct, "POST", f"groups/{group_id}/direct-members", {"principal_id": int(user_id)})
    assert [m.value for m in acct.groups.get(group_id).members] == [user_id]
    parents = _v2(acct, "GET", f"principals/{user_id}/transitive-parent-groups")["transitive_parent_groups"]
    assert [p["group_id"] for p in parents] == [group_id]
    _v2(acct, "DELETE", f"users/{user_id}")
    assert _v2(acct, "GET", f"groups/{group_id}/direct-members") == {"direct_group_members": []}


def test_me_is_the_user_that_a_workspace_shows(acct: AccountClient):
    me = _v2(acct, "GET", "me")
    assert (me["name"], me["user"]["username"]) == (f"accounts/{A}/me", "minilake-user")
    assert _v2(acct, "GET", "me/transitive-parent-groups") == {"me_transitive_parent_groups": []}

    user = acct.users.create(user_name="minilake-user", name=iam.Name(given_name="Mini", family_name="Lake"))
    inner = acct.groups.create(display_name="inner", members=[iam.ComplexValue(value=user.id)])
    outer = acct.groups.create(display_name="outer", members=[iam.ComplexValue(value=inner.id)])
    other = acct.groups.create(display_name="other")
    me = _v2(acct, "GET", "me")
    assert (me["display_name"], me["user"]["user_id"]) == ("Mini Lake", user.id)
    groups = _v2(acct, "GET", "me/transitive-parent-groups")["me_transitive_parent_groups"]
    assert {g["group_name"] for g in groups} == {"inner", "outer"}
    assert _v2(acct, "GET", f"me/transitive-parent-groups/{outer.id}")["group_name"] == "outer"
    with pytest.raises(NotFound):
        _v2(acct, "GET", f"me/transitive-parent-groups/{other.id}")


def test_identity_visibility_filters(acct: AccountClient):
    rule = {"principal_type": "GROUP", "prefix": {"display_name_prefix": "data-"}}
    _v2(acct, "POST", "identity-visibility-filters", rule, identity_visibility_filter_id="data")
    with pytest.raises(DatabricksError, match="same rule"):
        _v2(acct, "POST", "identity-visibility-filters", rule)
    for _ in range(2):  # Deleting a filter that does not exist succeeds.
        _v2(acct, "DELETE", "identity-visibility-filters/data")
    assert _v2(acct, "GET", "identity-visibility-filters") == {"identity_visibility_filters": []}


def test_v2_update_keeps_a_display_name_of_its_own(acct: AccountClient):
    user = acct.users.create(
        user_name="ada@example.com", display_name="Countess Ada", name=iam.Name(given_name="Ada", family_name="King")
    )
    body = {"username": "ada@example.com", "full_name": {"given_name": "Ada", "family_name": "Lovelace"}}
    path = f"/api/2.0/identity/accounts/{A}/users/{user.id}"
    acct.api_client.do("PATCH", path, query={"update_mask": "external_id"}, body=body | {"external_id": "x"})
    changed = acct.users.get(user.id)
    assert (changed.external_id, changed.display_name) == ("x", "Countess Ada")
    acct.api_client.do("PATCH", path, query={"update_mask": "full_name"}, body=body)
    assert acct.users.get(user.id).display_name == "Ada Lovelace"


def test_names_in_the_v2_identity_api(minilake_server: str, acct: AccountClient):
    """The Go SDK and the Terraform provider need `name` and `parent`. The Python SDK does not read them."""
    group = acct.groups.create(display_name="platform", external_id="ext-1")
    user = acct.users.create(user_name="ada@example.com")
    _v2(acct, "POST", f"groups/{group.id}/direct-members", {"principal_id": int(user.id)})
    root = f"/api/2.0/identity/accounts/{A}"

    def names(path: str) -> tuple:
        body = _get(minilake_server, f"{root}/{path}", "localhost")
        return body["name"], body.get("parent")

    assert names(f"groups/{group.id}") == (f"accounts/{A}/groups/{group.id}", f"accounts/{A}")
    member = f"groups/{group.id}/direct-members/{user.id}"
    assert names(member) == (f"accounts/{A}/{member}", f"accounts/{A}/groups/{group.id}")
    assert names("external-groups/ext-1") == (f"accounts/{A}/external-groups/ext-1", None)


def test_service_principal_always_has_its_application_id(minilake_server: str, acct: AccountClient):
    sp = acct.service_principals.create(display_name="ci")
    path = f"/api/2.0/accounts/{A}/scim/v2/ServicePrincipals/{sp.id}?attributes=displayName"
    assert _get(minilake_server, path, "localhost")["applicationId"] == sp.application_id


def test_rule_set_needs_the_current_etag(acct: AccountClient):
    sp = acct.service_principals.create(display_name="ci")
    name = f"accounts/{A}/servicePrincipals/{sp.application_id}/ruleSets/default"
    empty = acct.access_control.get_rule_set(name, "")
    assert not empty.grant_rules
    rule = iam.GrantRule(role="roles/servicePrincipal.user", principals=["groups/platform"])
    changed = acct.access_control.update_rule_set(
        name, iam.RuleSetUpdateRequest(name=name, etag=empty.etag, grant_rules=[rule])
    )
    assert changed.grant_rules == [rule] and changed.etag != empty.etag
    with pytest.raises(ResourceConflict):
        acct.access_control.update_rule_set(name, iam.RuleSetUpdateRequest(name=name, etag=empty.etag, grant_rules=[]))
    account_rules = f"accounts/{A}/ruleSets/default"
    assert acct.access_control.get_rule_set(account_rules, "").name == account_rules
    roles = acct.access_control.get_assignable_roles_for_resource(name.removesuffix("/ruleSets/default")).roles
    assert "roles/servicePrincipal.user" in [r.name for r in roles]


# --------------------------------------------------------------------------------- OAuth


def test_service_principal_secret_is_shown_once(acct: AccountClient):
    sp = acct.service_principals.create(display_name="ci")
    secret = acct.service_principal_secrets.create(sp.id, lifetime="3600s")
    assert secret.secret
    [listed] = acct.service_principal_secrets.list(sp.id)
    assert listed.id == secret.id and "secret" not in listed.as_dict()
    acct.service_principal_secrets.delete(sp.id, secret.id)
    assert list(acct.service_principal_secrets.list(sp.id)) == []
    with pytest.raises(NotFound):
        acct.service_principal_secrets.create("42")


def test_federation_policies(acct: AccountClient):
    oidc = oauth2.OidcFederationPolicy(issuer="https://idp.example.com", audiences=["a"], subject_claim="sub")
    policy = acct.federation_policy.create(oauth2.FederationPolicy(oidc_policy=oidc), policy_id="idp")
    assert policy.name == f"accounts/{A}/federationPolicies/idp"
    changed = acct.federation_policy.update(
        "idp", oauth2.FederationPolicy(description="login"), update_mask="description"
    )
    assert (changed.description, changed.oidc_policy.issuer) == ("login", "https://idp.example.com")

    sp = int(acct.service_principals.create(display_name="ci").id)
    with pytest.raises(BadRequest, match="subject"):
        acct.service_principal_federation_policy.create(sp, oauth2.FederationPolicy(oidc_policy=oidc))
    oidc.subject = "repo:org/repo"
    created = acct.service_principal_federation_policy.create(sp, oauth2.FederationPolicy(oidc_policy=oidc))
    assert [p.uid for p in acct.service_principal_federation_policy.list(sp)] == [created.uid]
    assert [p.policy_id for p in acct.federation_policy.list()] == ["idp"]


def test_app_integrations(acct: AccountClient):
    app = acct.custom_app_integration.create(name="app", redirect_urls=["http://localhost"], confidential=True)
    assert app.client_secret
    acct.custom_app_integration.update(app.integration_id, scopes=["sql"])
    stored = acct.custom_app_integration.get(app.integration_id)
    assert (stored.name, stored.scopes) == ("app", ["sql"])
    published = next(iter(acct.o_auth_published_apps.list())).app_id
    integration = acct.published_app_integration.create(app_id=published)
    assert acct.published_app_integration.get(integration.integration_id).app_id == published
    acct.custom_app_integration.delete(app.integration_id)
    assert list(acct.custom_app_integration.list()) == []


# --------------------------------------------------------------------- serverless network


def test_network_connectivity_config(acct: AccountClient):
    api = acct.network_connectivity
    config = api.create_network_connectivity_configuration(
        settings.CreateNetworkConnectivityConfiguration(name="ncc", region="us-east-1")
    )
    config_id = config.network_connectivity_config_id
    rule = api.create_private_endpoint_rule(
        config_id,
        settings.CreatePrivateEndpointRule(endpoint_service="com.amazonaws.vpce.x", domain_names=["a.example.com"]),
    )
    disabled = api.update_private_endpoint_rule(
        config_id, rule.rule_id, settings.UpdatePrivateEndpointRule(enabled=False), update_mask="enabled"
    )
    assert disabled.enabled is False and disabled.domain_names == ["a.example.com"]
    shown = api.get_network_connectivity_configuration(config_id).egress_config.target_rules
    assert [r.rule_id for r in shown.aws_private_endpoint_rules] == [rule.rule_id]

    workspace = _workspace(acct, network_connectivity_config_id=config_id)
    path = f"/api/2.0/accounts/{A}/network-connectivity-configs/{config_id}"
    payer = {"billing_workspace_id": workspace.workspace_id}
    changed = acct.api_client.do("PATCH", path, query={"update_mask": "name"}, body={"name": "renamed"} | payer)
    assert changed["name"] == "renamed" and "billing_workspace_id" not in changed
    changed = acct.api_client.do("PATCH", path, query={"update_mask": "billing_workspace_id"}, body=payer)
    assert (changed["name"], changed["billing_workspace_id"]) == ("renamed", workspace.workspace_id)
    for mask, body in (
        (None, {"name": "x"}),
        ("region", {"region": "eu-west-1"}),
        ("billing_workspace_id", {"billing_workspace_id": BUILT_IN_WORKSPACE}),
    ):
        with pytest.raises(BadRequest):
            acct.api_client.do("PATCH", path, query={"update_mask": mask} if mask else {}, body=body)
    # Terraform cannot unbind a workspace, so the deletion does it.
    api.delete_network_connectivity_configuration(config_id)
    assert acct.workspaces.get(workspace.workspace_id).network_connectivity_config_id is None
    with pytest.raises(NotFound):
        api.list_private_endpoint_rules(config_id).__next__()


def test_private_network_gateway(acct: AccountClient):
    config = acct.network_connectivity.create_network_connectivity_configuration(
        settings.CreateNetworkConnectivityConfiguration(name="ncc", region="us-east-1")
    )
    parent = f"accounts/{A}/network-connectivity-configs/{config.network_connectivity_config_id}"
    aws = networking.PrivateNetworkGatewayAwsCloudConnection(
        gateway_subnets=[networking.PrivateNetworkGatewayAwsCloudConnectionAwsGatewaySubnet("subnet-1")],
        cross_account_role=networking.PrivateNetworkGatewayAwsCloudConnectionCrossAccountRole("arn:aws:iam::1:role/r"),
        security_group_ids=["sg-1"],
    )
    gateway = acct.private_network_gateways.create_private_network_gateway(
        parent,
        networking.PrivateNetworkGateway(
            display_name="g",
            traffic_mode=networking.PrivateNetworkGatewayTrafficMode.ALL_TRAFFIC,
            aws_cloud_connection=aws,
        ),
    ).wait()
    assert gateway.name.startswith(parent)
    gateway.display_name = "renamed"
    renamed = acct.private_network_gateways.update_private_network_gateway(
        gateway.name, gateway, FieldMask(["display_name"])
    )
    assert renamed.display_name == "renamed" and renamed.aws_cloud_connection
    acct.private_network_gateways.delete_private_network_gateway(gateway.name)
    assert list(acct.private_network_gateways.list_private_network_gateways(parent)) == []


def test_endpoints(acct: AccountClient):
    endpoint = acct.endpoints.create_endpoint(
        f"accounts/{A}",
        networking.Endpoint(
            display_name="e",
            region="us-east-1",
            aws_vpc_endpoint_info=networking.AwsVpcEndpointInfo(aws_vpc_endpoint_id="vpce-1"),
        ),
    )
    assert acct.endpoints.get_endpoint(endpoint.name).endpoint_id == endpoint.endpoint_id
    acct.endpoints.delete_endpoint(endpoint.name)
    assert list(acct.endpoints.list_endpoints(f"accounts/{A}")) == []


def test_network_policy_of_a_workspace(acct: AccountClient):
    option = acct.workspace_network_configuration.get_workspace_network_option_rpc(BUILT_IN_WORKSPACE)
    assert option.network_policy_id == "default-policy"
    acct.network_policies.create_network_policy_rpc(settings.AccountNetworkPolicy(network_policy_id="strict"))
    acct.workspace_network_configuration.update_workspace_network_option_rpc(
        BUILT_IN_WORKSPACE, settings.WorkspaceNetworkOption(network_policy_id="strict")
    )
    assert len(list(acct.network_policies.list_network_policies_rpc())) == 2
    acct.network_policies.delete_network_policy_rpc("strict")
    option = acct.workspace_network_configuration.get_workspace_network_option_rpc(BUILT_IN_WORKSPACE)
    assert option.network_policy_id == "default-policy"
    with pytest.raises(BadRequest, match="cannot be deleted"):
        acct.network_policies.delete_network_policy_rpc("default-policy")


# ------------------------------------------------------------------------------ settings


def test_setting_with_an_etag(acct: AccountClient):
    api = acct.settings.disable_legacy_features
    current = api.get()
    assert current.disable_legacy_features.value is False
    wanted = settings.DisableLegacyFeatures(
        disable_legacy_features=settings.BooleanMessage(value=True), etag=current.etag
    )
    assert api.update(True, wanted, "disable_legacy_features.value").disable_legacy_features.value is True
    with pytest.raises(ResourceConflict) as stale:
        api.update(True, wanted, "disable_legacy_features.value")
    # The Terraform provider takes the current etag from here and tries again.
    assert stale.value.get_error_details().error_info.metadata["etag"] == api.get().etag
    api.delete(etag=api.get().etag)
    assert api.get().disable_legacy_features.value is False


def test_setting_becomes_false_when_the_client_leaves_the_value_out(acct: AccountClient):
    """The Go SDK, and so the Terraform provider, does not send a value that is false."""
    api = acct.settings.llm_proxy_partner_powered_account
    wanted = settings.LlmProxyPartnerPoweredAccount(settings.BooleanMessage(value=True), etag=api.get().etag)
    assert api.update(True, wanted, "boolean_val.value").boolean_val.value is True
    path = f"/api/2.0/accounts/{A}/settings/types/llm_proxy_partner_powered/names/default"
    body = {"allow_missing": True, "field_mask": "boolean_val.value"}
    etag = api.get().etag
    with pytest.raises(BadRequest, match="boolean_val is required"):
        acct.api_client.do("PATCH", path, body=body | {"setting": {"etag": etag}})
    acct.api_client.do("PATCH", path, body=body | {"setting": {"etag": etag, "boolean_val": {}}})
    assert api.get().boolean_val.value is False


def test_settings_by_name(acct: AccountClient):
    with pytest.raises(NotFound):
        acct.settings_v2.get_public_account_setting("some_setting")
    value = settingsv2.Setting(boolean_val=settingsv2.BooleanMessage(value=True))
    assert acct.settings_v2.patch_public_account_setting("some_setting", value).effective_boolean_val.value is True
    assert [m.name for m in acct.settings_v2.list_account_settings_metadata()] == ["some_setting"]
    user = acct.users.create(user_name="ada@example.com")
    preference = settingsv2.UserPreference(string_val=settingsv2.StringMessage(value="dark"))
    acct.settings_v2.patch_public_account_user_preference(user.id, "theme", preference)
    assert acct.settings_v2.get_public_account_user_preference(user.id, "theme").string_val.value == "dark"


def test_ip_access_lists(acct: AccountClient):
    created = acct.ip_access_lists.create("office", settings.ListType.ALLOW, ip_addresses=["10.0.0.0/8"])
    list_id = created.ip_access_list.list_id
    acct.ip_access_lists.update(list_id, enabled=False)
    stored = acct.ip_access_lists.get(list_id).ip_access_list
    assert (stored.label, stored.enabled, stored.address_count) == ("office", False, 1)
    with pytest.raises(BadRequest, match="not an IP address"):
        acct.ip_access_lists.replace(list_id, "office", settings.ListType.ALLOW, True, ip_addresses=["nope"])
    acct.ip_access_lists.delete(list_id)
    assert list(acct.ip_access_lists.list()) == []


# ------------------------------------------------------------------------------- billing


def test_budget(acct: AccountClient):
    alert = billing.CreateBudgetConfigurationBudgetAlertConfigurations(
        quantity_threshold="100",
        quantity_type=billing.AlertConfigurationQuantityType.LIST_PRICE_DOLLARS_USD,
        time_period=billing.AlertConfigurationTimePeriod.MONTH,
        trigger_type=billing.AlertConfigurationTriggerType.CUMULATIVE_SPENDING_EXCEEDED,
        action_configurations=[
            billing.CreateBudgetConfigurationBudgetActionConfigurations(
                action_type=billing.ActionConfigurationType.EMAIL_NOTIFICATION, target="ada@example.com"
            )
        ],
    )
    budget = acct.budgets.create(
        billing.CreateBudgetConfigurationBudget(display_name="monthly", alert_configurations=[alert])
    ).budget
    assert budget.alert_configurations[0].action_configurations[0].action_configuration_id
    stored = acct.budgets.get(budget.budget_configuration_id).budget
    assert stored.display_name == "monthly"
    with pytest.raises(NotFound):
        acct.budgets.get_budget_spend_status(f"accounts/{A}/budget-spend-statuses/{budget.budget_configuration_id}")
    acct.budgets.delete(budget.budget_configuration_id)
    assert list(acct.budgets.list()) == []


def test_budget_policy(acct: AccountClient):
    policy = acct.budget_policy.create(policy=billing.BudgetPolicy(policy_name="ml"), request_id="r")
    acct.budget_policy.update(policy.policy_id, billing.BudgetPolicy(policy_name="ds"))
    assert [p.policy_name for p in acct.budget_policy.list()] == ["ds"]


def test_log_delivery(acct: AccountClient):
    fields = {"credentials_id": _credentials(acct), "storage_configuration_id": _storage(acct)}
    with pytest.raises(BadRequest, match="needs output_format JSON"):
        acct.log_delivery.create(
            billing.CreateLogDeliveryConfigurationParams(
                log_type=billing.LogType.AUDIT_LOGS, output_format=billing.OutputFormat.CSV, **fields
            )
        )
    config = acct.log_delivery.create(
        billing.CreateLogDeliveryConfigurationParams(
            log_type=billing.LogType.AUDIT_LOGS, output_format=billing.OutputFormat.JSON, **fields
        )
    ).log_delivery_configuration
    with pytest.raises(ResourceConflict, match="in use"):
        acct.credentials.delete(fields["credentials_id"])
    acct.log_delivery.patch_status(config.config_id, billing.LogDeliveryConfigStatus.DISABLED)
    assert list(acct.log_delivery.list(status=billing.LogDeliveryConfigStatus.ENABLED)) == []
    acct.credentials.delete(fields["credentials_id"])


def test_usage(acct: AccountClient):
    content = acct.billable_usage.download("2026-01", "2026-02").contents.read().decode()
    assert content.startswith("workspaceId,timestamp") and content.count("\n") == 1
    with pytest.raises(NotFound):
        acct.usage_dashboards.get(workspace_id=BUILT_IN_WORKSPACE)
    created = acct.usage_dashboards.create(workspace_id=BUILT_IN_WORKSPACE)
    assert acct.usage_dashboards.get(workspace_id=BUILT_IN_WORKSPACE).dashboard_id == created.dashboard_id


# --------------------------------------------------------------------- disaster recovery


def test_failover_moves_the_stable_url(acct: AccountClient, minilake_server: str):
    east = _workspace(acct, "east", aws_region="us-east-1")
    west = _workspace(acct, "west", aws_region="us-west-2")
    parent, api = f"accounts/{A}", acct.disaster_recovery
    url = api.create_stable_url(parent, disasterrecovery.StableUrl(str(east.workspace_id)), "prod")
    assert url.url.startswith(minilake_server)
    group = api.create_failover_group(
        parent,
        disasterrecovery.FailoverGroup(
            regions=["us-east-1", "us-west-2"],
            initial_primary_region="us-east-1",
            workspace_sets=[
                disasterrecovery.WorkspaceSet(
                    name="prod",
                    workspace_ids=[str(east.workspace_id), str(west.workspace_id)],
                    stable_url_names=[url.name],
                )
            ],
        ),
        "main",
    )
    with pytest.raises(ResourceConflict, match="in use"):
        api.delete_stable_url(url.name)
    api.failover_failover_group(
        group.name, "us-west-2", disasterrecovery.FailoverFailoverGroupRequestFailoverType.FORCED
    )
    assert api.get_stable_url(url.name).effective_workspace_id == str(west.workspace_id)
    for field in ("workspace_sets", "regions"):
        with pytest.raises(BadRequest, match=field):
            acct.api_client.do(
                "PATCH", f"/api/disaster-recovery/v1/{group.name}", query={"update_mask": field}, body={}
            )
    assert api.get_failover_group(group.name).regions == ["us-east-1", "us-west-2"]
    refresh = f"/api/disaster-recovery/v1/{group.name}/refreshAssetReplicationConfig"
    assert acct.api_client.do("POST", refresh, body={})["failover_group"]["name"] == group.name
    api.delete_failover_group(group.name)
    api.delete_stable_url(url.name)


def test_accounts_keep_separate_records(minilake_server: str, acct: AccountClient):
    _workspace(acct)
    other = AccountClient(host=minilake_server, account_id="other", token="t", auth_type="pat")
    assert [w.workspace_name for w in other.workspaces.list()] == ["minilake"]
