"""Account-level API tests: principals, networks, VPC endpoints, private access settings.

Driven through the real `AccountClient`. The host metadata route is called directly,
because an account host is told apart by its Host header, which the SDK does not let a
test choose.
"""

import json
import urllib.error
import urllib.request

import pytest
from databricks.sdk import AccountClient, WorkspaceClient
from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.iam import ComplexValue, Patch, PatchOp
from databricks.sdk.service.provisioning import NetworkVpcEndpoints, PrivateAccessLevel, PrivateAccessSettings

ACCOUNT_ID = "11111111-2222-3333-4444-555555555555"

pytestmark = pytest.mark.crud


@pytest.fixture
def account_client(minilake_server: str) -> AccountClient:
    return AccountClient(host=minilake_server, account_id=ACCOUNT_ID, token="test-token", auth_type="pat")


def _metadata(server: str, host: str) -> tuple[int, dict]:
    request = urllib.request.Request(f"{server}/.well-known/databricks-config", headers={"Host": host})
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


# ------------------------------------------------------------------------- host type


def test_accounts_host_is_an_account_console(minilake_server: str):
    assert _metadata(minilake_server, "accounts.example.com") == (200, {"host_type": "account", "cloud": "AWS"})


def test_other_hosts_keep_the_not_implemented_answer(minilake_server: str):
    status, body = _metadata(minilake_server, "localhost:8000")
    assert status == 501
    assert body["error_code"] == "NOT_IMPLEMENTED"


# ------------------------------------------------------------------------ principals


def test_users_crud(account_client: AccountClient):
    user = account_client.users.create(user_name="ada@example.com", display_name="Ada")
    assert account_client.users.get(user.id).user_name == "ada@example.com"
    assert [u.user_name for u in account_client.users.list(filter='userName eq "ada@example.com"')] == [
        "ada@example.com"
    ]
    account_client.users.delete(user.id)
    with pytest.raises(DatabricksError):
        account_client.users.get(user.id)


def test_group_members_change_through_patch(account_client: AccountClient):
    user = account_client.users.create(user_name="grace@example.com")
    group = account_client.groups.create(display_name="platform")
    account_client.groups.patch(
        group.id,
        operations=[Patch(op=PatchOp.ADD, path="members", value=[ComplexValue(value=user.id).as_dict()])],
    )
    assert [m.value for m in account_client.groups.get(group.id).members] == [user.id]
    account_client.groups.patch(group.id, operations=[Patch(op=PatchOp.REMOVE, path=f'members[value eq "{user.id}"]')])
    assert not account_client.groups.get(group.id).members


def test_service_principal_gets_an_application_id(account_client: AccountClient):
    sp = account_client.service_principals.create(display_name="ci")
    assert sp.application_id
    assert account_client.service_principals.get(sp.id).display_name == "ci"


def test_account_and_workspace_principals_are_separate(
    account_client: AccountClient, workspace_client: WorkspaceClient
):
    account_client.groups.create(display_name="account-only")
    assert "account-only" not in [g.display_name for g in workspace_client.groups.list()]


def test_accounts_do_not_share_state(minilake_server: str, account_client: AccountClient):
    account_client.groups.create(display_name="first-account")
    other = AccountClient(host=minilake_server, account_id="other-account", token="test-token", auth_type="pat")
    assert list(other.groups.list()) == []


# ------------------------------------------------------------------------ networking


def _register_endpoint(client: AccountClient, name: str) -> str:
    endpoint = client.vpc_endpoints.create(
        vpc_endpoint_name=name, aws_vpc_endpoint_id="vpce-0123456789abcdef0", region="us-east-1"
    )
    return endpoint.vpc_endpoint_id


def test_private_link_network_names_its_relay_endpoint(account_client: AccountClient):
    rest, relay = _register_endpoint(account_client, "rest"), _register_endpoint(account_client, "relay")
    network = account_client.networks.create(
        network_name="private-link",
        vpc_id="vpc-1",
        subnet_ids=["subnet-1", "subnet-2"],
        security_group_ids=["sg-1"],
        vpc_endpoints=NetworkVpcEndpoints(rest_api=[rest], dataplane_relay=[relay]),
    )
    stored = account_client.networks.get(network.network_id)
    assert stored.account_id == ACCOUNT_ID
    assert stored.subnet_ids == ["subnet-1", "subnet-2"]
    assert stored.vpc_endpoints.dataplane_relay == [relay]
    assert [n.network_id for n in account_client.networks.list()] == [network.network_id]
    account_client.networks.delete(network.network_id)
    assert list(account_client.networks.list()) == []


def test_network_rejects_an_unregistered_endpoint(account_client: AccountClient):
    with pytest.raises(DatabricksError, match="not registered"):
        account_client.networks.create(
            network_name="bad",
            vpc_id="vpc-1",
            subnet_ids=["subnet-1", "subnet-2"],
            security_group_ids=["sg-1"],
            vpc_endpoints=NetworkVpcEndpoints(rest_api=["vpce-0123456789abcdef0"], dataplane_relay=[]),
        )


def test_vpc_endpoint_is_available_at_once(account_client: AccountClient):
    endpoint_id = _register_endpoint(account_client, "relay")
    endpoint = account_client.vpc_endpoints.get(endpoint_id)
    assert endpoint.state == "available"
    assert endpoint.aws_vpc_endpoint_id == "vpce-0123456789abcdef0"
    account_client.vpc_endpoints.delete(endpoint_id)
    with pytest.raises(DatabricksError):
        account_client.vpc_endpoints.get(endpoint_id)


def test_private_access_settings_replace(account_client: AccountClient):
    settings = account_client.private_access.create(private_access_settings_name="pas", region="us-east-1")
    assert settings.private_access_level == PrivateAccessLevel.ACCOUNT
    allowed = _register_endpoint(account_client, "rest")
    account_client.private_access.replace(
        private_access_settings_id=settings.private_access_settings_id,
        customer_facing_private_access_settings=PrivateAccessSettings(
            private_access_settings_name="pas",
            region="us-east-1",
            public_access_enabled=True,
            private_access_level=PrivateAccessLevel.ENDPOINT,
            allowed_vpc_endpoint_ids=[allowed],
        ),
    )
    stored = account_client.private_access.get(settings.private_access_settings_id)
    assert stored.public_access_enabled is True
    assert stored.allowed_vpc_endpoint_ids == [allowed]
