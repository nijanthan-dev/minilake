"""Regression tests for principals, workspace admin records and account records.

Each test shows one wrong answer that the API gave before. Raw requests are used where the
Python SDK cannot send the body, or hides a part of the answer.
"""

import base64

import pytest
from databricks.sdk import AccountClient, WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound, ResourceConflict
from databricks.sdk.service import billing, iam, provisioning, settings

from minilake.services import scim
from minilake.services.accounts import identity as account_identity
from minilake.services.accounts import store

A = "11111111-2222-3333-4444-555555555555"  # the account of the `account_client` fixture
ACCOUNT = f"/api/2.0/accounts/{A}"
V2 = f"/api/2.0/identity/accounts/{A}"
RECOVERY = f"/api/disaster-recovery/v1/accounts/{A}"
SCIM = "/api/2.0/preview/scim/v2"
SCRIPT = base64.b64encode(b"true").decode()

pytestmark = pytest.mark.crud


def _patch(client: WorkspaceClient, resource: str, resource_id: str, *operations: dict) -> dict:
    return client.api_client.do("PATCH", f"{SCIM}/{resource}/{resource_id}", body={"Operations": list(operations)})


def _members(client: WorkspaceClient, group_id: str) -> list:
    return [m.value for m in client.groups.get(group_id).members or []]


@pytest.fixture
def users(workspace_client: WorkspaceClient) -> list:
    return [workspace_client.users.create(user_name=f"{name}@example.com").id for name in ("ada", "bob")]


# --------------------------------------------------------------------------- SCIM PATCH


def test_add_without_a_path_keeps_the_members(workspace_client: WorkspaceClient, users: list):
    ada, bob = users
    group = workspace_client.groups.create(display_name="team", members=[iam.ComplexValue(value=ada)])
    add = iam.Patch(op=iam.PatchOp.ADD, value={"members": [{"value": bob}]})
    workspace_client.groups.patch(group.id, operations=[add])
    assert _members(workspace_client, group.id) == [ada, bob]


@pytest.mark.parametrize("path", ["members", 'members[value eq "0"]'])
def test_add_does_not_repeat_a_member(workspace_client: WorkspaceClient, users: list, path: str):
    group = workspace_client.groups.create(display_name="team", members=[iam.ComplexValue(value=users[0])])
    _patch(workspace_client, "Groups", group.id, {"op": "add", "path": path, "value": [{"value": users[0]}]})
    assert _members(workspace_client, group.id) == [users[0]]


@pytest.mark.parametrize("as_object", [True, False])
def test_one_member_without_a_list(workspace_client: WorkspaceClient, users: list, as_object: bool):
    """A member that was not in a list broke the group, and then every delete of a user."""
    ada, bob = users
    group = workspace_client.groups.create(display_name="team")
    value = {"value": ada} if as_object else [ada]
    _patch(workspace_client, "Groups", group.id, {"op": "add", "path": "members", "value": value})
    assert _members(workspace_client, group.id) == [ada]
    workspace_client.users.delete(bob)
    workspace_client.users.delete(ada)
    assert _members(workspace_client, group.id) == []


def test_patch_rejects_a_value_of_a_wrong_type(workspace_client: WorkspaceClient):
    group = workspace_client.groups.create(display_name="team")
    for value in ([7], [{"value": {"a": 1}}]):
        with pytest.raises(BadRequest, match="members"):
            _patch(workspace_client, "Groups", group.id, {"op": "add", "path": "members", "value": value})
    assert _members(workspace_client, group.id) == []


def test_patch_of_a_part_of_an_attribute(workspace_client: WorkspaceClient):
    user = workspace_client.users.create(
        user_name="ada@example.com",
        name=iam.Name(given_name="A", family_name="B"),
        emails=[iam.ComplexValue(value="old@example.com", type="work"), iam.ComplexValue(value="home@example.com")],
    )
    stored = _patch(
        workspace_client,
        "Users",
        user.id,
        {"op": "replace", "path": "name.givenName", "value": "Ada"},
        {"op": "replace", "path": 'emails[type eq "work"].value', "value": "new@example.com"},
        {"op": "replace", "path": "DISPLAYNAME", "value": "Ada B"},
        {"op": "replace", "value": {"name.familyName": "Lovelace"}},
    )
    assert stored["name"] == {"givenName": "Ada", "familyName": "Lovelace"}
    assert [e["value"] for e in stored["emails"]] == ["new@example.com", "home@example.com"]
    assert stored["displayName"] == "Ada B"
    assert set(stored) == {"id", "schemas", "active", "userName", "name", "emails", "displayName"}


def test_patch_removes_a_part_of_an_attribute(workspace_client: WorkspaceClient):
    name = iam.Name(given_name="A", family_name="B")
    user = workspace_client.users.create(user_name="ada@example.com", name=name)
    assert _patch(workspace_client, "Users", user.id, {"op": "remove", "path": "name.givenName"})["name"] == {
        "familyName": "B"
    }
    assert "name" not in _patch(workspace_client, "Users", user.id, {"op": "remove", "path": "name.familyName"})
    operations = [{"op": "add", "path": path, "value": "Ada"} for path in ("name", "name.givenName")]
    assert _patch(workspace_client, "Users", user.id, *operations)["name"] == {"givenName": "Ada"}


@pytest.mark.parametrize(
    "path", ["name.nickName", "emails.value", 'emails[type eq "work"].value', "unknown", "", "displayName[value eq 1]"]
)
def test_patch_rejects_a_path_that_names_nothing(workspace_client: WorkspaceClient, path: str):
    user = workspace_client.users.create(user_name="ada@example.com")
    before = workspace_client.api_client.do("GET", f"{SCIM}/Users/{user.id}")
    with pytest.raises(BadRequest, match="path"):
        _patch(workspace_client, "Users", user.id, {"op": "replace", "path": path, "value": "x"})
    assert workspace_client.api_client.do("GET", f"{SCIM}/Users/{user.id}") == before


def test_replace_with_a_filter_replaces_the_entry(workspace_client: WorkspaceClient, users: list):
    ada, bob = users
    group = workspace_client.groups.create(display_name="team", members=[iam.ComplexValue(value=ada)])
    path = f'members[value eq "{ada}"]'
    _patch(workspace_client, "Groups", group.id, {"op": "replace", "path": path, "value": {"value": bob}})
    assert _members(workspace_client, group.id) == [bob]


# --------------------------------------------------------------- names and IDs of principals


def test_create_ignores_the_id_of_the_client(workspace_client: WorkspaceClient, users: list):
    created = workspace_client.users.create(user_name="eve@example.com", id=users[0])
    assert created.id != users[0]
    assert workspace_client.users.get(users[0]).user_name == "ada@example.com"


def test_put_and_patch_keep_the_name(workspace_client: WorkspaceClient):
    w = workspace_client
    sp = w.service_principals.create(display_name="ci")
    w.service_principals.update(sp.id, display_name="ci-2")
    stored = w.service_principals.get(sp.id)
    assert (stored.display_name, stored.application_id) == ("ci-2", sp.application_id)

    user = w.users.create(user_name="ada@example.com")
    w.users.update(user.id, display_name="Ada")
    w.users.update(user.id, display_name="Ada", user_name="other@example.com")
    _patch(w, "Users", user.id, {"op": "replace", "path": "userName", "value": "other@example.com"})
    stored = w.users.get(user.id)
    assert (stored.display_name, stored.user_name) == ("Ada", "ada@example.com")

    group = w.groups.create(display_name="team")
    w.groups.update(group.id, external_id="ext")
    assert w.groups.get(group.id).display_name == "team"
    w.groups.update(group.id, display_name="renamed")
    assert w.groups.get(group.id).display_name == "renamed"


@pytest.mark.parametrize("resource, name", [("Users", "userName"), ("Groups", "displayName")])
def test_create_needs_a_name(workspace_client: WorkspaceClient, resource: str, name: str):
    with pytest.raises(BadRequest, match=name):
        workspace_client.api_client.do("POST", f"{SCIM}/{resource}", body={"externalId": "x"})


def test_user_names_differ_by_more_than_case(workspace_client: WorkspaceClient, users: list):
    with pytest.raises(ResourceConflict, match="already exists"):
        workspace_client.users.create(user_name="ADA@example.com")


# ----------------------------------------------------------------------------- SCIM lists


@pytest.mark.parametrize(
    "scim_filter",
    [
        'USERNAME eq "ada@example.com"',
        "userName eq 'ada@example.com'",
        'name.givenName eq "Ada"',
        'emails.value sw "a"',
    ],
)
def test_filter_finds_the_user(workspace_client: WorkspaceClient, scim_filter: str):
    email = iam.ComplexValue(value="ada@example.com")
    workspace_client.users.create(user_name="ada@example.com", name=iam.Name(given_name="Ada"), emails=[email])
    workspace_client.users.create(user_name="bob@example.com")
    assert [u.user_name for u in workspace_client.users.list(filter=scim_filter)] == ["ada@example.com"]


def test_filter_keeps_an_apostrophe(workspace_client: WorkspaceClient):
    workspace_client.groups.create(display_name="Ada's team")
    assert len(list(workspace_client.groups.list(filter='displayName eq "Ada\'s team"'))) == 1


def test_filter_rejects_two_quoted_expressions(workspace_client: WorkspaceClient):
    with pytest.raises(BadRequest, match="filter"):
        list(workspace_client.users.list(filter="userName eq 'a' or userName eq 'b'"))


def test_attributes_of_a_list(workspace_client: WorkspaceClient):
    name = iam.Name(given_name="Ada")
    user = workspace_client.users.create(user_name="ada@example.com", display_name="Ada", name=name)
    path = f"{SCIM}/Users/{user.id}"
    shown = workspace_client.api_client.do("GET", path, query={"attributes": "username,name.givenName"})
    assert set(shown) == {"id", "schemas", "userName", "name"}
    shown = workspace_client.api_client.do("GET", path, query={"excludedAttributes": "DisplayName,id"})
    assert set(shown) == {"id", "schemas", "userName", "name", "active"}


def test_sort_order_and_negative_count(workspace_client: WorkspaceClient, users: list):
    names = ["ada@example.com", "bob@example.com", "minilake-user"]
    order = iam.ListSortOrder
    for sort_order, expected in ((order.ASCENDING, names), (order.DESCENDING, names[::-1])):
        found = workspace_client.users.list(sort_by="userName", sort_order=sort_order)
        assert [u.user_name for u in found] == expected
    page = workspace_client.api_client.do("GET", f"{SCIM}/Users", query={"count": -1})
    assert (page["totalResults"], page["Resources"]) == (3, [])


# ------------------------------------------------------------------------- current user


def test_me_is_the_stored_user(workspace_client: WorkspaceClient):
    me = workspace_client.current_user.me()
    _patch(workspace_client, "Users", me.id, {"op": "replace", "path": "displayName", "value": "New name"})
    assert workspace_client.current_user.me().display_name == "New name"
    with pytest.raises(BadRequest, match="current user"):
        workspace_client.users.delete(me.id)
    assert workspace_client.users.get(me.id).display_name == "New name"


def test_snapshot_without_the_current_user_gets_it_back(monkeypatch: pytest.MonkeyPatch):
    """Earlier versions could delete the current user, and save that."""
    monkeypatch.setattr(scim, "_state", scim.new_directory())
    scim.restore_state({"Users": {"1": {"id": "1", "userName": "ada@example.com"}}})
    assert set(scim.get_state()["Users"]) == {"1", "minilake-user-1"}


# -------------------------------------------------------------------- workspace admin


def test_notification_destination_hides_its_secrets(workspace_client: WorkspaceClient):
    api = workspace_client.notification_destinations
    webhook = settings.GenericWebhookConfig(url="https://example.com/hook", username="u", password="not-a-password")
    created = api.create(display_name="hook", config=settings.Config(generic_webhook=webhook))
    assert created.destination_type is settings.DestinationType.WEBHOOK
    updated = api.update(created.id, display_name="renamed")
    for answer in (created, updated, api.get(created.id)):
        assert answer.config.as_dict() == {
            "generic_webhook": {"url_set": True, "username_set": True, "password_set": True}
        }
    email = settings.Config(email=settings.EmailConfig(addresses=["a@example.com"]))
    assert api.update(created.id, config=email).config.email.addresses == ["a@example.com"]


def test_git_credential_keeps_its_id(workspace_client: WorkspaceClient):
    credential_id = workspace_client.git_credentials.create(git_provider="gitHub").credential_id
    path = f"/api/2.0/git-credentials/{credential_id}"
    workspace_client.api_client.do("PATCH", path, body={"credential_id": 77, "git_username": "ada"})
    stored = workspace_client.git_credentials.get(credential_id)
    assert (stored.credential_id, stored.git_username) == (credential_id, "ada")


def test_init_script_positions(workspace_client: WorkspaceClient):
    """The rules are in the description of `position` in the SDK."""
    api = workspace_client.global_init_scripts

    def order() -> list:
        return [(s.name, s.position) for s in api.list()]

    ids = {name: api.create(name, SCRIPT).script_id for name in "ab"}
    ids["c"] = api.create("c", SCRIPT, position=0).script_id
    assert order() == [("c", 0), ("a", 1), ("b", 2)]
    ids["d"] = api.create("d", SCRIPT, position=10).script_id
    assert order() == [("c", 0), ("a", 1), ("b", 2), ("d", 3)]
    api.update(ids["c"], "c", SCRIPT, position=3)
    assert order() == [("a", 0), ("b", 1), ("d", 2), ("c", 3)]
    api.update(ids["d"], "d", SCRIPT, position=0)
    assert order() == [("d", 0), ("a", 1), ("b", 2), ("c", 3)]
    api.delete(ids["a"])
    # A script that is sent back as it is does not move.
    api.update(ids["b"], "b", SCRIPT, position=2)
    api.update(ids["b"], "b2", SCRIPT)
    assert order() == [("d", 0), ("b2", 2), ("c", 3)]


@pytest.mark.parametrize("prefix", ["/api/2.0", ACCOUNT])
@pytest.mark.parametrize(
    "method, change",
    [
        ("PUT", None),
        ("PUT", {"label": ""}),
        ("PUT", {"ip_addresses": ["not-an-ip"]}),
        ("PATCH", {"label": ""}),
        ("PATCH", {"list_type": "MAYBE"}),
        ("PATCH", {"ip_addresses": ["not-an-ip"]}),
    ],
)
def test_ip_access_list_rejects_invalid_fields(
    workspace_client: WorkspaceClient, prefix: str, method: str, change: dict | None
):
    do, path = workspace_client.api_client.do, f"{prefix}/ip-access-lists"
    valid = {"label": "office", "list_type": "ALLOW", "ip_addresses": ["192.0.2.1", "198.51.100.0/24"]}
    created = do("POST", path, body=valid)["ip_access_list"]
    path = f"{path}/{created['list_id']}"
    if method == "PUT":
        change = valid | {"enabled": True} | change if change else {}
    with pytest.raises(BadRequest):
        do(method, path, body=change)
    assert do("GET", path)["ip_access_list"] == created
    do("PATCH", path, body={"ip_addresses": []})
    assert do("GET", path)["ip_access_list"]["address_count"] == 0


@pytest.mark.parametrize("prefix", ["/api/2.0", ACCOUNT])
def test_new_ip_access_list_rejects_an_invalid_address(workspace_client: WorkspaceClient, prefix: str):
    body = {"label": "office", "list_type": "ALLOW", "ip_addresses": ["not-an-ip"]}
    with pytest.raises(BadRequest, match="not-an-ip"):
        workspace_client.api_client.do("POST", f"{prefix}/ip-access-lists", body=body)


# --------------------------------------------------------------------- account identity


def test_v2_identity_rejects_a_wrong_type(account_client: AccountClient):
    do = account_client.api_client.do
    for kind, body in (("users", {"username": "a@example.com", "external_id": 1}), ("groups", {"group_name": 7})):
        with pytest.raises(BadRequest):
            do("POST", f"{V2}/{kind}", body=body)
    user_id = do("POST", f"{V2}/users", body={"username": "ada@example.com"})["user_id"]
    with pytest.raises(BadRequest):
        do("PATCH", f"{V2}/users/{user_id}", body={"external_id": ["x"]})
    group_id = do("POST", f"{V2}/groups", body={"group_name": "team"})["group_id"]
    for path, field, name in (
        (f"users/{user_id}", "username", "ada@example.com"),
        (f"groups/{group_id}", "group_name", "team"),
    ):
        assert do("PATCH", f"{V2}/{path}", query={"update_mask": field}, body={})[field] == name


def test_parent_groups_of_an_older_version(monkeypatch: pytest.MonkeyPatch):
    """Version 1.10 gave a UUID to each group, and a group could have no name."""
    monkeypatch.setattr(store, "_state", {"accounts": {}})
    user = {"id": "1", "userName": "minilake-user"}
    groups = {i: {"id": i, "members": [{"value": "1"}]} for i in ("20", "3", "aaaaaaaa-2222-3333-4444-555555555555")}
    store.restore_state({"accounts": {"acct": {"scim": {"Users": {"1": user}, "Groups": groups}}}})
    found = [g["group_id"] for g in account_identity._my_groups("acct")]
    assert found == ["aaaaaaaa-2222-3333-4444-555555555555", "3", "20"]


# ---------------------------------------------------------------------- account records


def _workspace(client: AccountClient, name: str, region: str = "us-east-1") -> int:
    role = provisioning.CreateCredentialStsRole(role_arn="arn:aws:iam::123456789012:role/cross-account")
    credentials = client.credentials.create(name, provisioning.CreateCredentialAwsCredentials(sts_role=role))
    storage = client.storage.create(name, provisioning.RootBucketInfo("my-root-bucket"))
    workspace = client.workspaces.create_and_wait(
        workspace_name=name,
        aws_region=region,
        credentials_id=credentials.credentials_id,
        storage_configuration_id=storage.storage_configuration_id,
    )
    return workspace.workspace_id


def test_deleted_workspace_leaves_the_network_config(account_client: AccountClient):
    do = account_client.api_client.do
    workspace_id = _workspace(account_client, "east")
    path = f"{ACCOUNT}/network-connectivity-configs"
    config_id = do("POST", path, body={"name": "one", "region": "us-east-1"})["network_connectivity_config_id"]
    do("PATCH", f"{ACCOUNT}/workspaces/{workspace_id}", body={"network_connectivity_config_id": config_id})
    payer = {"billing_workspace_id": workspace_id}
    do("PATCH", f"{path}/{config_id}", query={"update_mask": "billing_workspace_id"}, body=payer)

    account_client.workspaces.delete(workspace_id)
    assert "billing_workspace_id" not in do("GET", f"{path}/{config_id}")
    assert do("PATCH", f"{path}/{config_id}", query={"update_mask": "name"}, body={"name": "two"})["name"] == "two"


def test_workspace_in_a_recovery_record_cannot_be_deleted(account_client: AccountClient):
    do = account_client.api_client.do
    east, west = _workspace(account_client, "east"), _workspace(account_client, "west", "us-west-2")
    do("POST", f"{RECOVERY}/stable-urls", query={"stable_url_id": "prod"}, body={"initial_workspace_id": str(east)})
    group = {
        "regions": ["us-east-1", "us-west-2"],
        "initial_primary_region": "us-east-1",
        "workspace_sets": [{"name": "prod", "workspace_ids": [str(west)]}],
    }
    do("POST", f"{RECOVERY}/failover-groups", query={"failover_group_id": "main"}, body=group)
    for workspace_id, record in ((east, "stable-urls/prod"), (west, "failover-groups/main")):
        with pytest.raises(ResourceConflict, match=record):
            account_client.workspaces.delete(workspace_id)
        do("DELETE", f"{RECOVERY}/{record}")
        account_client.workspaces.delete(workspace_id)
        with pytest.raises(NotFound):
            account_client.workspaces.get(workspace_id)


def test_failover_group_keeps_its_primary_region(account_client: AccountClient):
    do, path = account_client.api_client.do, f"{RECOVERY}/failover-groups/main"
    group = {"regions": ["us-east-1", "us-west-2"], "initial_primary_region": "us-east-1", "workspace_sets": []}
    do("POST", f"{RECOVERY}/failover-groups", query={"failover_group_id": "main"}, body=group)
    do("POST", f"{path}/failover", body={"target_primary_region": "us-west-2", "failover_type": "FORCED"})
    with pytest.raises(BadRequest, match="us-west-2"):
        do("PATCH", path, query={"update_mask": "regions"}, body={"regions": ["us-east-1"]})
    assert do("GET", path)["regions"] == ["us-east-1", "us-west-2"]


def test_new_metastore_rejects_an_unknown_root_credential(account_client: AccountClient):
    body = {"metastore_info": {"name": "main", "storage_root_credential_id": "unknown"}}
    with pytest.raises(BadRequest, match="unknown"):
        account_client.api_client.do("POST", f"{ACCOUNT}/metastores", body=body)


def test_budget_policies_are_sorted_and_filtered(account_client: AccountClient):
    api = account_client.budget_policy
    for name in ("zeta", "Beta", "alpha"):
        api.create(policy=billing.BudgetPolicy(policy_name=name))

    def names(**query) -> list:
        return [p.policy_name for p in api.list(**query)]

    assert names() == ["alpha", "Beta", "zeta"]
    assert names(sort_spec=billing.SortSpec(descending=True)) == ["zeta", "Beta", "alpha"]
    assert names(filter_by=billing.Filter(policy_name="ETA")) == ["Beta", "zeta"]
