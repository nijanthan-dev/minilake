"""The newer routes and fields of features that MiniLake had before, through the real SDK."""

import io
import json
from dataclasses import replace

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import InvalidParameterValue, NotFound, ResourceAlreadyExists
from databricks.sdk.service import catalog, iamv2, sql


@pytest.fixture
def warehouse_id(workspace_client: WorkspaceClient):
    created = workspace_client.warehouses.create(name="newer-routes", cluster_size="Small").id
    yield created
    workspace_client.warehouses.delete(created)


@pytest.fixture
def schema(workspace_client: WorkspaceClient):
    workspace_client.catalogs.create("newer_cat", comment="first", storage_root="s3://lake/root")
    yield "newer_cat.default"
    workspace_client.catalogs.delete("newer_cat", force=True)


# ------------------------------------------------------------------------------ warehouses


@pytest.mark.crud
def test_edit_changes_only_the_given_fields(workspace_client, warehouse_id):
    workspace_client.warehouses.edit(warehouse_id, name="edited", max_num_clusters=3)
    warehouse = workspace_client.warehouses.get(warehouse_id)
    assert (warehouse.name, warehouse.max_num_clusters, warehouse.cluster_size) == ("edited", 3, "Small")
    assert warehouse.health.status is sql.Status.HEALTHY
    assert warehouse_id in warehouse.jdbc_url
    with pytest.raises(NotFound):
        workspace_client.warehouses.edit("no-such-warehouse", name="x")


@pytest.mark.crud
def test_warehouse_settings(workspace_client):
    pairs = [sql.EndpointConfPair(key="ANSI_MODE", value="true")]
    workspace_client.warehouses.set_workspace_warehouse_config(
        sql_configuration_parameters=sql.RepeatedEndpointConfPairs(configuration_pairs=pairs)
    )
    found = workspace_client.warehouses.get_workspace_warehouse_config()
    assert found.sql_configuration_parameters.configuration_pairs == pairs


@pytest.mark.crud
def test_default_warehouse_override(workspace_client, warehouse_id):
    api = workspace_client.warehouses
    kind = sql.DefaultWarehouseOverrideType
    custom = sql.DefaultWarehouseOverride(type=kind.CUSTOM, warehouse_id=warehouse_id)
    created = api.create_default_warehouse_override(custom, "someone")
    assert (created.name, created.warehouse_id) == ("default-warehouse-overrides/someone", warehouse_id)
    assert [o.name for o in api.list_default_warehouse_overrides()] == [created.name]
    with pytest.raises(ResourceAlreadyExists):
        api.create_default_warehouse_override(custom, "someone")
    api.delete_default_warehouse_override(created.name)
    with pytest.raises(NotFound):
        api.get_default_warehouse_override(created.name)


# -------------------------------------------------------------------------------------- SQL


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


@pytest.mark.crud
def test_permissions_of_a_warehouse_through_the_older_api(workspace_client, warehouse_id):
    api = workspace_client.dbsql_permissions
    api.set(
        sql.ObjectTypePlural.DATA_SOURCES,
        warehouse_id,
        access_control_list=[sql.AccessControl(group_name="analysts", permission_level=sql.PermissionLevel.CAN_RUN)],
    )
    entries = api.get(sql.ObjectTypePlural.DATA_SOURCES, warehouse_id).access_control_list
    assert [(e.group_name, e.permission_level) for e in entries] == [("analysts", sql.PermissionLevel.CAN_RUN)]
    newer = workspace_client.permissions.get("warehouses", warehouse_id).access_control_list
    assert newer[0].group_name == "analysts"


@pytest.fixture
def alert(workspace_client, warehouse_id):
    def make(threshold: float, query: str = "SELECT 5 AS n", aggregation=None) -> sql.AlertV2:
        evaluation = sql.AlertV2Evaluation(
            source=sql.AlertV2OperandColumn(name="n", aggregation=aggregation),
            comparison_operator=sql.ComparisonOperator.GREATER_THAN,
            threshold=sql.AlertV2Operand(value=sql.AlertV2OperandValue(double_value=threshold)),
        )
        schedule = sql.CronSchedule(quartz_cron_schedule="0 0 8 * * ?", timezone_id="UTC")
        return workspace_client.alerts_v2.create_alert(
            sql.AlertV2(
                display_name="n is high",
                query_text=query,
                warehouse_id=warehouse_id,
                evaluation=evaluation,
                schedule=schedule,
            )
        )

    return make


@pytest.mark.crud
def test_alerts_v2(workspace_client, alert):
    api = workspace_client.alerts_v2
    made = alert(3)
    assert made.id in [a.id for a in api.list_alerts()]
    changed = api.update_alert(made.id, replace(made, display_name="renamed", query_text="SELECT 9"), "display_name")
    assert (changed.display_name, changed.query_text) == ("renamed", "SELECT 5 AS n")
    api.trash_alert(made.id)
    assert made.id not in [a.id for a in api.list_alerts()]


# ------------------------------------------------------------------------------- tokens


@pytest.mark.crud
def test_token_management(workspace_client):
    token_id = workspace_client.tokens.create(comment="mine").token_info.token_id
    found = workspace_client.token_management.get(token_id).token_info
    assert (found.comment, found.created_by_username) == ("mine", workspace_client.current_user.me().user_name)
    assert token_id in [t.token_id for t in workspace_client.token_management.list()]
    workspace_client.token_management.delete(token_id)
    assert token_id not in [t.token_id for t in workspace_client.tokens.list()]


@pytest.mark.crud
def test_token_on_behalf_of_a_service_principal(workspace_client):
    principal = workspace_client.service_principals.create(display_name="robot")
    made = workspace_client.token_management.create_obo_token(principal.application_id, comment="ci")
    assert made.token_value
    by_name = workspace_client.token_management.list(created_by_username=principal.application_id)
    assert [t.token_id for t in by_name] == [made.token_info.token_id]
    with pytest.raises(NotFound):
        workspace_client.token_management.create_obo_token("no-such-application")


# ---------------------------------------------------------------------------- identity v2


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


# ----------------------------------------------------------------- Unity Catalog, workspace


@pytest.mark.crud
def test_unity_catalog_fields(workspace_client, schema):
    found = workspace_client.catalogs.get("newer_cat")
    assert (found.full_name, found.catalog_type) == ("newer_cat", catalog.CatalogType.MANAGED_CATALOG)
    assert (found.storage_root, found.metastore_id) == (
        "s3://lake/root",
        workspace_client.metastores.summary().metastore_id,
    )
    changed = workspace_client.catalogs.update("newer_cat", isolation_mode=catalog.CatalogIsolationMode.ISOLATED)
    assert (changed.isolation_mode, changed.comment) == (catalog.CatalogIsolationMode.ISOLATED, "first")
    first = workspace_client.schemas.get(schema)
    assert first.schema_id and first.schema_id == workspace_client.schemas.get(schema).schema_id


@pytest.mark.crud
def test_lists_have_pages(workspace_client, schema):
    for name in ("a", "b", "c"):
        workspace_client.schemas.create(name, "newer_cat")
    path, query = "/api/2.1/unity-catalog/schemas", {"catalog_name": "newer_cat", "max_results": 2}
    first = workspace_client.api_client.do("GET", path, query=query)
    assert len(first["schemas"]) == 2 and first["next_page_token"]
    names = [s.name for s in workspace_client.schemas.list("newer_cat", max_results=2)]
    assert sorted(names) == ["a", "b", "c", "default"]
    with pytest.raises(InvalidParameterValue):
        list(workspace_client.schemas.list("newer_cat", page_token="not-a-token"))


@pytest.mark.crud
def test_volume_rename_keeps_files_and_grants(workspace_client, schema):
    volume = workspace_client.volumes.create("newer_cat", "default", "raw", catalog.VolumeType.MANAGED)
    workspace_client.files.upload("/Volumes/newer_cat/default/raw/a.txt", io.BytesIO(b"hello"))
    change = catalog.PermissionsChange(principal="analysts", add=[catalog.Privilege.READ_VOLUME])
    workspace_client.grants.update("VOLUME", volume.full_name, changes=[change])
    renamed = workspace_client.volumes.update(volume.full_name, new_name="clean")
    assert (renamed.full_name, renamed.volume_id) == ("newer_cat.default.clean", volume.volume_id)
    assert workspace_client.files.download("/Volumes/newer_cat/default/clean/a.txt").contents.read() == b"hello"
    grants = workspace_client.grants.get("VOLUME", renamed.full_name).privilege_assignments
    assert [g.principal for g in grants] == ["analysts"]
    with pytest.raises(NotFound):
        workspace_client.volumes.read(volume.full_name)


@pytest.mark.crud
def test_temporary_credentials_have_both_versions(workspace_client, schema):
    volume = workspace_client.volumes.create("newer_cat", "default", "vended", catalog.VolumeType.MANAGED)
    api = workspace_client.temporary_volume_credentials
    api.generate_temporary_volume_credentials(volume_id=volume.volume_id)
    with pytest.raises(NotFound):
        api.generate_temporary_volume_credentials(volume_id="no-such-volume")
    workspace_client.temporary_path_credentials.generate_temporary_path_credentials(
        "s3://lake/x", catalog.PathOperation.PATH_READ
    )


@pytest.mark.crud
def test_workspace_list_version_3(workspace_client):
    for name in ("one", "two", "three"):
        workspace_client.workspace.mkdirs(f"/Shared/newer/{name}")
    query = {"parent": "/Shared/newer", "page_size": 2}
    first = workspace_client.api_client.do("GET", "/api/3.0/workspace/list", query=query)
    assert len(first["objects"]) == 2
    query["page_token"] = first["next_page_token"]
    last = workspace_client.api_client.do("GET", "/api/3.0/workspace/list", query=query)
    assert len(last["objects"]) == 1 and "next_page_token" not in last
    assert {o["path"] for o in first["objects"] + last["objects"]} == {
        f"/Shared/newer/{n}" for n in ("one", "two", "three")
    }
