"""Connections, tags, policies, bindings, secrets and lineage, through the real SDK."""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import BadRequest, NotFound, ResourceAlreadyExists, ResourceConflict
from databricks.sdk.service import catalog as uc
from databricks.sdk.service import qualitymonitorv2, tags


@pytest.fixture
def names(workspace_client: WorkspaceClient) -> dict:
    """A catalog, a schema in it, and the warehouse that makes a table there."""
    workspace_client.catalogs.create(name="gov")
    workspace_client.schemas.create(name="sales", catalog_name="gov")
    warehouse = workspace_client.warehouses.create(name="gov", cluster_size="Small").id
    workspace_client.statement_execution.execute_statement("CREATE TABLE gov.sales.orders (id INT)", warehouse)
    return {"catalog": "gov", "schema": "gov.sales", "table": "gov.sales.orders"}


@pytest.mark.crud
def test_connection_keeps_its_password_and_does_not_show_it(workspace_client: WorkspaceClient):
    options = {"host": "db.example", "port": "5432", "user": "reader", "password": "synthetic"}
    made = workspace_client.connections.create("pg", uc.ConnectionType.POSTGRESQL, options, comment="first")
    assert made.connection_id and made.full_name == "pg"
    assert made.options == {"host": "db.example", "port": "5432", "user": "reader"}
    changed = workspace_client.connections.update("pg", options=options | {"port": "5433"}, new_name="pg2")
    assert (changed.name, changed.full_name, changed.options["port"]) == ("pg2", "pg2", "5433")
    assert [c.name for c in workspace_client.connections.list()] == ["pg2"]
    workspace_client.connections.delete("pg2")
    with pytest.raises(NotFound):
        workspace_client.connections.get("pg2")


@pytest.mark.crud
def test_artifact_allowlist(workspace_client: WorkspaceClient):
    allowed = workspace_client.artifact_allowlists
    assert not allowed.get(uc.ArtifactType.LIBRARY_JAR).artifact_matchers
    matcher = uc.ArtifactMatcher(artifact="/Volumes/jars", match_type=uc.MatchType.PREFIX_MATCH)
    allowed.update(uc.ArtifactType.LIBRARY_JAR, [matcher])
    assert allowed.get(uc.ArtifactType.LIBRARY_JAR).artifact_matchers == [matcher]
    assert not allowed.get(uc.ArtifactType.INIT_SCRIPT).artifact_matchers


@pytest.mark.workflow
def test_governed_tag_takes_only_its_values(workspace_client: WorkspaceClient, names: dict):
    policy = tags.TagPolicy(tag_key="level", values=[tags.Value(name="low"), tags.Value(name="high")])
    assert workspace_client.tag_policies.create_tag_policy(policy).id
    put = workspace_client.entity_tag_assignments.create
    tag = uc.EntityTagAssignment(entity_name=names["table"], entity_type="tables", tag_key="level", tag_value="low")
    assert put(tag).tag_value == "low"
    with pytest.raises(BadRequest, match="low, high"):
        put(uc.EntityTagAssignment(entity_name=names["schema"], entity_type="schemas", tag_key="level", tag_value="x"))
    changed = workspace_client.entity_tag_assignments.update(
        "tables", names["table"], "level", uc.EntityTagAssignment("", "", "", tag_value="high"), "tag_value"
    )
    assert changed.tag_value == "high"
    assert [t.tag_key for t in workspace_client.entity_tag_assignments.list("tables", names["table"])] == ["level"]
    workspace_client.tables.delete(names["table"])
    assert not list(workspace_client.entity_tag_assignments.list("tables", names["table"]))
    workspace_client.tag_policies.delete_tag_policy("level")
    assert not list(workspace_client.tag_policies.list_tag_policies())


@pytest.mark.crud
def test_workspace_object_tags(workspace_client: WorkspaceClient):
    api = workspace_client.workspace_entity_tag_assignments
    api.create_tag_assignment(tags.TagAssignment(entity_type="dashboards", entity_id="d1", tag_key="owner"))
    tag = tags.TagAssignment(entity_type="dashboards", entity_id="d1", tag_key="owner", tag_value="me")
    assert api.update_tag_assignment("dashboards", "d1", "owner", tag, "tag_value").tag_value == "me"
    assert len(list(api.list_tag_assignments("dashboards", "d1"))) == 1
    api.delete_tag_assignment("dashboards", "d1", "owner")
    with pytest.raises(NotFound):
        api.get_tag_assignment("dashboards", "d1", "owner")


@pytest.mark.crud
def test_access_policy(workspace_client: WorkspaceClient, names: dict):
    policy = uc.PolicyInfo(
        name="only_mine",
        to_principals=["analysts"],
        for_securable_type=uc.SecurableType.TABLE,
        on_securable_type=uc.SecurableType.SCHEMA,
        on_securable_fullname=names["schema"],
        policy_type=uc.PolicyType.POLICY_TYPE_ROW_FILTER,
        row_filter=uc.RowFilterOptions(function_name="gov.sales.mine"),
    )
    assert workspace_client.policies.create_policy(policy).id
    with pytest.raises(ResourceAlreadyExists):
        workspace_client.policies.create_policy(policy)
    policy.comment = "new"
    changed = workspace_client.policies.update_policy(
        "SCHEMA", names["schema"], "only_mine", policy, update_mask="comment"
    )
    assert changed.comment == "new" and changed.row_filter.function_name == "gov.sales.mine"
    assert not list(workspace_client.policies.list_policies("TABLE", names["table"]))
    inherited = workspace_client.policies.list_policies("TABLE", names["table"], include_inherited=True)
    assert [p.name for p in inherited] == ["only_mine"]
    workspace_client.policies.delete_policy("SCHEMA", names["schema"], "only_mine")


@pytest.mark.error
def test_access_policy_needs_its_function(workspace_client: WorkspaceClient, names: dict):
    policy = uc.PolicyInfo(
        name="p",
        to_principals=["a"],
        for_securable_type=uc.SecurableType.TABLE,
        on_securable_type=uc.SecurableType.SCHEMA,
        on_securable_fullname=names["schema"],
        policy_type=uc.PolicyType.POLICY_TYPE_COLUMN_MASK,
    )
    with pytest.raises(BadRequest, match="column_mask.function_name"):
        workspace_client.policies.create_policy(policy)


@pytest.mark.crud
def test_workspace_bindings(workspace_client: WorkspaceClient, names: dict):
    api, read_only = workspace_client.workspace_bindings, uc.WorkspaceBindingBindingType.BINDING_TYPE_READ_ONLY
    api.update_bindings("catalog", "gov", add=[uc.WorkspaceBinding(workspace_id=7, binding_type=read_only)])
    assert api.update("gov", assign_workspaces=[8]).workspaces == [7, 8]
    assert [b.binding_type.value[-5:] for b in api.get_bindings("catalog", "gov")] == ["_ONLY", "WRITE"]
    api.update_bindings("catalog", "gov", remove=[uc.WorkspaceBinding(workspace_id=7)])
    assert api.get("gov").workspaces == [8]
    with pytest.raises(NotFound):
        api.get("no_such_catalog")


@pytest.mark.crud
def test_system_schemas(workspace_client: WorkspaceClient):
    metastore = workspace_client.metastores.summary().metastore_id
    workspace_client.system_schemas.enable(metastore, "billing")
    states = {s.schema: s.state for s in workspace_client.system_schemas.list(metastore)}
    assert (states["billing"], states["access"]) == ("ENABLE_COMPLETED", "AVAILABLE")
    workspace_client.system_schemas.disable(metastore, "billing")
    with pytest.raises(NotFound):
        workspace_client.system_schemas.enable(metastore, "no_such_schema")


@pytest.mark.crud
def test_metastore_create_update_delete(workspace_client: WorkspaceClient):
    made = workspace_client.metastores.create("second", region="eu-west-1", storage_root="s3://synthetic/uc")
    assert workspace_client.metastores.update(made.metastore_id, new_name="third").name == "third"
    assert len(list(workspace_client.metastores.list())) == 2
    workspace_client.metastores.delete(made.metastore_id, force=True)
    own = workspace_client.metastores.current()
    assert workspace_client.metastores.update(own.metastore_id, owner="admins").owner == "admins"
    assert workspace_client.metastores.summary().owner == "admins"


@pytest.mark.error
def test_the_workspace_keeps_its_metastore(workspace_client: WorkspaceClient):
    own = workspace_client.metastores.current()
    with pytest.raises(ResourceConflict):
        workspace_client.metastores.delete(own.metastore_id)
    other = workspace_client.metastores.create("other").metastore_id
    with pytest.raises(BadRequest, match="always uses"):
        workspace_client.metastores.assign(own.workspace_id, other, "main")
    workspace_client.metastores.update_assignment(own.workspace_id, default_catalog_name="gov")
    assert workspace_client.metastores.current().default_catalog_name == "gov"


@pytest.mark.crud
def test_resource_quotas_count_real_objects(workspace_client: WorkspaceClient, names: dict):
    quota = workspace_client.resource_quotas.get_quota("SCHEMA", names["schema"], "table-quota").quota_info
    workspace_client.volumes.create("gov", "sales", "files", uc.VolumeType.MANAGED)
    found = {(q.parent_full_name, q.quota_name): q.quota_count for q in workspace_client.resource_quotas.list_quotas()}
    assert quota.quota_limit and found[("gov.sales", "volume-quota")] == 1 and found[("gov", "schema-quota")] >= 1
    with pytest.raises(NotFound):
        workspace_client.resource_quotas.get_quota("SCHEMA", names["schema"], "x-quota")


@pytest.mark.crud
def test_secret_value_only_on_request(workspace_client: WorkspaceClient, names: dict):
    api = workspace_client.secrets_uc
    secret = uc.Secret(name="key", catalog_name="gov", schema_name="sales", value="synthetic")
    assert api.create_secret(secret).full_name == "gov.sales.key"
    assert api.get_secret("gov.sales.key").value is None
    assert api.get_secret("gov.sales.key", include_value=True).effective_value == "synthetic"
    secret.value = "other"
    api.update_secret("gov.sales.key", secret, FieldMask(["value"]))
    assert api.get_secret("gov.sales.key", include_value=True).value == "other"
    assert [s.name for s in api.list_secrets(catalog_name="gov", schema_name="sales")] == ["key"]
    api.delete_secret("gov.sales.key")
    with pytest.raises(NotFound):
        api.get_secret("gov.sales.key")


@pytest.mark.workflow
def test_external_lineage_in_both_directions(workspace_client: WorkspaceClient, names: dict):
    system = uc.ExternalMetadata(name="crm", system_type=uc.SystemType.SALESFORCE, entity_type="object")
    assert workspace_client.external_metadata.create_external_metadata(system).id
    crm = uc.ExternalLineageObject(external_metadata=uc.ExternalLineageExternalMetadata(name="crm"))
    table = uc.ExternalLineageObject(table=uc.ExternalLineageTable(name=names["table"]))
    api = workspace_client.external_lineage
    api.create_external_lineage_relationship(uc.CreateRequestExternalLineage(source=crm, target=table))
    up = list(api.list_external_lineage_relationships(table, uc.LineageDirection.UPSTREAM))
    down = list(api.list_external_lineage_relationships(crm, uc.LineageDirection.DOWNSTREAM))
    assert up[0].external_metadata_info.name == "crm" and down[0].table_info.name == names["table"]
    assert not list(api.list_external_lineage_relationships(table, uc.LineageDirection.DOWNSTREAM))
    api.delete_external_lineage_relationship(uc.DeleteRequestExternalLineage(source=crm, target=table))
    assert not list(api.list_external_lineage_relationships(table, uc.LineageDirection.UPSTREAM))


@pytest.mark.crud
def test_access_requests(workspace_client: WorkspaceClient, names: dict):
    table = uc.Securable(type=uc.SecurableType.TABLE, full_name=names["table"])
    mail = uc.NotificationDestination(destination_id="a@b.example", destination_type=uc.DestinationType.EMAIL)
    api = workspace_client.rfa
    api.update_access_request_destinations(uc.AccessRequestDestinations(table, destinations=[mail]), "destinations")
    assert api.get_access_request_destinations("TABLE", names["table"]).destinations == [mail]
    wanted = uc.SecurablePermissions(securable=table, permissions=["SELECT"])
    answer = api.batch_create_access_requests(requests=[uc.CreateAccessRequest(securable_permissions=[wanted])])
    assert answer.responses[0].request_destinations[0].destinations == [mail]


@pytest.mark.crud
def test_quality_monitor(workspace_client: WorkspaceClient):
    api = workspace_client.quality_monitor_v2
    api.create_quality_monitor(qualitymonitorv2.QualityMonitor(object_type="schema", object_id="s1"))
    assert [m.object_id for m in api.list_quality_monitor()] == ["s1"]
    with pytest.raises(ResourceAlreadyExists):
        api.create_quality_monitor(qualitymonitorv2.QualityMonitor(object_type="schema", object_id="s1"))
    api.delete_quality_monitor("schema", "s1")
    with pytest.raises(NotFound):
        api.get_quality_monitor("schema", "s1")
