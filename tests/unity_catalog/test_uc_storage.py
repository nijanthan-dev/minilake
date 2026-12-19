"""Storage credentials and external locations, through the official SDK and through SQL."""

import pytest
from databricks.sdk.errors import AlreadyExists, BadRequest, InvalidParameterValue, NotFound, ResourceConflict
from databricks.sdk.service import catalog
from databricks.sdk.service.catalog import (
    AwsIamRole,
    AwsIamRoleRequest,
    AzureManagedIdentityRequest,
    AzureServicePrincipal,
    CredentialPurpose,
    Privilege,
    ValidationResultResult,
)

ROLE = AwsIamRoleRequest(role_arn="arn:aws:iam::123456789012:role/data")


@pytest.fixture
def ws(workspace_client):
    workspace_client.storage_credentials.create(name="cred", aws_iam_role=ROLE, comment="c")
    yield workspace_client


def sql(client, statement):
    warehouse = next(iter(client.warehouses.list()), None) or client.warehouses.create(name="w")
    return client.statement_execution.execute_statement(statement=statement, warehouse_id=warehouse.id).result


@pytest.mark.workflow
def test_credential_from_start_to_end(ws):
    credential = ws.storage_credentials.get("cred")
    assert credential.aws_iam_role.role_arn == ROLE.role_arn
    assert credential.aws_iam_role.external_id and credential.aws_iam_role.unity_catalog_iam_arn
    assert (credential.comment, credential.read_only, credential.id is not None) == ("c", False, True)
    with pytest.raises((AlreadyExists, ResourceConflict)):
        ws.storage_credentials.create(name="CRED", aws_iam_role=ROLE)

    changed = ws.storage_credentials.update("cred", new_name="renamed", comment="d", read_only=True)
    assert (changed.name, changed.comment, changed.read_only, changed.id) == ("renamed", "d", True, credential.id)
    assert changed.aws_iam_role == credential.aws_iam_role
    assert [c.name for c in ws.storage_credentials.list()] == ["renamed"]
    ws.storage_credentials.delete("renamed")
    with pytest.raises(NotFound):
        ws.storage_credentials.get("renamed")


@pytest.mark.error
def test_other_clouds_and_no_secret_comes_back(workspace_client):
    create = workspace_client.storage_credentials.create
    azure = create(
        name="mi", azure_managed_identity=AzureManagedIdentityRequest(access_connector_id="/subscriptions/x")
    )
    assert azure.azure_managed_identity.credential_id
    principal = AzureServicePrincipal(directory_id="d", application_id="a", client_secret="hidden-value")
    create(name="sp", azure_service_principal=principal)
    reply = workspace_client.api_client.do("GET", "/api/2.1/unity-catalog/storage-credentials/sp")
    assert reply["azure_service_principal"] == {"directory_id": "d", "application_id": "a"}
    with pytest.raises(InvalidParameterValue, match="needs one of"):
        create(name="none")


@pytest.mark.workflow
def test_location_from_start_to_end(ws):
    made = ws.external_locations.create(name="raw-data", url="s3://bucket/raw", credential_name="cred")
    assert (made.credential_id, made.read_only) == (ws.storage_credentials.get("cred").id, False)
    changed = ws.external_locations.update("raw-data", url="s3://bucket/new", comment="x", read_only=True)
    assert (changed.url, changed.comment, changed.read_only) == ("s3://bucket/new", "x", True)
    ws.storage_credentials.update("cred", new_name="cred2")
    assert ws.external_locations.get("raw-data").credential_name == "cred2"
    with pytest.raises(InvalidParameterValue, match="dependent"):
        ws.storage_credentials.delete("cred2")
    assert ws.external_locations.update("raw-data", new_name="raw2").url == "s3://bucket/new"
    assert [x.name for x in ws.external_locations.list()] == ["raw2"]
    ws.external_locations.delete("raw2")
    ws.storage_credentials.delete("cred2")


@pytest.mark.workflow
@pytest.mark.parametrize("url", ["s3://bucket/raw/inner", "s3://bucket", "s3://bucket/raw/"])
def test_locations_do_not_overlap(ws, url):
    ws.external_locations.create(name="raw", url="s3://bucket/raw", credential_name="cred")
    ws.external_locations.create(name="beside", url="s3://bucket/raw2", credential_name="cred")
    with pytest.raises(InvalidParameterValue, match="LOCATION_OVERLAP"):
        ws.external_locations.create(name="other", url=url, credential_name="cred")


@pytest.mark.error
def test_wrong_requests_change_nothing(ws):
    create = ws.external_locations.create
    with pytest.raises(NotFound, match="'nope'"):
        create(name="a", url="s3://b", credential_name="nope")
    with pytest.raises(InvalidParameterValue, match="storage URL"):
        create(name="a", url="http://b", credential_name="cred")
    with pytest.raises(InvalidParameterValue, match="valid name"):
        create(name="a b", url="s3://b", credential_name="cred")
    create(name="a", url="s3://b", credential_name="cred")
    with pytest.raises(NotFound):
        ws.external_locations.update("a", new_name="z", credential_name="nope")
    assert [(x.name, x.credential_name) for x in ws.external_locations.list()] == [("a", "cred")]


@pytest.mark.workflow
def test_a_used_location_needs_force(ws, tmp_path):
    folder = tmp_path.as_uri()
    ws.external_locations.create(name="local", url=folder, credential_name="cred")
    ws.catalogs.create(name="loc")
    ws.schemas.create(name="s", catalog_name="loc")
    ws.api_client.do(
        "POST",
        "/api/2.1/unity-catalog/volumes",
        body={
            "catalog_name": "loc",
            "schema_name": "s",
            "name": "v",
            "volume_type": "EXTERNAL",
            "storage_location": f"{folder}/v",
        },
    )
    with pytest.raises(InvalidParameterValue, match="loc.s.v"):
        ws.external_locations.delete("local")
    assert ws.volumes.read("loc.s.v").storage_location == f"{folder}/v"
    ws.external_locations.delete("local", force=True)


@pytest.mark.workflow
def test_service_credentials_are_separate(ws):
    role = AwsIamRole(role_arn=ROLE.role_arn)
    ws.credentials.create_credential(name="svc", purpose=CredentialPurpose.SERVICE, aws_iam_role=role)
    assert [c.name for c in ws.storage_credentials.list()] == ["cred"]
    assert [c.name for c in ws.credentials.list_credentials(purpose=CredentialPurpose.SERVICE)] == ["svc"]
    assert len(list(ws.credentials.list_credentials())) == 2
    with pytest.raises(NotFound):
        ws.external_locations.create(name="a", url="s3://b", credential_name="svc")
    ws.credentials.delete_credential("svc")


@pytest.mark.workflow
def test_validate_says_that_it_checks_nothing(ws):
    checked = ws.storage_credentials.validate(storage_credential_name="cred", url="s3://bucket")
    assert {r.result for r in checked.results} == {ValidationResultResult.SKIP}
    with pytest.raises(NotFound):
        ws.storage_credentials.validate(storage_credential_name="nope", url="s3://bucket")


@pytest.mark.workflow
def test_grants_go_with_the_object(ws):
    path = "/api/2.1/unity-catalog/permissions/EXTERNAL_LOCATION"
    ws.external_locations.create(name="a", url="s3://b", credential_name="cred")
    change = {"changes": [{"principal": "users", "add": [Privilege.READ_FILES.value]}]}
    ws.api_client.do("PATCH", f"{path}/a", body=change)
    ws.external_locations.update("a", new_name="b")
    assert ws.api_client.do("GET", f"{path}/b")["privilege_assignments"][0]["principal"] == "users"
    ws.external_locations.delete("b")
    ws.external_locations.create(name="b", url="s3://b", credential_name="cred")
    assert not ws.api_client.do("GET", f"{path}/b").get("privilege_assignments")


@pytest.mark.workflow
def test_sql(ws):
    create = "CREATE EXTERNAL LOCATION {} `raw-1` URL 's3://b/raw' WITH (STORAGE CREDENTIAL cred) COMMENT 'it''s' -- x"
    sql(ws, create.format(""))
    with pytest.raises((AlreadyExists, ResourceConflict, BadRequest)):
        sql(ws, create.format(""))
    sql(ws, create.format("IF NOT EXISTS"))
    assert sql(ws, "SHOW EXTERNAL LOCATIONS").data_array == [["raw-1", "s3://b/raw", "it's"]]
    assert sql(ws, "show storage credentials;").data_array == [["cred", "c"]]
    sql(ws, "ALTER EXTERNAL LOCATION `raw-1` SET URL 's3://b/two'")
    sql(ws, "ALTER EXTERNAL LOCATION `raw-1` RENAME TO raw2")
    assert sql(ws, "DESCRIBE EXTERNAL LOCATION raw2").data_array[0][:3] == ["raw2", "s3://b/two", "cred"]
    sql(ws, "DROP EXTERNAL LOCATION raw2")
    sql(ws, "DROP EXTERNAL LOCATION IF EXISTS raw2")
    sql(ws, "DROP STORAGE CREDENTIAL cred FORCE")
    assert sql(ws, "SHOW STORAGE CREDENTIALS").data_array in (None, [])


@pytest.mark.error
def test_temporary_service_credential(workspace_client):
    api = workspace_client.credentials
    role = catalog.AwsIamRole(role_arn="arn:aws:iam::123456789012:role/service")
    api.create_credential("svc", purpose=catalog.CredentialPurpose.SERVICE, aws_iam_role=role)
    assert api.generate_temporary_service_credential("svc").aws_temp_credentials is None
    with pytest.raises(NotFound):
        api.generate_temporary_service_credential("no-such-credential")
