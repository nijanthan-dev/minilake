"""Fields, pages and renames of Unity Catalog objects, through the real SDK."""

import io

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import InvalidParameterValue, NotFound
from databricks.sdk.service import catalog


@pytest.fixture
def schema(workspace_client: WorkspaceClient):
    workspace_client.catalogs.create("newer_cat", comment="first", storage_root="s3://lake/root")
    yield "newer_cat.default"
    workspace_client.catalogs.delete("newer_cat", force=True)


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
