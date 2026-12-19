"""The libraries of a cluster, through the real SDK."""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound
from databricks.sdk.service.compute import Library, LibraryInstallStatus, PythonPyPiLibrary

SIX = Library(pypi=PythonPyPiLibrary(package="six"))
WHEEL = Library(whl="/Volumes/a/b/c/x-1.0-py3-none-any.whl")


@pytest.fixture
def cluster_id(workspace_client: WorkspaceClient) -> str:
    return workspace_client.clusters.create_and_wait("13.3.x-scala2.12", num_workers=0, cluster_name="libs").cluster_id


@pytest.mark.workflow
def test_uninstall_waits_for_the_restart(workspace_client: WorkspaceClient, cluster_id: str):
    api = workspace_client.libraries
    api.install(cluster_id, [SIX, WHEEL])
    api.install(cluster_id, [SIX])
    statuses = {s.library.as_dict().popitem()[0]: s.status for s in api.cluster_status(cluster_id)}
    assert statuses == {"pypi": LibraryInstallStatus.INSTALLED, "whl": LibraryInstallStatus.INSTALLED}
    api.uninstall(cluster_id, [WHEEL])
    assert LibraryInstallStatus.UNINSTALL_ON_RESTART in [s.status for s in api.cluster_status(cluster_id)]
    workspace_client.clusters.restart_and_wait(cluster_id)
    assert [s.library for s in api.cluster_status(cluster_id)] == [SIX]
    assert [c.cluster_id for c in api.all_cluster_statuses()] == [cluster_id]
    workspace_client.clusters.permanent_delete(cluster_id)
    assert not list(api.all_cluster_statuses())


@pytest.mark.error
def test_library_errors(workspace_client: WorkspaceClient, cluster_id: str):
    with pytest.raises(NotFound):
        workspace_client.libraries.install("no-such-cluster", [SIX])
    with pytest.raises(BadRequest, match="exactly one"):
        workspace_client.libraries.install(cluster_id, [Library()])
