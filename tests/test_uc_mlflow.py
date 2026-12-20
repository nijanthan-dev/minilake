"""The routes that the MLflow client uses for models in Unity Catalog, and its file paths in the Files API."""

import io

import httpx
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

API = "/api/2.0/mlflow/unity-catalog"
FULL = "reg.s.churn"


@pytest.fixture
def api(minilake_server):
    with httpx.Client(base_url=minilake_server) as client:

        def call(method, path, status=200, **options):
            response = client.request(method, API + path, **options)
            assert response.status_code == status, response.text
            return response.json() if response.content else {}

        yield call


@pytest.fixture
def w(workspace_client: WorkspaceClient):
    workspace_client.catalogs.create("reg")
    workspace_client.schemas.create("s", "reg")
    return workspace_client


@pytest.fixture
def model(api, w):
    body = {"name": FULL, "description": "d", "tags": [{"key": "team", "value": "a"}]}
    return api("POST", "/registered-models/create", json=body)["registered_model"]


@pytest.fixture
def version(api, model):
    body = {"name": FULL, "source": "models:/m-1", "run_id": "r1", "model_id": "m-1"}
    return api("POST", "/model-versions/create", json=body)["model_version"]


@pytest.mark.crud
def test_models(api, w, model):
    assert (model["name"], model["description"], model["tags"]) == (FULL, "d", [{"key": "team", "value": "a"}])
    assert w.registered_models.get(FULL).comment == "d"
    api("POST", "/registered-models/create", 409, json={"name": FULL})
    assert "<catalog>.<schema>.<model>" in api("POST", "/registered-models/create", 400, json={"name": "a"})["message"]
    api("POST", "/registered-models/set-tag", json={"name": FULL, "key": "k", "value": "v"})
    api("DELETE", "/registered-models/delete-tag", json={"name": FULL, "key": "team"})
    changes = {"name": FULL, "new_name": "reg.s.left", "description": "new"}
    changed = api("PATCH", "/registered-models/update", json=changes)["registered_model"]
    assert (changed["name"], changed["description"], changed["tags"]) == (
        "reg.s.left",
        "new",
        [{"key": "k", "value": "v"}],
    )
    move = {"name": "reg.s.left", "new_name": "reg.other.left"}
    assert "cannot move" in api("PATCH", "/registered-models/update", 400, json=move)["message"]
    assert [m["name"] for m in api("GET", "/registered-models/search")["registered_models"]] == ["reg.s.left"]
    api("DELETE", "/registered-models/delete", json={"name": "reg.s.left"})
    api("GET", "/registered-models/get", 404, params={"name": "reg.s.left"})


@pytest.mark.workflow
def test_a_version_is_ready_after_its_files(api, w, version):
    assert (version["version"], version["status"], version["model_id"]) == ("1", "PENDING_REGISTRATION", "m-1")
    path = "/Models/reg/s/churn/1/data/model.pkl"
    w.files.upload(path, io.BytesIO(b"model"))
    key = {"name": FULL, "version": "1"}
    assert api("POST", "/model-versions/finalize", json=key)["model_version"]["status"] == "READY"
    assert w.files.download(path).contents.read() == b"model"
    assert [entry.name for entry in w.files.list_directory_contents("/Models/reg/s/churn/1")] == ["data"]
    with pytest.raises(NotFound):
        w.files.download("/Models/reg/s/churn/2/data/model.pkl")
    assert api("GET", "/model-versions/get-download-uri", params=key)["artifact_uri"]
    enabled = api("GET", "/registered-models:is-databricks-sdk-models-artifact-repository-enabled")
    assert enabled == {"is_databricks_sdk_models_artifact_repository_enabled": True}


@pytest.mark.crud
def test_versions(api, w, version):
    key = {"name": FULL, "version": "1"}
    api("POST", "/model-versions/create", json={"name": FULL, "source": "models:/m-2"})
    found = api("GET", "/model-versions/search", params={"filter": f"name = '{FULL}'"})["model_versions"]
    assert [one["version"] for one in found] == ["2", "1"]
    found = api("GET", "/model-versions/search", params={"filter": "run_id = 'r1'"})["model_versions"]
    assert [one["version"] for one in found] == ["1"]
    api("POST", "/model-versions/set-tag", json=key | {"key": "a", "value": "b"})
    changed = api("PATCH", "/model-versions/update", json=key | {"description": "good"})["model_version"]
    assert (changed["description"], changed["tags"]) == ("good", [{"key": "a", "value": "b"}])
    api("DELETE", "/model-versions/delete-tag", json=key | {"key": "a"})
    assert api("GET", "/model-versions/get", params=key)["model_version"]["tags"] == []
    api("POST", "/model-versions/emit-lineage", json=key)
    api("DELETE", "/model-versions/delete", json=key)
    api("GET", "/model-versions/get", 404, params=key)
    api("POST", "/model-versions/create", 400, json={"name": FULL})


@pytest.mark.crud
def test_aliases(api, w, version):
    alias = {"name": FULL, "alias": "champion"}
    api("POST", "/registered-models/alias", json=alias | {"version": "1"})
    assert api("GET", "/registered-models/alias", params=alias)["model_version"]["version"] == "1"
    assert w.model_versions.get_by_alias(FULL, "champion").version == 1
    aliases = api("GET", "/registered-models/get", params={"name": FULL})["registered_model"]["aliases"]
    assert aliases == [{"alias": "champion", "version": "1"}]
    api("DELETE", "/registered-models/alias", json=alias)
    api("GET", "/registered-models/alias", 404, params=alias)


@pytest.mark.workflow
def test_the_files_of_runs_and_models(workspace_client: WorkspaceClient):
    """The MLflow client writes them below /WorkspaceInternal, and they are the artifacts of the run."""
    w = workspace_client
    experiment = w.experiments.create_experiment("/files").experiment_id
    run = w.experiments.create_run(experiment_id=experiment).run.info.run_id
    folder = f"/WorkspaceInternal/Mlflow/Artifacts/{experiment}/Runs/{run}/artifacts"
    w.files.upload(f"{folder}/a/b.txt", io.BytesIO(b"text"))
    assert [file.path for file in w.experiments.list_artifacts(run_id=run, path="a")] == ["a/b.txt"]
    assert w.files.download(f"{folder}/a/b.txt").contents.read() == b"text"
    made = w.experiments.create_logged_model(experiment, name="m").model.info
    folder = f"/WorkspaceInternal/Mlflow/Artifacts/{experiment}/LoggedModels/{made.model_id}/artifacts"
    w.files.upload(f"{folder}/MLmodel", io.BytesIO(b"flavors"))
    files = w.api_client.do("GET", f"/api/2.0/mlflow/logged-models/{made.model_id}/artifacts/directories")["files"]
    assert files == [{"path": "MLmodel", "is_dir": False, "file_size": 7}]
    for wrong in (f"{experiment}/Runs/none", f"9/Runs/{run}", f"{experiment}/LoggedModels/none"):
        with pytest.raises(NotFound):
            w.files.download(f"/WorkspaceInternal/Mlflow/Artifacts/{wrong}/artifacts/a")


@pytest.mark.workflow
def test_the_sdk_learns_the_address_for_files(minilake_server):
    found = httpx.get(f"{minilake_server}/api/2.0/fs/endpoints").json()["endpoints"]
    assert [(one["api"], f"{one['scheme']}://{one['hostname']}") for one in found] == [("FILES_API", minilake_server)]
