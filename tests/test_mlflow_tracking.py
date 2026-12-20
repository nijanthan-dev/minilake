"""MLflow tracking: experiments, runs, logged models and their files."""

import httpx
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import InvalidParameterValue, NotFound, ResourceAlreadyExists
from databricks.sdk.service import ml

from minilake import mlflow_search
from minilake.errors import DatabricksError as ServerError


@pytest.fixture
def experiment(workspace_client: WorkspaceClient) -> str:
    return workspace_client.experiments.create_experiment("/Users/x/churn").experiment_id


def new_run(w: WorkspaceClient, experiment: str, name: str, start: int = 1, **values) -> str:
    run_id = w.experiments.create_run(experiment_id=experiment, run_name=name, start_time=start).run.info.run_id
    metrics = [ml.Metric(key=k, value=v, timestamp=1, step=0) for k, v in values.items() if not isinstance(v, str)]
    params = [ml.Param(k, v) for k, v in values.items() if isinstance(v, str)]
    w.experiments.log_batch(run_id=run_id, metrics=metrics, params=params)
    return run_id


@pytest.mark.workflow
def test_an_experiment_from_start_to_end(workspace_client: WorkspaceClient, experiment: str):
    api = workspace_client.experiments
    api.set_experiment_tag(experiment, "team", "a")
    found = api.get_by_name("/Users/x/churn").experiment
    assert found.experiment_id == experiment and {t.key: t.value for t in found.tags}["team"] == "a"
    assert found.artifact_location == f"dbfs:/databricks/mlflow-tracking/{experiment}"
    api.update_experiment(experiment, new_name="/Users/x/other")
    assert api.get_experiment(experiment).experiment.name == "/Users/x/other"

    run_id = new_run(workspace_client, experiment, "a")
    api.delete_experiment(experiment)
    assert [e.experiment_id for e in api.list_experiments()] == []
    assert api.get_run(run_id).run.info.lifecycle_stage == "deleted"
    assert [e.name for e in api.list_experiments(view_type=ml.ViewType.DELETED_ONLY)] == ["/Users/x/other"]
    with pytest.raises(InvalidParameterValue, match="active"):
        api.create_run(experiment_id=experiment)
    api.restore_experiment(experiment)
    assert api.get_run(run_id).run.info.lifecycle_stage == "active"


@pytest.mark.error
def test_experiment_errors(workspace_client: WorkspaceClient, experiment: str):
    api = workspace_client.experiments
    with pytest.raises(ResourceAlreadyExists):
        api.create_experiment("/Users/x/churn")
    with pytest.raises(InvalidParameterValue, match="absolute path"):
        api.create_experiment("churn")
    with pytest.raises(InvalidParameterValue, match="dbfs:/"):
        api.create_experiment("/s3", artifact_location="s3://bucket/x")
    with pytest.raises(NotFound):
        api.get_by_name("/nothing")
    with pytest.raises(NotFound):
        api.get_experiment("1")


@pytest.mark.workflow
def test_search_experiments(workspace_client: WorkspaceClient):
    api = workspace_client.experiments
    for name, team in (("/a", "red"), ("/b", "blue"), ("/c", "red")):
        api.create_experiment(name, tags=[ml.ExperimentTag("team", team)])
    found = api.search_experiments(filter="tags.team = 'red'", order_by=["name DESC"])
    assert [e.name for e in found] == ["/c", "/a"]
    assert [e.name for e in api.search_experiments(filter="name LIKE '/b%'")] == ["/b"]
    assert len(list(api.search_experiments(max_results=1))) == 3  # the SDK follows the pages


@pytest.mark.workflow
def test_a_run_from_start_to_end(workspace_client: WorkspaceClient, experiment: str):
    api = workspace_client.experiments
    run = api.create_run(experiment_id=experiment, run_name="first", tags=[ml.RunTag("a", "1")]).run
    run_id = run.info.run_id
    assert run.info.status == ml.RunInfoStatus.RUNNING
    assert run.info.artifact_uri == f"dbfs:/databricks/mlflow-tracking/{experiment}/{run_id}/artifacts"
    for step, value in ((1, 0.5), (3, 0.1), (2, 0.3)):
        api.log_metric("loss", value, timestamp=step, run_id=run_id, step=step)
    api.log_param("depth", "3", run_id=run_id)
    api.log_param("depth", "3", run_id=run_id)
    api.set_tag("mlflow.runName", "renamed", run_id=run_id)
    api.delete_tag(run_id, "a")
    dataset = ml.Dataset(name="d", digest="1", source_type="delta_table", source="{}")
    api.log_inputs(run_id, datasets=[ml.DatasetInput(dataset, [ml.InputTag("mlflow.data.context", "training")])] * 2)
    api.update_run(run_id=run_id, status=ml.UpdateRunStatus.FINISHED, end_time=9)

    run = api.get_run(run_id).run
    assert (run.info.run_name, run.info.status.value, run.info.end_time) == ("renamed", "FINISHED", 9)
    assert [(m.key, m.value, m.step) for m in run.data.metrics] == [("loss", 0.1, 3)]
    assert [(p.key, p.value) for p in run.data.params] == [("depth", "3")]
    assert "a" not in {t.key for t in run.data.tags}
    assert len(run.inputs.dataset_inputs) == 1
    assert [m.step for m in api.get_history("loss", run_id=run_id)] == [1, 3, 2]

    api.delete_run(run_id)
    with pytest.raises(InvalidParameterValue, match="active"):
        api.log_metric("loss", 1, timestamp=1, run_id=run_id)
    assert list(api.search_runs(experiment_ids=[experiment])) == []
    api.restore_run(run_id)
    assert len(list(api.search_runs(experiment_ids=[experiment]))) == 1


@pytest.mark.crud
def test_delete_and_restore_old_runs(workspace_client: WorkspaceClient, experiment: str):
    api = workspace_client.experiments
    for start in (1, 2, 3):
        new_run(workspace_client, experiment, f"r{start}", start)
    assert api.delete_runs(experiment, max_timestamp_millis=2).runs_deleted == 2
    assert [r.info.run_name for r in api.search_runs(experiment_ids=[experiment])] == ["r3"]
    assert api.restore_runs(experiment, min_timestamp_millis=0, max_runs=1).runs_restored == 1
    assert len(list(api.search_runs(experiment_ids=[experiment]))) == 2


@pytest.mark.workflow
@pytest.mark.parametrize(
    ("text", "names"),
    [
        ("metrics.loss < 0.3", ["b"]),
        ("metrics.loss >= 0.1 and params.kind = 'tree'", ["a"]),
        ("params.kind != 'tree'", ["b"]),
        ("params.kind ILIKE 'TR%'", ["a"]),
        ("params.kind IS NULL", ["c"]),
        ("params.kind IS NOT NULL", ["b", "a"]),
        ("attributes.run_name IN ('a', 'c')", ["c", "a"]),
        ("attributes.run_name NOT IN ('a', 'c')", ["b"]),
        ("start_time > 1 AND status = 'RUNNING'", ["c", "b"]),
        ('tags."mlflow.runName" = "b"', ["b"]),
        ("tags.mlflow.runName = 'b'", ["b"]),
        ("metrics.`two words` = 1", ["c"]),
        ("", ["c", "b", "a"]),
    ],
)
def test_filter_runs(workspace_client: WorkspaceClient, experiment: str, text: str, names: list):
    new_run(workspace_client, experiment, "a", 1, loss=0.5, kind="tree")
    new_run(workspace_client, experiment, "b", 2, loss=0.1, kind="line")
    new_run(workspace_client, experiment, "c", 3, **{"two words": 1})
    found = workspace_client.experiments.search_runs(experiment_ids=[experiment], filter=text)
    assert [r.info.run_name for r in found] == names


@pytest.mark.workflow
def test_the_order_of_runs(workspace_client: WorkspaceClient, experiment: str):
    for name, loss in (("a", 0.5), ("b", 0.1), ("c", 0.9)):
        new_run(workspace_client, experiment, name, loss=loss)
    new_run(workspace_client, experiment, "none")
    for order, names in (("metrics.loss", ["b", "a", "c", "none"]), ("metrics.loss DESC", ["c", "a", "b", "none"])):
        found = workspace_client.experiments.search_runs(experiment_ids=[experiment], order_by=[order])
        assert [r.info.run_name for r in found] == names


@pytest.mark.error
@pytest.mark.parametrize(
    "text", ["metrics.loss <", "a or b", "status = 'x' or status = 'y'", "status = 'x' and", "nothing = 1", "!", "IN"]
)
def test_wrong_filters(text: str):
    with pytest.raises(ServerError):
        mlflow_search.search([{}], text, None, lambda *_: None, ["status"])


@pytest.mark.error
def test_run_errors(workspace_client: WorkspaceClient, experiment: str):
    api = workspace_client.experiments
    run_id = new_run(workspace_client, experiment, "a", kind="tree")
    with pytest.raises(InvalidParameterValue, match="not allowed"):
        api.log_batch(run_id=run_id, params=[ml.Param("kind", "line"), ml.Param("new", "1")])
    assert [p.key for p in api.get_run(run_id).run.data.params] == ["kind"]
    with pytest.raises(InvalidParameterValue, match="at most 100 params"):
        api.log_batch(run_id=run_id, params=[ml.Param(str(i), "1") for i in range(101)])
    with pytest.raises(NotFound):
        api.get_run("nothing")
    with pytest.raises(NotFound):
        api.delete_tag(run_id, "nothing")
    with pytest.raises(InvalidParameterValue, match="experiment_ids"):
        list(api.search_runs())


@pytest.mark.workflow
def test_the_files_of_a_run(workspace_client: WorkspaceClient, experiment: str, minilake_server: str):
    run_id = new_run(workspace_client, experiment, "a")
    body = {"run_id": run_id, "path": ["model/MLmodel", "notes.txt"]}
    links = httpx.post(f"{minilake_server}/api/2.0/mlflow/artifacts/credentials-for-write", json=body).json()
    for link in links["credential_infos"]:
        assert link["signed_uri"].startswith(minilake_server)
        assert httpx.put(link["signed_uri"], content=b"hello").status_code == 200
    files = list(workspace_client.experiments.list_artifacts(run_id=run_id))
    assert [(f.path, f.is_dir, f.file_size) for f in files] == [("model", True, None), ("notes.txt", False, 5)]
    assert [f.path for f in workspace_client.experiments.list_artifacts(run_id=run_id, path="model")] == [
        "model/MLmodel"
    ]
    links = httpx.post(f"{minilake_server}/api/2.0/mlflow/artifacts/credentials-for-read", json=body).json()
    part = httpx.get(links["credential_infos"][1]["signed_uri"], headers={"Range": "bytes=1-2"})
    assert (part.status_code, part.content) == (206, b"el")
    wrong = httpx.post(
        f"{minilake_server}/api/2.0/mlflow/artifacts/credentials-for-write", json={"run_id": run_id, "path": ["../x"]}
    )
    assert wrong.status_code == 400
    assert httpx.get(f"{minilake_server}/_minilake/mlflow/runs/{run_id}/nothing").status_code == 404
    assert httpx.get(f"{minilake_server}/_minilake/mlflow/other/{run_id}/x").status_code == 404
    assert httpx.get(f"{minilake_server}/_minilake/mlflow/runs/{run_id}/%2e%2e/%2e%2e/x").status_code in (400, 404)


@pytest.mark.workflow
def test_a_logged_model(workspace_client: WorkspaceClient, experiment: str):
    api = workspace_client.experiments
    run_id = new_run(workspace_client, experiment, "a")
    model = api.create_logged_model(
        experiment, name="m", model_type="tree", source_run_id=run_id, params=[ml.LoggedModelParameter("depth", "3")]
    ).model
    model_id = model.info.model_id
    assert model.info.status == ml.LoggedModelStatus.LOGGED_MODEL_PENDING
    api.log_metric("loss", 0.2, timestamp=1, run_id=run_id, model_id=model_id, dataset_name="d", dataset_digest="1")
    api.finalize_logged_model(model_id, ml.LoggedModelStatus.LOGGED_MODEL_READY)
    api.set_logged_model_tags(model_id, tags=[ml.LoggedModelTag("team", "a"), ml.LoggedModelTag("x", "y")])
    api.delete_logged_model_tag(model_id, "x")
    api.log_logged_model_params(model_id, params=[ml.LoggedModelParameter("leaves", "9")])
    api.log_outputs(run_id, models=[ml.ModelOutput(model_id, 0)])

    model = api.get_logged_model(model_id).model
    assert model.info.status == ml.LoggedModelStatus.LOGGED_MODEL_READY
    assert [(t.key, t.value) for t in model.info.tags] == [("team", "a")]
    assert {p.key: p.value for p in model.data.params} == {"depth": "3", "leaves": "9"}
    assert [(m.key, m.value) for m in model.data.metrics] == [("loss", 0.2)]
    other = api.create_logged_model(experiment, name="other").model.info.model_id
    found = api.search_logged_models(experiment_ids=[experiment], filter="metrics.loss < 1 AND name = 'm'")
    assert [m.info.model_id for m in found.models] == [model_id]
    order = [ml.SearchLoggedModelsOrderBy(field_name="name", ascending=False)]
    found = api.search_logged_models(experiment_ids=[experiment], order_by=order)
    assert [m.info.name for m in found.models] == ["other", "m"]
    by_data = api.search_logged_models(
        experiment_ids=[experiment], datasets=[ml.SearchLoggedModelsDataset(dataset_name="d")]
    )
    assert [m.info.model_id for m in by_data.models] == [model_id]
    api.delete_logged_model(other)
    with pytest.raises(NotFound):
        api.get_logged_model(other)
