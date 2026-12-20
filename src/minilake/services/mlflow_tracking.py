"""MLflow tracking: experiments, runs, logged models and their files.

The MLflow client of a program works here with `MLFLOW_TRACKING_URI=databricks`. The records are in
the state of MiniLake, and the files of the runs are below the data folder. The client gets a link
to MiniLake for each file, in the place of a signed link to a cloud.
"""

import asyncio
import json
import random
import re
import shutil
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional
from urllib.parse import quote

from fastapi import APIRouter, Body, Depends, Request
from fastapi.responses import FileResponse, Response

from minilake import mlflow_search
from minilake.config import settings
from minilake.services import dbfs, identity
from minilake.services.records import Page, Record, Records, State, conflict, invalid, new_id, not_found, now_ms

router = APIRouter(prefix="/api/2.0/mlflow", tags=["mlflow_tracking"])
router_files = APIRouter(prefix="/_minilake/mlflow", tags=["mlflow_tracking"])
routers = [router, router_files]

_state: State = {"experiments": {}, "runs": {}, "models": {}}
_EXPERIMENTS = Records(_state, "experiments", "Experiment", "experiment_id")
_RUNS = Records(_state, "runs", "Run", "run_id")
_MODELS = Records(_state, "models", "Logged model", "model_id")

_ROOT = "dbfs:/databricks/mlflow-tracking"
_RUN_STATUSES = ("RUNNING", "SCHEDULED", "FINISHED", "FAILED", "KILLED")
_ENDED = ("FINISHED", "FAILED", "KILLED")
_LIMITS = {"metrics": 1000, "params": 100, "tags": 100}
_MAX_BATCH = 1000
_EXPERIMENT_ATTRIBUTES = ("name", "creation_time", "last_update_time", "experiment_id")
_RUN_ATTRIBUTES = (
    "run_id",
    "run_name",
    "Run Name",
    "Run name",
    "run name",
    "status",
    "user_id",
    "start_time",
    "end_time",
    "created",
    "Created",
    "artifact_uri",
)
_MODEL_ATTRIBUTES = (
    "name",
    "model_id",
    "model_type",
    "status",
    "source_run_id",
    "creation_timestamp",
    "creation_time",
    "last_updated_timestamp",
)


def _required(body: Record, *fields: str) -> None:
    for field in fields:
        if body.get(field) in (None, ""):
            raise invalid(f"Missing value for required parameter '{field}'")


def _pairs(values: Dict[str, Any]) -> List[Record]:
    return [{"key": key, "value": value} for key, value in values.items()]


def _set(values: Dict[str, str], items: Optional[Iterable[Record]]) -> None:
    for item in items or []:
        _required(item, "key")
        values[item["key"]] = str(item.get("value") or "")


def _in_view(record: Record, view: Optional[str]) -> bool:
    active = record["lifecycle_stage"] == "active"
    return {"ACTIVE_ONLY": active, "DELETED_ONLY": not active}.get(view or "ACTIVE_ONLY", True)


# Experiments


def _experiment_view(experiment: Record) -> Record:
    return {**{k: v for k, v in experiment.items() if k != "tags"}, "tags": _pairs(experiment["tags"])}


def _by_name(name: str) -> Optional[Record]:
    return next((e for e in _EXPERIMENTS.all(name=name)), None)


def _active_experiment(experiment_id: Any) -> Record:
    experiment = _EXPERIMENTS.get(experiment_id)
    if experiment["lifecycle_stage"] != "active":
        raise invalid(f"The experiment {experiment_id} must be in the 'active' state.")
    return experiment


def _check_experiment_name(name: str) -> None:
    if not name.startswith("/"):
        raise invalid(f"Got an invalid experiment name '{name}'. An experiment name must be an absolute path.")
    if (existing := _by_name(name)) is not None:
        hint = "" if existing["lifecycle_stage"] == "active" else " It is deleted. You can restore it."
        raise conflict(f"Node named '{name}' already exists.{hint}", code="RESOURCE_ALREADY_EXISTS")


def _new_experiment(name: str, location: Optional[str], tags: Dict[str, str]) -> Record:
    _check_experiment_name(name)
    experiment_id = str(random.randint(10**14, 10**16))
    now = now_ms()
    tags = {
        "mlflow.ownerEmail": identity.USER_NAME,
        "mlflow.experimentType": "MLFLOW_EXPERIMENT",
        **tags,
        "mlflow.experiment.sourceName": name,
    }
    return _EXPERIMENTS.add(
        {
            "experiment_id": experiment_id,
            "name": name,
            "artifact_location": (location or f"{_ROOT}/{experiment_id}").rstrip("/"),
            "lifecycle_stage": "active",
            "creation_time": now,
            "last_update_time": now,
            "tags": tags,
        }
    )


@router.post("/experiments/create", summary="Create an experiment")
async def create_experiment(body: Record = Body(...)) -> Record:
    _required(body, "name")
    tags: Dict[str, str] = {}
    _set(tags, body.get("tags"))
    if body.get("artifact_location"):
        _local(body["artifact_location"])
    experiment = _new_experiment(body["name"].rstrip("/"), body.get("artifact_location"), tags)
    return {"experiment_id": experiment["experiment_id"]}


@router.get("/experiments/get", summary="Get an experiment")
async def get_experiment(experiment_id: str) -> Record:
    return {"experiment": _experiment_view(_EXPERIMENTS.get(experiment_id))}


@router.get("/experiments/get-by-name", summary="Get an experiment by its name")
async def get_experiment_by_name(experiment_name: str) -> Record:
    experiment = _by_name(experiment_name)
    if experiment is None:
        raise not_found(f"Node {experiment_name} does not exist.")
    return {"experiment": _experiment_view(experiment)}


def _experiment_value(experiment: Record, kind: str, key: str) -> Any:
    return experiment["tags"].get(key) if kind == "tag" else experiment.get(key)


@router.get("/experiments/list", summary="List the experiments")
async def list_experiments(view_type: Optional[str] = None, page: Page = Depends()) -> Record:
    return page.of("experiments", [_experiment_view(e) for e in _EXPERIMENTS.all() if _in_view(e, view_type)])


@router.get("/experiments/search", summary="Search the experiments, with a GET request")
async def search_experiments_get(
    request: Request, filter: Optional[str] = None, view_type: Optional[str] = None, page: Page = Depends()
) -> Record:
    return _search_experiments(filter, request.query_params.getlist("order_by"), view_type, page)


@router.post("/experiments/search", summary="Search the experiments")
async def search_experiments(body: Record = Body(...)) -> Record:
    return _search_experiments(body.get("filter"), body.get("order_by"), body.get("view_type"), _page(body))


def _search_experiments(
    filter_text: Optional[str], order_by: Optional[List[str]], view: Optional[str], page: Page
) -> Record:
    order = [*(order_by or ["last_update_time DESC"]), "experiment_id"]
    experiments = [e for e in _EXPERIMENTS.all() if _in_view(e, view)]
    found = mlflow_search.search(experiments, filter_text, order, _experiment_value, _EXPERIMENT_ATTRIBUTES)
    return page.of("experiments", [_experiment_view(e) for e in found])


def _page(body: Record, size: Optional[int] = None) -> Page:
    return Page(max_results=body.get("max_results") or size, page_token=body.get("page_token"))


def _touched(experiment: Record, **changes: Any) -> Record:
    return _EXPERIMENTS.put({**experiment, **changes, "last_update_time": now_ms()})


@router.post("/experiments/update", summary="Rename an experiment")
async def update_experiment(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id")
    experiment = _active_experiment(body["experiment_id"])
    new_name = (body.get("new_name") or "").rstrip("/")
    if new_name and new_name != experiment["name"]:
        _check_experiment_name(new_name)
        _touched(experiment, name=new_name)
    return {}


@router.post("/experiments/delete", summary="Delete an experiment and its runs")
async def delete_experiment(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id")
    experiment = _active_experiment(body["experiment_id"])
    _touched(experiment, lifecycle_stage="deleted")
    for run in _RUNS.all(experiment_id=experiment["experiment_id"], lifecycle_stage="active"):
        _RUNS.put({**run, "lifecycle_stage": "deleted", "deleted_time": now_ms(), "with_experiment": True})
    return {}


@router.post("/experiments/restore", summary="Restore an experiment and its runs")
async def restore_experiment(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id")
    experiment = _EXPERIMENTS.get(body["experiment_id"])
    if experiment["lifecycle_stage"] == "deleted":
        _touched(experiment, lifecycle_stage="active")
        for run in _RUNS.all(experiment_id=experiment["experiment_id"], with_experiment=True):
            _restore_run(run)
    return {}


@router.post("/experiments/set-experiment-tag", summary="Set a tag of an experiment")
async def set_experiment_tag(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id", "key")
    _set(_active_experiment(body["experiment_id"])["tags"], [body])
    return {}


@router.post("/experiments/delete-experiment-tag", summary="Delete a tag of an experiment")
async def delete_experiment_tag(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id", "key")
    _remove_tag(_active_experiment(body["experiment_id"])["tags"], body["key"])
    return {}


def _remove_tag(tags: Dict[str, str], key: str) -> None:
    if tags.pop(key, None) is None:
        raise not_found(f"No tag with name: {key}")


# Runs


def _run_info(run: Record) -> Record:
    fields = ("run_id", "run_name", "experiment_id", "user_id", "status", "start_time", "end_time", "artifact_uri")
    info = {field: run[field] for field in fields if run.get(field) is not None}
    return {**info, "run_uuid": run["run_id"], "lifecycle_stage": run["lifecycle_stage"]}


def _latest(points: List[Record]) -> Record:
    """The value that a run shows for a metric: the one with the highest step, then time, then value."""
    return max(points, key=lambda p: (p["step"], p["timestamp"], _number(p["value"])))


def _number(value: Any) -> float:
    number = float(value)
    return float("-inf") if number != number else number


def _run_view(run: Record) -> Record:
    metrics = [{"key": key, **_latest(points)} for key, points in run["metrics"].items()]
    data = {"metrics": metrics, "params": _pairs(run["params"]), "tags": _pairs(run["tags"])}
    return {
        "info": _run_info(run),
        "data": {key: value for key, value in data.items() if value},
        "inputs": {"dataset_inputs": run["datasets"], "model_inputs": run["model_inputs"]},
        "outputs": {"model_outputs": run["model_outputs"]},
    }


def _run(body: Record, active: bool = True) -> Record:
    """The run of a request. `run_uuid` is the old name of `run_id`."""
    run_id = body.get("run_id") or body.get("run_uuid")
    if not run_id:
        raise invalid("Missing value for required parameter 'run_id'")
    run = _RUNS.get(run_id)
    if active and run["lifecycle_stage"] != "active":
        raise invalid(f"The run {run_id} must be in the 'active' state. Current state is deleted.")
    return run


def _status(status: Any) -> str:
    # The client can send the number of the status.
    if isinstance(status, int) and 1 <= status <= len(_RUN_STATUSES):
        status = _RUN_STATUSES[status - 1]
    if status not in _RUN_STATUSES:
        raise invalid(f"Invalid run status '{status}'. The valid ones are {', '.join(_RUN_STATUSES)}")
    return status


@router.post("/runs/create", summary="Create a run")
async def create_run(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id")
    experiment = _active_experiment(body["experiment_id"])
    run_id = uuid.uuid4().hex
    tags: Dict[str, str] = {}
    _set(tags, body.get("tags"))
    name = body.get("run_name") or tags.get("mlflow.runName") or f"run-{run_id[:8]}"
    tags["mlflow.runName"] = name
    tags.setdefault("mlflow.user", identity.USER_NAME)
    run = _RUNS.add(
        {
            "run_id": run_id,
            "run_name": name,
            "experiment_id": experiment["experiment_id"],
            "user_id": body.get("user_id") or identity.USER_NAME,
            "status": "RUNNING",
            "start_time": body.get("start_time") or now_ms(),
            "artifact_uri": f"{experiment['artifact_location']}/{run_id}/artifacts",
            "lifecycle_stage": "active",
            "tags": tags,
            "params": {},
            "metrics": {},
            "datasets": [],
            "model_inputs": [],
            "model_outputs": [],
        }
    )
    return {"run": _run_view(run)}


@router.get("/runs/get", summary="Get a run")
async def get_run(run_id: Optional[str] = None, run_uuid: Optional[str] = None) -> Record:
    return {"run": _run_view(_run({"run_id": run_id or run_uuid}, active=False))}


@router.post("/runs/update", summary="Change the name, the status or the end time of a run")
async def update_run(body: Record = Body(...)) -> Record:
    run = _run(body)
    if body.get("status") is not None:
        run["status"] = _status(body["status"])
        if run["status"] in _ENDED:
            run["end_time"] = body.get("end_time") or now_ms()
    if body.get("end_time"):
        run["end_time"] = body["end_time"]
    if body.get("run_name"):
        run["run_name"] = run["tags"]["mlflow.runName"] = body["run_name"]
    return {"run_info": _run_info(run)}


@router.post("/runs/delete", summary="Delete a run")
async def delete_run(body: Record = Body(...)) -> Record:
    run = _run(body, active=False)
    if run["lifecycle_stage"] == "active":
        run.update(lifecycle_stage="deleted", deleted_time=now_ms())
    return {}


def _restore_run(run: Record) -> None:
    run["lifecycle_stage"] = "active"
    run.pop("deleted_time", None)
    run.pop("with_experiment", None)


@router.post("/runs/restore", summary="Restore a run")
async def restore_run(body: Record = Body(...)) -> Record:
    run = _run(body, active=False)
    _active_experiment(run["experiment_id"])
    _restore_run(run)
    return {}


@router.post("/databricks/runs/delete-runs", summary="Delete the runs that are older than a time")
async def delete_runs(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id", "max_timestamp_millis")
    runs = _RUNS.all(experiment_id=str(body["experiment_id"]), lifecycle_stage="active")
    old = sorted((r for r in runs if r["start_time"] <= body["max_timestamp_millis"]), key=lambda r: r["start_time"])
    chosen = old[: min(body.get("max_runs") or 10000, 10000)]
    for run in chosen:
        run.update(lifecycle_stage="deleted", deleted_time=now_ms())
    return {"runs_deleted": len(chosen)}


@router.post("/databricks/runs/restore-runs", summary="Restore the runs that were deleted after a time")
async def restore_runs(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id", "min_timestamp_millis")
    runs = _RUNS.all(experiment_id=str(body["experiment_id"]), lifecycle_stage="deleted")
    chosen = [r for r in runs if r["deleted_time"] >= body["min_timestamp_millis"]]
    chosen = chosen[: min(body.get("max_runs") or 10000, 10000)]
    for run in chosen:
        _restore_run(run)
    return {"runs_restored": len(chosen)}


def _metric_point(metric: Record) -> Record:
    _required(metric, "key", "timestamp")
    try:
        float(metric["value"])
    except (KeyError, TypeError, ValueError) as e:
        raise invalid(f"Got invalid value {metric.get('value')} for metric '{metric['key']}'") from e
    extra = {k: metric[k] for k in ("model_id", "dataset_name", "dataset_digest") if metric.get(k)}
    point = {"value": metric["value"], "timestamp": int(metric["timestamp"]), "step": int(metric.get("step") or 0)}
    return point | extra


def _log_metrics(run: Record, metrics: Iterable[Record]) -> None:
    # Each one is checked first, so a wrong one changes nothing.
    for key, point in [(metric.get("key"), _metric_point(metric)) for metric in metrics]:
        points = run["metrics"].setdefault(key, [])
        if point not in points:
            points.append(point)
        if model := _state["models"].get(str(point.get("model_id")).lower()):
            model["metrics"].append({"key": key, **point, "run_id": run["run_id"]})


def _log_params(params: Dict[str, str], new: Iterable[Record]) -> None:
    new = list(new)
    for param in new:
        _required(param, "key")
        value = str(param.get("value") or "")
        if params.get(param["key"], value) != value:
            raise invalid(
                f"Changing param values is not allowed. Param with key='{param['key']}' was already logged "
                f"with value='{params[param['key']]}'. Attempted logging new value '{value}'."
            )
    _set(params, new)


@router.post("/runs/log-metric", summary="Log a metric")
async def log_metric(body: Record = Body(...)) -> Record:
    _log_metrics(_run(body), [body])
    return {}


@router.post("/runs/log-parameter", summary="Log a parameter")
async def log_param(body: Record = Body(...)) -> Record:
    _log_params(_run(body)["params"], [body])
    return {}


@router.post("/runs/set-tag", summary="Set a tag of a run")
async def set_tag(body: Record = Body(...)) -> Record:
    _tag_run(_run(body), [body])
    return {}


def _tag_run(run: Record, tags: Iterable[Record]) -> None:
    _set(run["tags"], tags)
    run["run_name"] = run["tags"].get("mlflow.runName", run["run_name"])


@router.post("/runs/delete-tag", summary="Delete a tag of a run")
async def delete_tag(body: Record = Body(...)) -> Record:
    _required(body, "key")
    _remove_tag(_run(body)["tags"], body["key"])
    return {}


@router.post("/runs/log-batch", summary="Log metrics, parameters and tags together")
async def log_batch(body: Record = Body(...)) -> Record:
    run = _run(body)
    sent = {name: body.get(name) or [] for name in _LIMITS}
    for name, limit in _LIMITS.items():
        if len(sent[name]) > limit:
            raise invalid(f"A batch logging request can contain at most {limit} {name}.")
    if sum(map(len, sent.values())) > _MAX_BATCH:
        raise invalid(f"A batch logging request can contain at most {_MAX_BATCH} metrics, params and tags together.")
    _log_params(run["params"], sent["params"])
    _log_metrics(run, sent["metrics"])
    _tag_run(run, sent["tags"])
    return {}


@router.post("/runs/log-inputs", summary="Log the datasets and the models that a run reads")
async def log_inputs(body: Record = Body(...)) -> Record:
    run = _run(body)
    for item in body.get("datasets") or []:
        _required(item.get("dataset") or {}, "name", "digest", "source_type", "source")
        same = [d for d in run["datasets"] if _dataset_key(d) == _dataset_key(item)]
        if not same:
            run["datasets"].append({"tags": item.get("tags") or [], "dataset": item["dataset"]})
    _add_models(run["model_inputs"], body.get("models"))
    return {}


def _dataset_key(item: Record) -> tuple:
    return item["dataset"]["name"], item["dataset"]["digest"]


def _add_models(models: List[Record], new: Optional[List[Record]]) -> None:
    for model in new or []:
        _required(model, "model_id")
        if all(model["model_id"] != known["model_id"] for known in models):
            models.append(model)


@router.post("/runs/outputs", summary="Log the models that a run makes")
async def log_outputs(body: Record = Body(...)) -> Record:
    _add_models(_run(body)["model_outputs"], body.get("models"))
    return {}


@router.post("/runs/log-model", summary="Log the description of a model in the files of a run")
async def log_model(body: Record = Body(...)) -> Record:
    run = _run(body)
    _required(body, "model_json")
    try:
        model = json.loads(body["model_json"])
    except ValueError as e:
        raise invalid("model_json is not valid JSON") from e
    history = json.loads(run["tags"].get("mlflow.log-model.history", "[]"))
    run["tags"]["mlflow.log-model.history"] = json.dumps([*history, model])
    return {}


def _run_value(run: Record, kind: str, key: str) -> Any:
    if kind == "metric":
        return _metric_value(run["metrics"].get(key))
    if kind in ("param", "tag"):
        return run[f"{kind}s"].get(key)
    if kind == "dataset":
        # One value for one name, as in most runs. A run with more datasets has the first one that matches.
        if key == "context":
            tags = [t["value"] for d in run["datasets"] for t in d["tags"] if t["key"] == "mlflow.data.context"]
            return tags[0] if tags else None
        return next((d["dataset"].get(key) for d in run["datasets"]), None)
    if key.lower() in ("run name", "run_name"):
        return run["run_name"]
    return run.get("start_time" if key.lower() == "created" else key)


def _metric_value(points: Optional[List[Record]]) -> Optional[float]:
    return float(_latest(points)["value"]) if points else None


@router.post("/runs/search", summary="Search the runs of experiments")
async def search_runs(body: Record = Body(...)) -> Record:
    wanted = {str(experiment_id) for experiment_id in body.get("experiment_ids") or []}
    if not wanted:
        raise invalid("experiment_ids is required")
    runs = [r for r in _RUNS.all() if r["experiment_id"] in wanted and _in_view(r, body.get("run_view_type"))]
    order = [*(body.get("order_by") or []), "attributes.start_time DESC", "attributes.run_id"]
    found = mlflow_search.search(runs, body.get("filter"), order, _run_value, _RUN_ATTRIBUTES)
    return _page(body, 1000).of("runs", [_run_view(run) for run in found])


@router.get("/metrics/get-history", summary="Get every value of a metric")
async def get_metric_history(
    metric_key: str, run_id: Optional[str] = None, run_uuid: Optional[str] = None, page: Page = Depends()
) -> Record:
    run = _run({"run_id": run_id or run_uuid}, active=False)
    return page.of("metrics", [{"key": metric_key, **point} for point in run["metrics"].get(metric_key) or []])


@router.get("/metrics/get-history-bulk-interval", summary="Get the values of a metric of several runs")
async def get_metric_history_bulk(
    request: Request, metric_key: str, start_step: int = 0, end_step: int = 2**63 - 1, max_results: int = 2500
) -> Record:
    found = []
    for run_id in request.query_params.getlist("run_ids"):
        points = _run({"run_id": run_id}, active=False)["metrics"].get(metric_key) or []
        points = sorted((p for p in points if start_step <= p["step"] <= end_step), key=lambda p: p["step"])
        # Points at equal distances, and always the last one.
        every = max(1, -(-len(points) // max(1, max_results)))
        chosen = points[::every] + (points[-1:] if points and (len(points) - 1) % every else [])
        found += [{"key": metric_key, **point, "run_id": run_id} for point in chosen]
    return {"metrics": found}


# Logged models


def _model_view(model: Record) -> Record:
    info = {k: v for k, v in model.items() if k not in ("tags", "params", "metrics")}
    data = {"params": _pairs(model["params"]), "metrics": model["metrics"]}
    return {"info": {**info, "tags": _pairs(model["tags"])}, "data": data}


@router.post("/logged-models", summary="Create a logged model")
async def create_logged_model(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id")
    experiment = _active_experiment(body["experiment_id"])
    model_id = f"m-{uuid.uuid4().hex}"
    tags: Dict[str, str] = {}
    params: Dict[str, str] = {}
    _set(tags, body.get("tags"))
    _set(params, body.get("params"))
    now = now_ms()
    model = _MODELS.add(
        {
            "model_id": model_id,
            "experiment_id": experiment["experiment_id"],
            "name": body.get("name") or f"model-{model_id[2:10]}",
            "model_type": body.get("model_type"),
            "source_run_id": body.get("source_run_id"),
            "status": "LOGGED_MODEL_PENDING",
            "creation_timestamp_ms": now,
            "last_updated_timestamp_ms": now,
            "artifact_uri": f"{experiment['artifact_location']}/logged_models/{model_id}/artifacts",
            "tags": tags,
            "params": params,
            "metrics": [],
        }
    )
    return {"model": _model_view(model)}


@router.get("/logged-models/{model_id}", summary="Get a logged model")
async def get_logged_model(model_id: str) -> Record:
    return {"model": _model_view(_MODELS.get(model_id))}


@router.patch("/logged-models/{model_id}", summary="Set the final status of a logged model")
async def finalize_logged_model(model_id: str, body: Record = Body(...)) -> Record:
    model, status = _MODELS.get(model_id), body.get("status")
    status = {2: "LOGGED_MODEL_READY", 3: "LOGGED_MODEL_UPLOAD_FAILED"}.get(status, status)
    if status not in ("LOGGED_MODEL_READY", "LOGGED_MODEL_UPLOAD_FAILED"):
        raise invalid(f"Invalid status '{status}' for a logged model")
    model.update(status=status, last_updated_timestamp_ms=now_ms())
    return {"model": _model_view(model)}


@router.delete("/logged-models/{model_id}", summary="Delete a logged model")
async def delete_logged_model(model_id: str) -> Record:
    model = _MODELS.remove(model_id)
    await asyncio.to_thread(shutil.rmtree, _local(model["artifact_uri"]), ignore_errors=True)
    return {}


@router.patch("/logged-models/{model_id}/tags", summary="Set the tags of a logged model")
async def set_logged_model_tags(model_id: str, body: Record = Body(...)) -> Record:
    model = _MODELS.get(model_id)
    _set(model["tags"], body.get("tags"))
    return {"model": _model_view(model)}


@router.delete("/logged-models/{model_id}/tags/{tag_key:path}", summary="Delete a tag of a logged model")
async def delete_logged_model_tag(model_id: str, tag_key: str) -> Record:
    _remove_tag(_MODELS.get(model_id)["tags"], tag_key)
    return {}


@router.post("/logged-models/{model_id}/params", summary="Log parameters of a logged model")
async def log_logged_model_params(model_id: str, body: Record = Body(...)) -> Record:
    _log_params(_MODELS.get(model_id)["params"], body.get("params") or [])
    return {}


def _model_value(model: Record, kind: str, key: str) -> Any:
    if kind == "metric":
        return _metric_value([m for m in model["metrics"] if m["key"] == key])
    if kind in ("param", "tag"):
        return model[f"{kind}s"].get(key)
    times = {"creation_timestamp": "creation_timestamp_ms", "creation_time": "creation_timestamp_ms"}
    times["last_updated_timestamp"] = "last_updated_timestamp_ms"
    return model.get(times.get(key, key))


@router.post("/logged-models/search", summary="Search the logged models of experiments")
async def search_logged_models(body: Record = Body(...)) -> Record:
    wanted = {str(experiment_id) for experiment_id in body.get("experiment_ids") or []}
    if not wanted:
        raise invalid("experiment_ids is required")
    models = [m for m in _MODELS.all() if m["experiment_id"] in wanted]
    if datasets := body.get("datasets"):
        keys = {(d.get("dataset_name"), d.get("dataset_digest")) for d in datasets}

        def measured(point: Record) -> bool:
            name, digest = point.get("dataset_name"), point.get("dataset_digest")
            return (name, digest) in keys or (name, None) in keys

        models = [model for model in models if any(measured(point) for point in model["metrics"])]
    order = [
        f"{item['field_name']} {'ASC' if item.get('ascending', True) else 'DESC'}"
        for item in body.get("order_by") or []
    ]
    order += ["creation_timestamp DESC", "model_id"]
    found = mlflow_search.search(models, body.get("filter"), order, _model_value, _MODEL_ATTRIBUTES)
    return _page(body, 50).of("models", [_model_view(model) for model in found])


# Files


def _local(uri: str) -> Path:
    """The folder or the file on this machine for an artifact URI."""
    match = re.fullmatch(r"dbfs:/+(.*)", uri)
    if match is None:
        raise invalid(f"MiniLake keeps MLflow files only in 'dbfs:/' locations, not in '{uri}'")
    path = match[1].strip("/")
    if path.startswith("databricks/mlflow-"):
        return _inside(settings.data_dir / "mlflow", path.split("/", 1)[1])
    return dbfs._resolve(path)


def files_of(path: str) -> Optional[Path]:
    """The path on this machine for the names that the MLflow client uses in the Files API."""
    match = re.fullmatch(r"/WorkspaceInternal/Mlflow/Artifacts/([^/]+)/(Runs|LoggedModels)/([^/]+)(/.*)?", path)
    if match is None:
        return None
    experiment_id, kind, record_id, rest = match.groups()
    root = _RUNS.get(record_id)["artifact_uri"] if kind == "Runs" else _MODELS.get(record_id)["artifact_uri"]
    folder = f"{_ROOT}/{experiment_id}/{'' if kind == 'Runs' else 'logged_models/'}{record_id}"
    if not root.startswith(folder):
        raise not_found(f"'{path}' does not exist")
    return _local(f"{folder}{rest or ''}")


def _inside(root: Path, path: str) -> Path:
    found = (root / path).resolve()
    if not found.is_relative_to(root.resolve()):
        raise invalid(f"Invalid artifact path: '{path}'")
    return found


def _list_files(root_uri: str, path: Optional[str], page: Page) -> Record:
    root = _local(root_uri)
    folder = _inside(root, path or "")
    if folder.is_file():
        files = [folder]
    else:
        files = sorted(folder.iterdir()) if folder.is_dir() else []

    def view(file: Path) -> Record:
        info: Record = {"path": file.relative_to(root.resolve()).as_posix(), "is_dir": file.is_dir()}
        return info if info["is_dir"] else {**info, "file_size": file.stat().st_size}

    return {"root_uri": root_uri, **page.of("files", [view(file) for file in files])}


@router.get("/artifacts/list", summary="List the files of a run")
async def list_artifacts(
    run_id: Optional[str] = None, run_uuid: Optional[str] = None, path: Optional[str] = None, page: Page = Depends()
) -> Record:
    run = _run({"run_id": run_id or run_uuid}, active=False)
    return await asyncio.to_thread(_list_files, run["artifact_uri"], path, page)


@router.get("/logged-models/{model_id}/artifacts/directories", summary="List the files of a logged model")
async def list_logged_model_artifacts(
    model_id: str, artifact_directory_path: Optional[str] = None, page: Page = Depends()
) -> Record:
    uri = _MODELS.get(model_id)["artifact_uri"]
    return await asyncio.to_thread(_list_files, uri, artifact_directory_path, page)


def _links(request: Request, kind: str, record_id: str, uri: str, paths: Iterable[str]) -> List[Record]:
    """One link for each file. With this type, the client sends a file in one request, also a big one."""
    root = _local(uri)
    found = []
    for path in paths:
        _inside(root, path)
        link = f"{str(request.base_url).rstrip('/')}{router_files.prefix}/{kind}/{record_id}/{quote(path)}"
        found.append({"path": path, "signed_uri": link, "type": "GCP_SIGNED_URL"})
    return found


@router.post("/artifacts/credentials-for-read", summary="Get links to read the files of a run")
async def credentials_for_read(request: Request, body: Record = Body(...)) -> Record:
    run = _run(body, active=False)
    links = _links(request, "runs", run["run_id"], run["artifact_uri"], body.get("path") or [])
    return {"credential_infos": [{"run_id": run["run_id"], **link} for link in links]}


@router.post("/artifacts/credentials-for-write", summary="Get links to write the files of a run")
async def credentials_for_write(request: Request, body: Record = Body(...)) -> Record:
    _run(body)
    return await credentials_for_read(request, body)


@router.post("/logged-models/{model_id}/artifacts/credentials-for-upload", summary="Get links to write a logged model")
@router.post("/logged-models/{model_id}/artifacts/credentials-for-download", summary="Get links to read a logged model")
async def logged_model_credentials(model_id: str, request: Request, body: Record = Body(...)) -> Record:
    model = _MODELS.get(model_id)
    links = _links(request, "models", model_id, model["artifact_uri"], body.get("paths") or [])
    return {"credentials": [{"model_id": model_id, "credential_info": link} for link in links]}


# The location of the files of a record. The trace service adds its own kind.
_LINKED: Dict[str, Callable[[str], str]] = {
    "runs": lambda run_id: _RUNS.get(run_id)["artifact_uri"],
    "models": lambda model_id: _MODELS.get(model_id)["artifact_uri"],
}


def _linked_file(kind: str, record_id: str, path: str) -> Path:
    if kind not in _LINKED:
        raise not_found(f"'{kind}' does not exist")
    return _inside(_local(_LINKED[kind](record_id)), path)


@router_files.get("/{kind}/{record_id}/{path:path}", summary="Read a file of a run or of a logged model")
async def read_file(kind: str, record_id: str, path: str) -> FileResponse:
    file = _linked_file(kind, record_id, path)
    if not file.is_file():
        raise not_found(f"The file '{path}' does not exist")
    return FileResponse(file)


@router_files.put("/{kind}/{record_id}/{path:path}", summary="Write a file of a run or of a logged model")
async def write_file(kind: str, record_id: str, path: str, request: Request) -> Response:
    file = _linked_file(kind, record_id, path)
    await asyncio.to_thread(file.parent.mkdir, parents=True, exist_ok=True)
    part = file.with_name(f".{new_id()}.part")
    try:
        with part.open("wb") as target:
            async for chunk in request.stream():
                await asyncio.to_thread(target.write, chunk)
        part.replace(file)
    finally:
        part.unlink(missing_ok=True)
    return Response(status_code=200)


async def reset() -> None:
    for store in _state.values():
        store.clear()
    shutil.rmtree(settings.data_dir / "mlflow", ignore_errors=True)
