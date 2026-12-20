"""MLflow traces: the calls of a program, with the assessments of each one.

A trace has a record in the state of MiniLake, and its spans are in a file below the data folder.
Traces go to an MLflow experiment. Tables of Unity Catalog cannot hold traces here.
"""

import asyncio
import json
import shutil
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional

from fastapi import APIRouter, Body, Query, Request

from minilake import mlflow_search
from minilake.services import mlflow_tracking as tracking
from minilake.services.mlflow_tracking import _page, _pairs, _remove_tag, _required
from minilake.services.records import Record, Records, State, invalid, new_id, not_found, now_ms, picked

router_v2 = APIRouter(prefix="/api/2.0/mlflow/traces", tags=["mlflow_traces"])
router_v3 = APIRouter(prefix="/api/3.0/mlflow/traces", tags=["mlflow_traces"])
router_v4 = APIRouter(prefix="/api/4.0/mlflow/traces", tags=["mlflow_traces"])
routers = [router_v2, router_v3, router_v4]

_state: State = {"traces": {}}
_TRACES = Records(_state, "traces", "Trace", "trace_id")

_STATES = ("OK", "ERROR", "IN_PROGRESS", "STATE_UNSPECIFIED")
_FIELDS = ("client_request_id", "request_preview", "response_preview", "execution_duration")
_ATTRIBUTES = {
    "request_id": "trace_id",
    "trace_id": "trace_id",
    "timestamp": "_start",
    "timestamp_ms": "_start",
    "execution_time": "_time",
    "execution_time_ms": "_time",
    "end_time": "_end",
    "end_time_ms": "_end",
    "status": "state",
    "state": "state",
    "client_request_id": "client_request_id",
    "experiment_id": "_experiment",
    "name": "name",
    "run_id": "run_id",
}


def _iso(milliseconds: int) -> str:
    seconds, rest = divmod(milliseconds, 1000)
    return f"{datetime.fromtimestamp(seconds, tz=timezone.utc):%Y-%m-%dT%H:%M:%S}.{rest:03d}Z"


def _milliseconds(text: str) -> int:
    try:
        return round(datetime.fromisoformat(text).timestamp() * 1000)
    except ValueError:
        raise invalid(f"'{text}' is not a time") from None


def _duration(text: Optional[str]) -> int:
    try:
        return round(float((text or "0s").removesuffix("s")) * 1000)
    except ValueError:
        raise invalid(f"'{text}' is not a duration") from None


def _view(trace: Record) -> Record:
    return {k: v for k, v in trace.items() if not k.startswith("_")}


def _experiment_of(location: Optional[Record]) -> str:
    experiment = ((location or {}).get("mlflow_experiment") or {}).get("experiment_id")
    if not experiment:
        raise invalid("These trace locations are not yet supported. MiniLake keeps traces in an MLflow experiment.")
    return str(experiment)


def _save(trace_id: str, experiment_id: str, info: Record) -> Record:
    experiment = tracking._active_experiment(experiment_id)
    state = info.get("state") or "STATE_UNSPECIFIED"
    if state not in _STATES:
        raise invalid(f"Invalid trace state '{state}'")
    started, took = _milliseconds(info.get("request_time") or _iso(now_ms())), _duration(info.get("execution_duration"))
    location = f"{experiment['artifact_location']}/{trace_id}/artifacts"
    trace = {
        "trace_id": trace_id,
        "trace_location": {"type": "MLFLOW_EXPERIMENT", "mlflow_experiment": {"experiment_id": experiment_id}},
        **picked(info, _FIELDS),
        "request_time": _iso(started),
        "state": state,
        "trace_metadata": dict(info.get("trace_metadata") or {}),
        "tags": {**(info.get("tags") or {}), "mlflow.artifactLocation": location},
        "assessments": [],
        "_experiment": experiment_id,
        "_start": started,
        "_time": took,
        "_end": started + took,
    }
    for assessment in info.get("assessments") or []:
        _add_assessment(trace, assessment)
    return _TRACES.put(trace)


@router_v3.post("", summary="Save the description of a trace")
async def start_trace(body: Record = Body(...)) -> Record:
    info = (body.get("trace") or {}).get("trace_info") or {}
    _required(info, "trace_id")
    trace = _save(info["trace_id"], _experiment_of(info.get("trace_location")), info)
    return {"trace": {"trace_info": _view(trace)}}


def _wanted(trace_ids: Iterable[str]) -> List[Record]:
    known = _state["traces"]
    return [_TRACES.get(trace_id) for trace_id in trace_ids if trace_id.lower() in known or trace_id in known]


async def _whole(trace: Record) -> Record:
    """The trace with its spans, in the form of OpenTelemetry that the client sent."""
    file = tracking._local(trace["tags"]["mlflow.artifactLocation"]) / "traces.json"
    text = await asyncio.to_thread(file.read_text) if file.is_file() else "{}"
    return {"trace_info": _view(trace), "spans": json.loads(text).get("spans") or []}


# These paths come before `/{trace_id}`, which would match them too.
@router_v3.get("/get", summary="Get a trace with its spans")
async def get_trace(trace_id: str) -> Record:
    return {"trace": await _whole(_TRACES.get(trace_id))}


@router_v3.get("/batchGet", summary="Get several traces with their spans")
async def batch_get_traces(trace_ids: List[str] = Query(default=[])) -> Record:
    return {"traces": [await _whole(trace) for trace in _wanted(trace_ids)]}


@router_v3.post("/batchGetInfos", summary="Get the descriptions of several traces")
async def batch_get_trace_infos(body: Record = Body(...)) -> Record:
    return {"trace_infos": [_view(trace) for trace in _wanted(body.get("trace_ids") or [])]}


def _value(trace: Record, kind: str, key: str) -> Any:
    if kind == "tag":
        return trace["tags"].get(key)
    if kind == "metadata":
        return trace["trace_metadata"].get(key)
    if kind in ("feedback", "expectation"):
        found = [a for a in trace["assessments"] if a["assessment_name"] == key and kind in a and a.get("valid", True)]
        value = found[-1][kind].get("value") if found else None
        return str(value).lower() if isinstance(value, bool) else value
    if key == "name":
        return trace["tags"].get("mlflow.traceName")
    if key == "run_id":
        return trace["trace_metadata"].get("mlflow.sourceRun")
    return trace.get(_ATTRIBUTES[key])


def _search(experiments: Iterable[str], body: Record) -> Record:
    wanted = {str(experiment) for experiment in experiments}
    if not wanted:
        raise invalid("At least one location is required to search traces")
    order = [*(body.get("order_by") or []), "timestamp_ms DESC", "trace_id"]
    traces = [trace for trace in _TRACES.all() if trace["_experiment"] in wanted]
    found = mlflow_search.search(traces, body.get("filter"), order, _value, _ATTRIBUTES)
    return _page(body, 100).of("traces", [_view(trace) for trace in found])


@router_v3.post("/search", summary="Search the traces of experiments")
async def search_traces(body: Record = Body(...)) -> Record:
    return _search([_experiment_of(location) for location in body.get("locations") or []], body)


@router_v4.post("/search", summary="Search the traces of experiments, as the newest clients do")
async def search_traces_v4(body: Record = Body(...)) -> Record:
    found = await search_traces(body)
    return {"trace_infos": found.pop("traces"), **found}


@router_v3.post("/delete-traces", summary="Delete traces by their ids or by their time")
@router_v2.post("/delete-traces", summary="Delete traces by their ids or by their time")
async def delete_traces(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id")
    traces = _TRACES.all(_experiment=str(body["experiment_id"]))
    ids, before = body.get("request_ids"), body.get("max_timestamp_millis")
    if bool(ids) == (before is not None):
        raise invalid("Give one of request_ids and max_timestamp_millis")
    if ids:
        traces = [trace for trace in traces if trace["trace_id"] in ids]
    else:
        traces = sorted((t for t in traces if t["_start"] <= int(before)), key=lambda t: t["_start"])
        traces = traces[: int(body.get("max_traces") or len(traces))]
    for trace in traces:
        _TRACES.remove(trace["trace_id"])
        folder = tracking._local(trace["tags"]["mlflow.artifactLocation"]).parent
        await asyncio.to_thread(shutil.rmtree, folder, ignore_errors=True)
    return {"traces_deleted": len(traces)}


@router_v2.post("/link-to-run", summary="Link traces to a run")
async def link_to_run(body: Record = Body(...)) -> Record:
    run = tracking._run(body)
    for trace_id in body.get("trace_ids") or []:
        _TRACES.get(trace_id)["trace_metadata"]["mlflow.sourceRun"] = run["run_id"]
    return {}


@router_v3.get("/{trace_id}", summary="Get the description of a trace")
async def get_trace_info(trace_id: str) -> Record:
    return {"trace": {"trace_info": _view(_TRACES.get(trace_id))}}


@router_v3.patch("/{trace_id}/tags", summary="Set a tag of a trace")
@router_v2.patch("/{trace_id}/tags", summary="Set a tag of a trace")
async def set_trace_tag(trace_id: str, body: Record = Body(...)) -> Record:
    _required(body, "key")
    _TRACES.get(trace_id)["tags"][body["key"]] = str(body.get("value") or "")
    return {}


@router_v3.delete("/{trace_id}/tags", summary="Delete a tag of a trace")
@router_v2.delete("/{trace_id}/tags", summary="Delete a tag of a trace")
async def delete_trace_tag(trace_id: str, request: Request) -> Record:
    body = await request.json() if await request.body() else {}
    _remove_tag(_TRACES.get(trace_id)["tags"], body.get("key") or request.query_params.get("key") or "")
    return {}


# The older form of a trace, for clients before MLflow 3


def _old_view(trace: Record) -> Record:
    return {
        "request_id": trace["trace_id"],
        "experiment_id": trace["_experiment"],
        "timestamp_ms": trace["_start"],
        "execution_time_ms": trace["_time"],
        "status": trace["state"].replace("STATE_UNSPECIFIED", "TRACE_STATUS_UNSPECIFIED"),
        "request_metadata": _pairs(trace["trace_metadata"]),
        "tags": _pairs(trace["tags"]),
    }


def _plain(pairs: Optional[List[Record]]) -> Dict[str, str]:
    return {pair["key"]: pair.get("value") or "" for pair in pairs or []}


@router_v2.post("", summary="Start a trace")
async def start_trace_v2(body: Record = Body(...)) -> Record:
    _required(body, "experiment_id")
    info = {"state": "IN_PROGRESS", "request_time": _iso(int(body.get("timestamp_ms") or now_ms()))}
    info |= {"trace_metadata": _plain(body.get("request_metadata")), "tags": _plain(body.get("tags"))}
    return {"trace_info": _old_view(_save(f"tr-{new_id()}", str(body["experiment_id"]), info))}


@router_v2.patch("/{request_id}", summary="End a trace")
async def end_trace_v2(request_id: str, body: Record = Body(...)) -> Record:
    trace = _TRACES.get(request_id)
    end = int(body.get("timestamp_ms") or now_ms())
    trace |= {"_end": end, "_time": end - trace["_start"], "state": body.get("status") or "OK"}
    trace["execution_duration"] = f"{trace['_time'] / 1000:.3f}s"
    trace["trace_metadata"] |= _plain(body.get("request_metadata"))
    trace["tags"] |= _plain(body.get("tags"))
    return {"trace_info": _old_view(_TRACES.put(trace))}


@router_v2.get("/{request_id}/info", summary="Get the description of a trace")
async def get_trace_info_v2(request_id: str) -> Record:
    return {"trace_info": _old_view(_TRACES.get(request_id))}


@router_v2.get("", summary="Search the traces of experiments")
async def search_traces_v2(
    request: Request, experiment_ids: List[str] = Query(default=[]), max_results: Optional[int] = None
) -> Record:
    query = request.query_params
    body = {**query, "order_by": query.getlist("order_by"), "max_results": max_results}
    found = _search(experiment_ids, body)
    return {**found, "traces": [_old_view(_TRACES.get(trace["trace_id"])) for trace in found["traces"]]}


@router_v2.get("/{request_id}/credentials-for-data-upload", summary="Get a link to write the spans of a trace")
@router_v2.get("/{request_id}/credentials-for-data-download", summary="Get a link to read the spans of a trace")
async def trace_credentials(request_id: str, request: Request, path: Optional[str] = None) -> Record:
    trace = _TRACES.get(request_id)
    location = trace["tags"]["mlflow.artifactLocation"]
    link = tracking._links(request, "traces", trace["trace_id"], location, [path or "traces.json"])[0]
    return {"credential_info": {k: v for k, v in link.items() if k != "path"}}


# Assessments


def _add_assessment(trace: Record, body: Record) -> Record:
    _required(body, "assessment_name")
    if not any(body.get(kind) for kind in ("feedback", "expectation", "issue")):
        raise invalid("An assessment needs a feedback or an expectation")
    now = _iso(now_ms())
    assessment = {"create_time": now, "last_update_time": now, "valid": True, **body, "trace_id": trace["trace_id"]}
    assessment["assessment_id"] = body.get("assessment_id") or f"a-{new_id()}"
    if replaced := body.get("overrides"):
        _assessment(trace, replaced)["valid"] = False
    trace["assessments"].append(assessment)
    return assessment


def _assessment(trace: Record, assessment_id: str) -> Record:
    for assessment in trace["assessments"]:
        if assessment["assessment_id"] == assessment_id:
            return assessment
    raise not_found(f"The trace '{trace['trace_id']}' has no assessment '{assessment_id}'.")


@router_v3.post("/{trace_id}/assessments", summary="Add a feedback or an expectation to a trace")
async def create_assessment(trace_id: str, body: Record = Body(...)) -> Record:
    return {"assessment": _add_assessment(_TRACES.get(trace_id), body.get("assessment") or {})}


@router_v3.get("/{trace_id}/assessments/{assessment_id}", summary="Get an assessment")
async def get_assessment(trace_id: str, assessment_id: str) -> Record:
    return {"assessment": _assessment(_TRACES.get(trace_id), assessment_id)}


@router_v3.patch("/{trace_id}/assessments/{assessment_id}", summary="Change an assessment")
async def update_assessment(trace_id: str, assessment_id: str, body: Record = Body(...)) -> Record:
    assessment = _assessment(_TRACES.get(trace_id), assessment_id)
    new = body.get("assessment") or {}
    mask = [_snake(name) for name in (body.get("update_mask") or "").split(",") if name] or list(new)
    fields = ("assessment_name", "feedback", "expectation", "rationale", "metadata", "valid")
    assessment |= {name: new[name] for name in mask if name in fields and name in new}
    assessment["last_update_time"] = _iso(now_ms())
    return {"assessment": assessment}


def _snake(name: str) -> str:
    """The JSON form of a field mask has camelCase names."""
    return "".join(f"_{c.lower()}" if c.isupper() else c for c in name.strip())


@router_v3.delete("/{trace_id}/assessments/{assessment_id}", summary="Delete an assessment")
async def delete_assessment(trace_id: str, assessment_id: str) -> Record:
    trace = _TRACES.get(trace_id)
    trace["assessments"].remove(_assessment(trace, assessment_id))
    return {}


async def reset() -> None:
    _state["traces"].clear()


# The spans of a trace are files, so the link service of the runs also serves them.
tracking._LINKED["traces"] = lambda trace_id: _TRACES.get(trace_id)["tags"]["mlflow.artifactLocation"]
