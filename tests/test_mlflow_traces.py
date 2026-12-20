"""MLflow traces: the routes of the newest clients (v3, v4) and of the clients before MLflow 3 (v2)."""

import httpx
import pytest

V2, V3 = "/api/2.0/mlflow/traces", "/api/3.0/mlflow/traces"


@pytest.fixture
def api(minilake_server):
    with httpx.Client(base_url=minilake_server) as client:

        def call(method, path, status=200, **options):
            response = client.request(method, path, **options)
            assert response.status_code == status, response.text
            return response.json() if response.content else {}

        call.client = client
        yield call


@pytest.fixture
def experiment(api):
    return api("POST", "/api/2.0/mlflow/experiments/create", json={"name": "/traces"})["experiment_id"]


def location(experiment):
    return {"type": "MLFLOW_EXPERIMENT", "mlflow_experiment": {"experiment_id": experiment}}


@pytest.fixture
def save(api, experiment):
    def save(trace_id, second=0, **info):
        info = {"trace_id": trace_id, "trace_location": location(experiment), "state": "OK", **info}
        info |= {"request_time": f"2026-01-01T00:00:{second:02}Z", "execution_duration": "1.5s"}
        return api("POST", V3, json={"trace": {"trace_info": info}})["trace"]["trace_info"]

    return save


@pytest.fixture
def search(api, experiment):
    def search(text=None, **options):
        body = {"locations": [location(experiment)], "filter": text, **options}
        return [trace["trace_id"] for trace in api("POST", f"{V3}/search", json=body)["traces"]]

    return search


@pytest.mark.crud
def test_save_and_search(api, experiment, save, search):
    save("tr-a", 1, tags={"mlflow.traceName": "chat", "team": "x"}, trace_metadata={"mlflow.sourceRun": "r1"})
    save("tr-b", 2, tags={"mlflow.traceName": "other"}, state="ERROR")
    assert search() == ["tr-b", "tr-a"]
    assert search("tags.team = 'x'") == ["tr-a"]
    assert search("trace.name = 'other' AND trace.status = 'ERROR'") == ["tr-b"]
    assert search("trace.run_id = 'r1'") == ["tr-a"]
    assert search("trace.execution_time_ms > 2000") == []
    assert search(order_by=["timestamp_ms ASC"], max_results=1) == ["tr-a"]
    v4 = api("POST", "/api/4.0/mlflow/traces/search", json={"locations": [location(experiment)]})
    assert [trace["trace_id"] for trace in v4["trace_infos"]] == ["tr-b", "tr-a"]
    infos = api("POST", f"{V3}/batchGetInfos", json={"trace_ids": ["tr-a", "none"]})["trace_infos"]
    assert [info["state"] for info in infos] == ["OK"]
    assert api("GET", f"{V3}/tr-a")["trace"]["trace_info"]["execution_duration"] == "1.5s"


@pytest.mark.error
@pytest.mark.parametrize(
    "info, message",
    [
        ({"state": "NO"}, "Invalid trace state"),
        ({"trace_location": {"type": "UC_SCHEMA"}}, "not yet supported"),
        ({"trace_id": ""}, "trace_id"),
    ],
)
def test_wrong_traces(api, experiment, info, message):
    info = {"trace_id": "tr-a", "trace_location": location(experiment), **info}
    assert message in api("POST", V3, 400, json={"trace": {"trace_info": info}})["message"]


@pytest.mark.error
def test_wrong_searches(api, search):
    assert "At least one location" in api("POST", f"{V3}/search", 400, json={})["message"]
    body = {"trace": {"trace_info": {"trace_id": "t", "trace_location": location("404")}}}
    assert api("POST", V3, 404, json=body)["error_code"] == "RESOURCE_DOES_NOT_EXIST"


@pytest.mark.workflow
def test_the_spans_of_a_trace(api, save):
    """The client writes the spans to a link, and MiniLake gives them back with the trace."""
    save("tr-a")
    assert api("GET", f"{V3}/get", params={"trace_id": "tr-a"})["trace"]["spans"] == []
    link = api("GET", f"{V2}/tr-a/credentials-for-data-upload")["credential_info"]["signed_uri"]
    assert httpx.put(link, json={"spans": [{"name": "outer"}]}).status_code == 200
    link = api("GET", f"{V2}/tr-a/credentials-for-data-download")["credential_info"]["signed_uri"]
    assert httpx.get(link).json() == {"spans": [{"name": "outer"}]}
    found = api("GET", f"{V3}/batchGet", params={"trace_ids": ["tr-a", "none"]})["traces"]
    assert [span["name"] for span in found[0]["spans"]] == ["outer"]


@pytest.mark.crud
def test_tags(api, save):
    save("tr-a")
    for version in (V2, V3):
        api("PATCH", f"{version}/tr-a/tags", json={"key": "k", "value": version})
        assert api("GET", f"{V3}/tr-a")["trace"]["trace_info"]["tags"]["k"] == version
    api("DELETE", f"{V3}/tr-a/tags", params={"key": "k"})
    assert "k" not in api("GET", f"{V3}/tr-a")["trace"]["trace_info"]["tags"]
    api("DELETE", f"{V2}/tr-a/tags", 404, json={"key": "k"})
    api("PATCH", f"{V3}/none/tags", 404, json={"key": "k", "value": "v"})


@pytest.mark.crud
def test_assessments(api, save, search):
    save("tr-a")
    url = f"{V3}/tr-a/assessments"
    feedback = {"assessment_name": "good", "feedback": {"value": True}}
    first = api("POST", url, json={"assessment": feedback})["assessment"]
    assert first["valid"] and first["trace_id"] == "tr-a"
    assert search("feedback.good = 'true'") == ["tr-a"]
    path = f"{url}/{first['assessment_id']}"
    change = {"assessment": {"feedback": {"value": False}, "rationale": "r"}, "update_mask": "feedback"}
    changed = api("PATCH", path, json=change)["assessment"]
    assert changed["feedback"] == {"value": False} and "rationale" not in changed
    second = feedback | {"overrides": first["assessment_id"]}
    api("POST", url, json={"assessment": second})
    assert api("GET", path)["assessment"]["valid"] is False
    assert search("feedback.good = 'true'") == ["tr-a"]
    expected = {"assessment_name": "answer", "expectation": {"value": "41"}}
    api("POST", url, json={"assessment": expected})
    assert search("expectation.answer = '41'") == ["tr-a"]
    api("DELETE", path)
    api("GET", path, 404)
    assert (
        "feedback or an expectation" in api("POST", url, 400, json={"assessment": {"assessment_name": "x"}})["message"]
    )


@pytest.mark.crud
def test_delete_traces(api, experiment, save, search):
    for n in range(4):
        save(f"tr-{n}", n)
    body = {"experiment_id": experiment}
    assert "Give one of" in api("POST", f"{V3}/delete-traces", 400, json=body)["message"]
    both = body | {"request_ids": ["tr-0"], "max_timestamp_millis": 1}
    api("POST", f"{V3}/delete-traces", 400, json=both)
    assert api("POST", f"{V2}/delete-traces", json=body | {"request_ids": ["tr-3", "none"]}) == {"traces_deleted": 1}
    old = body | {"max_timestamp_millis": 9999999999999, "max_traces": 2}
    assert api("POST", f"{V3}/delete-traces", json=old) == {"traces_deleted": 2}
    assert search() == ["tr-2"]


@pytest.mark.workflow
def test_the_routes_before_mlflow_3(api, experiment):
    body = {"experiment_id": experiment, "timestamp_ms": 1000, "tags": [{"key": "mlflow.traceName", "value": "t"}]}
    started = api("POST", V2, json=body)["trace_info"]
    assert started["status"] == "IN_PROGRESS"
    request_id = started["request_id"]
    end = {"timestamp_ms": 1250, "status": "OK", "request_metadata": [{"key": "a", "value": "b"}]}
    ended = api("PATCH", f"{V2}/{request_id}", json=end)["trace_info"]
    assert (ended["execution_time_ms"], ended["request_metadata"]) == (250, [{"key": "a", "value": "b"}])
    assert api("GET", f"{V2}/{request_id}/info")["trace_info"] == ended
    query = {"experiment_ids": [experiment], "filter": "name = 't'", "max_results": 10}
    assert api("GET", V2, params=query)["traces"] == [ended]


@pytest.mark.workflow
def test_link_traces_to_a_run(api, experiment, save, search):
    save("tr-a")
    run = api("POST", "/api/2.0/mlflow/runs/create", json={"experiment_id": experiment})["run"]["info"]["run_id"]
    api("POST", f"{V2}/link-to-run", json={"run_id": run, "trace_ids": ["tr-a"]})
    assert search(f"run_id = '{run}'") == ["tr-a"]
    api("POST", f"{V2}/link-to-run", 404, json={"run_id": run, "trace_ids": ["none"]})
