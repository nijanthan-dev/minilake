"""`ai_query` sends requests to a local model server, and to nothing else."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest
from fastapi.testclient import TestClient

from minilake.app import create_app
from minilake.config import settings


@pytest.fixture
def model(monkeypatch):
    """A model server. It keeps the requests, and answers with `answer`."""

    class Model(BaseHTTPRequestHandler):
        requests, answer, status = [], "fine", 200

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            Model.requests.append((self.path, body))
            self.send_response(Model.status)
            if Model.status == 302:
                self.send_header("Location", "http://example.com/")
            self.end_headers()
            self.wfile.write(json.dumps({"choices": [{"message": {"content": Model.answer}}]}).encode())

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Model)
    Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(settings, "ai_url", f"http://127.0.0.1:{server.server_port}/v1/")
    monkeypatch.setattr(settings, "ai_model", "")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    yield Model
    server.shutdown()


def query(**fields):
    return TestClient(create_app()).post("/_minilake/ai/query", json={"endpoint": "m", "request": "hi", **fields})


@pytest.mark.workflow
def test_request_has_the_format_of_openai(model, monkeypatch):
    assert query(model_parameters={"max_tokens": 5}).json() == {"response": "fine"}
    path, body = model.requests[-1]
    assert path == "/v1/chat/completions"
    assert body == {"model": "m", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 5, "temperature": 0.0}
    monkeypatch.setattr(settings, "ai_model", "other")
    query(request='{"messages": [{"role": "system", "content": "x"}]}')
    assert model.requests[-1][1]["model"] == "other"
    assert model.requests[-1][1]["messages"] == [{"role": "system", "content": "x"}]


@pytest.mark.workflow
def test_response_format_becomes_a_json_schema(model):
    query(response_format="STRUCT<n: INT, ok: BOOLEAN, tags: ARRAY<STRING>, score: DOUBLE>")
    schema = model.requests[-1][1]["response_format"]["json_schema"]["schema"]
    assert schema["properties"] == {
        "n": {"type": "integer"},
        "ok": {"type": "boolean"},
        "tags": {"type": "array", "items": {"type": "string"}},
        "score": {"type": "number"},
    }
    query(response_format='{"type": "json_object"}')
    assert model.requests[-1][1]["response_format"] == {"type": "json_object"}
    assert query(response_format="STRUCT<").status_code == 400


@pytest.mark.error
@pytest.mark.parametrize("status", [500, 302])
def test_error_of_the_model_server(model, status):
    model.status = status
    assert f"HTTP status {status}" in query().json()["error"]


@pytest.mark.error
def test_it_is_off_without_an_address(monkeypatch):
    monkeypatch.setattr(settings, "ai_url", "")
    reply = query()
    assert reply.status_code == 400 and "MINILAKE_AI_URL" in reply.json()["message"]


@pytest.mark.error
@pytest.mark.parametrize("url", ["http://93.184.216.34/v1", "https://[2606:4700::1111]/v1", "file:///etc/hosts"])
def test_it_refuses_an_address_on_the_internet(monkeypatch, url):
    monkeypatch.setattr(settings, "ai_url", url)
    monkeypatch.setattr("httpx.AsyncClient", None)  # a request would fail with another error
    assert query().status_code == 400


@pytest.mark.workflow
def test_a_name_must_have_only_local_addresses(monkeypatch):
    monkeypatch.setattr(settings, "ai_url", "http://model.test/v1")
    found = [(0, 0, 0, "", (address, 0)) for address in ("127.0.0.1", "93.184.216.34")]
    monkeypatch.setattr("socket.getaddrinfo", lambda *_: found)
    reply = query()
    assert reply.status_code == 400 and "does not send data to the internet" in reply.json()["message"]


@pytest.mark.error
def test_a_stopped_server_is_an_error_in_the_answer(monkeypatch):
    monkeypatch.setattr(settings, "ai_url", "http://127.0.0.1:9/v1")
    assert "Cannot reach the model server" in query().json()["error"]
