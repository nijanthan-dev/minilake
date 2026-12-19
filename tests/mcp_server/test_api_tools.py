"""The tools that reach every call of the API, and the guides."""

import json
import sys
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

import pytest

pytestmark = pytest.mark.anyio


def unique_name(kind: str) -> str:
    return f"{kind}_{uuid4().hex[:8]}"


@pytest.mark.workflow
async def test_an_agent_finds_a_call_reads_its_fields_and_makes_it(mcp):
    """The whole way for work that has no tool of its own: an alert."""
    found = await mcp.call("find_api", {"query": "create alert"})
    names = [call["call"] for call in found["calls"]]
    assert names[0] == "alerts_v2.create_alert" or "alerts.create" in names, names

    described = await mcp.call("describe_api", {"call": "instance_pools.create"})
    assert described["served"] is True
    assert described["arguments"]["body"]["instance_pool_name"] == "str*"

    name = unique_name("pool")
    created = await mcp.call(
        "call_api",
        {"call": "instance_pools.create", "arguments": {"instance_pool_name": name, "node_type_id": "i3.xlarge"}},
    )
    pool_id = created["result"]["instance_pool_id"]
    pool = await mcp.call("call_api", {"call": "instance_pools.get", "arguments": {"instance_pool_id": pool_id}})
    assert pool["result"]["instance_pool_name"] == name
    await mcp.call("call_api", {"call": "instance_pools.delete", "arguments": {"instance_pool_id": pool_id}})


@pytest.mark.crud
async def test_a_value_in_the_path_keeps_its_special_characters(mcp):
    """`#` in a name must not cut the path."""
    scope = unique_name("scope")
    principal = "a#b?c@example.com"
    await mcp.call("call_api", {"call": "secrets.create_scope", "arguments": {"scope": scope}})
    put = {"scope": scope, "principal": principal, "permission": "READ"}
    await mcp.call("call_api", {"call": "secrets.put_acl", "arguments": put})
    found = await mcp.call(
        "call_api", {"call": "secrets.get_acl", "arguments": {"scope": scope, "principal": principal}}
    )
    assert found["result"]["principal"] == principal
    pages = await mcp.call("call_api", {"call": "dbfs.list", "arguments": {"path": "/"}})
    assert "result" in pages


@pytest.mark.crud
async def test_account_calls(mcp):
    """The account API is reachable too, with the account in `account_id`."""
    account = "00000000-0000-0000-0000-000000000001"
    arguments = {"account_id": account, "displayName": unique_name("group")}
    group = (await mcp.call("call_api", {"call": "account.groups.create", "arguments": arguments}))["result"]
    listed = await mcp.call("call_api", {"call": "account.groups.list", "arguments": {"account_id": account}})
    assert group["id"] in [item["id"] for item in listed["result"]["Resources"]]
    await mcp.call(
        "call_api", {"call": "account.groups.delete", "arguments": {"account_id": account, "id": group["id"]}}
    )


@pytest.mark.workflow
async def test_the_errors_say_what_to_do(mcp):
    """Each mistake gives the names that are correct."""
    assert "run_id" in await mcp.call_expecting_error("call_api", {"call": "jobs.repair_run"})
    unknown = {"call": "jobs.cancel_run", "arguments": {"run_id": 1, "id": 2}}
    assert "no field id. It has: run_id" in await mcp.call_expecting_error("call_api", unknown)
    assert "jobs.create" in await mcp.call_expecting_error("describe_api", {"call": "jobs.make"})
    missing = {"call": "jobs.get", "arguments": {"job_id": 999999999}}
    assert "NOT_FOUND" in await mcp.call_expecting_error("call_api", missing)


@pytest.mark.workflow
async def test_calls_that_minilake_does_not_serve(mcp):
    """They are hidden, and shown as not served on request."""
    hidden = await mcp.call("find_api", {"query": "genie create space"})
    assert hidden["calls"] == [] and "does not serve" in hidden["hint"]
    shown = await mcp.call("find_api", {"query": "genie create space", "include_not_served": True})
    assert shown["calls"] and not any(call["served"] for call in shown["calls"])


@pytest.mark.workflow
@pytest.mark.parametrize(
    "call",
    ["secrets.get_secret", "GET /api/2.0/secrets/get", "GET /api/2.0/x/../secrets/%67et", "GET /api/2.0/secrets/get?"],
)
async def test_the_value_of_a_secret_stays_away_from_the_model(mcp, call):
    """No form of the call reads it."""
    error = await mcp.call_expecting_error("call_api", {"call": call, "arguments": {"scope": "s", "key": "k"}})
    assert "does not go to a model" in error


@pytest.mark.crud
async def test_a_call_by_method_and_path(mcp):
    """MiniLake's own routes are not in the SDK."""
    health = await mcp.call("call_api", {"call": "GET /_minilake/health"})
    assert health["result"]


@pytest.mark.workflow
async def test_the_guides(mcp, mcp_session):
    """A tool for clients that show only tools, and a resource for the others."""
    pages = (await mcp.call("read_docs"))["pages"]
    assert {"getting-started", "serverless", "podman", "mcp/tools"} <= pages.keys()
    assert "# " in (await mcp.call("read_docs", {"page": "serverless"}))["text"]
    assert (await mcp.call("read_docs", {"search": "MINILAKE_TLS"}))["total"] > 0
    assert "Pages:" in await mcp.call_expecting_error("read_docs", {"page": "nothing"})
    resource = await mcp_session.read_resource("minilake://docs/mcp%2Ftools")
    assert "find_api" in resource.contents[0].text


@pytest.mark.workflow
async def test_every_served_call_has_complete_names():
    """The index matches the installed SDK. After an update: `python scripts/mcp_api_index.py`."""
    root = Path(__file__).parents[2]
    if not (root / "scripts").is_dir():
        pytest.skip("the scripts are not in this image")
    index = json.loads((root / "src/minilake/mcp/api_index.json").read_text())
    if index["sdk"] != version("databricks-sdk"):
        pytest.skip(f"the index is for SDK {index['sdk']}")
    sys.path.insert(0, str(root / "scripts"))
    from mcp_api_index import build

    assert build() == index
    assert len(index["calls"]) > 1400
