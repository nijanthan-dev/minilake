"""Serverless tools: what they report, and one real instance from start to end."""

import os

import anyio
import pytest

pytestmark = pytest.mark.anyio

VERSION = os.getenv("MINILAKE_TEST_SERVERLESS")


@pytest.mark.crud
async def test_environments_are_listed_and_nothing_starts(mcp):
    listed = await mcp.call("list_serverless_environments")
    assert [e["environment_version"] for e in listed["environments"]] == ["4", "5", "6"]
    assert "SETTING_UP" not in {e["state"] for e in listed["environments"]}
    assert (await mcp.call("list_serverless_instances"))["instances"] == []


@pytest.mark.error
async def test_wrong_names_give_a_clear_error(mcp):
    assert "Use 4, 5, 6" in await mcp.call_expecting_error(
        "set_up_serverless_environment", {"environment_version": "3"}
    )
    assert "no serverless instance 'x'" in await mcp.call_expecting_error("delete_serverless_instance", {"name": "x"})


@pytest.mark.workflow
@pytest.mark.skipif(not VERSION, reason="MINILAKE_TEST_SERVERLESS names no environment version")
async def test_instance_from_start_to_end(mcp):
    async def wait_for(tool, field, key, name, pending):
        with anyio.fail_after(300):
            while True:
                found = next(item for item in (await mcp.call(tool))[field] if item[key] == name)
                if found["state"] != pending:
                    return found
                await anyio.sleep(0.5)

    await mcp.call("set_up_serverless_environment", {"environment_version": VERSION})
    ready = await wait_for("list_serverless_environments", "environments", "environment_version", VERSION, "SETTING_UP")
    assert ready["state"] == "READY", ready
    created = await mcp.call("create_serverless_instance", {"environment_version": VERSION, "name": "from-mcp"})
    assert created["state"] == "PENDING"
    running = await wait_for("list_serverless_instances", "instances", "name", "from-mcp", "PENDING")
    assert running["state"] == "RUNNING", running
    assert running["url"].startswith("sc://")
    await mcp.call("delete_serverless_instance", {"name": "from-mcp"})
    assert (await mcp.call("list_serverless_instances"))["instances"] == []
