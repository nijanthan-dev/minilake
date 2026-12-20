"""Pytest configuration and fixtures for minilake tests."""

import asyncio
import logging
import os
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Generator

import httpx
import pytest
from databricks.sdk import AccountClient, WorkspaceClient

logger = logging.getLogger(__name__)

# Test server configuration
TEST_SERVER_PORT = int(os.getenv("MINILAKE_TEST_PORT", "8123"))
TEST_SERVER_HOST = "127.0.0.1"
TEST_AUTH_TOKEN = "test-token"
TEST_ACCOUNT_ID = "11111111-2222-3333-4444-555555555555"

# Detect if running in Docker (docker-compose.test.yml sets MINILAKE_DATA_DIR)
DOCKER_ENV = os.getenv("MINILAKE_DATA_DIR") is not None and os.getenv("MINILAKE_DATA_DIR") == "/data"
if DOCKER_ENV:
    # Running in Docker Compose - server is on separate container
    TEST_SERVER_URL = "http://minilake-test-server:8000"
else:
    # Running locally - use localhost
    TEST_SERVER_URL = f"http://{TEST_SERVER_HOST}:{TEST_SERVER_PORT}"


@pytest.fixture(scope="session")
def event_loop():
    """Create an event loop for async tests."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="session")
def minilake_server() -> Generator[str, None, None]:
    """Start minilake server as subprocess (or use existing Docker service).

    Yields the base URL (http://localhost:8123 or http://minilake-test-server:8000).
    """
    # If running in Docker Compose, server is already running
    if DOCKER_ENV:
        logger.info(f"Using Docker Compose server at {TEST_SERVER_URL}")
        # Just wait for it to be ready
        max_retries = 30
        retry_count = 0
        while retry_count < max_retries:
            try:
                response = urllib.request.urlopen(f"{TEST_SERVER_URL}/_minilake/health", timeout=2)
                if response.status == 200:
                    logger.info("Server is ready")
                    break
            except Exception:
                retry_count += 1
                if retry_count % 5 == 0:
                    logger.debug(f"Waiting for server... (attempt {retry_count}/{max_retries})")
                time.sleep(0.5)

        if retry_count >= max_retries:
            raise RuntimeError(f"Server at {TEST_SERVER_URL} failed to respond after {max_retries} attempts.")

        yield TEST_SERVER_URL
        return

    # Local mode - start server as subprocess
    logger.info(f"Starting minilake server on {TEST_SERVER_URL}")

    # Get project root (relative to this conftest.py)
    project_root = str(Path(__file__).parent.parent)

    # MCP is off by default in production; the test server always enables it so
    # tests/mcp/ has an endpoint to talk to (docker-compose.test.yml does the same for
    # Docker mode).
    server_env = {**os.environ, "MINILAKE_MCP": "1"}

    # A file, not a pipe: nobody reads the pipe, and the server stops when it is full.
    log = tempfile.TemporaryFile()
    proc = subprocess.Popen(
        [
            "uv",
            "run",
            "minilake",
            "--port",
            str(TEST_SERVER_PORT),
            "--host",
            TEST_SERVER_HOST,
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
        cwd=project_root,
        env=server_env,
    )

    # Wait for server to be ready
    max_retries = 30
    retry_count = 0
    while retry_count < max_retries:
        try:
            response = urllib.request.urlopen(f"{TEST_SERVER_URL}/_minilake/health", timeout=2)
            if response.status == 200:
                logger.info("Server is ready")
                break
        except Exception:
            retry_count += 1
            if retry_count % 5 == 0:
                logger.debug(f"Waiting for server... (attempt {retry_count}/{max_retries})")
            time.sleep(0.5)

    if retry_count >= max_retries:
        proc.terminate()
        proc.wait(timeout=5)
        log.seek(0)
        raise RuntimeError(f"Server failed to start after {max_retries} attempts.\n{log.read().decode()}")

    yield TEST_SERVER_URL

    # Cleanup
    logger.info("Shutting down minilake server")
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        logger.warning("Server did not shut down gracefully, killing it")
        proc.kill()
        proc.wait()


@pytest.fixture
def workspace_client(minilake_server: str) -> WorkspaceClient:
    """Create a databricks-sdk WorkspaceClient pointing at minilake."""
    return WorkspaceClient(
        host=minilake_server,
        token=TEST_AUTH_TOKEN,
        auth_type="pat",
    )


@pytest.fixture
async def reset_state(minilake_server: str):
    """Reset minilake state before each test.

    This is an async fixture that clears all service state
    but preserves the DuckDB warehouse/UC data structures.
    """
    # Reset before test
    try:
        urllib.request.urlopen(
            urllib.request.Request(
                f"{minilake_server}/_minilake/reset",
                method="POST",
            ),
            timeout=5,
        )
        logger.debug("State reset successful")
    except Exception as e:
        logger.warning(f"Failed to reset state: {e}")

    yield

    # Cleanup after test (optional)


@pytest.fixture(autouse=True)
def reset_state_sync(minilake_server: str):
    """Synchronous version of reset_state for non-async tests.

    This is autouse so every test automatically resets state before running.
    """
    # Reset before test
    try:
        urllib.request.urlopen(
            urllib.request.Request(
                f"{minilake_server}/_minilake/reset",
                method="POST",
            ),
            timeout=5,
        )
        logger.debug("State reset successful")
    except Exception as e:
        logger.warning(f"Failed to reset state: {e}")

    yield

    # Cleanup after test (optional)


@pytest.fixture
def account_client(minilake_server: str) -> AccountClient:
    return AccountClient(host=minilake_server, account_id=TEST_ACCOUNT_ID, token=TEST_AUTH_TOKEN, auth_type="pat")


class Lake:
    """MiniLake in this process. The data folder has an apostrophe in its name."""

    def __init__(self, loop, client, location):
        self._loop, self._client, self.location = loop, client, location

    def request(self, method: str, path: str, **options) -> httpx.Response:
        return self._loop.run_until_complete(self._client.request(method, path, **options))

    def sql(self, statement: str, **options) -> httpx.Response:
        body = {"warehouse_id": self.warehouse, "statement": statement, **options}
        return self.request("POST", "/api/2.0/sql/statements", json=body)

    def rows(self, statement: str, **options) -> list:
        reply = self.sql(statement, **options)
        assert reply.status_code == 200, reply.text
        return reply.json()["result"]["data_array"]


@pytest.fixture(params=["duckdb", "databricks"])
def lake(request, tmp_path, monkeypatch):
    data_dir = tmp_path / "o'brien"
    data_dir.mkdir()
    import pyarrow as pa
    from deltalake import write_deltalake

    from minilake.app import create_app
    from minilake.config import settings

    monkeypatch.setattr(settings, "data_dir", data_dir)
    monkeypatch.setattr(settings, "sql_dialect", request.param)
    monkeypatch.setattr(settings, "persist_state", False)
    monkeypatch.setattr(settings, "spark_prewarm", False, raising=False)
    monkeypatch.setattr(settings, "notebook_enabled", False)
    loop = asyncio.new_event_loop()
    app = create_app()
    lifespan = app.router.lifespan_context(app)
    loop.run_until_complete(lifespan.__aenter__())
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://minilake")
    found = Lake(loop, client, str(data_dir / "delta" / "people"))
    uc = "/api/2.1/unity-catalog"
    found.request("POST", f"{uc}/catalogs", json={"name": "lake"})
    found.request("POST", f"{uc}/schemas", json={"name": "s", "catalog_name": "lake"})
    found.warehouse = found.request("POST", "/api/2.0/sql/warehouses", json={"name": "w"}).json()["id"]
    write_deltalake(found.location, pa.table({"id": [1, 2], "name": ["Alice", "Bob"]}))
    table = {"name": "people", "catalog_name": "lake", "schema_name": "s", "table_type": "EXTERNAL"}
    table |= {"data_source_format": "DELTA", "storage_location": found.location}
    assert found.request("POST", f"{uc}/tables", json=table).status_code == 200
    try:
        yield found
    finally:
        found.request("POST", "/_minilake/reset?full=true")
        loop.run_until_complete(client.aclose())
        loop.run_until_complete(lifespan.__aexit__(None, None, None))
        loop.close()
