"""Secrets endpoints tests: real CRUD, and values that programs can read but web pages cannot."""

import base64
from uuid import uuid4

import httpx
import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound


@pytest.mark.crud
def test_secrets_create_scope_and_list(workspace_client: WorkspaceClient):
    """Test: create_scope creates a real scope, visible via list_scopes."""
    scope = f"scope_{uuid4().hex[:8]}"
    workspace_client.secrets.create_scope(scope=scope)

    scopes = [s.name for s in workspace_client.secrets.list_scopes()]
    assert scope in scopes

    print(f"✓ Secret scope created for real: {scope}")


@pytest.mark.crud
def test_secrets_put_and_list_secrets(workspace_client: WorkspaceClient):
    """Test: put_secret stores a real secret, visible via list_secrets (metadata only)."""
    scope = f"scope_{uuid4().hex[:8]}"
    workspace_client.secrets.create_scope(scope=scope)
    workspace_client.secrets.put_secret(scope=scope, key="api-key", string_value="s3cr3t-value")

    secrets = [s.key for s in workspace_client.secrets.list_secrets(scope=scope)]
    assert "api-key" in secrets

    print(f"✓ Secret stored for real in scope: {scope}")


@pytest.mark.crud
def test_secrets_delete_secret_and_scope(workspace_client: WorkspaceClient):
    """Test: delete_secret and delete_scope really remove them."""
    scope = f"scope_{uuid4().hex[:8]}"
    workspace_client.secrets.create_scope(scope=scope)
    workspace_client.secrets.put_secret(scope=scope, key="k", string_value="v")

    workspace_client.secrets.delete_secret(scope=scope, key="k")
    assert "k" not in [s.key for s in workspace_client.secrets.list_secrets(scope=scope)]

    workspace_client.secrets.delete_scope(scope=scope)
    assert scope not in [s.name for s in workspace_client.secrets.list_scopes()]

    print("✓ Secret and scope deletion works for real")


@pytest.mark.crud
def test_secrets_get_secret(workspace_client: WorkspaceClient):
    """Test: the SDK reads a value in base64, which is what `dbutils.secrets.get` uses."""
    scope = f"scope_{uuid4().hex[:8]}"
    workspace_client.secrets.create_scope(scope=scope)
    workspace_client.secrets.put_secret(scope=scope, key="k", string_value="väl")

    assert base64.b64decode(workspace_client.secrets.get_secret(scope=scope, key="k").value).decode() == "väl"
    assert workspace_client.dbutils.secrets.get(scope, "k") == "väl"
    with pytest.raises(NotFound):
        workspace_client.secrets.get_secret(scope=scope, key="other")


@pytest.mark.error
@pytest.mark.parametrize("header", [{"Origin": "http://localhost:3000"}, {"Sec-Fetch-Site": "same-origin"}])
def test_secrets_are_not_for_web_pages(workspace_client: WorkspaceClient, minilake_server, header):
    scope = f"scope_{uuid4().hex[:8]}"
    workspace_client.secrets.create_scope(scope=scope)
    workspace_client.secrets.put_secret(scope=scope, key="k", string_value="synthetic")

    reply = httpx.get(f"{minilake_server}/api/2.0/secrets/get", params={"scope": scope, "key": "k"}, headers=header)
    assert reply.status_code == 403 and "synthetic" not in reply.text


@pytest.mark.error
def test_secrets_create_scope_duplicate_fails(workspace_client: WorkspaceClient):
    """Test: Creating a duplicate scope raises an error."""
    scope = f"scope_{uuid4().hex[:8]}"
    workspace_client.secrets.create_scope(scope=scope)

    with pytest.raises(Exception):
        workspace_client.secrets.create_scope(scope=scope)

    print("✓ Duplicate scope creation raises error")
