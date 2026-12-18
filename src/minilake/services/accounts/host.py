"""Which hosts are account consoles, and where a workspace of an account is.

`GET /.well-known/databricks-config` tells a client what kind of host it talks to. Newer
SDKs and the Terraform provider read it, and the provider uses account-level resources
only on an account host.
"""

from fastapi import APIRouter, Request

from minilake.config import settings
from minilake.errors import DatabricksError
from minilake.models.accounts import HostMetadata

router = APIRouter()


def _extra_hosts() -> set:
    return {h.strip().lower() for h in settings.account_hosts.split(",") if h.strip()}


def _is_account_host(host: str) -> bool:
    """Match a Host header against the account hosts.

    A name that starts with `accounts.` counts, as `accounts.cloud.databricks.com` does.
    `MINILAKE_ACCOUNT_HOSTS` adds others, with or without a port: one server can then
    answer as a workspace on one port and as the account console on another.
    """
    host = host.lower()
    name = host.rsplit(":", 1)[0]
    return name.startswith("accounts.") or bool({host, name} & _extra_hosts())


def workspace_url(request: Request) -> str:
    """The address of the workspace, for a client that reached the account console.

    Every workspace of every account is this one server, so the answer comes from the
    request and not from the record. It is never left out: the Terraform provider would
    make up `https://<deployment_name>.cloud.databricks.com` and call the real Databricks.
    """
    host = request.headers.get("host", "localhost").lower()
    name, _, port = host.partition(":")
    if name.startswith("accounts.") and not name.endswith("databricks.com"):
        name = name.removeprefix("accounts.")
    elif _is_account_host(host):
        name = next((n for n in ("localhost", "127.0.0.1") if n not in _extra_hosts()), name)
    return f"{request.url.scheme}://{name}{':' + port if port else ''}"


@router.get("/.well-known/databricks-config", response_model=HostMetadata)
async def get_host_metadata(request: Request) -> HostMetadata:
    """Say that this host is an account console.

    A workspace host gets the same 501 as before. The SDKs fall back to their
    defaults then, which is what workspace clients already relied on.
    """
    if not _is_account_host(request.headers.get("host", "")):
        raise DatabricksError(
            error_code="NOT_IMPLEMENTED",
            message="minilake describes only account hosts here. See MINILAKE_ACCOUNT_HOSTS.",
            status_code=501,
        )
    return HostMetadata(host_type="account", cloud="AWS")
