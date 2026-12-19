"""MCP tools for local serverless compute (/_minilake/serverless)."""

from typing import Any, Optional

from minilake.mcp.client import MinilakeClient, url_name

_PREFIX = "/_minilake/serverless"


def register(mcp: Any, client: MinilakeClient) -> None:
    @mcp.tool()
    async def list_serverless_environments() -> dict[str, Any]:
        """Show the serverless environment versions (4, 5, 6) and which are on this machine.

        The state is NOT_SET_UP, SETTING_UP, READY, FAILED or UNAVAILABLE.
        """
        return await client.get(f"{_PREFIX}/environments")

    @mcp.tool()
    async def set_up_serverless_environment(environment_version: str) -> dict[str, Any]:
        """Download the image of a serverless environment version. It is about 0.5 GB: ask the user first.

        Returns at once. Call list_serverless_environments until the state is READY or FAILED.

        Args:
            environment_version: "4", "5" or "6".
        """
        return await client.post(f"{_PREFIX}/environments/{url_name(environment_version)}/setup")

    @mcp.tool()
    async def create_serverless_instance(
        environment_version: str = "6", name: Optional[str] = None, dependencies: Optional[list[str]] = None
    ) -> dict[str, Any]:
        """Start a serverless Spark engine that stays on, for a program that connects with Spark Connect.

        Returns at once, with the state PENDING. Call list_serverless_instances until it is
        RUNNING or FAILED. If the version is not set up, this also downloads its image. A job needs
        no instance: use create_job with `environments`.

        Args:
            environment_version: "4", "5" or "6".
            name: Default: `serverless-<version>`.
            dependencies: Libraries to install, one line of a requirements file each.
        """
        body = {"environment_version": environment_version, "name": name, "dependencies": dependencies or []}
        return await client.post(f"{_PREFIX}/instances", json=body)

    @mcp.tool()
    async def list_serverless_instances() -> dict[str, Any]:
        """List the serverless instances, with their state and the `url` for Spark Connect."""
        return await client.get(f"{_PREFIX}/instances")

    @mcp.tool()
    async def delete_serverless_instance(name: str) -> dict[str, Any]:
        """Stop and remove a serverless instance. Tables and files stay."""
        return await client.delete(f"{_PREFIX}/instances/{url_name(name)}")
