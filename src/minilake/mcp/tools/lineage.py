"""MCP tools for data lineage (/api/2.0/lineage-tracking)."""

from typing import Any, Optional

from minilake.mcp.client import MinilakeClient

_PREFIX = "/api/2.0/lineage-tracking"


def register(mcp: Any, client: MinilakeClient) -> None:
    @mcp.tool()
    async def get_lineage(full_name: str, column: Optional[str] = None) -> dict[str, Any]:
        """Show what a table, or one of its columns, comes from and what uses it. One step in each direction.

        For all steps, query `system.access.table_lineage` or `system.access.column_lineage` with run_sql.

        Args:
            full_name: `catalog.schema.table`.
            column: A column of the table. Without it, the answer names tables, files, jobs and pipelines.
        """
        if column:
            params = {"table_name": full_name, "column_name": column}
            return await client.get(f"{_PREFIX}/column-lineage", params=params)
        params = {"table_name": full_name, "include_entity_lineage": "true"}
        return await client.get(f"{_PREFIX}/table-lineage", params=params)
