"""MCP tools for the monitors of tables (/api/2.1/unity-catalog/tables/{name}/monitor)."""

from typing import Any, Optional

from minilake.mcp.client import MinilakeClient, url_name


def _monitor(full_name: str) -> str:
    return f"/api/2.1/unity-catalog/tables/{url_name(full_name)}/monitor"


def register(mcp: Any, client: MinilakeClient) -> None:
    @mcp.tool()
    async def create_table_monitor(
        full_name: str,
        output_schema_name: str,
        timestamp_column: Optional[str] = None,
        granularity: str = "1 day",
        slicing_exprs: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        """Watch the quality of a table. It computes the metrics of each column at once.

        The result names two tables: the profile metrics (nulls, distinct values, quantiles) and the drift
        metrics (what changed). Read them with run_sql.

        Args:
            full_name: `catalog.schema.table`.
            output_schema_name: `catalog.schema` for the two tables with metrics.
            timestamp_column: Compute the metrics for each window of time of this column. Without it, for
                the whole table.
            granularity: The length of a window, such as `1 hour`, `1 day` or `1 week`.
            slicing_exprs: Also compute the metrics for each value of these columns or expressions.
        """
        body: dict[str, Any] = {"output_schema_name": output_schema_name, "assets_dir": "/Shared/monitors"}
        if timestamp_column:
            body["time_series"] = {"timestamp_col": timestamp_column, "granularities": [granularity]}
        else:
            body["snapshot"] = {}
        if slicing_exprs:
            body["slicing_exprs"] = slicing_exprs
        return await client.post(_monitor(full_name), json=body)

    @mcp.tool()
    async def refresh_table_monitor(full_name: str) -> dict[str, Any]:
        """Compute the metrics of a monitored table again. If the state is RUNNING, ask get_table_monitor later."""
        return await client.post(f"{_monitor(full_name)}/refreshes")

    @mcp.tool()
    async def get_table_monitor(full_name: str) -> dict[str, Any]:
        """Show the monitor of a table, the names of its tables with metrics, and its refreshes."""
        monitor = await client.get(_monitor(full_name))
        return monitor | await client.get(f"{_monitor(full_name)}/refreshes")

    @mcp.tool()
    async def delete_table_monitor(full_name: str) -> dict[str, Any]:
        """Delete the monitor of a table. The tables with its metrics stay."""
        return await client.delete(_monitor(full_name))
