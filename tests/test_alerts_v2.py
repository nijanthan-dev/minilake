"""The newer alerts (`w.alerts_v2`), through the real SDK."""

from dataclasses import replace

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import sql


@pytest.fixture
def warehouse_id(workspace_client: WorkspaceClient):
    created = workspace_client.warehouses.create(name="alerts", cluster_size="Small").id
    yield created
    workspace_client.warehouses.delete(created)


@pytest.fixture
def alert(workspace_client, warehouse_id):
    def make(threshold: float, query: str = "SELECT 5 AS n", aggregation=None) -> sql.AlertV2:
        evaluation = sql.AlertV2Evaluation(
            source=sql.AlertV2OperandColumn(name="n", aggregation=aggregation),
            comparison_operator=sql.ComparisonOperator.GREATER_THAN,
            threshold=sql.AlertV2Operand(value=sql.AlertV2OperandValue(double_value=threshold)),
        )
        schedule = sql.CronSchedule(quartz_cron_schedule="0 0 8 * * ?", timezone_id="UTC")
        return workspace_client.alerts_v2.create_alert(
            sql.AlertV2(
                display_name="n is high",
                query_text=query,
                warehouse_id=warehouse_id,
                evaluation=evaluation,
                schedule=schedule,
            )
        )

    return make


@pytest.mark.crud
def test_alerts_v2(workspace_client, alert):
    api = workspace_client.alerts_v2
    made = alert(3)
    assert made.id in [a.id for a in api.list_alerts()]
    changed = api.update_alert(made.id, replace(made, display_name="renamed", query_text="SELECT 9"), "display_name")
    assert (changed.display_name, changed.query_text) == ("renamed", "SELECT 5 AS n")
    api.trash_alert(made.id)
    assert made.id not in [a.id for a in api.list_alerts()]
