"""Alerts V2 (`/api/2.0/alerts`), the alerts that Databricks makes today.

`w.alerts_v2` and the `databricks_alert_v2` resource of Terraform call these routes. The alerts of
`/api/2.0/sql/alerts` watch a saved query. An alert here has its own SQL text and warehouse, and
can aggregate a column. As on Databricks, the two kinds do not show in each other's list.

MiniLake has no scheduler: a schedule is stored and does not run. The `alert_task` of a job runs
the query and evaluates the condition.
"""

import statistics
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends

from minilake.models.alerts import AlertEvaluation
from minilake.services import alerts, identity
from minilake.services.accounts.store import dig
from minilake.services.records import Page, Record, Records, invalid, masked, new_id, not_found, now_iso, stamped_iso

router = APIRouter(prefix="/api/2.0/alerts", tags=["alerts_v2"])

_state: Dict[str, Dict[str, Record]] = {"alerts": {}}
_alerts = Records(_state, "alerts", "Alert", key="id")

_FIELDS = (
    "display_name",
    "query_text",
    "warehouse_id",
    "evaluation",
    "schedule",
    "custom_description",
    "custom_summary",
    "custom_template_format",
    "parameters",
    "parent_path",
    "run_as",
    "run_as_user_name",
)
_REQUIRED = ("display_name", "query_text", "warehouse_id", "evaluation", "schedule")
_AGGREGATIONS = {
    "SUM": sum,
    "COUNT": len,
    "COUNT_DISTINCT": lambda values: len(set(values)),
    "AVG": statistics.fmean,
    "MEDIAN": statistics.median,
    "MIN": min,
    "MAX": max,
    "STDDEV": lambda values: statistics.stdev(values) if len(values) > 1 else None,
}


def _checked(record: Record) -> Record:
    for field in _REQUIRED:
        if not record.get(field):
            raise invalid(f"{field} is required")
    evaluation = record["evaluation"]
    if not dig(evaluation, "source.name") or not evaluation.get("comparison_operator"):
        raise invalid("evaluation needs source.name and comparison_operator")
    aggregation = dig(evaluation, "source.aggregation")
    if aggregation and aggregation not in _AGGREGATIONS:
        raise invalid(f"source.aggregation is one of {', '.join(_AGGREGATIONS)}, not '{aggregation}'")
    return record


@router.post("", response_model=None)
async def create_alert(body: Record = Body(...)) -> Record:
    record = _checked({field: body.get(field) for field in _FIELDS})
    record["evaluation"] = {**record["evaluation"], "state": alerts.STATE_UNKNOWN}
    record |= {
        "id": new_id(),
        "owner_user_name": identity.USER_NAME,
        "effective_run_as": record.get("run_as") or {"user_name": identity.USER_NAME},
        "lifecycle_state": "ACTIVE",
    }
    return _alerts.add(stamped_iso(record, created=True))


@router.get("", response_model=None)
async def list_alerts(page: Page = Depends()) -> Record:
    return page.of("alerts", _alerts.all(lifecycle_state="ACTIVE"))


@router.get("/{alert_id}", response_model=None)
async def get_alert(alert_id: str) -> Record:
    return _alerts.get(alert_id)


@router.patch("/{alert_id}", response_model=None)
async def update_alert(alert_id: str, body: Record = Body(...), update_mask: Optional[str] = None) -> Record:
    current = _alerts.get(alert_id)
    changed = _checked(masked(current, body, update_mask, _FIELDS, whole_record=True))
    # The server owns these two, and a client sends the whole evaluation.
    for field in ("state", "last_evaluated_at"):
        changed["evaluation"] = {**changed["evaluation"], field: current["evaluation"].get(field)}
    return _alerts.put(stamped_iso(changed))


@router.delete("/{alert_id}")
async def trash_alert(alert_id: str, purge: bool = False) -> dict:
    """Put an alert in the trash, where a client can still read it. With `purge` it is gone."""
    if purge:
        _alerts.remove(alert_id)
    else:
        _alerts.put(_alerts.get(alert_id) | {"lifecycle_state": "DELETED"})
    return {}


def has(alert_id: str) -> bool:
    return _alerts.has(alert_id)


def id_for_path(path: str) -> str:
    """The alert whose workspace file has this path."""
    for alert in _alerts.all(lifecycle_state="ACTIVE"):
        if path == f"{(alert.get('parent_path') or '').rstrip('/')}/{alert['display_name']}.dbalert.json":
            return alert["id"]
    raise not_found(f"Alert '{path}' does not exist.")


def _aggregated(values: List[Any], aggregation: Optional[str]) -> Any:
    """The value to compare: the first row, or an aggregate of all rows without the NULLs."""
    if not aggregation:
        return values[0]
    values = [v for v in values if v is not None]
    if not values and aggregation not in ("COUNT", "COUNT_DISTINCT"):
        return None
    try:
        return _AGGREGATIONS[aggregation](values)
    except TypeError:
        raise invalid(f"{aggregation} needs numbers, and the column has other values") from None


async def evaluate(
    alert_id: str, warehouse_id: Optional[str] = None, parameters: Optional[Dict[str, str]] = None
) -> AlertEvaluation:
    """Run the query of the alert, and compare its value with the threshold."""
    from minilake.services import sql_statements

    alert = _alerts.get(alert_id)
    if alert["lifecycle_state"] != "ACTIVE":
        raise not_found(f"Alert '{alert_id}' is in the trash.")
    evaluation = alert["evaluation"]
    values = {p["name"]: p for p in alert.get("parameters") or [] if p.get("name")}
    values |= {name: {"name": name, "value": value} for name, value in (parameters or {}).items()}
    sql = sql_statements.bind_parameters(alert["query_text"], list(values.values()))
    columns, rows = await sql_statements._execute_sql_real(warehouse_id or alert["warehouse_id"], sql, None, None)
    column, op = dig(evaluation, "source.name"), evaluation["comparison_operator"]
    if not rows:
        state = evaluation.get("empty_result_state") or alerts.STATE_UNKNOWN
        result = AlertEvaluation(state=state, triggered=False, message="Query returned no rows")
        result.triggered = state == alerts.STATE_TRIGGERED
    elif column not in columns:
        raise invalid(f"The alert reads column '{column}', and the query returns {', '.join(columns)}")
    else:
        observed = _aggregated([row[columns.index(column)] for row in rows], dig(evaluation, "source.aggregation"))
        threshold = alerts._threshold_value(evaluation)
        compared_column = dig(evaluation, "threshold.column.name")
        if compared_column:
            if compared_column not in columns:
                raise invalid(f"The threshold is column '{compared_column}', which the query does not return")
            compared = [row[columns.index(compared_column)] for row in rows]
            threshold = _aggregated(compared, dig(evaluation, "threshold.column.aggregation"))
        triggered = alerts.is_triggered(op, observed, threshold)
        state = alerts.STATE_TRIGGERED if triggered else alerts.STATE_OK
        message = f"{column} ({observed}) {op} {threshold} -> {state}"
        result = AlertEvaluation(
            state=state, triggered=triggered, message=message, column=column, observed=observed, threshold=threshold
        )
    alert["evaluation"] = {**evaluation, "state": result.state, "last_evaluated_at": now_iso()}
    return result
