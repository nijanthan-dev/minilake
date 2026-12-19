"""The charts of saved queries (`/api/2.0/sql/visualizations`).

`w.query_visualizations` calls these routes. The older `/api/2.0/preview/sql/visualizations` has
the same objects in another form, so one store in `preview_sql` holds both. Nothing draws a chart.
"""

import json
from typing import Dict, Optional

from fastapi import APIRouter, Body, Depends

from minilake.services import preview_sql, saved_queries
from minilake.services.records import Page, Record, Records, invalid, masked, new_id, now_iso

router = APIRouter(prefix="/api/2.0/sql", tags=["visualizations"])

_visualizations = Records(preview_sql._state, "visualizations", "Visualization", key="id")
_FIELDS = ("display_name", "type", "serialized_options", "serialized_query_plan")


def _view(stored: Record) -> Record:
    times = {"create_time": stored.get("created_at"), "update_time": stored.get("updated_at") or stored["created_at"]}
    return {
        "id": stored["id"],
        "query_id": stored.get("query_id"),
        "display_name": stored.get("name"),
        "type": stored.get("type"),
        "serialized_options": json.dumps(stored.get("options") or {}),
        "serialized_query_plan": json.dumps(stored.get("query_plan") or {}),
        **times,
    }


def _stored(shown: Record) -> Record:
    """The fields of the older API, which the store has."""
    try:
        options, plan = (json.loads(shown.get(f) or "{}") for f in ("serialized_options", "serialized_query_plan"))
    except ValueError as e:
        raise invalid(f"serialized_options and serialized_query_plan are JSON texts: {e}") from e
    return {"name": shown.get("display_name"), "type": shown.get("type"), "options": options, "query_plan": plan}


@router.post("/visualizations", response_model=None)
async def create_visualization(body: Record = Body(...)) -> Record:
    fields = body.get("visualization") or {}
    saved_queries._get_or_404(fields.get("query_id") or "")
    now = now_iso()
    ids = {"id": new_id(), "query_id": fields["query_id"], "created_at": now, "updated_at": now}
    return _view(_visualizations.add(_stored(fields) | ids))


@router.patch("/visualizations/{visualization_id}", response_model=None)
async def update_visualization(visualization_id: str, body: Record = Body(...)) -> Record:
    current = _visualizations.get(visualization_id)
    changed = masked(_view(current), body.get("visualization") or {}, body.get("update_mask"), _FIELDS, True)
    return _view(_visualizations.put(current | _stored(changed) | {"updated_at": now_iso()}))


@router.delete("/visualizations/{visualization_id}")
async def delete_visualization(visualization_id: str) -> Dict[str, Optional[str]]:
    _visualizations.remove(visualization_id)
    return {}


@router.get("/queries/{query_id}/visualizations", response_model=None)
async def list_visualizations(query_id: str, page: Page = Depends()) -> Record:
    saved_queries._get_or_404(query_id)
    return page.of("results", map(_view, _visualizations.all(query_id=query_id)))
