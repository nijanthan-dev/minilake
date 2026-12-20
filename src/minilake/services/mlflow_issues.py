"""MLflow issues: the problems that a person or a program notes in the traces of an experiment.

Databricks can also search the traces for issues with a model of its own. MiniLake cannot do that.
"""

import re
import uuid
from datetime import datetime, timezone
from typing import Any, List, Optional

from fastapi import APIRouter, Body

from minilake.services import identity
from minilake.services import mlflow_tracking as tracking
from minilake.services.records import Page, Record, Records, State, conflict, invalid, not_found, picked

router = APIRouter(prefix="/api/2.0/mlflow/experiments/{experiment_id}/issues", tags=["mlflow_issues"])

_state: State = {"issues": {}}
_ISSUES = Records(_state, "issues", "Issue", "issue_id")

_SEVERITIES = ("LOW", "MEDIUM", "HIGH")
_STATUSES = ("PENDING", "RESOLVED", "REJECTED")
_SOURCES = ("MANUAL", "ADHOC_RUN", "SCHEDULED_RUN", "SINGLE_TRACE_ANALYSIS")
_FIELDS = ("title", "description", "status", "severity", "categories", "tags", "last_seen_time")
_SORT_KEYS = ("SEVERITY", "CREATE_TIME", "LAST_SEEN_TIME", "UPDATE_TIME")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _one_of(field: str, value: Any, values: tuple) -> None:
    if value not in values:
        raise invalid(f"{field} must be one of: {', '.join(values)}")


def _checked(issue: Record) -> Record:
    if not issue.get("title") or len(issue["title"].encode()) > 250:
        raise invalid("title must have 1 to 250 bytes")
    _one_of("severity", issue.get("severity"), _SEVERITIES)
    _one_of("status", issue.get("status"), _STATUSES)
    if not issue.get("last_seen_time"):
        if issue["source_type"] != "MANUAL":
            raise invalid("last_seen_time is required, because source_type is not MANUAL")
        issue = {**issue, "last_seen_time": issue["create_time"]}
    categories = [str(category).strip() for category in issue.get("categories") or []]
    if len({category.lower() for category in categories}) != len(categories) or len(categories) > 10:
        raise invalid("categories can have at most 10 different values")
    if len(issue.get("tags") or {}) > 10 or len(issue.get("metadata") or {}) > 20:
        raise invalid("An issue can have at most 10 tags and 20 metadata entries")
    return {**issue, "categories": categories}


def _issue(experiment_id: str, issue_id: str) -> Record:
    issue = _ISSUES.get(issue_id)
    if issue["name"] != f"experiments/{experiment_id}/issues/{issue['issue_id']}":
        raise not_found(f"Issue '{issue_id}' does not exist in the experiment '{experiment_id}'.")
    return issue


@router.post("", summary="Create an issue in an experiment")
async def create_issue(experiment_id: str, issue_id: Optional[str] = None, body: Record = Body(...)) -> Record:
    tracking._active_experiment(experiment_id)
    issue_id = issue_id or f"iss-{uuid.uuid4().hex}"
    if not re.fullmatch(r"iss-[0-9a-f]{32}", issue_id):
        raise invalid("issue_id must be iss- and 32 lowercase hex digits")
    if _ISSUES.has(issue_id):
        raise conflict(f"Issue '{issue_id}' already exists.", code="ALREADY_EXISTS")
    now, source = _now(), body.get("source_type") or "MANUAL"
    _one_of("source_type", source, _SOURCES)
    issue = {
        "status": "PENDING",
        **picked(body, (*_FIELDS, "metadata", "source_id")),
        "name": f"experiments/{experiment_id}/issues/{issue_id}",
        "issue_id": issue_id,
        "source_type": source,
        "create_time": now,
        "created_by": identity.USER_NAME,
        "update_time": now,
        "last_updated_by": identity.USER_NAME,
    }
    return _ISSUES.put(_checked(issue))


def _matches(issue: Record, body: Record) -> bool:
    categories = {category.lower() for category in issue["categories"]}
    tags = issue.get("tags") or {}
    return (
        (not body.get("statuses") or issue["status"] in body["statuses"])
        and (not body.get("severities") or issue["severity"] in body["severities"])
        and (not body.get("categories") or any(one.strip().lower() in categories for one in body["categories"]))
        and str(body.get("query") or "").lower() in issue["title"].lower()
        and all(
            one.get("key") in tags and (not one.get("values") or tags[one["key"]] in one["values"])
            for one in body.get("tag_filters") or []
        )
    )


@router.post(":search", summary="Search the issues of an experiment")
async def search_issues(experiment_id: str, body: Record = Body(...)) -> Record:
    tracking._active_experiment(experiment_id)
    key, order = body.get("sort_key") or "SEVERITY", body.get("sort_order") or "DESCENDING"
    _one_of("sort_key", key, _SORT_KEYS)
    _one_of("sort_order", order, ("ASCENDING", "DESCENDING"))

    def place(issue: Record) -> Any:
        if key == "SEVERITY":
            return _SEVERITIES.index(issue["severity"]), issue["last_seen_time"]
        return issue[key.lower()]

    prefix = f"experiments/{experiment_id}/"
    found: List[Record] = [one for one in _ISSUES.all() if one["name"].startswith(prefix) and _matches(one, body)]
    # A sort keeps the order of equal items, so the last one is the most important.
    found.sort(key=lambda issue: issue["issue_id"])
    found.sort(key=place, reverse=order == "DESCENDING")
    found.sort(key=lambda issue: _STATUSES.index(issue["status"]))
    if body.get("view") != "FULL":
        found = [{field: value for field, value in issue.items() if field != "description"} for issue in found]
    page = Page(page_size=min(body.get("page_size") or 20, 100), page_token=body.get("page_token"))
    return page.of("issues", found)


@router.get("/{issue_id}", summary="Get an issue")
async def get_issue(experiment_id: str, issue_id: str) -> Record:
    return _issue(experiment_id, issue_id)


@router.patch("/{issue_id}", summary="Change the fields of an issue that update_mask names")
async def update_issue(
    experiment_id: str, issue_id: str, update_mask: Optional[str] = None, body: Record = Body(...)
) -> Record:
    issue = dict(_issue(experiment_id, issue_id))
    paths = [path for path in (update_mask or "").split(",") if path]
    if not paths:
        raise invalid("update_mask is required")
    metadata = dict(issue.get("metadata") or {})
    for path in paths:
        field, _, key = path.partition(".")
        if field == "metadata" and key:
            metadata[key] = (body.get("metadata") or {}).get(key)
        elif path in _FIELDS:
            issue[path] = body.get(path)
        else:
            raise invalid(f"The field '{path}' of an issue cannot change")
    issue["metadata"] = {key: value for key, value in metadata.items() if value is not None}
    return _ISSUES.put(_checked({**issue, "update_time": _now(), "last_updated_by": identity.USER_NAME}))


@router.delete("/{issue_id}", summary="Delete an issue")
async def delete_issue(experiment_id: str, issue_id: str) -> Record:
    _ISSUES.remove(_issue(experiment_id, issue_id)["issue_id"])
    return {}
