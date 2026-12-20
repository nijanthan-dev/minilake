"""Constraints and summaries of the tables in Unity Catalog.

A primary key and a foreign key are information for a reader, on Databricks too: nobody checks the
rows. The monitors are stored here, and `data_quality.py` has their APIs and their metrics.
"""

import re
from typing import Any, List, Optional

from fastapi import APIRouter, Body, Depends

from minilake.services import unity_catalog
from minilake.services.records import Page, Record, Records, State, conflict, invalid, not_found

router = APIRouter(prefix="/api/2.1/unity-catalog", tags=["uc_tables"])

_state: State = {}
MONITORS = Records(_state, "monitors", "Monitor", "table_name")


async def table_record(full_name: str) -> Record:
    """The stored record of a table. A table that only SQL knows gets a record first."""
    if full_name.count(".") == 2:
        record = await unity_catalog._table_record(unity_catalog._stored_name("tables", full_name))
        if record:
            return unity_catalog._state["tables"].setdefault(record["full_name"], record)
    raise not_found(f"Table '{full_name}' does not exist.")


def forget(full_name: str) -> None:
    """Remove the monitors of a table, a schema or a catalog that was deleted."""
    name = full_name.lower()
    MONITORS.remove_where(lambda m: f"{m['table_name'].lower()}.".startswith(f"{name}."))


# -------------------------------------------------------------------------------- constraints

_KINDS = ("primary_key_constraint", "foreign_key_constraint", "named_table_constraint")


def _constraint_name(constraint: Record) -> str:
    return next(constraint[kind]["name"] for kind in _KINDS if constraint.get(kind))


async def check_columns(table: Record, columns: List[str]) -> None:
    info = await unity_catalog.get_table(table["full_name"])
    known = {column.name.lower() for column in info.columns or []}
    for column in columns:
        if column.lower() not in known:
            raise invalid(f"Table '{table['full_name']}' has no column '{column}'")


def _foreign_keys(full_name: str) -> List[Any]:
    """(table, constraint) of every foreign key that points to a table."""
    return [
        (table, constraint)
        for table in unity_catalog._state["tables"].values()
        for constraint in table.get("table_constraints") or []
        if (constraint.get("foreign_key_constraint") or {}).get("parent_table", "").lower() == full_name.lower()
    ]


@router.post("/constraints", summary="Add a primary key, a foreign key or a named constraint to a table")
async def create_constraint(body: Record = Body(...)) -> Record:
    table = await table_record(body.get("full_name_arg") or "")
    constraint = {kind: value for kind, value in (body.get("constraint") or {}).items() if value and kind in _KINDS}
    if len(constraint) != 1:
        raise invalid(f"A constraint needs exactly one of {', '.join(_KINDS)}")
    kind, fields = next(iter(constraint.items()))
    if not fields.get("name"):
        raise invalid(f"{kind}.name is required")
    existing = table.get("table_constraints") or []
    if fields["name"].lower() in (_constraint_name(c).lower() for c in existing):
        raise conflict(f"Constraint '{fields['name']}' already exists.", code="RESOURCE_ALREADY_EXISTS")
    if kind != "named_table_constraint":
        if not fields.get("child_columns"):
            raise invalid(f"{kind}.child_columns is required")
        await check_columns(table, fields["child_columns"])
    if kind == "primary_key_constraint" and any(c.get(kind) for c in existing):
        raise conflict(f"Table '{table['full_name']}' already has a primary key.", code="RESOURCE_ALREADY_EXISTS")
    if kind == "foreign_key_constraint":
        parent = await table_record(fields.get("parent_table") or "")
        await check_columns(parent, fields.get("parent_columns") or [])
        constraint = {kind: fields | {"parent_table": parent["full_name"]}}
    table["table_constraints"] = [*existing, constraint]
    return constraint


@router.delete("/constraints/{full_name}", summary="Delete a constraint of a table")
async def delete_constraint(full_name: str, constraint_name: str, cascade: bool = False) -> Record:
    table = await table_record(full_name)
    existing = table.get("table_constraints") or []
    found = [c for c in existing if _constraint_name(c).lower() == constraint_name.lower()]
    if not found:
        raise not_found(f"Table '{table['full_name']}' has no constraint '{constraint_name}'.")
    if found[0].get("primary_key_constraint"):
        users = _foreign_keys(table["full_name"])
        if users and not cascade:
            raise conflict(f"The foreign key of '{users[0][0]['full_name']}' needs this primary key. Use cascade.")
        for child, constraint in users:
            child["table_constraints"].remove(constraint)
    table["table_constraints"] = [c for c in existing if c not in found]
    return {}


# ---------------------------------------------------------------------------------- summaries


def _like(pattern: Optional[str]) -> "re.Pattern[str]":
    """A SQL LIKE pattern, with `%` and `_`, as a regular expression."""
    parts = [".*" if c == "%" else "." if c == "_" else re.escape(c) for c in pattern or "%"]
    return re.compile("".join(parts), re.IGNORECASE)


@router.get("/table-summaries", summary="List the names and types of the tables in a catalog")
async def list_table_summaries(
    catalog_name: str,
    schema_name_pattern: Optional[str] = None,
    table_name_pattern: Optional[str] = None,
    page: Page = Depends(),
) -> Record:
    catalog = (await unity_catalog.get_catalog(catalog_name)).name
    schemas, tables = _like(schema_name_pattern), _like(table_name_pattern)
    found = []
    for schema in list(unity_catalog._state["schemas"].values()):
        if schema["catalog_name"] == catalog and schemas.fullmatch(schema["name"]):
            listed = await unity_catalog.list_tables(catalog, schema["name"], page=Page())
            for table in listed["tables"]:
                if tables.fullmatch(table.name):
                    found.append({"full_name": table.full_name, "table_type": table.table_type})
    return page.of("tables", found)
