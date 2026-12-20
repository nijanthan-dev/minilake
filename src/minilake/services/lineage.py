"""Data lineage: which tables and columns the SQL, the jobs and the pipelines read and write.

Three things report here: each SQL statement that ends well, the engine of serverless Spark, and
Unity Catalog when it makes a view for Spark. A report is an event. The events answer the lineage
API, and the system tables `system.access.table_lineage` and `system.access.column_lineage`.
"""

import asyncio
import json
import logging
import re
import uuid
from collections import deque
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any, Deque, Dict, Iterable, List, NamedTuple, Optional, Tuple

from fastapi import APIRouter, Body, Request

from minilake import copy_into, external_tables, sql_lineage
from minilake.config import settings
from minilake.services import identity, unity_catalog
from minilake.services.accounts.store import WORKSPACE_ACCOUNT
from minilake.services.records import Record, State, invalid, not_found, now_ms

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0/lineage-tracking", tags=["lineage"])
router_engine = APIRouter(prefix="/_minilake/lineage", tags=["lineage"])
routers = [router, router_engine]

_state: State = {"log": {"events": []}}
_KEPT_EVENTS = 5000

# What runs now: {"type": "JOB", "id": ..., "run_id": ..., "metadata": {...}}. The work in it inherits this.
origin: ContextVar[Optional[Record]] = ContextVar("lineage_origin", default=None)
statement: ContextVar[Optional[str]] = ContextVar("lineage_statement", default=None)


class _Read(NamedTuple):
    sql: str
    catalog: str
    schema: str
    event: Record


# Queries that wrote nothing. Their text is read only when somebody asks for lineage, so a query stays fast.
_reads: Deque[_Read] = deque(maxlen=2000)
_READS_ONLY = re.compile(
    r"(?:\s|--[^\n]*\n|/\*.*?\*/|\()*(?:SELECT|WITH|FROM|TABLE|VALUES)\b", re.IGNORECASE | re.DOTALL
)
_WRITES = re.compile(r"\b(?:INSERT|CREATE|MERGE|UPDATE)\b", re.IGNORECASE)
_drain_lock = asyncio.Lock()


def _events() -> List[Record]:
    return _state.setdefault("log", {}).setdefault("events", [])


def forget(full_name: str) -> None:
    """A later table with the same name must not get the lineage of this one."""
    name = full_name.lower()

    def stays(place: Optional[Record]) -> bool:
        return place is None or place["is_path"] or not f"{place['name']}.".startswith(f"{name}.")

    _events()[:] = [e for e in _events() if stays(e["target"]) and all(stays(source) for source in e["sources"])]


# ----------------------------------------------------------------------------------- reports


async def after_statement(sql: str, catalog: Optional[str], schema: Optional[str], dialect: str = "") -> None:
    """Keep what a statement read and wrote. It never fails, because the statement ran already."""
    from minilake.services import sql_statements

    dialect = dialect or settings.sql_dialect
    event = {"time_ms": now_ms(), "origin": origin.get(), "statement_id": statement.get()}
    try:
        if _READS_ONLY.match(sql) and not _WRITES.search(sql):
            if len(sql) < 100_000:
                _reads.append(_Read(sql, *await _namespace(catalog, schema), event))
        elif copy_into.is_copy_into(text := sql_statements._sql_without_comments(sql)):
            copy = copy_into.parse(text, sql_statements._sql_token_spans(text))
            parts = sql_statements._name_parts(copy.target)
            target = ".".join([*(await _namespace(catalog, schema))[: 3 - len(parts)], *parts]).lower()
            if not copy.validate:
                files = sql_lineage.Place(copy.path, True)
                await _keep([sql_lineage.Flow([files], sql_lineage.Place(target), [])], event)
        elif _WRITES.search(sql):
            await _keep(await _flows(sql, dialect, catalog, schema), event)
    except Exception as e:
        logger.warning(f"MiniLake found no lineage for a statement: {type(e).__name__}")


async def _namespace(catalog: Optional[str], schema: Optional[str]) -> Tuple[str, str]:
    from minilake.services import sql_statements

    if catalog and schema:
        return catalog, schema
    async with sql_statements._uc_session(catalog, schema) as conn:
        current = sql_statements._current_namespace(conn)
    return current[0], current[1]


async def _flows(sql: str, dialect: str, catalog: Optional[str], schema: Optional[str]) -> List[sql_lineage.Flow]:
    from minilake.services import sql_statements

    async with sql_statements._uc_session(catalog, schema) as conn:
        known: Dict[str, List[str]] = {}

        def columns_of(name: str) -> List[str]:
            if name not in known:
                quoted = ".".join(external_tables._quoted(part) for part in name.split("."))
                try:
                    query = sql_statements._rewrite_sql_for_duckdb(f"SELECT * FROM {quoted}", conn)
                    known[name] = [column[0] for column in conn.execute(f"{query} LIMIT 0").description]
                except Exception:
                    known[name] = []  # A table that is gone, or that only Spark can read.
            return known[name]

        current = sql_statements._current_namespace(conn)
        return sql_lineage.find(sql, dialect, current[0], current[1], columns_of)


# Auto CDC keeps its changes in a table with this name, before it writes the target.
_CDC_STORAGE = "__apply_changes_storage_"


def _is_cdc_storage(place: Optional[Record]) -> bool:
    return place is not None and not place["is_path"] and f".{_CDC_STORAGE}" in place["name"]


async def _keep(flows: Iterable[sql_lineage.Flow], event: Record) -> None:
    for flow in flows:
        found, target = flow.columns, await _shown_place(flow.target) if flow.target else None
        if _is_cdc_storage(target):
            # Auto CDC shows as one step from its source to its target, and each column keeps its name.
            target = await _shown_place(sql_lineage.Place(target["name"].replace(_CDC_STORAGE, "")))
            found = [c._replace(target_column=c.column) for c in found if c.target_column == "data"]
        if flow.target and target is None:
            continue
        places = {place: await _shown_place(place) for place in flow.sources}
        numbers = {place: number for number, place in enumerate(p for p in flow.sources if places[p])}
        if not numbers or any(_is_cdc_storage(places[place]) for place in numbers):
            continue
        columns = [[numbers[c.source], c.column, c.target_column] for c in dict.fromkeys(found) if c.source in numbers]
        _events().append(
            {
                **event,
                "id": str(uuid.uuid4()),
                "created_by": identity.USER_NAME,
                "sources": [places[place] for place in numbers],
                "target": target,
                "columns": columns,
            }
        )
    del _events()[:-_KEPT_EVENTS]


async def _shown_place(place: sql_lineage.Place) -> Optional[Record]:
    """A table with its type, or a path. None for a name that is not a table, such as a temporary view."""
    if place.is_path:
        name = _table_at(place.name)
        if name is None:
            return {"name": place.name, "type": "PATH", "is_path": True}
        place = sql_lineage.Place(name)
    record = await unity_catalog._table_record(unity_catalog._stored_name("tables", place.name))
    if record is None:
        return None
    kind = "VIEW" if record.get("table_type") == "VIEW" else "TABLE"
    return {"name": record["full_name"].lower(), "type": kind, "is_path": False}


def _table_at(path: str) -> Optional[str]:
    """The table whose files are in this folder."""
    folder = external_tables.local_path(path)
    if folder is None:
        return None
    for record in list(unity_catalog._state["tables"].values()):
        location = record.get("storage_location")
        if location and external_tables.local_path(location) == folder:
            return record["full_name"]
    return None


async def _drain() -> None:
    """Find the tables of the queries that waited."""
    async with _drain_lock:
        while _reads:
            read = _reads.popleft()
            try:
                await _keep(await _flows(read.sql, settings.sql_dialect, read.catalog, read.schema), read.event)
            except Exception as e:
                logger.warning(f"MiniLake found no lineage for a query: {type(e).__name__}")
        _events().sort(key=lambda event: event["time_ms"])


def for_engine() -> Dict[str, str]:
    """The variables of a container whose Spark reports what it reads and writes."""
    return {"MINILAKE_LINEAGE_ORIGIN": json.dumps(origin.get())}


@router_engine.post("", summary="Report what Spark read and wrote")
async def report(body: Record = Body(...)) -> Record:
    """The serverless engine calls this after each query. It is not a part of Databricks."""
    flows = []
    for entry in body.get("flows") or []:
        sources = [_place(source) for source in entry.get("sources") or []]
        target = _place(entry["target"]) if entry.get("target") else None
        columns = [
            sql_lineage.ColumnFlow(sources[number], column.lower(), to.lower() if target and to else None)
            for number, column, to in entry.get("columns") or []
        ]
        known = list(dict.fromkeys(source for source in sources if source != target))
        flows.append(sql_lineage.Flow(known, target, [c for c in dict.fromkeys(columns) if c.source != target]))
    await _keep(flows, {"time_ms": now_ms(), "origin": body.get("origin"), "statement_id": None})
    return {}


def _place(entry: Record) -> sql_lineage.Place:
    path = entry.get("path")
    return sql_lineage.Place(path, True) if path else sql_lineage.Place(str(entry["name"]).lower())


# --------------------------------------------------------------------------------------- API


async def _arguments(request: Request) -> Record:
    """The parameters. The examples of Databricks send them as a JSON body with GET."""
    body: Any = {}
    if content := await request.body():
        try:
            body = json.loads(content)
        except ValueError as e:
            raise invalid("The body must be JSON") from e
    return {**(body if isinstance(body, dict) else {}), **request.query_params}


async def _known_table(arguments: Record) -> Record:
    if not (name := arguments.get("table_name")):
        raise invalid("table_name is required")
    unity_catalog._split_three_part(name, "table")
    record = await unity_catalog._table_record(unity_catalog._stored_name("tables", name))
    if record is None:
        raise not_found(f"Table '{name}' does not exist.")
    return record


def _table_info(place: Record) -> Record:
    if place["is_path"]:
        return {"fileInfo": {"path": place["name"]}}
    catalog, schema, name = place["name"].split(".", 2)
    return {
        "tableInfo": {"name": name, "catalog_name": catalog, "schema_name": schema, "table_type": _type_of(place)},
    }


def _type_of(place: Record) -> str:
    """A pipeline makes its tables first, and says at its end what each of them is."""
    record = unity_catalog._state["tables"].get(unity_catalog._stored_name("tables", place["name"])) or {}
    return record.get("pipeline_dataset_type") or place["type"]


# The list that holds each kind of program, and the fields of one entry.
_ENTITIES = {
    "JOB": ("jobInfos", "job_id"),
    "PIPELINE": ("pipelineInfos", "pipeline_id"),
    "DASHBOARD_V3": ("dashboardInfos", "dashboard_id"),
}


def _add_entity(node: Record, event: Record) -> None:
    source = event["origin"] or {}
    entries = []
    if source.get("type") in _ENTITIES:
        key, field = _ENTITIES[source["type"]]
        entries.append((key, {field: source["id"]}))
    if notebook := (source.get("metadata") or {}).get("notebook_id"):
        entries.append(("notebookInfos", {"notebook_id": notebook}))
    for key, entry in entries:
        entry = {"workspace_id": unity_catalog.WORKSPACE_ID, **entry}
        if entry not in node.setdefault(key, []):
            node[key].append(entry)


@router.get("/table-lineage", summary="Get the tables before and after a table")
async def get_table_lineage(request: Request) -> Record:
    """One step in each direction. `include_entity_lineage` adds the jobs, notebooks and pipelines."""
    arguments = await _arguments(request)
    table = (await _known_table(arguments))["full_name"].lower()
    with_entities = str(arguments.get("include_entity_lineage", "")).lower() == "true"
    await _drain()
    found: Dict[str, Dict[Optional[str], Record]] = {"upstreams": {}, "downstreams": {}}

    def add(side: str, place: Optional[Record], event: Record) -> None:
        key = place["name"] if place else None
        node = found[side].setdefault(key, _table_info(place) if place else {})
        if with_entities:
            _add_entity(node, event)

    for event in _events():
        target = event["target"]
        if target and target["name"] == table:
            for source in event["sources"]:
                add("upstreams", source, event)
        if any(source["name"] == table for source in event["sources"]):
            if target or with_entities:
                add("downstreams", target, event)
    # An entry without a table is a program that only read it. Without a known program, it says nothing.
    return {side: [node for node in nodes.values() if node] for side, nodes in found.items()}


@router.get("/column-lineage", summary="Get the columns before and after a column")
async def get_column_lineage(request: Request) -> Record:
    arguments = await _arguments(request)
    record = await _known_table(arguments)
    if not (column := str(arguments.get("column_name") or "").lower()):
        raise invalid("column_name is required")
    known = await unity_catalog.get_table(record["full_name"])
    if known.columns and column not in (c.name.lower() for c in known.columns):
        raise not_found(f"Column '{column}' of '{record['full_name']}' does not exist.")
    table = record["full_name"].lower()
    await _drain()
    before: Dict[Tuple[str, str], Record] = {}
    after: Dict[Tuple[str, str], Record] = {}
    for event in _events():
        target = event["target"]
        for number, name, to in event["columns"] if target else ():
            source = event["sources"][number]
            if target["name"] == table and to == column and not source["is_path"]:
                before[(source["name"], name)] = _column_info(source, name)
            if source["name"] == table and name == column:
                after[(target["name"], to)] = _column_info(target, to)
    return {"upstream_cols": list(before.values()), "downstream_cols": list(after.values())}


def _column_info(place: Record, name: str) -> Record:
    table = _table_info(place)["tableInfo"]
    return {
        "name": name,
        "catalog_name": table["catalog_name"],
        "schema_name": table["schema_name"],
        "table_name": table["name"],
        "table_type": table["table_type"],
    }


# ----------------------------------------------------------------------------- system tables

_SYSTEM_TABLES = ("table_lineage", "column_lineage")
MAYBE_SYSTEM_TABLE = re.compile(r"\bsystem\W{1,3}access\W{1,3}(?:table|column)_lineage\b", re.IGNORECASE)


async def replace_system_tables(sql: str, tokens: List[Any], tables: Dict[str, Any]) -> str:
    """Put a temporary table in place of each system table, and add its rows to `tables`."""
    words = [sql[token[1] : token[2]].strip('`"').lower() for token in tokens]
    changed, position = [], 0
    made: Dict[str, str] = {}
    for i in range(len(words) - 4):
        if words[i : i + 4] != ["system", ".", "access", "."] or words[i + 4] not in _SYSTEM_TABLES:
            continue
        kind = words[i + 4]
        if kind not in made:
            made[kind] = f"__{kind}_{uuid.uuid4().hex[:8]}"
            await _drain()
            tables[made[kind]] = _system_table(kind)
        changed += [sql[position : tokens[i][1]], made[kind]]
        position = tokens[i + 4][2]
    return "".join([*changed, sql[position:]])


def _system_table(kind: str) -> Any:
    import pyarrow as pa

    text = pa.string()
    places = ["table_full_name", "table_catalog", "table_schema", "table_name", "path", "type"]
    job = pa.struct([("job_id", text), ("job_run_id", text)])
    pipeline = pa.struct([("dlt_pipeline_id", text), ("dlt_update_id", text)])
    names = ("dashboard_id", "legacy_dashboard_id", "notebook_id", "sql_query_id")
    metadata = pa.struct(
        [("job_info", job), *((name, text) for name in names), ("dlt_pipeline_info", pipeline)]
        + [("genie_space_id", text), ("alert_id", text)]
    )
    fields = [(name, text) for name in ("account_id", "metastore_id", "workspace_id")]
    fields += [(name, text) for name in ("entity_type", "entity_id", "entity_run_id")]
    for side in ("source", "target"):
        fields += [(f"{side}_{name}", text) for name in places]
        if kind == "column_lineage":
            fields.append((f"{side}_column_name", text))
    fields += [("created_by", text), ("event_time", pa.timestamp("ms", tz="UTC")), ("event_date", pa.date32())]
    fields += [("record_id", text), ("event_id", text), ("statement_id", text), ("entity_metadata", metadata)]
    if kind == "table_lineage":
        fields.append(("direct_access", pa.bool_()))
    rows = [row for event in _events() for row in _rows(event, kind)]
    return pa.Table.from_pylist(rows, schema=pa.schema(fields))


def _rows(event: Record, kind: str) -> Iterable[Record]:
    source, time = event["origin"] or {}, datetime.fromtimestamp(event["time_ms"] / 1000, timezone.utc)
    shared = {
        "account_id": WORKSPACE_ACCOUNT,
        "metastore_id": unity_catalog.METASTORE_ID,
        "workspace_id": str(unity_catalog.WORKSPACE_ID),
        "entity_type": source.get("type"),
        "entity_id": source.get("id"),
        "entity_run_id": source.get("run_id"),
        "created_by": event["created_by"],
        "event_time": time,
        "event_date": time.date(),
        "event_id": event["id"],
        "statement_id": event["statement_id"],
        "entity_metadata": source.get("metadata"),
        **_side("target", event["target"]),
    }
    if kind == "table_lineage":
        pairs: Iterable[Tuple[int, Record]] = ((n, {"direct_access": True}) for n in range(len(event["sources"])))
    else:
        pairs = ((n, {"source_column_name": name, "target_column_name": to}) for n, name, to in event["columns"])
    for count, (number, more) in enumerate(pairs):
        record_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{event['id']}:{kind}:{count}"))
        yield {**shared, **_side("source", event["sources"][number]), **more, "record_id": record_id}


def _side(side: str, place: Optional[Record]) -> Record:
    if place is None:
        return {}
    if place["is_path"]:
        return {f"{side}_path": place["name"], f"{side}_type": "PATH"}
    catalog, schema, name = place["name"].split(".", 2)
    parts = {"table_full_name": place["name"], "table_catalog": catalog, "table_schema": schema, "table_name": name}
    return {f"{side}_{key}": value for key, value in (parts | {"type": _type_of(place)}).items()}


def entity(kind: str, entity_id: Any, run_id: Any = None, **metadata: Any) -> Record:
    """What `origin` gets. The ids are text, as in the system tables."""
    return {
        "type": kind,
        "id": str(entity_id),
        "run_id": None if run_id is None else str(run_id),
        "metadata": {key: value for key, value in metadata.items() if value is not None},
    }
