"""Vector Search, which Databricks also calls AI Search: endpoints, indexes and queries.

The rows of an index are a table in DuckDB with the name of the index, so SQL can read them too. A
search compares the query with every row: the result is exact, not approximate.
"""

import asyncio
import json
import logging
import re
import uuid
from collections import OrderedDict
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import APIRouter, Body, Depends, Request

from minilake import text_search, vector_filter
from minilake.errors import DatabricksError
from minilake.services import ai, identity
from minilake.services.records import Page, Record, Records, conflict, invalid, new_id, not_found, now_ms, picked
from minilake.vector_filter import quoted

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0/vector-search", tags=["vector_search"])

_state: Dict[str, Dict[str, Any]] = {}
_ENDPOINTS = Records(_state, "endpoints", "Vector search endpoint")
_INDEXES = Records(_state, "indexes", "Vector search index")

# The copies of source tables that run now, and the rest of the long results, by their token.
_SYNCS: Dict[str, "asyncio.Task[None]"] = {}
_PAGES: "OrderedDict[str, Tuple[Record, List[List[Any]]]]" = OrderedDict()

_PAGE_ROWS = 1000
_KEPT_PAGES = 100
_MAX_RESULTS = {"ANN": 10_000, "FULL_TEXT": 10_000, "HYBRID": 200}
# A short copy is done when the request returns. A client waits for a long one.
_WAIT_SECONDS = 5
_UPDATING = "PROVISIONING_INITIAL_SNAPSHOT", "ONLINE_TRIGGERED_UPDATE"
_ENDPOINT_NAME = re.compile(r"[a-z0-9]([a-z0-9._-]{0,48}[a-z0-9])?")
_TYPES = {
    **{name: "BIGINT" for name in ("long", "bigint")},
    **{name: "INTEGER" for name in ("integer", "int", "short", "byte")},
    **{"float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN", "string": "VARCHAR"},
    **{"date": "DATE", "timestamp": "TIMESTAMP"},
}
_NAMES = {
    **{"BIGINT": "bigint", "INTEGER": "int", "SMALLINT": "smallint", "TINYINT": "tinyint", "HUGEINT": "decimal(38,0)"},
    **{"FLOAT": "float", "DOUBLE": "double", "BOOLEAN": "boolean", "VARCHAR": "string", "BLOB": "binary"},
    **{"DATE": "date", "TIMESTAMP": "timestamp", "TIMESTAMP WITH TIME ZONE": "timestamp"},
}


def _type_name(duckdb_type: str) -> str:
    """The name that Databricks gives to a type of DuckDB."""
    if match := re.fullmatch(r"(.+)\[\d*\]", duckdb_type):
        return f"array<{_type_name(match[1])}>"
    return _NAMES.get(duckdb_type, duckdb_type.lower())


async def _body(request: Request) -> Record:
    """The fields of a request. The Python client sends a body with GET and DELETE, the SDK sends POST."""
    query: Record = dict(request.query_params)
    if keys := request.query_params.getlist("primary_keys"):
        query["primary_keys"] = keys
    return {**query, **(await request.json() if await request.body() else {})}


async def _run(work: Callable[[Any], Any]) -> Any:
    """Run `work(connection)` on the database of Unity Catalog."""
    from minilake.services.sql_statements import _uc_session

    async with _uc_session(None, None) as conn:
        return await asyncio.to_thread(work, conn)


# -------------------------------------------------------------------- endpoints


def _endpoint_view(endpoint: Record) -> Record:
    target = endpoint.get("target_qps")
    scaling = {"requested_target_qps": target, "state": "SCALING_CHANGE_APPLIED"} if target else None
    view = {key: value for key, value in endpoint.items() if key not in ("state", "target_qps")}
    return {
        **view,
        "endpoint_status": {"state": endpoint["state"]},
        "num_indexes": len(_INDEXES.all(endpoint_name=endpoint["name"])),
        **({"scaling_info": scaling} if scaling else {}),
    }


def _change_endpoint(name: str, **changes: Any) -> Record:
    stamp = {"last_updated_timestamp": now_ms(), "last_updated_user": identity.USER_NAME}
    return _endpoint_view(_ENDPOINTS.put(_ENDPOINTS.get(name) | changes | stamp))


def _target_qps(body: Record, endpoint_type: str) -> Optional[int]:
    target = body.get("target_qps")
    if target is None:
        return None
    if endpoint_type != "STANDARD":
        raise invalid("Only a STANDARD endpoint has target_qps")
    if not isinstance(target, int) or (target <= 0 and target != -1):
        raise invalid("target_qps must be a positive number, or -1 to remove it")
    return None if target == -1 else target


@router.post("/endpoints", summary="Create a vector search endpoint")
async def create_endpoint(body: Record = Body(...)) -> Record:
    name, endpoint_type = str(body.get("name") or ""), body.get("endpoint_type") or "STANDARD"
    if not _ENDPOINT_NAME.fullmatch(name):
        raise invalid(
            f"'{name}' is not a name for an endpoint. Use at most 50 lowercase letters, digits, hyphens, "
            "underscores and periods, with a letter or a digit at each end"
        )
    if endpoint_type not in ("STANDARD", "STORAGE_OPTIMIZED"):
        raise invalid(f"endpoint_type '{endpoint_type}' is not STANDARD or STORAGE_OPTIMIZED")
    policy = body.get("budget_policy_id") or body.get("usage_policy_id")
    now = now_ms()
    endpoint = {
        "name": name,
        "id": str(uuid.uuid4()),
        "endpoint_type": endpoint_type,
        "creator": identity.USER_NAME,
        "creation_timestamp": now,
        "last_updated_timestamp": now,
        "last_updated_user": identity.USER_NAME,
        "state": "ONLINE",
        "target_qps": _target_qps(body, endpoint_type),
        **({"budget_policy_id": policy, "effective_budget_policy_id": policy} if policy else {}),
    }
    return _endpoint_view(_ENDPOINTS.add(endpoint))


@router.get("/endpoints", summary="List the vector search endpoints")
async def list_endpoints(page: Page = Depends()) -> Record:
    return page.of("endpoints", [_endpoint_view(endpoint) for endpoint in _ENDPOINTS.all()])


@router.get("/endpoints/{name}", summary="Get a vector search endpoint")
async def get_endpoint(name: str) -> Record:
    return _endpoint_view(_ENDPOINTS.get(name))


@router.patch("/endpoints/{name}", summary="Change the target QPS of an endpoint")
async def patch_endpoint(name: str, body: Record = Body(...)) -> Record:
    endpoint = _ENDPOINTS.get(name)
    if "target_qps" not in body:
        return _endpoint_view(endpoint)
    return _change_endpoint(name, target_qps=_target_qps(body, endpoint["endpoint_type"]))


@router.delete("/endpoints/{name}", summary="Delete a vector search endpoint")
async def delete_endpoint(name: str) -> Record:
    name = _ENDPOINTS.get(name)["name"]
    if indexes := _INDEXES.all(endpoint_name=name):
        names = ", ".join(index["name"] for index in indexes)
        raise DatabricksError("INVALID_STATE", f"Endpoint '{name}' has indexes. Delete them first: {names}")
    _ENDPOINTS.remove(name)
    return {}


@router.post("/endpoints/{name}/start", summary="Start an endpoint")
async def start_endpoint(name: str) -> Record:
    return _change_endpoint(name, state="ONLINE")


@router.post("/endpoints/{name}/stop", summary="Stop an endpoint")
async def stop_endpoint(name: str) -> Record:
    return _change_endpoint(name, state="STOPPED")


@router.patch("/endpoints/{name}/budget-policy", summary="Set the budget policy of an endpoint")
async def set_budget_policy(name: str, body: Record = Body(...)) -> Record:
    policy = body.get("budget_policy_id") or body.get("usage_policy_id")
    _change_endpoint(name, budget_policy_id=policy, effective_budget_policy_id=policy)
    return {"effective_budget_policy_id": policy}


@router.patch("/endpoints/{name}/tags", summary="Set the tags of an endpoint")
async def set_tags(name: str, body: Record = Body(...)) -> Record:
    view = _change_endpoint(name, custom_tags=body.get("custom_tags") or [])
    return picked(view, ("name", "custom_tags"))


@router.post("/endpoints/{name}/metrics", summary="Get the metrics of an endpoint")
async def get_metrics(name: str) -> Record:
    """MiniLake does not measure its endpoints, so there are no series."""
    _ENDPOINTS.get(name)
    return {"metric_values": []}


# ---------------------------------------------------------------------- indexes


def _parts(name: str) -> List[str]:
    parts = str(name or "").split(".")
    if len(parts) != 3 or not all(parts):
        raise invalid(f"'{name}' is not the name of an index. Use <catalog>.<schema>.<index>")
    return parts


def _table(name: str) -> str:
    return ".".join(quoted(part) for part in name.split("."))


def _spec(index: Record) -> Record:
    return index.get("delta_sync_index_spec") or index["direct_access_index_spec"]


def _is_stopped(index: Record) -> bool:
    return _ENDPOINTS.get(index["endpoint_name"])["state"] != "ONLINE"


def _index_view(index: Record, request: Request) -> Record:
    state, message = index["state"], index.get("message")
    if state in _UPDATING and index["name"] not in _SYNCS:
        state, message = "OFFLINE_FAILED", "MiniLake stopped while it copied the source table. Sync the index again"
    if _is_stopped(index):
        state, message = "OFFLINE", "The endpoint of the index is stopped"
    status = {
        "detailed_state": state,
        "ready": state.startswith("ONLINE"),
        "indexed_row_count": index.get("rows", 0),
        "message": message or "The index is ready",
        "index_url": f"{str(request.base_url).rstrip('/')}{router.prefix}/indexes/{index['name']}",
    }
    if "FAILED" in state:
        status["failed_status"] = {"error_message": message}
    hidden = ("state", "message", "rows", "vector", "dimension")
    return {**{key: value for key, value in index.items() if key not in hidden}, "status": status}


def _vector_column(spec: Record) -> Tuple[Optional[str], Optional[int]]:
    """The column with the vectors and its dimension, from the part of a spec that names it."""
    columns = spec.get("embedding_vector_columns") or []
    if len(columns) > 1:
        raise invalid("An index can have only one embedding vector column")
    if not columns:
        return None, None
    name, dimension = columns[0].get("name"), columns[0].get("embedding_dimension")
    if not name or not isinstance(dimension, int) or dimension < 1:
        raise invalid("An embedding vector column needs a name and an embedding_dimension")
    return name, dimension


def _delta_sync(body: Record, endpoint: Record) -> Record:
    spec = dict(body.get("delta_sync_index_spec") or {})
    if not spec.get("source_table"):
        raise invalid("delta_sync_index_spec.source_table is required")
    spec["pipeline_type"] = spec.get("pipeline_type") or "TRIGGERED"
    if spec["pipeline_type"] not in ("TRIGGERED", "CONTINUOUS"):
        raise invalid(f"pipeline_type '{spec['pipeline_type']}' is not TRIGGERED or CONTINUOUS")
    if spec["pipeline_type"] == "CONTINUOUS" and endpoint["endpoint_type"] != "STANDARD":
        raise invalid("A STORAGE_OPTIMIZED endpoint supports only TRIGGERED indexes")
    vector, dimension = _vector_column(spec)
    sources = spec.get("embedding_source_columns") or []
    if body.get("index_subtype") == "FULL_TEXT":
        if vector or sources:
            raise invalid("A FULL_TEXT index has no embedding columns")
    elif bool(vector) == bool(sources) or len(sources) > 1:
        raise invalid("Give one embedding_source_columns entry or one embedding_vector_columns entry")
    elif sources and not (sources[0].get("name") and sources[0].get("embedding_model_endpoint_name")):
        raise invalid("An embedding source column needs a name and an embedding_model_endpoint_name")
    if sources:
        vector = f"__db_{sources[0]['name']}_vector"
    spec.setdefault("pipeline_id", str(uuid.uuid4()))
    return {
        "delta_sync_index_spec": spec,
        "state": "PROVISIONING_INITIAL_SNAPSHOT",
        "vector": vector,
        "dimension": dimension,
    }


def _direct_access(body: Record, endpoint: Record) -> Tuple[Record, Dict[str, str]]:
    if endpoint["endpoint_type"] != "STANDARD":
        raise invalid("Only a STANDARD endpoint supports DIRECT_ACCESS indexes")
    spec = dict(body.get("direct_access_index_spec") or {})
    vector, dimension = _vector_column(spec)
    if vector is None:
        raise invalid("A DIRECT_ACCESS index needs one embedding_vector_columns entry")
    try:
        schema = json.loads(spec.get("schema_json") or "{}")
        assert isinstance(schema, dict)
    except (ValueError, AssertionError) as e:
        raise invalid("schema_json must be a JSON object with the type of each column") from e
    columns = {}
    for name, type_text in schema.items():
        match = re.fullmatch(r"array<(\w+)>", str(type_text).lower().replace(" ", ""))
        kind = _TYPES.get(match[1] if match else str(type_text).lower())
        if kind is None:
            raise invalid(f"The type '{type_text}' of the column '{name}' is not supported")
        columns[name] = f"{kind}[]" if match else kind
    if columns.get(vector) not in ("FLOAT[]", "DOUBLE[]"):
        raise invalid(f"schema_json must have the column '{vector}' with the type array<float> or array<double>")
    if body["primary_key"] not in columns or body["primary_key"] == vector:
        raise invalid(f"The primary key '{body['primary_key']}' must be a column of schema_json that is not the vector")
    columns[vector] = f"FLOAT[{dimension}]"
    record = {"direct_access_index_spec": spec, "state": "ONLINE_DIRECT_ACCESS", "vector": vector}
    return record | {"dimension": dimension}, columns


async def _create_index(body: Record, request: Request) -> Record:
    from minilake.services import uc_governance, unity_catalog

    name = str(body.get("name") or "")
    catalog, schema, short = _parts(name)
    for field in ("endpoint_name", "primary_key", "index_type"):
        if not body.get(field):
            raise invalid(f"{field} is required")
    if body.get("index_subtype") not in (None, "HYBRID", "FULL_TEXT"):
        raise invalid(f"index_subtype '{body['index_subtype']}' is not HYBRID or FULL_TEXT")
    endpoint = _ENDPOINTS.get(body["endpoint_name"])
    name = f"{uc_governance.securable('SCHEMA', f'{catalog}.{schema}')}.{short}"
    if _INDEXES.has(name) or await unity_catalog._table_record(unity_catalog._stored_name("tables", name)):
        raise conflict(f"'{name}' already exists.", code="RESOURCE_ALREADY_EXISTS")
    index = {
        "name": name,
        "id": new_id(),
        "endpoint_name": endpoint["name"],
        "endpoint_id": endpoint["id"],
        "creator": identity.USER_NAME,
        "index_subtype": body.get("index_subtype") or "HYBRID",
        **picked(body, ("primary_key", "index_type", "payload_logging_enabled")),
    }
    if body["index_type"] == "DELTA_SYNC":
        index = _INDEXES.add(index | _delta_sync(body, endpoint))
        await _sync(index)
    elif body["index_type"] == "DIRECT_ACCESS":
        record, columns = _direct_access(body, endpoint)
        fields = ", ".join(f"{quoted(column)} {kind}" for column, kind in columns.items())
        await _run(lambda conn: conn.execute(f"CREATE TABLE {_table(name)} ({fields})"))
        _INDEXES.add(index | record)
    else:
        raise invalid(f"index_type '{body['index_type']}' is not DELTA_SYNC or DIRECT_ACCESS")
    return _index_view(_INDEXES.get(name), request)


@router.post("/indexes", summary="Create a vector search index")
async def create_index(request: Request, body: Record = Body(...)) -> Record:
    return await _create_index(body, request)


@router.post("/endpoints/{endpoint_name}/indexes", summary="Create an index on an endpoint")
async def create_index_on(endpoint_name: str, request: Request, body: Record = Body(...)) -> Record:
    return await _create_index(body | {"endpoint_name": endpoint_name}, request)


def _list_indexes(endpoint_name: Optional[str], page: Page) -> Record:
    if not endpoint_name:
        raise invalid("endpoint_name is required")
    fields = ("name", "endpoint_name", "endpoint_id", "primary_key", "index_type", "index_subtype", "creator")
    found = _INDEXES.all(endpoint_name=_ENDPOINTS.get(endpoint_name)["name"])
    return page.of("vector_indexes", [picked(index, fields) for index in found])


@router.get("/indexes", summary="List the indexes of an endpoint")
async def list_indexes(endpoint_name: Optional[str] = None, page: Page = Depends()) -> Record:
    return _list_indexes(endpoint_name, page)


@router.get("/endpoints/{endpoint_name}/indexes", summary="List the indexes of an endpoint")
async def list_indexes_on(endpoint_name: str, page: Page = Depends()) -> Record:
    return _list_indexes(endpoint_name, page)


@router.get("/indexes/{name}", summary="Get a vector search index")
async def get_index(name: str, request: Request) -> Record:
    return _index_view(_INDEXES.get(name), request)


def _index_on(endpoint_name: str, name: str) -> Record:
    index = _INDEXES.get(name)
    if index["endpoint_name"].lower() != endpoint_name.lower():
        raise not_found(f"Vector search index '{name}' does not exist on the endpoint '{endpoint_name}'.")
    return index


@router.get("/endpoints/{endpoint_name}/indexes/{name}", summary="Get an index of an endpoint")
async def get_index_on(endpoint_name: str, name: str, request: Request) -> Record:
    return _index_view(_index_on(endpoint_name, name), request)


@router.patch("/indexes/{name}", summary="Change the settings of an index")
async def patch_index(name: str, request: Request, body: Record = Body(...)) -> Record:
    changes = picked(body, ("payload_logging_enabled",))
    return _index_view(_INDEXES.put(_INDEXES.get(name) | changes), request)


@router.patch("/indexes/{name}/usage-policy", summary="Set the usage policy of an index")
async def set_usage_policy(name: str, body: Record = Body(...)) -> Record:
    policy = picked(body, ("usage_policy_id",))
    _INDEXES.put(_INDEXES.get(name) | policy)
    return policy


def _stop_sync(name: str) -> None:
    if task := _SYNCS.pop(name, None):
        task.cancel()


@router.delete("/endpoints/{endpoint_name}/indexes/{name}", summary="Delete an index of an endpoint")
@router.delete("/indexes/{name}", summary="Delete a vector search index")
async def delete_index(name: str) -> Record:
    """Delete the index and its table. The name of the index is unique without its endpoint."""
    name = _INDEXES.get(name)["name"]
    _stop_sync(name)
    await _run(lambda conn: conn.execute(f"DROP TABLE IF EXISTS {_table(name)}"))
    forget(name)
    return {}


def forget(full_name: str) -> None:
    """Remove an index whose table was deleted, or the indexes of a deleted catalog or schema."""
    prefix = full_name.lower()
    for index in _INDEXES.all():
        if index["name"].lower() == prefix or index["name"].lower().startswith(prefix + "."):
            _stop_sync(index["name"])
            _INDEXES.remove(index["name"])


# ------------------------------------------------------------- rows of an index


def _columns(conn: Any, query: str) -> Dict[str, str]:
    """The names and the types of the columns of a query."""
    return {row[0]: row[1] for row in conn.execute(f"DESCRIBE {query}").fetchall()}


async def _copy(index: Record) -> None:
    """Make the table of the index again from its source table."""
    from minilake.services.sql_statements import _rewrite_sql_for_duckdb

    spec, key, name = index["delta_sync_index_spec"], index["primary_key"], index["name"]
    source_column = ((spec.get("embedding_source_columns") or [{}])[0]).get("name")
    vector, dimension = index.get("vector"), index.get("dimension")
    table = ".".join(quoted(part) for part in spec["source_table"].split("."))

    def check(conn: Any) -> Tuple[str, List[str], Dict[str, Any]]:
        rows = _rewrite_sql_for_duckdb(f"SELECT * FROM {table}", conn)
        found = {column.lower(): column for column in _columns(conn, rows)}
        wanted = spec.get("columns_to_sync") or spec.get("columns_to_index") or list(found.values())
        wanted = [key, source_column or vector, *wanted] if source_column or vector else [key, *wanted]
        if missing := [column for column in wanted if column.lower() not in found]:
            raise ValueError(f"The source table has no column '{missing[0]}'")
        columns = list(dict.fromkeys(found[column.lower()] for column in wanted))
        pk = quoted(found[key.lower()])
        count, different = conn.execute(f"SELECT count(*), count(DISTINCT {pk}) FROM ({rows})").fetchone()
        if count != different:
            raise ValueError(f"The primary key '{key}' of the source table has NULL or the same value more than once")
        if not source_column:
            return rows, columns, {}
        texts = conn.execute(f"SELECT DISTINCT {quoted(found[source_column.lower()])} FROM ({rows})").fetchall()
        known: Dict[str, Any] = {}
        if index.get("dimension"):
            # A text that did not change keeps its vector.
            old = f"SELECT {quoted(source_column)}, {quoted(vector)} FROM {_table(name)} WHERE {quoted(vector)} IS NOT NULL"
            known = dict(conn.execute(old).fetchall())
        return rows, columns, {text: known.get(text) for (text,) in texts if text}

    rows, columns, vectors = await _run(check)
    if new := [text for text, found in vectors.items() if found is None]:
        model = spec["embedding_source_columns"][0]["embedding_model_endpoint_name"]
        vectors |= dict(zip(new, await ai.embeddings(model, new)))
    if source_column:
        sizes = {len(one) for one in vectors.values()}
        if len(sizes) > 1:
            raise ValueError("The model gave vectors of different sizes. Delete the index and create it again")
        dimension = sizes.pop() if sizes else dimension or 1

    def write(conn: Any) -> int:
        if source_column:
            import pyarrow as pa

            text_type = pa.list_(pa.float32())
            data = {"text": pa.array(list(vectors), pa.string()), "vector": pa.array(list(vectors.values()), text_type)}
            conn.register("minilake_vectors", pa.table(data))
            chosen = ", ".join(f"s.{quoted(column)}" for column in columns)
            query = (
                f"SELECT {chosen}, CAST(v.vector AS FLOAT[{dimension}]) AS {quoted(vector)} FROM ({rows}) s "
                f"LEFT JOIN minilake_vectors v ON s.{quoted(source_column)} = v.text"
            )
        else:
            chosen = ", ".join(
                f"CAST({quoted(column)} AS FLOAT[{dimension}]) AS {quoted(column)}"
                if vector and column.lower() == vector.lower()
                else quoted(column)
                for column in columns
            )
            query = f"SELECT {chosen} FROM ({rows})"
        try:
            conn.execute(f"CREATE OR REPLACE TABLE {_table(name)} AS {query}")
        finally:
            if source_column:
                conn.unregister("minilake_vectors")
        return conn.execute(f"SELECT count(*) FROM {_table(name)}").fetchone()[0]

    count = await _run(write)
    online = "ONLINE_CONTINUOUS_UPDATE" if spec["pipeline_type"] == "CONTINUOUS" else "ONLINE_NO_PENDING_UPDATE"
    _INDEXES.put(_INDEXES.get(name) | {"state": online, "message": None, "rows": count, "dimension": dimension})


async def _copy_or_fail(index: Record, had_rows: bool) -> None:
    name = index["name"]
    try:
        await _copy(index)
    except Exception as e:
        if _INDEXES.has(name):
            state = "ONLINE_PIPELINE_FAILED" if had_rows else "OFFLINE_FAILED"
            message = e.message if isinstance(e, DatabricksError) else str(e)
            _INDEXES.put(_INDEXES.get(name) | {"state": state, "message": message})
        logger.warning(f"The sync of a vector search index failed: {type(e).__name__}")
    finally:
        if _SYNCS.get(name) is asyncio.current_task():
            del _SYNCS[name]


async def _sync(index: Record) -> None:
    """Copy the source table. Returns after some seconds at most, and a long copy goes on."""
    name = index["name"]
    if name not in _SYNCS:
        had_rows = index["state"].startswith("ONLINE")
        _INDEXES.put(index | {"state": _UPDATING[had_rows], "message": "The source table is copied now"})
        _SYNCS[name] = asyncio.create_task(_copy_or_fail(index, had_rows))
    await asyncio.wait({_SYNCS[name]}, timeout=_WAIT_SECONDS)


@router.post("/indexes/{name}/sync", summary="Copy the source table to the index again")
async def sync_index(name: str) -> Record:
    index = _INDEXES.get(name)
    if index["index_type"] != "DELTA_SYNC":
        raise invalid(f"Index '{name}' is a DIRECT_ACCESS index. Use upsert-data")
    if index["delta_sync_index_spec"]["pipeline_type"] != "TRIGGERED":
        raise invalid(f"Index '{name}' is CONTINUOUS, so it has the new rows without a sync")
    if index["name"] in _SYNCS:
        raise DatabricksError("INVALID_STATE", f"A sync of the index '{name}' runs now. Wait for its end")
    await _sync(index)
    return {}


def _direct(name: str) -> Record:
    index = _INDEXES.get(name)
    if index["index_type"] != "DIRECT_ACCESS":
        raise invalid(f"Index '{name}' is a DELTA_SYNC index. Change its source table")
    return index


@router.post("/indexes/{name}/upsert-data", summary="Add or replace rows of a direct access index")
async def upsert_data(name: str, body: Record = Body(...)) -> Record:
    index = _direct(name)
    table, key, vector = _table(index["name"]), index["primary_key"], index["vector"]
    try:
        rows = json.loads(body.get("inputs_json") or "")
        assert isinstance(rows, list) and all(isinstance(row, dict) for row in rows)
    except (ValueError, AssertionError) as e:
        raise invalid("inputs_json must be a JSON list of objects, one for each row") from e

    def write(conn: Any) -> Tuple[List[str], int]:
        types = _columns(conn, f"SELECT * FROM {table}")
        if unknown := next((column for row in rows for column in row if column not in types), None):
            raise invalid(f"The index has no column '{unknown}'")
        marks = ", ".join(f"CAST(? AS {kind})" for kind in types.values())

        def put(row: Record) -> None:
            if row.get(key) is None or row.get(vector) is None:
                raise ValueError("no primary key or no vector")
            conn.execute(f"DELETE FROM {table} WHERE {quoted(key)} = CAST(? AS {types[key]})", [row[key]])
            conn.execute(f"INSERT INTO {table} VALUES ({marks})", [row.get(column) for column in types])

        def put_all(some: List[Record]) -> bool:
            conn.execute("BEGIN")
            try:
                for row in some:
                    put(row)
                conn.execute("COMMIT")
                return True
            except Exception:
                conn.execute("ROLLBACK")
                return False

        # All rows in one transaction is fast. Only when one is wrong, each has its own.
        failed = [] if put_all(rows) else [str(row.get(key)) for row in rows if not put_all([row])]
        return failed, conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    failed, count = await _run(write)
    _INDEXES.put(_INDEXES.get(name) | {"rows": count})
    status = "SUCCESS" if not failed else "FAILURE" if len(failed) == len(rows) else "PARTIAL_SUCCESS"
    return {"status": status, "result": {"success_row_count": len(rows) - len(failed), "failed_primary_keys": failed}}


@router.delete("/indexes/{name}/delete-data", summary="Delete rows of a direct access index")
async def delete_data(name: str, request: Request) -> Record:
    return await _delete_rows(name, (await _body(request)).get("primary_keys") or [])


async def _delete_rows(name: str, keys: List[Any]) -> Record:
    index = _direct(name)
    table, key = _table(index["name"]), quoted(index["primary_key"])
    if not keys:
        raise invalid("primary_keys is required")

    def delete(conn: Any) -> Tuple[int, int]:
        wanted = [str(one) for one in keys]
        gone = conn.execute(f"DELETE FROM {table} WHERE CAST({key} AS VARCHAR) IN (SELECT unnest(?))", [wanted])
        return gone.fetchone()[0], conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    deleted, count = await _run(delete)
    _INDEXES.put(_INDEXES.get(name) | {"rows": count})
    return {"status": "SUCCESS", "result": {"success_row_count": deleted, "failed_primary_keys": []}}


# ---------------------------------------------------------------------- queries


def _cell(value: Any) -> Any:
    """A value as JSON. Databricks sends every number as a double."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, dict):
        return {str(key): _cell(one) for key, one in value.items()}
    if isinstance(value, (list, tuple)):
        return [_cell(one) for one in value]
    if hasattr(value, "isoformat"):
        return value.isoformat()
    try:
        return float(value)
    except (TypeError, ValueError):
        return str(value)


async def _ready(name: str) -> Record:
    """An index that can answer. A CONTINUOUS index first takes the new rows of its source table."""
    index = _INDEXES.get(name)
    if _is_stopped(index):
        raise DatabricksError("INVALID_STATE", f"The endpoint '{index['endpoint_name']}' is stopped. Start it first")
    if (index.get("delta_sync_index_spec") or {}).get("pipeline_type") == "CONTINUOUS":
        await _sync(index)
        index = _INDEXES.get(name)
    if not index["state"].startswith("ONLINE"):
        raise DatabricksError("INVALID_STATE", f"Index '{name}' is not ready: {index.get('message') or index['state']}")
    return index


def _embedding_model(index: Record) -> Optional[str]:
    """The model that makes a vector of the text of a query."""
    source = (_spec(index).get("embedding_source_columns") or [{}])[0]
    return source.get("model_endpoint_name_for_query") or source.get("embedding_model_endpoint_name")


async def _query_vector(index: Record, body: Record) -> List[float]:
    vector = body.get("query_vector")
    if not vector:
        model = _embedding_model(index)
        if not body.get("query_text"):
            raise invalid("The query needs query_vector" + (" or query_text" if model else ""))
        if model is None:
            raise invalid("The index has no embedding model, so the query needs query_vector")
        vector = (await ai.embeddings(model, [body["query_text"]]))[0]
    if len(vector) != index["dimension"]:
        raise invalid(f"The query vector has {len(vector)} values, and the index has {index['dimension']}")
    return vector


def _check_filter_form(index: Record, body: Record) -> None:
    """Each type of endpoint has its own form of a filter."""
    standard = _ENDPOINTS.get(index["endpoint_name"])["endpoint_type"] == "STANDARD"
    if body.get("filters_json") and not standard:
        raise invalid("A STORAGE_OPTIMIZED endpoint needs a filter in the form of SQL, not a JSON object")
    if body.get("filter_string") and standard:
        raise invalid("A STANDARD endpoint needs a filter in the form of a JSON object, not SQL")


def _condition(body: Record, columns: Dict[str, str]) -> str:
    """The filter of a query as SQL."""
    as_json, as_sql = body.get("filters_json"), body.get("filter_string")
    try:
        if as_json:
            filters = json.loads(as_json) if isinstance(as_json, str) else as_json
            if not isinstance(filters, dict):
                raise ValueError("filters_json must be a JSON object")
            return vector_filter.from_json(filters, columns)
        if as_sql:
            return vector_filter.from_sql(as_sql, columns)
    except ValueError as e:
        raise invalid(f"The filter is not valid: {e}") from e
    return "TRUE"


def _sorting(body: Record, columns: Dict[str, str]) -> str:
    clauses = []
    for text in body.get("sort_columns") or []:
        match = re.fullmatch(r"\s*(\w+)(?:\s+(ASC|DESC))?\s*", str(text), re.IGNORECASE)
        if match is None or match[1] not in columns:
            raise invalid(f"'{text}' is not a sort clause. Use a column of the index and ASC or DESC")
        clauses.append(f"t.{quoted(match[1])} {(match[2] or 'ASC').upper()} NULLS LAST, ")
    return "".join(clauses)


def _facets(conn: Any, table: str, key: str, body: Record, columns: Dict[str, str]) -> Record:
    """How many of the matches have each value, or a value in each range."""
    rows: List[List[str]] = []
    for text in body.get("facets") or []:
        match = re.fullmatch(r"\s*(\w+)(?:\s+TOP\s+(\d+)|\s+BUCKETS\s+(\[.*\]))?\s*", str(text), re.IGNORECASE)
        if match is None or match[1] not in columns or match[2] == "0":
            raise invalid(f"'{text}' is not a facet. Use '<column>', '<column> TOP <n>' or '<column> BUCKETS [[1,5]]'")
        column = f"t.{quoted(match[1])}"
        matches = f"FROM {table} t JOIN minilake_matches m ON t.{key} = m.key WHERE {column}"
        if match[3]:
            try:
                ranges = [(float(low), float(high)) for low, high in json.loads(match[3])]
            except (TypeError, ValueError) as e:
                raise invalid(f"The ranges of the facet '{text}' are not valid") from e
            for (low, high), shown in zip(ranges, json.loads(match[3])):
                count = conn.execute(f"SELECT count(*) {matches} BETWEEN ? AND ?", [low, high]).fetchone()[0]
                rows.append([match[1], json.dumps(shown), str(count)])
        else:
            query = (
                f"SELECT CAST({column} AS VARCHAR) v, count(*) n {matches} IS NOT NULL GROUP BY v ORDER BY n DESC, v"
            )
            found = conn.execute(f"{query} LIMIT {int(match[2] or 10)}").fetchall()
            rows += [[match[1], value, str(count)] for value, count in found]
    return {"facet_row_count": len(rows), "facet_array": rows}


def _keyword_matches(conn: Any, table: str, key: str, where: str, body: Record, columns: Dict[str, str]) -> List[Any]:
    texts = [column for column, kind in columns.items() if kind == "VARCHAR"]
    if wanted := body.get("query_columns"):
        if unknown := [column for column in wanted if column not in texts]:
            raise invalid(f"'{unknown[0]}' is not a text column of the index")
        texts = wanted
    if not texts:
        raise invalid("The index has no text column")
    joined = f"concat_ws(' ', {', '.join(quoted(column) for column in texts)})"
    documents = conn.execute(f"SELECT {key}, {joined} FROM {table} WHERE {where} ORDER BY {key}").fetchall()
    return text_search.bm25(body["query_text"], documents)


async def _search(index: Record, body: Record) -> Tuple[Record, List[List[Any]], Optional[Record]]:
    kind = str(body.get("query_type") or ("FULL_TEXT" if index["index_subtype"] == "FULL_TEXT" else "ANN")).upper()
    if kind not in _MAX_RESULTS:
        raise invalid(f"query_type '{kind}' is not ANN, HYBRID or FULL_TEXT")
    if kind != "FULL_TEXT" and index["index_subtype"] == "FULL_TEXT":
        raise invalid("The index has no vectors, so its query_type must be FULL_TEXT")
    limit = body.get("num_results") or 10
    if not isinstance(limit, int) or not 0 < limit <= _MAX_RESULTS[kind]:
        raise invalid(f"num_results of a query of the type {kind} must be between 1 and {_MAX_RESULTS[kind]}")
    if kind != "ANN" and not body.get("query_text"):
        raise invalid(f"A query of the type {kind} needs query_text")
    chosen = body.get("columns")
    if not chosen:
        raise invalid("columns is required")
    vector = None if kind == "FULL_TEXT" else await _query_vector(index, body)
    threshold = float(body.get("score_threshold") or 0)
    table, key = _table(index["name"]), quoted(index["primary_key"])

    def search(conn: Any) -> Tuple[Dict[str, str], List[List[Any]], Optional[Record]]:
        columns = _columns(conn, f"SELECT * FROM {table}")
        if unknown := [column for column in chosen if column not in columns]:
            raise invalid(f"The index has no column '{unknown[0]}'")
        where, order = _condition(body, columns), _sorting(body, columns)
        found: List[List[Any]] = []
        if vector is not None:
            column = quoted(index["vector"])
            distance = f"array_distance({column}, CAST(? AS FLOAT[{len(vector)}]))"
            nearest = (
                f"SELECT {key}, 1 / (1 + {distance} ** 2) AS score FROM {table} "
                f"WHERE {column} IS NOT NULL AND {where} ORDER BY score DESC, {key} LIMIT {limit}"
            )
            found.append(conn.execute(nearest, [vector]).fetchall())
        if kind != "ANN":
            words = _keyword_matches(conn, table, key, where, body, columns)
            found.append(words if kind == "FULL_TEXT" else words[:limit])
        matches = text_search.fuse(*found) if kind == "HYBRID" else found[0]
        matches = [(one, score) for one, score in matches if score >= threshold]
        if kind == "HYBRID":
            matches = matches[:limit]

        keys, scores = [one for one, _ in matches], [score for _, score in matches]
        conn.execute(
            f"CREATE OR REPLACE TEMP TABLE minilake_matches AS SELECT CAST(unnest(?) AS {columns[index['primary_key']]}) "
            "AS key, CAST(unnest(?) AS DOUBLE) AS score, unnest(range(?)) AS place",
            [keys, scores, len(keys)],
        )
        try:
            fields = ", ".join(f"t.{quoted(column)}" for column in chosen)
            query = (
                f"SELECT {fields}, m.score FROM {table} t JOIN minilake_matches m ON t.{key} = m.key "
                f"ORDER BY {order}m.place LIMIT {limit}"
            )
            rows = [[_cell(value) for value in row] for row in conn.execute(query).fetchall()]
            facets = _facets(conn, table, key, body, columns) if body.get("facets") else None
        finally:
            conn.execute("DROP TABLE IF EXISTS minilake_matches")
        return columns, rows, facets

    try:
        columns, rows, facets = await _run(search)
    except DatabricksError:
        raise
    except Exception as e:
        raise invalid(f"The query failed: {e}") from e
    shown = [{"name": column, "type_text": _type_name(columns[column])} for column in chosen]
    shown.append({"name": "score", "type_text": "double"})
    return {"column_count": len(shown), "columns": shown}, rows, facets


def _result_page(manifest: Record, rows: List[List[Any]]) -> Record:
    answer: Record = {"manifest": manifest, "result": {"row_count": len(rows[:_PAGE_ROWS])}}
    answer["result"]["data_array"] = rows[:_PAGE_ROWS]
    if rest := rows[_PAGE_ROWS:]:
        answer["next_page_token"] = token = uuid.uuid4().hex
        _PAGES[token] = (manifest, rest)
        while len(_PAGES) > _KEPT_PAGES:
            _PAGES.popitem(last=False)
    return answer


@router.get("/indexes/{name}/query", summary="Search an index")
@router.post("/indexes/{name}/query", summary="Search an index")
async def query_index(name: str, request: Request) -> Record:
    index, body = await _ready(name), await _body(request)
    _check_filter_form(index, body)
    manifest, rows, facets = await _search(index, body)
    return {**_result_page(manifest, rows), **_with_facets(manifest, facets)}


def _with_facets(manifest: Record, facets: Optional[Record]) -> Record:
    if facets is None:
        return {"manifest": manifest}
    names = [{"name": one, "type_text": "string"} for one in ("facet_column", "value", "count")]
    shown = manifest | {"facet_column_count": len(names), "facet_columns": names}
    return {"manifest": shown, "facet_result": facets}


@router.get("/indexes/{name}/query-next-page", summary="Get more results of a search")
@router.post("/indexes/{name}/query-next-page", summary="Get more results of a search")
async def query_next_page(name: str, request: Request) -> Record:
    _INDEXES.get(name)
    found = _PAGES.pop((await _body(request)).get("page_token"), None)
    if found is None:
        raise invalid("The page_token is not valid, or it was used before. Send the query again")
    return _result_page(*found)


def _value(value: Any) -> Record:
    value = _cell(value)
    if value is None:
        return {}
    if isinstance(value, bool):
        return {"bool_value": value}
    if isinstance(value, float):
        return {"number_value": value}
    if isinstance(value, list):
        return {"list_value": {"values": [_value(one) for one in value]}}
    if isinstance(value, dict):
        return {"struct_value": {"fields": [{"key": key, "value": _value(one)} for key, one in value.items()]}}
    return {"string_value": value}


@router.get("/indexes/{name}/scan", summary="Read the rows of an index by primary key")
@router.post("/indexes/{name}/scan", summary="Read the rows of an index by primary key")
async def scan_index(name: str, request: Request) -> Record:
    body = await _body(request)
    rows = await _scan(name, int(body.get("num_results") or 10), body.get("last_primary_key"))
    answer: Record = {"data": [_value(row)["struct_value"] for row in rows]}
    if rows:
        answer["last_primary_key"] = str(rows[-1][_INDEXES.get(name)["primary_key"]])
    return answer


async def _scan(name: str, limit: int, last: Optional[str]) -> List[Record]:
    """The rows after the primary key `last`."""
    index = await _ready(name)
    table, key = _table(index["name"]), quoted(index["primary_key"])

    def scan(conn: Any) -> List[Record]:
        columns = _columns(conn, f"SELECT * FROM {table}")
        after = f"WHERE {key} > CAST(? AS {columns[index['primary_key']]})" if last is not None else ""
        query = f"SELECT * FROM {table} {after} ORDER BY {key} LIMIT {limit}"
        return [dict(zip(columns, row)) for row in conn.execute(query, [last] if after else []).fetchall()]

    try:
        return await _run(scan)
    except Exception as e:
        raise invalid(f"The scan failed: {e}") from e


async def reset() -> None:
    for name in list(_SYNCS):
        _stop_sync(name)
    _PAGES.clear()
    _state.clear()
