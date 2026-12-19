"""Unity Catalog API endpoints."""

import asyncio
import logging
import re
import shutil
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Query, Request
from pydantic import ValidationError

from minilake import external_tables
from minilake.app import get_duckdb_pool
from minilake.config import ensure_writable_dir, settings
from minilake.errors import DatabricksError
from minilake.models.unity_catalog import (
    CatalogInfo,
    CreateCatalogRequest,
    CreateFunctionRequest,
    CreateSchemaRequest,
    CreateTableRequest,
    CreateVolumeRequest,
    FunctionInfo,
    ListCatalogsResponse,
    ListFunctionsResponse,
    ListMetastoresResponse,
    ListSchemasResponse,
    ListTablesResponse,
    ListVolumesResponse,
    MetastoreAssignment,
    MetastoreInfo,
    SchemaInfo,
    TableInfo,
    TemporaryCredentials,
    UpdateCatalogRequest,
    UpdateFunctionRequest,
    UpdateSchemaRequest,
    UpdateTableRequest,
    UpdateVolumeRequest,
    VolumeInfo,
)
from minilake.uc_types import column_type_json, normalize_column_type, validate_identifier

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.1/unity-catalog", tags=["unity_catalog"])

# In-memory state for catalogs, schemas, tables and volumes.
#
# `tables` is the UC metadata registry: the declared columns, comment, properties and
# timestamps, which DuckDB has nowhere to put. The rows themselves live in DuckDB (for
# MANAGED) or as real files at storage_location (for EXTERNAL): the registry never
# holds data, only the metadata a Databricks client expects to read back.
#
# `external_tables` stays a separate, narrower index because sql_statements consults it on
# every statement to rewrite EXTERNAL references to file scans; keeping that lookup free
# of the fuller table records avoids coupling the SQL hot path to this registry's shape.
_state: Dict[str, Any] = {
    "catalogs": {},
    "schemas": {},
    "tables": {},
    "volumes": {},
    "functions": {},
    "external_tables": {},
}


# The single synthetic metastore every workspace here is assigned to. Real Unity Catalog
# makes this a per-region, per-account resource; minilake has one workspace and one
# metastore, so the ids are constants rather than state. They must stay stable across a
# restart because clients cache the assignment.
METASTORE_ID = "00000000-0000-0000-0000-0000000000m1"
METASTORE_NAME = "minilake-metastore"
WORKSPACE_ID = 1234567890123456
DEFAULT_CATALOG_NAME = "main"

# DuckDB uses these names for databases and schemas of its own.
_RESERVED_CATALOG_NAMES = {"main", "system", "temp", "unity_catalog"}


def _metastore_info() -> MetastoreInfo:
    from minilake.services import identity

    return MetastoreInfo(
        metastore_id=METASTORE_ID,
        name=METASTORE_NAME,
        owner=identity.USER_NAME,
        global_metastore_id=f"local:{METASTORE_ID}",
        cloud="local",
        region="local",
        storage_root=str(settings.data_dir),
        privilege_model_version="1.0",
        delta_sharing_scope="INTERNAL",
        external_access_enabled=False,
        created_by=identity.USER_NAME,
        updated_by=identity.USER_NAME,
    )


@router.get("/current-metastore-assignment", response_model=MetastoreAssignment)
async def current_metastore_assignment() -> MetastoreAssignment:
    """Get the metastore assigned to this workspace.

    Small, but load-bearing: several clients (and the CLI's `metastores current`) call
    this during setup, and before it existed they hit the 501 catch-all and gave up
    before touching a catalog that works perfectly well.
    """
    return MetastoreAssignment(
        metastore_id=METASTORE_ID,
        workspace_id=WORKSPACE_ID,
        default_catalog_name=DEFAULT_CATALOG_NAME,
    )


@router.get("/metastore_summary", response_model=MetastoreInfo)
async def metastore_summary() -> MetastoreInfo:
    """Get a summary of the workspace's metastore."""
    return _metastore_info()


@router.get("/metastores", response_model=ListMetastoresResponse)
async def list_metastores() -> ListMetastoresResponse:
    """List metastores. There is exactly one here, always."""
    return ListMetastoresResponse(metastores=[_metastore_info()])


@router.get("/metastores/{metastore_id}", response_model=MetastoreInfo)
async def get_metastore(metastore_id: str) -> MetastoreInfo:
    """Get a metastore by ID."""
    if metastore_id != METASTORE_ID:
        raise DatabricksError(
            error_code="RESOURCE_DOES_NOT_EXIST",
            message=f"Metastore '{metastore_id}' not found",
            status_code=404,
        )
    return _metastore_info()


def _get_volumes_dir() -> Path:
    """Get the volumes root directory."""
    vol_dir = settings.data_dir / "volumes"
    vol_dir.mkdir(parents=True, exist_ok=True)
    return vol_dir


def _now_ms() -> int:
    return int(time.time() * 1000)


def _split_three_part(full_name: str, kind: str) -> tuple[str, str, str]:
    """Split `catalog.schema.name`, rejecting anything that is not exactly three parts.

    Note the strict split: `full_name.split(".", 2)` would accept `a.b.c.d` and hand back
    a name of `c.d`. An empty part would address the parent: `a.b.` is the folder of the
    whole schema when the name becomes a path.
    """
    parts = full_name.split(".")
    if len(parts) != 3 or not all(parts):
        raise DatabricksError(
            error_code="INVALID_REQUEST",
            message=f"{kind.capitalize()} name must be in format: catalog.schema.{kind}",
            status_code=400,
        )
    return parts[0], parts[1], parts[2]


def _stored_name(registry: str, full_name: str) -> str:
    """The spelling of the first create. Names ignore case, as in Unity Catalog and DuckDB.

    An unknown name keeps its last part, below the stored spelling of its parents.
    """
    names = _state[registry]
    if full_name in names:
        return full_name
    wanted = full_name.lower()
    if stored := next((name for name in names if name.lower() == wanted), None):
        return stored
    parent, _, name = full_name.rpartition(".")
    if not parent:
        return full_name
    return f"{_stored_name('schemas' if '.' in parent else 'catalogs', parent)}.{name}"


def _stored_schema(catalog_name: str, schema_name: str) -> tuple[str, str]:
    """The stored spelling of a catalog name and a schema name."""
    catalog, _, schema = _stored_name("schemas", f"{catalog_name}.{schema_name}").partition(".")
    return catalog, schema


def _reject_rename(kind: str, name: str, new_name: Optional[str]) -> None:
    if new_name is not None and new_name.lower() != name.lower():
        raise DatabricksError(
            error_code="NOT_IMPLEMENTED",
            message=f"Cannot rename {kind} '{name}' to '{new_name}': rename is not implemented in minilake",
            status_code=501,
        )


def _delete_grants(full_name: str, securable_type: str) -> None:
    """A later object with the same name must not get the grants of this one."""
    from minilake.services import grants

    grants.delete_grants_for_parent(full_name, securable_type)


def _create_storage_dir(storage_location: str) -> None:
    """Create the folder of an EXTERNAL table, unless it is in a remote store."""
    path = external_tables.local_path(storage_location)
    if path is None or path.is_file():
        return
    try:
        ensure_writable_dir(path)
    except (OSError, ValueError) as e:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=f"Cannot create storage_location '{storage_location}': {getattr(e, 'strerror', None) or e}",
            status_code=400,
        ) from e


def _directory_has_children(path: Path) -> bool:
    """Whether a volume directory contains a volume or other on-disk content."""
    try:
        return next(path.iterdir(), None) is not None
    except FileNotFoundError:
        return False


def _has_registered_objects(prefix: str) -> bool:
    # DuckDB reports the native tables itself, and their records can be stale.
    if any(name.startswith(prefix) and t["table_type"] == "EXTERNAL" for name, t in _state["tables"].items()):
        return True
    return any(name.startswith(prefix) for key in ("external_tables", "volumes", "functions") for name in _state[key])


def _schema_has_registered_children(catalog_name: str, schema_name: str) -> bool:
    if _has_registered_objects(f"{catalog_name}.{schema_name}."):
        return True

    # Volumes are directories, so they can outlive the in-memory registry (for example,
    # after restarting without snapshot persistence). An empty volume directory still
    # represents a child and must be explicitly deleted before a non-forced schema drop.
    return _directory_has_children(_get_volumes_dir() / catalog_name / schema_name)


def _catalog_has_registered_children(catalog_name: str) -> bool:
    prefix = f"{catalog_name}."
    # Catalog creation always adds this synthetic default schema. Its existence alone
    # must not make an otherwise empty catalog undeletable.
    if any(name.startswith(prefix) and name != f"{catalog_name}.default" for name in _state["schemas"]):
        return True
    if _has_registered_objects(prefix):
        return True

    # Count volume directories, including volumes whose registry entry was lost. Empty
    # schema directories left after volume deletion do not prevent catalog deletion.
    catalog_volumes = _get_volumes_dir() / catalog_name
    try:
        for schema_path in catalog_volumes.iterdir():
            if not schema_path.is_dir() or _directory_has_children(schema_path):
                return True
    except FileNotFoundError:
        pass
    return False


def _duckdb_schema_has_children(conn, catalog_name: str, schema_name: str) -> bool:
    """Check DuckDB objects that can be removed by DROP SCHEMA, including raw SQL DDL."""
    row = conn.execute(
        """
        SELECT 1 FROM information_schema.tables
        WHERE table_catalog = ? AND lower(table_schema) = lower(?)
        UNION ALL
        SELECT 1 FROM duckdb_sequences()
        WHERE database_name = ? AND lower(schema_name) = lower(?)
        UNION ALL
        SELECT 1 FROM duckdb_functions()
        WHERE database_name = ? AND lower(schema_name) = lower(?)
        UNION ALL
        SELECT 1 FROM duckdb_types()
        WHERE database_name = ? AND lower(schema_name) = lower(?) AND NOT internal
        LIMIT 1
        """,
        [catalog_name, schema_name] * 4,
    ).fetchone()
    return row is not None


def _duckdb_catalog_has_children(conn, catalog_name: str) -> bool:
    """Check attached database objects, including objects created outside the UC API."""
    if conn.execute(
        """
        SELECT 1 FROM information_schema.schemata
        WHERE catalog_name = ?
          AND schema_name NOT IN ('main', 'default', 'information_schema', 'pg_catalog')
        LIMIT 1
        """,
        [catalog_name],
    ).fetchone():
        return True

    for schema_name in ("main", "default"):
        if _duckdb_schema_has_children(conn, catalog_name, schema_name):
            return True
    return False


def _not_empty_error(kind: str, name: str) -> DatabricksError:
    return DatabricksError(
        error_code="INVALID_STATE",
        message=f"{kind.capitalize()} '{name}' is not empty; set force=true to delete it",
        status_code=409,
    )


def _inspection_error(kind: str, name: str, error: Exception) -> DatabricksError:
    return DatabricksError(
        error_code="INVALID_STATE",
        message=f"Could not verify whether {kind} '{name}' is empty; no deletion was performed: {error}",
        status_code=500,
    )


async def _native_tables(catalog_name: str, schema_name: str) -> Dict[str, tuple[str, str]]:
    """Name and type of each native DuckDB table and view, by lower-case name.

    Raises when DuckDB cannot answer: no answer does not mean that the tables are gone.
    """
    pool = get_duckdb_pool()
    if not pool:
        return {}
    if catalog_name in _state["catalogs"]:
        # A restored catalog that is not attached must not look empty.
        await pool.attach_catalog(catalog_name)
    conn = await pool.get_uc_connection()
    async with await pool.get_uc_lock():
        rows = conn.execute(
            """
            SELECT table_name, table_type FROM information_schema.tables
            WHERE table_catalog = ? AND lower(table_schema) = lower(?)
            """,
            [catalog_name, schema_name],
        ).fetchall()
    return {name.lower(): (name, table_type) for name, table_type in rows}


async def _native_table(full_name: str) -> Optional[tuple[str, str]]:
    """Name and type of a native DuckDB table or view, regardless of what UC knows about it."""
    catalog_name, schema_name, table_name = _split_three_part(full_name, "table")
    try:
        return (await _native_tables(catalog_name, schema_name)).get(table_name.lower())
    except Exception as e:
        raise DatabricksError(
            error_code="INVALID_STATE",
            message=f"Could not check if table '{full_name}' exists: {e}",
            status_code=500,
        ) from e


def _is_in_duckdb(record: dict) -> bool:
    return record["table_type"] != "EXTERNAL" and not record.get("sql_error")


def _forget_table(full_name: str) -> None:
    _state["tables"].pop(full_name, None)
    _state["external_tables"].pop(full_name, None)
    _delete_grants(full_name, "TABLE")


async def _table_record(full_name: str) -> Optional[dict]:
    """The record of a table, or None. `full_name` has the stored spelling.

    DuckDB decides if a native table exists, because raw SQL can create and drop it. A
    table that UC never saw gets a new record, and the record of a dropped table goes away.
    """
    record = _state["tables"].get(full_name)
    if record is not None and (not _is_in_duckdb(record) or not get_duckdb_pool()):
        return record
    native = await _native_table(full_name)
    if native is None:
        if record is not None:
            _forget_table(full_name)
        return None
    catalog_name, schema_name, _ = _split_three_part(full_name, "table")
    return record or _adopt_unregistered(catalog_name, schema_name, *native)


async def _duckdb_columns(catalog_name: str, schema_name: str, table_name: str) -> list[dict]:
    """Column names and types of a MANAGED table, from DuckDB's information_schema.

    DuckDB is the source of truth for what a MANAGED table actually contains: it may have
    been created or altered by raw DDL through the statements API, never touching UC.
    """
    pool = get_duckdb_pool()
    if not pool:
        return []
    try:
        conn = await pool.get_uc_connection()
        async with await pool.get_uc_lock():
            rows = conn.execute(
                """
                SELECT column_name, data_type, is_nullable
                FROM information_schema.columns
                WHERE table_catalog = ? AND lower(table_schema) = lower(?) AND lower(table_name) = lower(?)
                ORDER BY ordinal_position
                """,
                [catalog_name, schema_name, table_name],
            ).fetchall()
    except Exception as e:
        logger.warning(f"Failed to read columns for {catalog_name}.{schema_name}.{table_name}: {e}")
        return []

    return [
        {"name": name, "type_text": data_type, "nullable": str(is_nullable).upper() != "NO"}
        for name, data_type, is_nullable in rows
    ]


async def _external_columns(table: dict) -> list[dict]:
    """Column names and types of an EXTERNAL table, from the Delta log or the Parquet files.

    This is what makes a declared schema that disagrees with the files visible: the
    columns reported are the ones a query will actually return, not the ones the
    caller claimed at registration time.
    """
    pool = get_duckdb_pool()
    if not pool:
        return []
    try:
        conn = await pool.get_uc_connection()
        async with await pool.get_uc_lock():
            rows = conn.execute(f"DESCRIBE SELECT * FROM {external_tables.scan_sql(table)}").fetchall()
    except Exception as e:
        # An unwritten path is a normal state: the table is registered before Spark
        # writes it. Fall back to the declared columns rather than failing the GET.
        logger.debug(f"Could not read the schema at {table['storage_location']}: {e}")
        return []

    return [{"name": row[0], "type_text": row[1], "nullable": str(row[2]).upper() != "NO"} for row in rows]


def _prefer_declared(physical, declared_type_text, column: str):
    """Keep the declared type spelling when it maps to the same physical type."""
    if not declared_type_text:
        return physical
    try:
        declared = normalize_column_type(declared_type_text, column=column)
    except DatabricksError:
        return physical
    return declared if declared.duckdb_ddl == physical.duckdb_ddl else physical


def _describe_columns(declared: list[dict], actual: list[dict]) -> list[dict]:
    """Merge the physical schema with the declared one.

    The physical schema decides which columns exist and what type they are; the declared
    metadata contributes what DuckDB and Delta cannot store: per-column comments, and the
    Databricks spelling whenever it is compatible with the physical type.

    That last part matters in both directions. Several Databricks types share one DuckDB
    type (TIMESTAMP and TIMESTAMP_NTZ both become TIMESTAMP), so a declaration that still
    fits is worth keeping. But a declaration that does *not* fit (INTEGER over a Delta
    file whose log says `long`) must lose, because the physical type is what a query
    will actually return.
    """
    if not actual:
        return declared
    by_name = {c["name"]: c for c in declared}
    merged = []
    for position, column in enumerate(actual):
        name, raw_type = column["name"], column["type_text"]
        declared_column = by_name.get(name, {})
        try:
            spec = normalize_column_type(raw_type, column=name)
            spec = _prefer_declared(spec, declared_column.get("type_text"), name)
            described = {
                "type_text": spec.type_text,
                "type_name": spec.type_name,
                "type_precision": spec.type_precision,
                "type_scale": spec.type_scale,
                "type_json": column_type_json(name, spec, column["nullable"]),
            }
        except DatabricksError:
            # DuckDB has types with no Databricks equivalent (HUGEINT, UNION, ...), and a
            # table can acquire one through raw DDL. Reporting the DuckDB spelling is far
            # better than failing the read.
            described = {"type_text": raw_type, "type_name": None}
        merged.append(
            {
                "name": name,
                **described,
                "position": position,
                "nullable": column["nullable"],
                "comment": declared_column.get("comment"),
            }
        )
    return merged


# ============================================================================
# Catalogs
# ============================================================================


@router.post("/catalogs", response_model=CatalogInfo)
async def create_catalog(req: CreateCatalogRequest) -> CatalogInfo:
    """Create a new catalog."""
    validate_identifier(req.name, "catalog")
    if req.name.lower() in _RESERVED_CATALOG_NAMES:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=f"Catalog name '{req.name}' is reserved by DuckDB",
            status_code=400,
        )
    if _stored_name("catalogs", req.name) in _state["catalogs"]:
        raise DatabricksError(
            error_code="ALREADY_EXISTS",
            message=f"Catalog '{req.name}' already exists",
            status_code=409,
        )

    # ATTACH a real, dedicated DuckDB database file for this catalog, giving it
    # native `catalog.schema.table` addressing (no more uc_<catalog>_<schema>
    # naming hack).
    pool = get_duckdb_pool()
    if pool:
        try:
            await pool.attach_catalog(req.name)
        except Exception as e:
            raise DatabricksError(
                error_code="INVALID_REQUEST",
                message=f"Failed to create catalog database: {e}",
                status_code=400,
            )

    now_ms = int(time.time() * 1000)
    catalog = {
        "name": req.name,
        "comment": req.comment,
        "properties": req.properties or {},
        "owner": "minilake-user",
        "created_at": now_ms,
        "updated_at": now_ms,
    }
    _state["catalogs"][req.name] = catalog

    # Real Databricks catalogs auto-create a "default" schema.
    await create_schema(CreateSchemaRequest(name="default", catalog_name=req.name))

    return CatalogInfo(**{k: v for k, v in catalog.items() if v is not None})


@router.get("/catalogs", response_model=ListCatalogsResponse)
async def list_catalogs() -> ListCatalogsResponse:
    """List all catalogs."""
    catalogs = [CatalogInfo(**c) for c in _state["catalogs"].values()]
    return ListCatalogsResponse(catalogs=catalogs)


@router.get("/catalogs/{name}", response_model=CatalogInfo)
async def get_catalog(name: str) -> CatalogInfo:
    """Get a catalog by name."""
    name = _stored_name("catalogs", name)
    if name not in _state["catalogs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Catalog '{name}' not found",
            status_code=404,
        )
    return CatalogInfo(**_state["catalogs"][name])


@router.patch("/catalogs/{name}", response_model=CatalogInfo)
async def update_catalog(name: str, req: UpdateCatalogRequest) -> CatalogInfo:
    """Update a catalog."""
    name = _stored_name("catalogs", name)
    if name not in _state["catalogs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Catalog '{name}' not found",
            status_code=404,
        )

    _reject_rename("catalog", name, req.new_name)
    now_ms = int(time.time() * 1000)
    catalog = _state["catalogs"][name]
    if req.comment is not None:
        catalog["comment"] = req.comment
    if req.properties is not None:
        catalog["properties"] = req.properties
    if req.owner is not None:
        catalog["owner"] = req.owner
    catalog["updated_at"] = now_ms

    return CatalogInfo(**catalog)


@router.delete("/catalogs/{name}")
async def delete_catalog(name: str, force: bool = Query(False)) -> dict[str, str]:
    """Delete a catalog, requiring force when it contains child objects."""
    name = _stored_name("catalogs", name)
    if name not in _state["catalogs"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Catalog '{name}' not found",
            status_code=404,
        )

    pool = get_duckdb_pool()
    if pool:
        try:
            # Attach first so a persisted catalog that is not currently attached is
            # inspected before its file can be removed.
            await pool.attach_catalog(name)
            can_detach = None
            if not force:

                def catalog_is_empty(conn):
                    return not _catalog_has_registered_children(name) and not _duckdb_catalog_has_children(conn, name)

                can_detach = catalog_is_empty
            detached = await pool.detach_catalog(name, can_detach=can_detach)
        except Exception as e:
            if not force:
                raise _inspection_error("catalog", name, e) from e
            raise DatabricksError(
                error_code="INVALID_STATE",
                message=f"Could not delete catalog '{name}': {e}",
                status_code=500,
            ) from e
        if not detached:
            raise _not_empty_error("catalog", name)
    elif not force and _catalog_has_registered_children(name):
        raise _not_empty_error("catalog", name)

    _delete_catalog_children(name)
    del _state["catalogs"][name]
    return {"message": f"Catalog '{name}' deleted"}


# ============================================================================
# Schemas
# ============================================================================


@router.post("/schemas", response_model=SchemaInfo)
async def create_schema(req: CreateSchemaRequest) -> SchemaInfo:
    """Create a new schema."""
    catalog_name = _stored_name("catalogs", req.catalog_name)
    if catalog_name not in _state["catalogs"]:
        raise DatabricksError(
            error_code="INVALID_REQUEST",
            message=f"Catalog '{req.catalog_name}' does not exist",
            status_code=400,
        )

    validate_identifier(req.name, "schema")
    full_name = f"{catalog_name}.{req.name}"
    if _stored_name("schemas", full_name) in _state["schemas"]:
        raise DatabricksError(
            error_code="ALREADY_EXISTS",
            message=f"Schema '{full_name}' already exists",
            status_code=409,
        )

    # Create schema natively inside the catalog's own attached DuckDB database.
    pool = get_duckdb_pool()
    if pool:
        try:
            conn = await pool.get_uc_connection()
            async with await pool.get_uc_lock():
                conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{catalog_name}"."{req.name}"')
        except Exception as e:
            logger.warning(f"Failed to create schema in DuckDB: {e}")

    now_ms = int(time.time() * 1000)
    schema = {
        "name": req.name,
        "catalog_name": catalog_name,
        "full_name": full_name,
        "comment": req.comment,
        "properties": req.properties or {},
        "owner": "minilake-user",
        "created_at": now_ms,
        "updated_at": now_ms,
    }
    _state["schemas"][full_name] = schema

    return SchemaInfo(**{k: v for k, v in schema.items() if v is not None})


@router.get("/schemas", response_model=ListSchemasResponse)
async def list_schemas(
    catalog_name: str = Query(..., alias="catalog_name"),
) -> ListSchemasResponse:
    """List schemas in a catalog."""
    catalog_name = _stored_name("catalogs", catalog_name)
    schemas = [SchemaInfo(**s) for s in _state["schemas"].values() if s["catalog_name"] == catalog_name]
    return ListSchemasResponse(schemas=schemas)


@router.get("/schemas/{full_name}", response_model=SchemaInfo)
async def get_schema(full_name: str) -> SchemaInfo:
    """Get a schema by full name (catalog.schema)."""
    full_name = _stored_name("schemas", full_name)
    if full_name not in _state["schemas"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Schema '{full_name}' not found",
            status_code=404,
        )
    return SchemaInfo(**_state["schemas"][full_name])


@router.patch("/schemas/{full_name}", response_model=SchemaInfo)
async def update_schema(full_name: str, req: UpdateSchemaRequest) -> SchemaInfo:
    """Update a schema."""
    full_name = _stored_name("schemas", full_name)
    if full_name not in _state["schemas"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Schema '{full_name}' not found",
            status_code=404,
        )

    schema = _state["schemas"][full_name]
    _reject_rename("schema", schema["name"], req.new_name)
    now_ms = int(time.time() * 1000)
    if req.comment is not None:
        schema["comment"] = req.comment
    if req.properties is not None:
        schema["properties"] = req.properties
    if req.owner is not None:
        schema["owner"] = req.owner
    schema["updated_at"] = now_ms

    return SchemaInfo(**schema)


@router.delete("/schemas/{full_name}")
async def delete_schema(full_name: str, force: bool = Query(False)) -> dict[str, str]:
    """Delete a schema, requiring force when it contains child objects."""
    full_name = _stored_name("schemas", full_name)
    if full_name not in _state["schemas"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Schema '{full_name}' not found",
            status_code=404,
        )

    cat, schema = full_name.split(".", 1)
    pool = get_duckdb_pool()
    if pool:
        try:
            await pool.attach_catalog(cat)
            conn = await pool.get_uc_connection()
            async with await pool.get_uc_lock():
                if not force and (
                    _schema_has_registered_children(cat, schema) or _duckdb_schema_has_children(conn, cat, schema)
                ):
                    raise _not_empty_error("schema", full_name)
                drop_mode = "CASCADE" if force else "RESTRICT"
                conn.execute(f'DROP SCHEMA IF EXISTS "{cat}"."{schema}" {drop_mode}')
        except DatabricksError:
            raise
        except Exception as e:
            if not force:
                raise _inspection_error("schema", full_name, e) from e
            raise DatabricksError(
                error_code="INVALID_STATE",
                message=f"Could not delete schema '{full_name}': {e}",
                status_code=500,
            ) from e
    elif not force and _schema_has_registered_children(cat, schema):
        raise _not_empty_error("schema", full_name)

    _delete_schema_children(full_name)
    del _state["schemas"][full_name]
    return {"message": f"Schema '{full_name}' deleted"}


def _delete_catalog_children(name: str) -> None:
    """Remove registered children after deleting their backing catalog."""
    for root in (_get_volumes_dir(), settings.data_dir / external_tables.MANAGED_TABLES_DIRNAME):
        if (root / name).exists():
            shutil.rmtree(root / name)

    for registry in ("schemas", "tables", "external_tables", "volumes", "functions"):
        for full_name in [k for k in _state[registry] if k.startswith(f"{name}.")]:
            del _state[registry][full_name]

    _delete_grants(name, "CATALOG")


def _delete_schema_children(full_name: str) -> None:
    """Remove registered children after deleting their backing schema."""
    cat, schema = full_name.split(".", 1)
    for root in (_get_volumes_dir(), settings.data_dir / external_tables.MANAGED_TABLES_DIRNAME):
        if (root / cat / schema).exists():
            shutil.rmtree(root / cat / schema)

    prefix = f"{full_name}."
    for registry in ("tables", "external_tables", "volumes", "functions"):
        for table_name in [k for k in _state[registry] if k.startswith(prefix)]:
            del _state[registry][table_name]

    _delete_grants(full_name, "SCHEMA")


# ============================================================================
# Tables (backed by real DuckDB)
# ============================================================================


@router.post("/tables", response_model=TableInfo)
async def create_table(req: CreateTableRequest) -> TableInfo:
    """Create a new table (backed by real DuckDB)."""
    validate_identifier(req.name, "table")
    catalog_name, schema_name = _stored_schema(req.catalog_name, req.schema_name)
    schema_full_name = f"{catalog_name}.{schema_name}"
    if schema_full_name not in _state["schemas"]:
        raise DatabricksError(
            error_code="INVALID_REQUEST",
            message=f"Schema '{schema_full_name}' does not exist",
            status_code=400,
        )

    full_name = f"{schema_full_name}.{req.name}"
    # Check DuckDB too, not just the registry: a MANAGED table can outlive its metadata
    # (created by raw DDL through the statements API, or restored from disk without a
    # persisted snapshot), and silently adopting it would hide a real name collision.
    if await _table_record(_stored_name("tables", full_name)) is not None:
        raise DatabricksError(
            error_code="ALREADY_EXISTS",
            message=f"Table '{full_name}' already exists",
            status_code=409,
        )

    if req.table_type == "VIEW":
        return await _create_view(req, catalog_name, schema_name)
    if req.table_type not in ("MANAGED", "EXTERNAL"):
        raise DatabricksError(
            error_code="NOT_IMPLEMENTED",
            message=f"This API cannot create an object of the type '{req.table_type}'",
            status_code=501,
        )

    now_ms = _now_ms()
    is_external = req.table_type == "EXTERNAL"
    data_source_format = req.data_source_format
    if is_external:
        # Delta is the default format of Databricks.
        data_source_format = (data_source_format or "DELTA").upper()
        if data_source_format not in external_tables.SUPPORTED_FORMATS:
            raise DatabricksError(
                error_code="NOT_IMPLEMENTED",
                message=(
                    f"EXTERNAL tables with the format '{data_source_format}' are not implemented "
                    f"(only {' and '.join(external_tables.SUPPORTED_FORMATS)} are supported)"
                ),
                status_code=501,
            )

    # Resolve every declared type up front: a bad type must fail before any DDL runs, so
    # a rejected create leaves nothing half-built behind.
    columns = []
    for position, col in enumerate(req.columns or []):
        spec = normalize_column_type(col.resolved_type_text(), column=col.name)
        validate_identifier(col.name, "column")
        columns.append(
            {
                "name": col.name,
                "type_text": spec.type_text,
                "type_name": spec.type_name,
                "type_precision": spec.type_precision,
                "type_scale": spec.type_scale,
                "type_json": column_type_json(col.name, spec, col.nullable),
                "position": position,
                "nullable": col.nullable,
                "comment": col.comment,
                "_duckdb_type": spec.duckdb_ddl,
            }
        )

    if is_external:
        # Metadata-only: real data lives at storage_location as real Delta or Parquet files
        # (e.g. written by a Spark/notebook session sharing the data volume).
        # No native DuckDB table is created; see external_tables.py for the reads.
        if not req.storage_location:
            raise DatabricksError(
                error_code="INVALID_REQUEST",
                message="EXTERNAL tables require storage_location",
                status_code=400,
            )
        _create_storage_dir(req.storage_location)
        _state["external_tables"][full_name] = {
            "name": req.name,
            "catalog_name": catalog_name,
            "schema_name": schema_name,
            "storage_location": req.storage_location,
            "data_source_format": data_source_format,
            # What a Parquet table without files looks like, and the types of its partitions.
            "columns": [[c["name"], c["_duckdb_type"]] for c in columns],
            "created_at": now_ms,
        }
    else:
        if not columns:
            raise DatabricksError(
                error_code="INVALID_REQUEST",
                message=f"Table '{full_name}' requires at least one column",
                status_code=400,
            )
        # Create table natively inside the catalog's own attached DuckDB database.
        pool = get_duckdb_pool()
        if pool:
            try:
                conn = await pool.get_uc_connection()
                qualified = f'"{catalog_name}"."{schema_name}"."{req.name}"'
                col_defs = ", ".join(
                    f'"{c["name"]}" {c["_duckdb_type"]}{"" if c["nullable"] else " NOT NULL"}' for c in columns
                )
                async with await pool.get_uc_lock():
                    conn.execute(f"CREATE TABLE {qualified} ({col_defs})")
            except Exception as e:
                raise DatabricksError(
                    error_code="INVALID_REQUEST",
                    message=f"Failed to create table: {e}",
                    status_code=400,
                )

    for column in columns:
        del column["_duckdb_type"]

    table = {
        "name": req.name,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "full_name": full_name,
        "table_id": str(uuid.uuid4()),
        "table_type": req.table_type,
        "data_source_format": data_source_format,
        "storage_location": req.storage_location,
        "comment": req.comment,
        "columns": columns,
        "properties": req.properties or {},
        "owner": "minilake-user",
        "created_at": now_ms,
        "updated_at": now_ms,
    }
    _state["tables"][full_name] = table

    return TableInfo(**table)


# Spark keeps the catalog and the schema that were current at CREATE VIEW in these properties.
_VIEW_CONTEXT = "view.catalogAndNamespace"


async def _create_view(req: CreateTableRequest, catalog_name: str, schema_name: str) -> TableInfo:
    """Store a view of Spark, and make the same view for MiniLake SQL.

    Spark always reads the stored query. DuckDB gets a translation of it, and some queries have
    none. Then only Spark can read the view, and `sql_error` has the reason.
    """
    from minilake.services import sql_statements

    if not req.view_definition:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE", message="A VIEW needs view_definition", status_code=400
        )
    columns = [column.model_dump() for column in req.columns or []]
    properties = req.properties or {}
    # The names in the query start from the catalog and the schema that Spark used at that time.
    context = [properties.get(f"{_VIEW_CONTEXT}.part.{i}") for i in (0, 1)]
    name = ".".join(_quoted(part) for part in (catalog_name, schema_name, req.name))
    names = f" ({', '.join(_quoted(column['name']) for column in columns)})" if columns else ""
    try:
        await sql_statements.create_native_view(
            f"CREATE VIEW {name}{names} AS {req.view_definition}", context[0] or catalog_name, context[1] or schema_name
        )
        sql_error = None
    except DatabricksError as e:
        sql_error = e.message
    record = _view_record(catalog_name, schema_name, req.name, req.view_definition)
    record.update(
        columns=columns,
        comment=req.comment,
        properties=properties,
        view_dependencies=req.view_dependencies,
        sql_error=sql_error,
        made_by_spark=True,
    )
    _state["tables"][record["full_name"]] = record
    return await _table_info(record)


def _quoted(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _view_record(catalog_name: str, schema_name: str, name: str, definition: Optional[str]) -> dict:
    now_ms = _now_ms()
    return {
        **_adopt_unregistered(catalog_name, schema_name, name, "VIEW"),
        "table_id": str(uuid.uuid4()),
        "view_definition": definition,
        "created_at": now_ms,
        "updated_at": now_ms,
    }


def register_sql_view(
    name: List[str], definition: str, current_catalog: str, current_schema: str, keep_existing: bool
) -> None:
    """Keep the query of a view that MiniLake SQL made, so that Spark can read the view too."""
    catalog, schema_name, view = ([current_catalog, current_schema][: 3 - len(name)] + name)[-3:]
    catalog, schema_name = _stored_schema(catalog, schema_name)
    if f"{catalog}.{schema_name}" not in _state["schemas"]:
        return
    record = _view_record(catalog, schema_name, view, definition)
    # CREATE VIEW IF NOT EXISTS did not change a view that was there.
    if keep_existing and any(known.lower() == record["full_name"].lower() for known in _state["tables"]):
        return
    current = _stored_schema(current_catalog, current_schema)
    if ".".join(current) in _state["schemas"]:
        # Spark looks here for the short table names in the query.
        record["properties"] = {
            f"{_VIEW_CONTEXT}.numParts": "2",
            f"{_VIEW_CONTEXT}.part.0": current[0],
            f"{_VIEW_CONTEXT}.part.1": current[1],
        }
    _state["tables"][record["full_name"]] = record


def spark_only_view(sql: str) -> Optional[str]:
    """Why MiniLake SQL cannot read a view of Spark that this statement names."""
    for record in _state["tables"].values():
        if record.get("sql_error") and re.search(rf"\b{re.escape(record['name'])}\b", sql, re.IGNORECASE):
            return (
                f"MiniLake SQL cannot read the view '{record['full_name']}', because DuckDB cannot run its query. "
                f"Spark can read it. The reason: {record['sql_error']}"
            )
    return None


def _adopt_unregistered(catalog_name: str, schema_name: str, table_name: str, native_type: str = "BASE TABLE") -> dict:
    """A record for a DuckDB table UC never saw: created by raw DDL via the statements
    API. It is a real, queryable table, so it must still list and describe."""
    return {
        "name": table_name,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "full_name": f"{catalog_name}.{schema_name}.{table_name}",
        # Deterministic, so a table adopted from DuckDB keeps the same id across reads.
        "table_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{catalog_name}.{schema_name}.{table_name}")),
        "table_type": "VIEW" if native_type == "VIEW" else "MANAGED",
        "data_source_format": None,
        "storage_location": None,
        "comment": None,
        "columns": [],
        "properties": {},
        "owner": "minilake-user",
        "created_at": None,
        "updated_at": None,
    }


async def _table_info(record: dict) -> TableInfo:
    """Build the response for a stored record, with columns from the physical schema."""
    location = record.get("storage_location")
    if external_tables.managed_path(location):
        record = {**record, "table_type": "MANAGED"}
    if external_tables.for_spark.get() and location and (path := external_tables.local_path(location)):
        record = {**record, "storage_location": path.as_uri()}
    if record.get("made_by_spark"):
        return TableInfo(**record)  # the columns have the types of Spark
    if external := _state["external_tables"].get(record["full_name"]):
        actual = await _external_columns(external)
    else:
        actual = await _duckdb_columns(record["catalog_name"], record["schema_name"], record["name"])
    return TableInfo(**{**record, "columns": _describe_columns(record.get("columns") or [], actual)})


@router.get("/tables", response_model=ListTablesResponse)
async def list_tables(
    catalog_name: str = Query(..., alias="catalog_name"),
    schema_name: str = Query(..., alias="schema_name"),
) -> ListTablesResponse:
    """List tables in a schema."""
    catalog_name, schema_name = _stored_schema(catalog_name, schema_name)
    records = {
        full_name: record
        for full_name, record in _state["tables"].items()
        if record["catalog_name"] == catalog_name and record["schema_name"] == schema_name
    }

    # Sweep DuckDB for tables the registry does not know about, and forget the native
    # tables that raw SQL dropped. The registry wins on conflict: it is the only side that
    # has comments, properties and timestamps.
    try:
        native = await _native_tables(catalog_name, schema_name)
        for full_name, record in list(records.items()):
            if native.pop(record["name"].lower(), None) is None and _is_in_duckdb(record):
                _forget_table(full_name)
                del records[full_name]
        for table_name, native_type in native.values():
            full_name = f"{catalog_name}.{schema_name}.{table_name}"
            records[full_name] = _adopt_unregistered(catalog_name, schema_name, table_name, native_type)
    except Exception as e:
        logger.warning(f"Failed to list tables from DuckDB: {e}")

    tables = [await _table_info(record) for record in records.values()]
    return ListTablesResponse(tables=tables)


@router.get("/tables/{full_name}", response_model=TableInfo)
async def get_table(full_name: str) -> TableInfo:
    """Get a table by full name."""
    _split_three_part(full_name, "table")
    record = await _table_record(_stored_name("tables", full_name))
    if record is None:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Table '{full_name}' not found",
            status_code=404,
        )
    if external_tables.for_spark.get() and not (record.get("storage_location") or record.get("view_definition")):
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=(
                f"Spark cannot read '{record['full_name']}', because MiniLake SQL made it and keeps it in DuckDB. "
                "Spark reads the tables that Spark made, and EXTERNAL tables"
            ),
            status_code=400,
        )

    return await _table_info(record)


@router.patch("/tables/{full_name}", response_model=TableInfo)
async def update_table(full_name: str, req: UpdateTableRequest) -> TableInfo:
    """Update a table's metadata (comment, properties, owner)."""
    _split_three_part(full_name, "table")
    record = await _table_record(_stored_name("tables", full_name))
    if record is None:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Table '{full_name}' not found",
            status_code=404,
        )

    # The record of a table made with raw SQL is not in the registry yet.
    _state["tables"][record["full_name"]] = record
    if req.comment is not None:
        record["comment"] = req.comment
    if req.properties is not None:
        record["properties"] = req.properties
    if req.owner is not None:
        record["owner"] = req.owner
    record["updated_at"] = _now_ms()

    return await _table_info(record)


@router.get("/tables/{full_name}/exists")
async def table_exists(full_name: str) -> dict[str, bool]:
    """Check if a table exists."""
    try:
        await get_table(full_name)
        return {"table_exists": True}
    except DatabricksError:
        return {"table_exists": False}


@router.delete("/tables/{full_name}")
async def delete_table(full_name: str) -> dict[str, str]:
    """Delete a table or a view."""
    _split_three_part(full_name, "table")
    full_name = _stored_name("tables", full_name)
    catalog_name, schema_name, _ = _split_three_part(full_name, "table")

    if full_name not in _state["external_tables"] and await _table_record(full_name) is None:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Table '{full_name}' not found",
            status_code=404,
        )

    # EXTERNAL tables are metadata-only: dropping the registration must not touch
    # the files, which may be shared or rebuilt. A managed table of Spark owns its folder.
    external = _state["external_tables"].get(full_name)
    if external and (folder := external_tables.managed_path(external["storage_location"])):
        await asyncio.to_thread(shutil.rmtree, folder, ignore_errors=True)
    native = None if full_name in _state["external_tables"] else await _native_table(full_name)
    if native is not None:
        # Delete from DuckDB (native catalog.schema.table addressing)
        kind = "VIEW" if native[1] == "VIEW" else "TABLE"
        table_name = native[0].replace('"', '""')
        try:
            pool = get_duckdb_pool()
            conn = await pool.get_uc_connection()
            async with await pool.get_uc_lock():
                conn.execute(f'DROP {kind} IF EXISTS "{catalog_name}"."{schema_name}"."{table_name}"')
        except Exception as e:
            raise DatabricksError(
                error_code="INVALID_STATE",
                message=f"Could not delete table '{full_name}': {e}",
                status_code=500,
            ) from e

    _forget_table(full_name)
    return {"message": f"Table '{full_name}' deleted"}


# ============================================================================
# Temporary credentials
#
# Spark's Unity Catalog connector calls these before every table read, write or create.
# Against real Databricks they return short-lived, path-scoped cloud credentials; against
# a `file://` location the reference server returns an empty credential set, because the
# client already has filesystem access. minilake's data always lives on the shared volume,
# so the empty set is the correct (and only) answer.
#
# These two endpoints are the whole reason `spark.table("catalog.schema.table")` works:
# without them the connector aborts before it ever reads the Delta log.
# ============================================================================


async def _credential_request_body(request: Request) -> dict:
    """Read the request body without letting its shape decide the outcome.

    Deliberately lenient. The answer these endpoints give never depends on what was
    asked: it is always "no credentials needed". Rejecting an unfamiliar body would
    only break clients over a detail that cannot change the response.
    """
    try:
        body = await request.json()
    except Exception:
        return {}
    return body if isinstance(body, dict) else {}


@router.post("/temporary-table-credentials", response_model=TemporaryCredentials)
async def generate_temporary_table_credentials(request: Request) -> TemporaryCredentials:
    """Vend access to a registered table."""
    body = await _credential_request_body(request)
    table_id = body.get("table_id")
    logger.debug(f"temporary-table-credentials: table_id={table_id} operation={body.get('operation')}")

    if table_id and not any(t.get("table_id") == table_id for t in _state["tables"].values()):
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Table with id '{table_id}' not found",
            status_code=404,
        )
    return TemporaryCredentials()


@router.post("/temporary-path-credentials", response_model=TemporaryCredentials)
async def generate_temporary_path_credentials(request: Request) -> TemporaryCredentials:
    """Vend access to a path a table is about to be created at."""
    body = await _credential_request_body(request)
    logger.debug(f"temporary-path-credentials: url={body.get('url')} operation={body.get('operation')}")
    return TemporaryCredentials()


# ============================================================================
# Volumes
# ============================================================================


@router.post("/volumes", response_model=VolumeInfo)
async def create_volume(req: CreateVolumeRequest) -> VolumeInfo:
    """Create a new volume (directory on disk)."""
    catalog_name, schema_name = _stored_schema(req.catalog_name, req.schema_name)
    schema_full_name = f"{catalog_name}.{schema_name}"
    if schema_full_name not in _state["schemas"]:
        raise DatabricksError(
            error_code="INVALID_REQUEST",
            message=f"Schema '{schema_full_name}' does not exist",
            status_code=400,
        )

    validate_identifier(req.name, "volume")
    full_name = f"{schema_full_name}.{req.name}"
    if (req.volume_type == "EXTERNAL") != bool(req.storage_location):
        rule = "needs" if req.volume_type == "EXTERNAL" else "cannot have"
        message = f"A volume of type {req.volume_type} {rule} a storage_location"
        raise DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=message, status_code=400)

    vol_dir = _get_volumes_dir() / catalog_name / schema_name / req.name
    if _stored_name("volumes", full_name) in _state["volumes"] or vol_dir.exists():
        raise DatabricksError(
            error_code="ALREADY_EXISTS",
            message=f"Volume '{full_name}' already exists",
            status_code=409,
        )
    ensure_writable_dir(vol_dir)

    now_ms = _now_ms()
    volume = {
        "name": req.name,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "full_name": full_name,
        "volume_type": req.volume_type,
        # A record. The files are always in the data folder of minilake.
        "storage_location": req.storage_location,
        "comment": req.comment,
        "properties": req.properties or {},
        "owner": "minilake-user",
        "created_at": now_ms,
        "updated_at": now_ms,
    }
    _state["volumes"][full_name] = volume

    return VolumeInfo(**volume)


@router.get("/volumes", response_model=ListVolumesResponse)
async def list_volumes(
    catalog_name: str = Query(..., alias="catalog_name"),
    schema_name: str = Query(..., alias="schema_name"),
) -> ListVolumesResponse:
    """List volumes in a schema."""
    catalog_name, schema_name = _stored_schema(catalog_name, schema_name)
    if catalog_name not in _state["catalogs"] or f"{catalog_name}.{schema_name}" not in _state["schemas"]:
        return ListVolumesResponse(volumes=[])

    records = {
        full_name: record
        for full_name, record in _state["volumes"].items()
        if record["catalog_name"] == catalog_name and record["schema_name"] == schema_name
    }

    # Directories can outlive their metadata (a restart without MINILAKE_PERSIST), so the
    # on-disk scan still runs, but only fills gaps the registry does not already cover.
    vol_root = _get_volumes_dir() / catalog_name / schema_name
    if vol_root.exists():
        for vol_path in vol_root.iterdir():
            if vol_path.is_dir():
                full_name = f"{catalog_name}.{schema_name}.{vol_path.name}"
                records.setdefault(full_name, _adopt_unregistered_volume(full_name))

    return ListVolumesResponse(volumes=[VolumeInfo(**r) for r in records.values()])


def _adopt_unregistered_volume(full_name: str) -> dict:
    """A record for a volume directory UC has no metadata for."""
    catalog_name, schema_name, name = full_name.split(".")
    return {
        "name": name,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "full_name": full_name,
        "volume_type": "MANAGED",
        "comment": None,
        "properties": {},
        "owner": "minilake-user",
        "created_at": None,
        "updated_at": None,
    }


@router.get("/volumes/{full_name}", response_model=VolumeInfo)
async def get_volume(full_name: str) -> VolumeInfo:
    """Get a volume by its three-level (fully qualified) name: catalog.schema.volume."""
    _split_three_part(full_name, "volume")
    full_name = _stored_name("volumes", full_name)
    catalog_name, schema_name, name = _split_three_part(full_name, "volume")
    if catalog_name not in _state["catalogs"] or f"{catalog_name}.{schema_name}" not in _state["schemas"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Volume '{full_name}' not found",
            status_code=404,
        )

    record = _state["volumes"].get(full_name)
    if record is None:
        vol_path = _get_volumes_dir() / catalog_name / schema_name / name
        if not vol_path.exists():
            raise DatabricksError(
                error_code="NOT_FOUND",
                message=f"Volume '{full_name}' not found",
                status_code=404,
            )
        record = _adopt_unregistered_volume(full_name)

    return VolumeInfo(**record)


@router.patch("/volumes/{full_name}", response_model=VolumeInfo)
async def update_volume(full_name: str, req: UpdateVolumeRequest) -> VolumeInfo:
    """Update a volume's metadata (comment, properties, owner)."""
    _split_three_part(full_name, "volume")
    full_name = _stored_name("volumes", full_name)
    catalog_name, schema_name, name = _split_three_part(full_name, "volume")
    if catalog_name not in _state["catalogs"] or f"{catalog_name}.{schema_name}" not in _state["schemas"]:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Volume '{full_name}' not found",
            status_code=404,
        )
    record = _state["volumes"].get(full_name)
    if record is None:
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Volume '{full_name}' not found",
            status_code=404,
        )

    _reject_rename("volume", name, req.new_name)
    if req.comment is not None:
        record["comment"] = req.comment
    if req.properties is not None:
        record["properties"] = req.properties
    if req.owner is not None:
        record["owner"] = req.owner
    record["updated_at"] = _now_ms()

    return VolumeInfo(**record)


@router.delete("/volumes/{full_name}")
async def delete_volume(full_name: str) -> dict[str, str]:
    """Delete a volume. `full_name` is the three-level name: catalog.schema.volume."""
    _split_three_part(full_name, "volume")
    full_name = _stored_name("volumes", full_name)
    catalog_name, schema_name, name = _split_three_part(full_name, "volume")

    vol_path = _get_volumes_dir() / catalog_name / schema_name / name
    if full_name not in _state["volumes"] and not vol_path.exists():
        raise DatabricksError(
            error_code="NOT_FOUND",
            message=f"Volume '{full_name}' not found",
            status_code=404,
        )

    _state["volumes"].pop(full_name, None)

    if vol_path.exists():
        shutil.rmtree(vol_path)
    _delete_grants(full_name, "VOLUME")

    return {"message": f"Volume '{full_name}' deleted"}


# ============================================================================
# Functions
# ============================================================================
#
# A UC function with `routine_body: SQL` is real SQL, and DuckDB has a real
# equivalent: a MACRO. So these are created for real inside the catalog's own
# attached database, which means a function registered through the UC API is then
# callable from the Statement Execution API by its three-part name. Registering it
# only as metadata would have been the easier thing and the less useful one.
#
# An EXTERNAL function (Python/Java UDF) has no DuckDB counterpart and is stored as
# metadata only; calling one fails in DuckDB, which is the honest outcome.


def _function_or_404(full_name: str) -> Dict[str, Any]:
    function = _state["functions"].get(_stored_name("functions", full_name))
    if function is None:
        raise DatabricksError(
            error_code="RESOURCE_DOES_NOT_EXIST",
            message=f"Function '{full_name}' does not exist",
            status_code=404,
        )
    return function


def _macro_signature(function: Dict[str, Any]) -> str:
    """Render `name(a, b)` from the function's declared input params."""
    params = ((function.get("input_params") or {}).get("parameters")) or []
    ordered = sorted(params, key=lambda p: p.get("position") or 0)
    names = [p["name"] for p in ordered]
    return f'"{function["name"]}"({", ".join(names)})'


async def _create_duckdb_macro(function: Dict[str, Any]) -> None:
    """Create the DuckDB MACRO backing a SQL function, if one is possible."""
    if (function.get("routine_body") or "").upper() != "SQL":
        return
    definition = (function.get("routine_definition") or "").strip()
    if not definition:
        return

    pool = get_duckdb_pool()
    if not pool:
        return

    catalog_name, schema_name = function["catalog_name"], function["schema_name"]
    name = f'"{catalog_name}"."{schema_name}".{_macro_signature(function)}'
    sql = f"CREATE OR REPLACE MACRO {name} AS ({definition})"
    try:
        conn = await pool.get_uc_connection()
        async with await pool.get_uc_lock():
            if settings.sql_dialect == "databricks":
                from minilake import sql_dialect  # loads sqlglot, see duckdb_pool.py

                sql = sql_dialect.translate_macro(name, definition)
            conn.execute(sql)
    except Exception as e:
        # The metadata is still registered: a function DuckDB cannot express is a
        # degraded function, not a failed create. Loud in the log, not on the wire.
        logger.warning(f"Could not create DuckDB macro for {function['full_name']}: {e}")


async def _drop_duckdb_macro(function: Dict[str, Any]) -> None:
    pool = get_duckdb_pool()
    if not pool:
        return
    full = f'"{function["catalog_name"]}"."{function["schema_name"]}"."{function["name"]}"'
    try:
        conn = await pool.get_uc_connection()
        async with await pool.get_uc_lock():
            conn.execute(f"DROP MACRO IF EXISTS {full}")
    except Exception as e:
        logger.warning(f"Could not drop DuckDB macro for {function['full_name']}: {e}")


@router.post("/functions", response_model=FunctionInfo)
async def create_function(req: CreateFunctionRequest) -> FunctionInfo:
    """Create a function, and a real DuckDB macro behind it when it is SQL."""
    payload = req.function_info or req.model_dump(exclude_none=True, exclude={"function_info"})

    name = payload.get("name")
    catalog_name = payload.get("catalog_name")
    schema_name = payload.get("schema_name")
    if not name or not catalog_name or not schema_name:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message="name, catalog_name and schema_name are required",
            status_code=400,
        )

    validate_identifier(name, "function")
    catalog_name, schema_name = _stored_schema(catalog_name, schema_name)
    schema_full = f"{catalog_name}.{schema_name}"
    if schema_full not in _state["schemas"]:
        raise DatabricksError(
            error_code="INVALID_REQUEST",
            message=f"Schema '{schema_full}' does not exist",
            status_code=400,
        )

    full_name = f"{catalog_name}.{schema_name}.{name}"
    if _stored_name("functions", full_name) in _state["functions"]:
        raise DatabricksError(
            error_code="ALREADY_EXISTS",
            message=f"Function '{full_name}' already exists",
            status_code=409,
        )

    now_ms = int(time.time() * 1000)
    function = {
        **payload,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "full_name": full_name,
        "function_id": str(uuid.uuid4()),
        "metastore_id": METASTORE_ID,
        "specific_name": payload.get("specific_name") or name,
        "owner": "minilake-user",
        "created_at": now_ms,
        "created_by": "minilake-user",
        "updated_at": now_ms,
        "updated_by": "minilake-user",
    }
    # Validate before the registry changes: one invalid record would break every list.
    try:
        info = FunctionInfo(**function)
    except ValidationError as e:
        reasons = "; ".join(f"{'.'.join(map(str, error['loc']))}: {error['msg']}" for error in e.errors())
        raise DatabricksError(error_code="INVALID_PARAMETER_VALUE", message=reasons, status_code=400) from e
    function = info.model_dump(exclude_none=True)
    _state["functions"][full_name] = function
    await _create_duckdb_macro(function)

    logger.info(f"Created function: {full_name}")
    return info


@router.get("/models")
async def list_registered_models() -> Dict[str, List[Any]]:
    """Always empty: minilake has no registered models.

    The Terraform provider asks for them before it deletes a schema with `force_destroy`.
    """
    return {"registered_models": []}


@router.get("/functions", response_model=ListFunctionsResponse)
async def list_functions(
    catalog_name: str = Query(...),
    schema_name: str = Query(...),
    max_results: Optional[int] = Query(None, ge=0),
    page_token: Optional[str] = Query(None),
) -> ListFunctionsResponse:
    """List functions in a schema. `page_token` is the offset of the next page."""
    catalog_name, schema_name = _stored_schema(catalog_name, schema_name)
    try:
        offset = int(page_token) if page_token else 0
        if offset < 0:
            raise ValueError
    except ValueError:
        raise DatabricksError(
            error_code="INVALID_PARAMETER_VALUE",
            message=f"Invalid page_token '{page_token}'",
            status_code=400,
        )
    matches = [
        FunctionInfo(**f)
        for f in _state["functions"].values()
        if f["catalog_name"] == catalog_name and f["schema_name"] == schema_name
    ]
    end = offset + (max_results or len(matches))
    return ListFunctionsResponse(
        functions=matches[offset:end], next_page_token=str(end) if end < len(matches) else None
    )


@router.get("/functions/{full_name}", response_model=FunctionInfo)
async def get_function(full_name: str) -> FunctionInfo:
    """Get a function by its three-part name."""
    return FunctionInfo(**_function_or_404(full_name))


@router.patch("/functions/{full_name}", response_model=FunctionInfo)
async def update_function(full_name: str, req: UpdateFunctionRequest) -> FunctionInfo:
    """Update a function's owner. The real API allows nothing else here."""
    function = _function_or_404(full_name)
    if req.owner is not None:
        function["owner"] = req.owner
    function["updated_at"] = int(time.time() * 1000)
    return FunctionInfo(**function)


@router.delete("/functions/{full_name}")
async def delete_function(full_name: str) -> dict:
    """Delete a function and the macro behind it."""
    function = _function_or_404(full_name)
    full_name = function["full_name"]
    await _drop_duckdb_macro(function)
    del _state["functions"][full_name]
    _delete_grants(full_name, "FUNCTION")
    logger.info(f"Deleted function: {full_name}")
    return {}


# ============================================================================
# State Management
# ============================================================================


def get_state() -> Dict[str, Any]:
    """Get state for snapshotting."""
    return _state.copy()


def restore_state(data: Dict[str, Any]) -> None:
    """Restore state from snapshot."""
    _state.update(data)
    # Older versions stored a function before its validation, and one invalid record breaks
    # every list.
    for full_name, function in list(_state["functions"].items()):
        try:
            FunctionInfo(**function)
        except ValidationError:
            logger.warning(f"Skipped the invalid function '{full_name}' of the saved state")
            del _state["functions"][full_name]


async def register_old_parquet_tables() -> None:
    """Let the EXTERNAL Parquet tables of an older saved state read their files.

    Before version 1.12.1, such a table was an empty DuckDB table. One that has rows, from an
    INSERT, stays as it is: a switch to the files would hide those rows.
    """
    pool = get_duckdb_pool()
    if not pool:
        return
    for full_name, record in _state["tables"].items():
        if (
            record["table_type"] != "EXTERNAL"
            or (record.get("data_source_format") or "").upper() != "PARQUET"
            or not record.get("storage_location")
            or full_name in _state["external_tables"]
        ):
            continue
        try:
            columns = [
                [c["name"], normalize_column_type(c["type_text"], column=c["name"]).duckdb_ddl]
                for c in record.get("columns") or []
            ]
            if await _native_table(full_name) is not None:
                parts = (record["catalog_name"], record["schema_name"], record["name"])
                table = ".".join('"' + part.replace('"', '""') + '"' for part in parts)
                conn = await pool.get_uc_connection()
                async with await pool.get_uc_lock():
                    if conn.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone():
                        logger.warning(
                            f"The EXTERNAL Parquet table '{full_name}' has rows from an older version of minilake, "
                            "so it does not read its files. Save the rows, then drop and create the table."
                        )
                        continue
                    conn.execute(f"DROP TABLE {table}")
        except Exception as e:
            logger.warning(f"Could not update the EXTERNAL Parquet table '{full_name}': {type(e).__name__}")
            continue
        _state["external_tables"][full_name] = {
            "name": record["name"],
            "catalog_name": record["catalog_name"],
            "schema_name": record["schema_name"],
            "storage_location": record["storage_location"],
            "data_source_format": "PARQUET",
            "columns": columns,
            "created_at": record.get("created_at"),
        }


async def reset() -> None:
    """Reset Unity Catalog state."""
    global _state
    pool = get_duckdb_pool()
    if pool:
        for catalog_name in list(_state["catalogs"].keys()):
            try:
                await pool.detach_catalog(catalog_name)
            except Exception as e:
                logger.warning(f"Failed to detach catalog {catalog_name} on reset: {e}")
    for catalog_name in _state["catalogs"]:
        await asyncio.to_thread(
            shutil.rmtree, settings.data_dir / external_tables.MANAGED_TABLES_DIRNAME / catalog_name, ignore_errors=True
        )

    _state = {
        "catalogs": {},
        "schemas": {},
        "tables": {},
        "volumes": {},
        "functions": {},
        "external_tables": {},
    }
