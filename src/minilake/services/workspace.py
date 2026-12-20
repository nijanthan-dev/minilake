"""Workspace API endpoints: real file-backed notebook/file storage.

Only SOURCE format with PYTHON language is supported (Databricks-source .py
notebooks, per project scope). Files are stored for real under
`settings.data_dir / "workspace"` so job tasks (notebook_task /
spark_python_task) can execute them as real Python scripts.
"""

import base64
import logging
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, Query, Request, Response
from pydantic import ValidationError

from minilake import notebook_export
from minilake.config import settings
from minilake.errors import DatabricksError, invalid_fields_error
from minilake.models.workspace import (
    DeleteWorkspaceRequest,
    ExportResponse,
    ImportFormat,
    ImportWorkspaceRequest,
    Language,
    ListWorkspaceResponse,
    MkdirsRequest,
    ObjectInfo,
    ObjectType,
)
from minilake.services.identity import USER_NAME
from minilake.services.paging import Page
from minilake.services.volume_paths import path_errors

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0", tags=["workspace"])
router_v3 = APIRouter(prefix="/api/3.0/workspace", tags=["workspace"])
routers = [router, router_v3]

# Metadata not derivable from the filesystem alone (language, object_id, timestamps).
_state: Dict[str, Any] = {
    "objects": {},  # normalized workspace path -> metadata dict
    "next_id": 1,
}


def _workspace_root() -> Path:
    root = settings.data_dir / "workspace"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _normalize(path: str) -> str:
    """Normalize a workspace path (always absolute, no trailing slash)."""
    if not path.startswith("/"):
        path = "/" + path
    if len(path) > 1 and path.endswith("/"):
        path = path.rstrip("/")
    return path


@path_errors()
def _resolve(path: str) -> Path:
    """Resolve a workspace path to a real filesystem path, guarding traversal."""
    normalized = _normalize(path)
    root = _workspace_root().resolve()
    resolved = (root / normalized.lstrip("/")).resolve()
    if resolved != root and root not in resolved.parents:
        raise DatabricksError("INVALID_REQUEST", "Invalid path")
    return resolved


def _next_id() -> int:
    obj_id = _state["next_id"]
    _state["next_id"] += 1
    return obj_id


def _file_metadata(normalized: str, object_type: ObjectType) -> dict[str, Any]:
    """Build complete file metadata before writing the file's contents."""
    existing = _state["objects"].get(normalized, {})
    now_ms = int(time.time() * 1000)
    return {
        "object_type": object_type.value,
        "object_id": existing.get("object_id") or _next_id(),
        "created_at": existing.get("created_at") or now_ms,
        "modified_at": now_ms,
    }


def _object_id(normalized: str) -> int:
    """The object_id of an object, which gets one when somebody asks for the first time.

    A file that comes from an import call has one already. A folder, or a file from Git, has none.
    The Databricks CLI, the SDK and the VS Code extension need one for each object.
    """
    entry = _state["objects"].setdefault(normalized, {})
    if "object_id" not in entry:
        entry["object_id"] = _next_id()
    return entry["object_id"]


def mark_git_folder(path: str, object_id: int) -> None:
    """Show this folder as a Git folder (`REPO`), with the ID of the Repos API."""
    _state["objects"][_normalize(path)] = {"object_type": ObjectType.REPO.value, "object_id": object_id}


def forget_folder(path: str) -> None:
    """Delete a folder with its files, and what MiniLake knows about them."""
    normalized = _normalize(path)
    shutil.rmtree(_resolve(normalized), ignore_errors=True)
    for key in [key for key in _state["objects"] if key == normalized or key.startswith(f"{normalized}/")]:
        del _state["objects"][key]


def _folder_type(normalized: str) -> ObjectType:
    is_repo = _state["objects"].get(normalized, {}).get("object_type") == ObjectType.REPO.value
    return ObjectType.REPO if is_repo else ObjectType.DIRECTORY


def ensure_user_home() -> None:
    """Create the implicit user's home directory, `/Users/<user>`.

    A real Databricks workspace always has this directory the moment the
    user exists: nothing has to be deployed into it first. minilake never
    created it on its own (only `/Workspace/Users/<user>/...` comes into
    being, as a side effect of a bundle deploy importing files there), so
    `/Users/<user>` 404s until something happens to touch it. The VS Code
    extension's Workspace File System browses from exactly that path and
    has no 404 fallback, so it fails outright with "Can't fetch details for
    /Users/<user>". Called once from the app startup lifespan; idempotent
    (`mkdir(exist_ok=True)`), so it's harmless to call again on every boot,
    including against the persisted `minilake_data` volume.
    """
    _resolve(f"/Users/{USER_NAME}").mkdir(parents=True, exist_ok=True)


def workspace_candidates(path: str) -> List[Path]:
    """The real files that a workspace path can mean, the one with exactly this path first.

    On Databricks, `/Users/me` and `/Workspace/Users/me` are the same folder.
    """
    path = _normalize(path)
    other = path.removeprefix("/Workspace") if path.startswith("/Workspace/") else f"/Workspace{path}"
    return [_resolve(path), _resolve(other)]


def resolve_workspace_path(path: str) -> Path:
    """The real file of a workspace path. Used by services/jobs.py to run the file of a task."""
    candidates = workspace_candidates(path)
    return next((file for file in candidates if file.exists()), candidates[0])


async def _import_request(request: Request) -> ImportWorkspaceRequest:
    """The request as JSON, or as the form that `WorkspaceClient().workspace.upload` sends."""
    try:
        if not request.headers.get("content-type", "").startswith("multipart/form-data"):
            return ImportWorkspaceRequest.model_validate_json(await request.body())
        async with request.form() as form:
            fields = dict(form)
            if hasattr(fields.get("content"), "read"):
                fields["content"] = base64.b64encode(await fields["content"].read()).decode()
            return ImportWorkspaceRequest.model_validate(fields)
    except ValidationError as e:
        raise invalid_fields_error(e)


@router.post("/workspace/import")
async def import_object(req: ImportWorkspaceRequest = Depends(_import_request)) -> dict:
    """Import a notebook (SOURCE format, PYTHON only), or any file with the format RAW.

    AUTO is accepted as an alias for SOURCE: the real API infers the format
    from the path/content when the caller doesn't pin one down, and the VS
    Code extension's "New Notebook"/"New File" actions always send
    `format: "AUTO"` unconditionally: rejecting it broke workspace item
    creation outright. Since minilake only ever stores plain Python source
    either way, treating the two the same is exact, not just a shortcut.
    """
    fmt = req.format or ImportFormat.SOURCE
    if fmt not in (ImportFormat.SOURCE, ImportFormat.AUTO, ImportFormat.RAW):
        raise DatabricksError(
            "NOT_IMPLEMENTED",
            f"Import format '{fmt.value}' is not implemented (only SOURCE, AUTO and RAW are supported)",
        )
    if fmt is not ImportFormat.RAW and req.language not in (None, Language.PYTHON):
        raise DatabricksError(
            "NOT_IMPLEMENTED", f"Language '{req.language.value}' is not implemented (only PYTHON is supported)"
        )

    try:
        content = base64.b64decode(req.content, validate=True) if req.content else b""
    except Exception as e:
        raise DatabricksError("INVALID_REQUEST", f"Invalid base64 content: {e}")
    if fmt is ImportFormat.RAW:
        store_file(req.path, content, ObjectType.FILE, bool(req.overwrite))
    else:
        store_file(req.path, content, ObjectType.NOTEBOOK, bool(req.overwrite), language=Language.PYTHON.value)
    return {}


def store_file(path: str, content: bytes, object_type: ObjectType, overwrite: bool, **fields: Any) -> str:
    """Write a file and its metadata. Returns the normalized path."""
    normalized = _normalize(path)
    file_path = _resolve(normalized)
    if file_path.exists() and not overwrite:
        raise DatabricksError("RESOURCE_ALREADY_EXISTS", f"Path '{normalized}' already exists")
    if file_path.is_dir():
        raise DatabricksError("INVALID_REQUEST", f"Path '{normalized}' is a directory")
    metadata = _file_metadata(normalized, object_type) | fields
    with path_errors():
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(content)
    _state["objects"][normalized] = metadata
    logger.info(f"Stored workspace object: {normalized}")
    return normalized


@router.post("/workspace-files/import-file/{path:path}")
async def import_file(
    path: str,
    request: Request,
    overwrite: Optional[bool] = Query(True),
) -> dict:
    """Import an arbitrary file into the workspace (WSFS filer / `bundle deploy`).

    Unlike `/workspace/import` (JSON + base64, notebooks only), this endpoint moves
    raw bytes directly in the HTTP body and stores any file type (`.pyi`, `.whl`,
    `terraform.tfstate`, deploy locks). Used by the Databricks CLI when it syncs a
    bundle's files into the workspace. The captured path keeps its `/Workspace/...`
    prefix literal so `export-file`/`get-status` address the same bytes.
    """
    # Read the body first: no other request can run between the check and the write.
    body = await request.body()
    store_file("/" + path, body, ObjectType.FILE, bool(overwrite))
    return {}


@router.get("/workspace-files/{path:path}")
async def read_file(
    path: str,
    direct_download: Optional[bool] = Query(None),  # accepted, ignored
) -> Response:
    """Read a workspace file as raw bytes (WSFS filer read path).

    The Databricks CLI reads files back via `GET /api/2.0/workspace-files/{path}`
    (e.g. pulling `state/deployment.json` / `terraform.tfstate` during
    `bundle deploy`). A missing file must return 404 so the CLI treats it as
    "no existing state" and proceeds with a first deploy.
    """
    normalized = _normalize("/" + path)
    file_path = _resolve(normalized)

    if not file_path.exists() or file_path.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")

    return Response(content=file_path.read_bytes(), media_type="application/octet-stream")


def _convert_notebook(normalized: str, content: bytes, fmt: ImportFormat) -> tuple[bytes, str]:
    """The content of a notebook in another format, and the file extension of that format."""
    # Without a snapshot, the object type is lost at a restart, so the name and the first line count too.
    is_notebook = (
        _state["objects"].get(normalized, {}).get("object_type") == ObjectType.NOTEBOOK.value
        or normalized.endswith((".py", ".ipynb"))
        or notebook_export.has_notebook_header(content)
    )
    reason = "it is a file, not a notebook"
    if is_notebook:
        try:
            if fmt == ImportFormat.JUPYTER:
                return notebook_export.to_jupyter(content), "ipynb"
            return notebook_export.to_html(content, normalized.rsplit("/", 1)[-1]), "html"
        except ValueError as e:
            reason = str(e)
    raise DatabricksError("INVALID_PARAMETER_VALUE", f"Cannot export '{normalized}' as {fmt.value}: {reason}")


@router.get("/workspace/export")
async def export_object(
    path: str = Query(...),
    format: Optional[str] = Query(None),
    direct_download: Optional[bool] = Query(None),
) -> Response:
    """Export a notebook/file from the workspace.

    With `direct_download=true` the real API streams the raw file bytes
    (this is how the Databricks CLI reads bundle state files, e.g.
    `state/resources.json`, during `bundle deploy`/`run`): returning the
    usual base64-JSON envelope there instead breaks that state read and
    makes the CLI silently treat the workspace as having no deployed state.

    SOURCE, AUTO and RAW return the stored bytes. JUPYTER and HTML convert a notebook. The
    others are an error: DBC is an archive format that Databricks does not document, and
    R_MARKDOWN is for R notebooks.
    """
    try:
        fmt = ImportFormat(format or "SOURCE")
    except ValueError:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"Unknown export format '{format}'")
    if fmt in (ImportFormat.DBC, ImportFormat.R_MARKDOWN):
        raise DatabricksError(
            "NOT_IMPLEMENTED", f"Export format '{fmt.value}' is not implemented (use SOURCE, JUPYTER or HTML)"
        )

    normalized = _normalize(path)
    file_path = _resolve(normalized)

    if not file_path.exists() or file_path.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")

    content, file_type = file_path.read_bytes(), "py"
    if fmt in (ImportFormat.JUPYTER, ImportFormat.HTML):
        content, file_type = _convert_notebook(normalized, content, fmt)

    if direct_download:
        return Response(content=content, media_type="application/octet-stream")

    content_b64 = base64.b64encode(content).decode("ascii")
    return Response(
        content=ExportResponse(content=content_b64, file_type=file_type).model_dump_json(),
        media_type="application/json",
    )


def _object_info(normalized: str, file: Path) -> ObjectInfo:
    if file.is_dir():
        object_id = _object_id(normalized)
        return ObjectInfo(object_type=_folder_type(normalized), path=normalized, object_id=object_id)
    object_id = _object_id(normalized)
    meta = _state["objects"][normalized]
    obj_type, language = meta.get("object_type"), Language.PYTHON
    if obj_type is None:
        # No call created this file: it is from Git, or from before a restart. Its first line tells the type.
        with file.open("rb") as start:
            found = notebook_export.language_of(start.read(100))
        obj_type = ObjectType.NOTEBOOK if found else ObjectType.FILE
        language = Language(found.upper()) if found else language
    return ObjectInfo(
        object_type=obj_type,
        path=normalized,
        language=language if obj_type == ObjectType.NOTEBOOK else None,
        object_id=object_id,
        size=file.stat().st_size,
        created_at=meta.get("created_at"),
        modified_at=meta.get("modified_at"),
    )


@router.get("/workspace/get-status", response_model=ObjectInfo)
async def get_status(path: str = Query(...)) -> ObjectInfo:
    """Get metadata for a workspace object."""
    normalized = _normalize(path)
    file_path = _resolve(normalized)

    if not file_path.exists():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")

    return _object_info(normalized, file_path)


@router.get("/workspace/list", response_model=ListWorkspaceResponse)
async def list_objects(path: str = Query(...)) -> ListWorkspaceResponse:
    """List the contents of a workspace directory."""
    normalized = _normalize(path)
    dir_path = _resolve(normalized)

    if not dir_path.exists():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")
    if not dir_path.is_dir():
        raise DatabricksError("INVALID_REQUEST", f"Path '{normalized}' is not a directory")

    objects = []
    for child in sorted(dir_path.iterdir()):
        if not child.exists():  # a link without a target
            continue
        child_path = f"{normalized.rstrip('/')}/{child.name}"
        objects.append(_object_info(child_path, child))
    return ListWorkspaceResponse(objects=objects)


def _rfc3339(millis: Optional[int]) -> Optional[str]:
    return millis and datetime.fromtimestamp(millis / 1000, timezone.utc).isoformat().replace("+00:00", "Z")


@router_v3.get("/list", response_model=None)
async def list_objects_v3(parent: str = Query(...), page: Page = Depends()) -> Dict[str, Any]:
    """List one page of a workspace directory. The paths start with /Workspace when `parent` does."""
    if not _resolve(_normalize(parent)).is_dir() and _resolve(_normalize(parent)).exists():
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"'{parent}' is not a directory")
    prefix = (
        "/Workspace" if parent.startswith("/Workspace/") and not _normalize(parent).startswith("/Workspace") else ""
    )
    page.size = min(page.size or 100, 1000)
    found = []
    for entry in (await list_objects(parent)).objects:
        is_folder = entry.object_type in (ObjectType.DIRECTORY, ObjectType.REPO)
        shown = {
            "path": prefix + entry.path,
            "object_type": entry.object_type.value,
            "object_id": entry.object_id,
            "create_time": _rfc3339(entry.created_at),
            "update_time": _rfc3339(entry.modified_at),
            "directory_info": {"is_git_folder": entry.object_type is ObjectType.REPO} if is_folder else None,
        }
        found.append({key: value for key, value in shown.items() if value is not None})
    return page.of("objects", found)


@router.post("/workspace/mkdirs")
async def mkdirs(req: MkdirsRequest) -> dict:
    """Create a workspace directory (and parents)."""
    dir_path = _resolve(req.path)
    with path_errors():
        dir_path.mkdir(parents=True, exist_ok=True)
    return {}


@router.post("/workspace/delete")
async def delete_object(req: DeleteWorkspaceRequest) -> dict:
    """Delete a workspace object."""
    normalized = _normalize(req.path)
    target = _resolve(normalized)

    if not target.exists():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")

    if target.is_dir():
        if not req.recursive and any(target.iterdir()):
            raise DatabricksError("INVALID_REQUEST", f"Directory '{normalized}' is not empty (set recursive=true)")
        forget_folder(normalized)
    else:
        target.unlink()
        _state["objects"].pop(normalized, None)

    return {}


# ============================================================================
# State Management
# ============================================================================


async def reset() -> None:
    """Reset workspace state, including on-disk files."""
    global _state
    _state = {
        "objects": {},
        "next_id": 1,
    }
    root = _workspace_root()
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)
