"""Files API endpoints: real file-backed storage (modern DBFS alternative).

Ordinary paths share DBFS's on-disk root; `/Volumes/...` paths resolve to their
Unity Catalog volume directory. Unlike DBFS's JSON+base64 shape, this API moves
raw bytes directly in the HTTP body.
"""

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from fastapi import APIRouter, Query, Request, Response

from minilake import docker_executor
from minilake.config import ensure_writable_dir, settings
from minilake.errors import DatabricksError
from minilake.services.volume_paths import path_errors, reject_volume_root, resolve_volume_path

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/2.0/fs", tags=["files"])


def _files_root() -> Path:
    root = settings.data_dir / "dbfs"
    root.mkdir(parents=True, exist_ok=True)
    return root.resolve()


def _normalize(path: str) -> str:
    if not path.startswith("/"):
        path = "/" + path
    if len(path) > 1 and path.endswith("/"):
        path = path.rstrip("/")
    return path


def _record_path(path: str) -> Optional[Path]:
    """The folder or the file of a model version or of an MLflow run, which have their own roots."""
    from minilake.services import mlflow_tracking, uc_models

    return uc_models.files_of(path) or mlflow_tracking.files_of(path)


@path_errors()
def _resolve(path: str) -> Path:
    normalized = _normalize(path)
    volume_path = resolve_volume_path(normalized) or _record_path(normalized)
    if volume_path is not None:
        return volume_path

    root = _files_root()
    resolved = (root / normalized.lstrip("/")).resolve()
    if resolved != root and root not in resolved.parents:
        raise DatabricksError("INVALID_REQUEST", "Invalid path")
    return resolved


def _last_modified_header(real_path: Path) -> str:
    dt = datetime.fromtimestamp(real_path.stat().st_mtime, tz=timezone.utc)
    return dt.strftime("%a, %d %b %Y %H:%M:%S GMT")


@router.get("/endpoints", summary="List the addresses for file transfers")
async def list_endpoints(request: Request) -> dict:
    """The SDK asks for this before a transfer. MiniLake has one address: its own."""
    url = request.base_url
    return {"endpoints": [{"api": "FILES_API", "api_version": "2.0", "scheme": url.scheme, "hostname": url.netloc}]}


@router.put("/files/{file_path:path}")
async def upload_file(file_path: str, request: Request, overwrite: Optional[bool] = Query(True)) -> Response:
    """Upload a file. Body is raw bytes (octet-stream), not JSON."""
    # Read the body first: no other request can run between the check and the write.
    body = await request.body()
    normalized = _normalize("/" + file_path)
    target = _resolve(normalized)
    if target.is_dir() or (target.exists() and not overwrite):
        raise DatabricksError("RESOURCE_ALREADY_EXISTS", f"Path '{normalized}' already exists")
    with path_errors():
        # Spark runs as another user and can replace the file, as on Databricks.
        ensure_writable_dir(target.parent)
        target.write_bytes(body)
        docker_executor.chmod_quietly(target, 0o666)
    return Response(status_code=204)


@router.get("/files/{file_path:path}")
async def download_file(file_path: str) -> Response:
    """Download a file. Response body is raw bytes."""
    normalized = _normalize("/" + file_path)
    target = _resolve(normalized)
    if not target.exists() or target.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")
    content = target.read_bytes()
    return Response(
        content=content,
        media_type="application/octet-stream",
        headers={
            "Content-Length": str(len(content)),
            "Last-Modified": _last_modified_header(target),
        },
    )


@router.head("/files/{file_path:path}")
async def get_file_metadata(file_path: str) -> Response:
    """HEAD: real metadata in response headers, no body."""
    normalized = _normalize("/" + file_path)
    target = _resolve(normalized)
    if not target.exists() or target.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")
    return Response(
        status_code=200,
        headers={
            "Content-Length": str(target.stat().st_size),
            "Content-Type": "application/octet-stream",
            "Last-Modified": _last_modified_header(target),
        },
    )


@router.delete("/files/{file_path:path}")
async def delete_file(file_path: str) -> Response:
    """Delete a real file."""
    normalized = _normalize("/" + file_path)
    target = _resolve(normalized)
    if not target.exists() or target.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")
    target.unlink()
    return Response(status_code=204)


@router.put("/directories/{directory_path:path}")
async def create_directory(directory_path: str) -> Response:
    """Create a real directory (idempotent, like mkdir -p)."""
    normalized = _normalize("/" + directory_path)
    with path_errors():
        ensure_writable_dir(_resolve(normalized))
    return Response(status_code=204)


@router.head("/directories/{directory_path:path}")
async def get_directory_metadata(directory_path: str) -> Response:
    """HEAD: check a real directory exists."""
    normalized = _normalize("/" + directory_path)
    target = _resolve(normalized)
    if not target.exists() or not target.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")
    return Response(status_code=200)


@router.delete("/directories/{directory_path:path}")
async def delete_directory(directory_path: str) -> Response:
    """Delete a real empty directory."""
    normalized = _normalize("/" + directory_path)
    target = _resolve(normalized)
    if not target.exists() or not target.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")
    reject_volume_root(target)
    if any(target.iterdir()):
        raise DatabricksError("INVALID_REQUEST", f"Directory '{normalized}' is not empty")
    target.rmdir()
    return Response(status_code=204)


@router.get("/directories/{directory_path:path}")
async def list_directory_contents(directory_path: str) -> dict:
    """List a real directory's contents."""
    normalized = _normalize("/" + directory_path)
    target = _resolve(normalized)
    if not target.exists() or not target.is_dir():
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Path '{normalized}' not found")

    contents = []
    for child in sorted(target.iterdir()):
        if not child.exists():  # a link without a target
            continue
        child_path = f"{normalized.rstrip('/')}/{child.name}"
        stat = child.stat()
        contents.append(
            {
                "path": child_path,
                "name": child.name,
                "is_directory": child.is_dir(),
                "file_size": 0 if child.is_dir() else stat.st_size,
                "last_modified": int(stat.st_mtime * 1000),
            }
        )
    return {"contents": contents}
