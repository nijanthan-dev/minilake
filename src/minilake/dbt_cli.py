"""`minilake dbt ...`: run dbt on the project in the current folder, with the Spark of MiniLake.

A plain `dbt` in a terminal needs a Databricks SQL warehouse, and it speaks Thrift with it. MiniLake
has no Thrift. So this command copies the project into a running MiniLake, runs the real dbt there as
a `dbt_task`, and brings the `target` folder back. It never reads `~/.dbt`.
"""

import argparse
import io
import os
import shlex
import sys
import tarfile
import time
import uuid
from pathlib import Path
from typing import Any, Iterator, List, Optional

import httpx

from minilake.config import settings
from minilake.serverless_cli import call

DBT = "dbt-databricks>=1.10,<2"
_NOT_COPIED = {".git", ".venv", "venv", "target", "logs", "__pycache__", "node_modules"}
_FOLDER = "/Workspace/Shared/.minilake-dbt"
_ENDED = ("TERMINATED", "INTERNAL_ERROR", "SKIPPED")


def main(argv: List[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="minilake dbt",
        description="Run dbt on the project in this folder, with the Spark of MiniLake",
        epilog="Put these options before the dbt command, for example: minilake dbt --catalog demo build --select orders",
    )
    parser.add_argument(
        "--url", default=f"http://127.0.0.1:{settings.port}", help="Address of MiniLake (default: %(default)s)"
    )
    parser.add_argument("--project", type=Path, default=Path("."), help="Folder of the project (default: this folder)")
    parser.add_argument("--catalog", help="Catalog for the tables. Without it, a profiles.yml in the project decides")
    parser.add_argument("--schema", default="default", help="Schema for the tables, with --catalog (default: default)")
    parser.add_argument("--version", default="6", help="Serverless environment version: 4, 5 or 6 (default: 6)")
    parser.add_argument("--dependency", action="append", help=f"A package to install. Can repeat (default: {DBT})")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="The dbt command, for example: run --select orders")
    args = parser.parse_args(argv)
    if error := _problem(args):
        print(error, file=sys.stderr)
        return 2
    # No proxy from the environment: the server is on this machine or in the same network.
    with httpx.Client(base_url=args.url, timeout=120, trust_env=False) as client:
        try:
            return _run(client, args)
        except httpx.TransportError as e:
            print(f"Cannot reach MiniLake at {args.url}: {e}. Start it first, or use --url.", file=sys.stderr)
        except RuntimeError as e:
            print(e, file=sys.stderr)
    return 1


def _problem(args: argparse.Namespace) -> Optional[str]:
    if not args.command:
        return "Name a dbt command, for example: minilake dbt --catalog demo build"
    if not (args.project / "dbt_project.yml").is_file():
        return f"There is no dbt_project.yml in {args.project.resolve()}. Use --project."
    if args.command[:2] == ["docs", "serve"]:
        return "Use 'minilake dbt docs generate --static', and open target/static_index.html in a browser."
    if not args.catalog and not (args.project / "profiles.yml").is_file():
        return "Use --catalog, or put a profiles.yml into the project. MiniLake does not read ~/.dbt."
    return None


def _run(client: httpx.Client, args: argparse.Namespace) -> int:
    folder = f"{_FOLDER}/{uuid.uuid4().hex[:12]}"
    run_id = None
    try:
        _upload(client, args.project, folder)
        task = {"commands": _commands(args), "project_directory": folder}
        if args.catalog:
            task |= {"warehouse_id": "minilake", "catalog": args.catalog, "schema": args.schema}
        spec = {"environment_version": args.version, "dependencies": args.dependency or [DBT]}
        body = {
            "run_name": f"dbt {args.command[0]}",
            "tasks": [{"task_key": "dbt", "environment_key": "dbt", "dbt_task": task}],
            "environments": [{"environment_key": "dbt", "spec": spec}],
        }
        run_id = call(client, "POST", "/api/2.2/jobs/runs/submit", json=body)["run_id"]
        return _result(client, run_id, args.project)
    except KeyboardInterrupt:
        if run_id is not None:
            call(client, "POST", "/api/2.2/jobs/runs/cancel", json={"run_id": run_id})
        print("Canceled", file=sys.stderr)
        return 130
    finally:
        body = {"path": folder, "recursive": True}
        client.request("POST", "/api/2.0/workspace/delete", json=body)  # it can be absent after an error


def _commands(args: argparse.Namespace) -> List[str]:
    """The command of the user. The packages of the project come first, if they are not in the project yet."""
    command = shlex.join(["dbt", *args.command])
    names = ("packages.yml", "dependencies.yml")
    needs_packages = any((args.project / name).is_file() for name in names)
    if needs_packages and args.command[0] != "deps" and not (args.project / "dbt_packages").is_dir():
        return ["dbt deps", command]
    return [command]


def _files(project: Path) -> Iterator[Path]:
    for folder, names, files in os.walk(project):
        names[:] = [name for name in names if name not in _NOT_COPIED]
        yield from (Path(folder) / name for name in files)


def _upload(client: httpx.Client, project: Path, folder: str) -> None:
    made = set()
    for file in _files(project):
        path = f"{folder}/{file.relative_to(project).as_posix()}"
        parent = path.rsplit("/", 1)[0]
        if parent not in made:
            call(client, "POST", "/api/2.0/workspace/mkdirs", json={"path": parent})
            made.add(parent)
        address = httpx.URL("/api/2.0/workspace-files/import-file" + path)
        call(client, "POST", address, params={"overwrite": "true"}, content=file.read_bytes())


def _result(client: httpx.Client, run_id: int, project: Path) -> int:
    run = _run_state(client, run_id)
    print("dbt runs in MiniLake. The first run installs dbt and takes longer.", file=sys.stderr, flush=True)
    while run["state"]["life_cycle_state"] not in _ENDED:
        time.sleep(0.3)
        run = _run_state(client, run_id)
    task = run["tasks"][0]
    output = call(client, "GET", "/api/2.2/jobs/runs/get-output", params={"run_id": task["run_id"]})
    print(output.get("logs") or "", end="", flush=True)
    if link := (output.get("dbt_output") or {}).get("artifacts_link"):
        archive = client.get(httpx.URL(link).path)
        archive.raise_for_status()
        with tarfile.open(fileobj=io.BytesIO(archive.content)) as tar:
            tar.extractall(project, filter="data")
    if task["state"].get("result_state") == "SUCCESS":
        return 0
    print(output.get("error") or task["state"].get("state_message") or "dbt failed", file=sys.stderr)
    return 1


def _run_state(client: httpx.Client, run_id: int) -> Any:
    return call(client, "GET", "/api/2.2/jobs/runs/get", params={"run_id": run_id})
