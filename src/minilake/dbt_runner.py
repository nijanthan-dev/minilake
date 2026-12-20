"""Run the commands of a dbt task in a container, with the real dbt. `launchers/dbt_task.py` is the part in there."""

import asyncio
import json
import shlex
import shutil
import tarfile
from pathlib import Path
from typing import Any, Dict, List, Optional

from minilake import docker_executor, launchers, serverless
from minilake.config import settings

MAX_COMMANDS = 10
_DIRNAME = "dbt"


def task_error(dbt: Dict[str, Any], has_git_source: bool) -> Optional[str]:
    """Why a job cannot have this dbt_task, or None."""
    commands = dbt.get("commands")
    if not commands or not isinstance(commands, list):
        return "dbt_task.commands is required."
    if len(commands) > MAX_COMMANDS:
        return f"dbt_task.commands can have at most {MAX_COMMANDS} commands."
    for command in commands:
        try:
            words = shlex.split(command)
        except ValueError as e:
            return f"the dbt command '{command}' is not correct: {e}."
        if words[:1] != ["dbt"]:
            return f"the dbt command '{command}' must start with 'dbt'."
    if not dbt.get("project_directory") and not has_git_source:
        return "dbt_task.project_directory is required."
    if dbt.get("catalog") and not dbt.get("warehouse_id"):
        return "dbt_task.catalog needs a warehouse_id."
    if dbt.get("profiles_directory") and dbt.get("warehouse_id"):
        return "dbt_task can have a profiles_directory or a warehouse_id, not both."
    return None


def artifacts(task_run_id: int) -> Path:
    """The archive with what dbt wrote to its `target` folder."""
    return settings.data_dir / _DIRNAME / f"{task_run_id}.tar.gz"


def forget(task_run_ids: List[int]) -> None:
    for task_run_id in task_run_ids:
        artifacts(task_run_id).unlink(missing_ok=True)


def forget_all() -> None:
    shutil.rmtree(settings.data_dir / _DIRNAME, ignore_errors=True)


async def run(
    environment: serverless.Environment,
    project: Path,
    plan: Dict[str, Any],
    task_run_id: int,
    timeout_seconds: Optional[int],
    handle: Optional[docker_executor.StopHandle],
) -> docker_executor.ExecutionResult:
    """Run the commands on a copy of the project, because dbt writes files into its project."""
    folder = settings.data_dir / _DIRNAME / str(task_run_id)
    try:
        await asyncio.to_thread(_prepare, folder, project, plan)
        command = ["script", str(folder / launchers.DBT.name), str(folder)]
        result = await serverless.run_task(environment, command, timeout_seconds, None, handle)
        await asyncio.to_thread(_keep_artifacts, folder, artifacts(task_run_id))
        return result
    finally:
        await asyncio.to_thread(shutil.rmtree, folder, ignore_errors=True)


def _prepare(folder: Path, project: Path, plan: Dict[str, Any]) -> None:
    docker_executor.ensure_writable_dir(folder)
    copy = folder / "project"
    shutil.copytree(project, copy, ignore=shutil.ignore_patterns(".git", "target", "logs"))
    for path in (copy, *(path for path in copy.rglob("*") if path.is_dir())):
        docker_executor.ensure_writable_dir(path)
    (folder / "run.json").write_text(json.dumps({**plan, "project": str(copy)}), encoding="utf-8")
    shutil.copyfile(launchers.DBT, folder / launchers.DBT.name)


def _keep_artifacts(folder: Path, archive: Path) -> None:
    target = folder / "project" / "target"
    if target.is_dir():
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(target, "target")
