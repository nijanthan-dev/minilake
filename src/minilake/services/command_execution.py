"""Commands on a cluster (`/api/1.2/contexts` and `/api/1.2/commands`), for `w.command_execution`.

A Python context is a real IPython kernel, the same as the notebooks of the embedded JupyterLab
have: variables stay between commands, and `dbutils` is there. It has no `spark`, because a
cluster of MiniLake has no machine. A job runs Spark. A SQL context runs on the SQL engine.
"""

import asyncio
import contextlib
import logging
import queue
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Query

from minilake import notebook
from minilake.errors import DatabricksError
from minilake.services.accounts.store import new_id

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/1.2", tags=["command_execution"])

# As on Databricks, a context does not survive a restart, so nothing here goes into a snapshot.
_contexts: Dict[str, "_Context"] = {}
_MAX_CONTEXTS = 20
_START_SECONDS = 60
_INTERRUPT_SECONDS = 1
_INTERRUPTS = 10
_ALIVE_SECONDS = 2


class _Context:
    """One context: its language, its kernel and its commands."""

    def __init__(self, cluster_id: str, language: str):
        self.id, self.cluster_id, self.language = new_id(), cluster_id, language
        self.status = "Pending"
        self.manager: Any = None
        self.client: Any = None
        self.commands: Dict[str, Dict[str, Any]] = {}
        # The commands of one context run one after the other.
        self.lock = asyncio.Lock()
        self.stuck = False
        self.tasks: set[asyncio.Task] = set()

    def background(self, work: Any) -> asyncio.Task:
        task = asyncio.create_task(work)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    async def start(self) -> None:
        try:
            if self.language == "python":
                from jupyter_client.manager import AsyncKernelManager

                self.manager = AsyncKernelManager(kernel_name="python3")
                await self.manager.start_kernel(env=notebook.kernel_env())
                self.client = self.manager.client()
                self.client.start_channels()
                await self.client.wait_for_ready(timeout=_START_SECONDS)
            self.status = "Running"
        except Exception as e:
            logger.warning(f"The kernel of context {self.id} did not start: {e}")
            self.status = "Error"

    async def stop(self) -> None:
        for task in list(self.tasks):
            task.cancel()
        if self.client is not None:
            self.client.stop_channels()
        if self.manager is not None:
            with contextlib.suppress(Exception):
                await self.manager.shutdown_kernel(now=True)

    async def interrupt(self, command: Dict[str, Any]) -> None:
        """Interrupt the kernel until the command stops: a kernel that did not start the command yet ignores it."""
        for _ in range(_INTERRUPTS):
            if command["status"] != "Cancelling":
                return
            await self.manager.interrupt_kernel()
            await asyncio.sleep(_INTERRUPT_SECONDS)
        self.stuck = command["status"] == "Cancelling"

    async def run(self, command: Dict[str, Any]) -> None:
        async with self.lock:
            if command["status"] == "Cancelled":
                return
            if self.status != "Running":
                command.update(status="Error", results=_error("The context is not running"))
                return
            command["status"] = "Running"
            run = _run_sql if self.language == "sql" else self._run_python
            try:
                results = await run(command["text"])
            except DatabricksError as e:
                results = _error(e.message)
            except Exception as e:
                results = _error(f"{type(e).__name__}: {e}")
            # A cancelled command keeps that status, also if the kernel still answers.
            if command["status"] == "Cancelling":
                command["status"] = "Cancelled"
            else:
                command.update(status="Finished", results=results)

    async def _run_python(self, code: str) -> Dict[str, Any]:
        text: List[str] = []
        images: List[str] = []
        error: Optional[Dict[str, Any]] = None

        def show(message: Dict[str, Any]) -> None:
            nonlocal error
            content = message["content"]
            if message["msg_type"] == "stream":
                text.append(content["text"])
            elif message["msg_type"] == "error":
                error = _error("\n".join(content["traceback"]), f"{content['ename']}: {content['evalue']}")
            elif message["msg_type"] in ("execute_result", "display_data"):
                if image := content["data"].get("image/png"):
                    images.append(f"data:image/png;base64,{image.strip()}")
                else:
                    text.append(content["data"].get("text/plain", ""))

        # The kernel always says when it is idle again. It can lose its reply, if an interrupt comes before
        # the code starts, so nothing waits for the reply.
        request = self.client.execute(code, allow_stdin=False, stop_on_error=False)
        while True:
            if self.stuck:  # the code ignores every interrupt, so only a new process stops it
                self.stuck = False
                await self.manager.restart_kernel(now=True)
                await self.client.wait_for_ready(timeout=_START_SECONDS)
                return _error("The Python process of the context started again")
            try:
                message = await self.client.get_iopub_msg(timeout=_ALIVE_SECONDS)
            except queue.Empty:
                if await self.manager.is_alive():
                    continue
                self.status = "Error"
                return _error("The Python process of the context stopped")
            if message["parent_header"].get("msg_id") != request:
                continue
            if message["msg_type"] == "status" and message["content"]["execution_state"] == "idle":
                break
            show(message)
        if error:
            return error
        if images:
            return {"resultType": "images", "fileNames": images}
        return {"resultType": "text", "data": "".join(text)}


def _error(cause: str, summary: Optional[str] = None) -> Dict[str, Any]:
    return {"resultType": "error", "cause": cause, "summary": summary or cause}


async def _run_sql(text: str) -> Dict[str, Any]:
    from minilake.services import sql_statements

    columns, rows = await sql_statements._execute_sql_real("", text, None, None)
    schema = [{"name": column, "type": '"string"', "metadata": "{}"} for column in columns]
    return {"resultType": "table", "data": [list(row) for row in rows], "schema": schema, "truncated": False}


def _context(cluster_id: Optional[str], context_id: Optional[str]) -> _Context:
    context = _contexts.get(context_id or "")
    if context is None or context.cluster_id != cluster_id:
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Context '{context_id}' does not exist")
    return context


def _command(context: _Context, command_id: Optional[str]) -> Dict[str, Any]:
    if command_id not in context.commands:
        raise DatabricksError("RESOURCE_DOES_NOT_EXIST", f"Command '{command_id}' does not exist")
    return context.commands[command_id]


@router.post("/contexts/create", summary="Create an execution context on a cluster")
async def create_context(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    from minilake.services import clusters

    cluster = clusters._get_or_404(body.get("clusterId"))
    if cluster["state"] != "RUNNING":
        raise DatabricksError("INVALID_STATE", f"Cluster '{cluster['cluster_id']}' is {cluster['state']}")
    language = body.get("language") or "python"
    if language not in ("python", "sql"):
        message = f"MiniLake runs python and sql commands, not {language}"
        raise DatabricksError("NOT_IMPLEMENTED", message, status_code=501)
    if language == "python" and not notebook.is_available():
        message = "Python commands need the `notebook` extra of MiniLake"
        raise DatabricksError("NOT_IMPLEMENTED", message, status_code=501)
    if len(_contexts) >= _MAX_CONTEXTS:
        message = f"There are {_MAX_CONTEXTS} contexts. Destroy one first"
        raise DatabricksError("RESOURCE_EXHAUSTED", message, status_code=429)
    context = _Context(cluster["cluster_id"], language)
    _contexts[context.id] = context
    context.background(context.start())
    return {"id": context.id}


@router.get("/contexts/status", summary="Get the status of an execution context")
async def context_status(
    cluster_id: str = Query(alias="clusterId"), context_id: str = Query(alias="contextId")
) -> dict:
    context = _context(cluster_id, context_id)
    return {"id": context.id, "status": context.status}


@router.post("/contexts/destroy", summary="Stop an execution context")
async def destroy_context(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    context = _context(body.get("clusterId"), body.get("contextId"))
    del _contexts[context.id]
    await context.stop()
    return {"id": context.id}


@router.post("/commands/execute", summary="Run a command in an execution context")
async def execute(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    context = _context(body.get("clusterId"), body.get("contextId"))
    language = body.get("language") or context.language
    if language != context.language:
        raise DatabricksError("INVALID_PARAMETER_VALUE", f"This is a {context.language} context, not {language}")
    if context.status != "Running":
        raise DatabricksError("INVALID_STATE", f"The context is {context.status}. Wait until it is Running")
    command = {"id": new_id(), "status": "Queued", "text": body.get("command") or "", "results": None}
    context.commands[command["id"]] = command
    context.background(context.run(command))
    return {"id": command["id"]}


@router.get("/commands/status", summary="Get the status and the result of a command")
async def command_status(
    cluster_id: str = Query(alias="clusterId"),
    context_id: str = Query(alias="contextId"),
    command_id: str = Query(alias="commandId"),
) -> Dict[str, Any]:
    command = _command(_context(cluster_id, context_id), command_id)
    return {"id": command["id"], "status": command["status"], "results": command["results"]}


@router.post("/commands/cancel", summary="Cancel a command")
async def cancel(body: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    context = _context(body.get("clusterId"), body.get("contextId"))
    command = _command(context, body.get("commandId"))
    if command["status"] == "Queued":
        command["status"] = "Cancelled"
    elif command["status"] == "Running":
        command["status"] = "Cancelling"
        if context.manager is not None:
            context.background(context.interrupt(command))
    return {"id": command["id"]}


async def close_contexts(cluster_id: Optional[str] = None) -> None:
    """Stop the contexts of a cluster that stops, or every context."""
    for context in [c for c in _contexts.values() if cluster_id in (None, c.cluster_id)]:
        _contexts.pop(context.id, None)
        await context.stop()


def get_state() -> Dict[str, Any]:
    return {}


def restore_state(data: Dict[str, Any]) -> None:
    """There is nothing to restore."""


async def reset() -> None:
    await close_contexts()
