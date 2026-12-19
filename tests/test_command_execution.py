"""Commands on a cluster, through the real SDK. The Python commands run in a real kernel."""

import datetime

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound, NotImplemented
from databricks.sdk.service.compute import CommandStatus, Language, ResultType

VERSION = "13.3.x-scala2.12"


@pytest.fixture
def cluster_id(workspace_client: WorkspaceClient) -> str:
    return workspace_client.clusters.create_and_wait(VERSION, num_workers=0).cluster_id


def run(client: WorkspaceClient, cluster_id: str, context_id: str, command: str, language=Language.PYTHON):
    return client.command_execution.execute_and_wait(
        cluster_id=cluster_id, context_id=context_id, language=language, command=command
    )


@pytest.mark.workflow
def test_python_context_keeps_its_variables(workspace_client: WorkspaceClient, cluster_id: str):
    api = workspace_client.command_execution
    context_id = api.create_and_wait(cluster_id=cluster_id, language=Language.PYTHON).id
    assert run(workspace_client, cluster_id, context_id, "x = 20; print('set')").results.data == "set\n"
    answer = run(workspace_client, cluster_id, context_id, "x + 1")
    assert (answer.status, answer.results.result_type, answer.results.data) == (
        CommandStatus.FINISHED,
        ResultType.TEXT,
        "21",
    )
    failed = run(workspace_client, cluster_id, context_id, "1 / 0").results
    assert failed.result_type == ResultType.ERROR and "ZeroDivisionError" in failed.summary
    assert run(workspace_client, cluster_id, context_id, "dbutils.widgets is not None").results.data == "True"

    slow = api.execute(cluster_id=cluster_id, context_id=context_id, language=Language.PYTHON, command="while True: 1")
    cancelled = api.cancel_and_wait(cluster_id=cluster_id, context_id=context_id, command_id=slow.response.id)
    assert cancelled.status == CommandStatus.CANCELLED
    assert run(workspace_client, cluster_id, context_id, "x").results.data == "20"

    api.destroy(cluster_id, context_id)
    with pytest.raises(NotFound):
        api.context_status(cluster_id, context_id)


@pytest.mark.workflow
def test_cancel_stops_a_command_that_ignores_the_first_interrupt(workspace_client: WorkspaceClient, cluster_id: str):
    """A kernel also ignores an interrupt that comes before the command starts."""
    api = workspace_client.command_execution
    context_id = api.create_and_wait(cluster_id=cluster_id, language=Language.PYTHON).id
    code = "import time\ntry:\n    time.sleep(600)\nexcept KeyboardInterrupt:\n    time.sleep(600)"
    slow = api.execute(cluster_id=cluster_id, context_id=context_id, language=Language.PYTHON, command=code)
    cancelled = api.cancel_and_wait(
        cluster_id=cluster_id,
        context_id=context_id,
        command_id=slow.response.id,
        timeout=datetime.timedelta(seconds=30),
    )
    assert cancelled.status == CommandStatus.CANCELLED
    assert run(workspace_client, cluster_id, context_id, "1 + 1").results.data == "2"
    api.destroy(cluster_id, context_id)


@pytest.mark.workflow
def test_cancel_at_once_never_hangs(workspace_client: WorkspaceClient, cluster_id: str):
    """The interrupt can come at any moment of the start of a command."""
    api = workspace_client.command_execution
    context_id = api.create_and_wait(cluster_id=cluster_id, language=Language.PYTHON).id
    for _ in range(10):
        slow = api.execute(
            cluster_id=cluster_id,
            context_id=context_id,
            language=Language.PYTHON,
            command="import time; time.sleep(60)",
        )
        cancelled = api.cancel_and_wait(
            cluster_id=cluster_id,
            context_id=context_id,
            command_id=slow.response.id,
            timeout=datetime.timedelta(seconds=30),
        )
        assert cancelled.status == CommandStatus.CANCELLED
    assert run(workspace_client, cluster_id, context_id, "1 + 1").results.data == "2"
    api.destroy(cluster_id, context_id)


@pytest.mark.workflow
def test_an_interrupt_before_the_code_starts(workspace_client: WorkspaceClient, cluster_id: str):
    """The kernel then says that it is idle, but it never sends a reply."""
    context_id = workspace_client.command_execution.create_and_wait(cluster_id=cluster_id, language=Language.PYTHON).id
    code = """kernel = get_ipython().kernel
execute = kernel.do_execute
async def interrupted(*args, **kwargs):
    kernel.do_execute = execute
    raise KeyboardInterrupt
kernel.do_execute = interrupted"""
    run(workspace_client, cluster_id, context_id, code)
    assert run(workspace_client, cluster_id, context_id, "1 + 1").status == CommandStatus.FINISHED
    assert run(workspace_client, cluster_id, context_id, "1 + 1").results.data == "2"


@pytest.mark.workflow
def test_cancel_stops_code_that_ignores_every_interrupt(workspace_client: WorkspaceClient, cluster_id: str):
    api = workspace_client.command_execution
    context_id = api.create_and_wait(cluster_id=cluster_id, language=Language.PYTHON).id
    code = "import signal, time\nsignal.signal(signal.SIGINT, signal.SIG_IGN)\ntime.sleep(600)"
    slow = api.execute(cluster_id=cluster_id, context_id=context_id, language=Language.PYTHON, command=code)
    cancelled = api.cancel_and_wait(
        cluster_id=cluster_id,
        context_id=context_id,
        command_id=slow.response.id,
        timeout=datetime.timedelta(seconds=60),
    )
    assert cancelled.status == CommandStatus.CANCELLED
    assert run(workspace_client, cluster_id, context_id, "1 + 1").results.data == "2"


@pytest.mark.error
def test_a_command_that_stops_its_process(workspace_client: WorkspaceClient, cluster_id: str):
    context_id = workspace_client.command_execution.create_and_wait(cluster_id=cluster_id, language=Language.PYTHON).id
    results = run(workspace_client, cluster_id, context_id, "import os; os._exit(1)").results
    assert results.result_type == ResultType.ERROR and "stopped" in results.cause
    assert workspace_client.command_execution.context_status(cluster_id, context_id).status.value == "Error"


@pytest.mark.workflow
def test_sql_context(workspace_client: WorkspaceClient, cluster_id: str):
    context_id = workspace_client.command_execution.create_and_wait(cluster_id=cluster_id, language=Language.SQL).id
    results = run(workspace_client, cluster_id, context_id, "SELECT 1 AS a, 'b' AS b", Language.SQL).results
    assert results.result_type == ResultType.TABLE and results.data == [[1, "b"]]
    assert [column["name"] for column in results.schema] == ["a", "b"]
    assert (
        run(workspace_client, cluster_id, context_id, "SELEC 1", Language.SQL).results.result_type == ResultType.ERROR
    )


@pytest.mark.error
def test_context_errors(workspace_client: WorkspaceClient, cluster_id: str):
    api = workspace_client.command_execution
    with pytest.raises(NotImplemented):
        api.create(cluster_id=cluster_id, language=Language.SCALA)
    context_id = api.create_and_wait(cluster_id=cluster_id, language=Language.SQL).id
    with pytest.raises(BadRequest, match="sql context"):
        api.execute(cluster_id=cluster_id, context_id=context_id, language=Language.PYTHON, command="1")
    workspace_client.clusters.delete(cluster_id)
    with pytest.raises(NotFound):
        api.context_status(cluster_id, context_id)
    with pytest.raises(BadRequest):
        api.create(cluster_id=cluster_id, language=Language.SQL)
