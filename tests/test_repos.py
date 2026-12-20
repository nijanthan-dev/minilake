"""Git folders: the Repos API with a real Git server on this machine."""

from datetime import timedelta

import pytest
from databricks.sdk.errors import BadRequest, DatabricksError, NotFound, PermissionDenied, ResourceAlreadyExists
from databricks.sdk.service import jobs
from databricks.sdk.service.workspace import ImportFormat, Language, ObjectType, SparseCheckout
from git_server import git_server

FILES = {"README.md": "one", "src/job.py": "print(1)\n", "src/deep/x.txt": "x", "docs/a.md": "a"}


@pytest.fixture
def git():
    with git_server() as server:
        server.first = server.commit(FILES)
        yield server


@pytest.fixture
def repo(workspace_client, git):
    """A Git folder of that repository. It is gone after the test."""
    info = workspace_client.repos.create(url=git.url, provider="github")
    yield info
    if workspace_client.repos.list():
        for left in workspace_client.repos.list():
            workspace_client.repos.delete(left.id)


def read(w, path):
    return w.workspace.download(path).read().decode()


@pytest.mark.crud
def test_create_get_list_and_delete(workspace_client, git, repo):
    w = workspace_client
    assert (repo.branch, repo.head_commit_id, repo.provider, repo.url) == ("main", git.first, "gitHub", git.url)
    assert repo.path.startswith("/Repos/") and repo.path.endswith("/project")
    assert read(w, f"{repo.path}/src/deep/x.txt") == "x"
    assert w.repos.get(repo.id).head_commit_id == git.first
    assert [r.id for r in w.repos.list()] == [repo.id]
    assert list(w.repos.list(path_prefix="/Repos/nobody")) == []
    status = w.workspace.get_status(repo.path)
    assert (status.object_type, status.object_id) == (ObjectType.REPO, repo.id)
    w.repos.delete(repo.id)
    with pytest.raises(NotFound):
        w.repos.get(repo.id)
    with pytest.raises(NotFound):
        w.workspace.get_status(repo.path)


@pytest.mark.workflow
def test_the_first_line_of_a_file_makes_it_a_notebook(workspace_client, git):
    w = workspace_client
    files = {"nb.py": "# Databricks notebook source\nprint(1)", "q.sql": "-- Databricks notebook source\nSELECT 1"}
    git.commit({**files, "lib.py": "x = 1"})
    folder = w.repos.create(git.url, "gitHub").path
    found = {o.path.removeprefix(f"{folder}/"): o for o in w.workspace.list(folder)}
    assert (found["nb.py"].object_type, found["nb.py"].language) == (ObjectType.NOTEBOOK, Language.PYTHON)
    assert (found["q.sql"].object_type, found["q.sql"].language) == (ObjectType.NOTEBOOK, Language.SQL)
    assert (found["lib.py"].object_type, found["lib.py"].language) == (ObjectType.FILE, None)
    ids = {o.object_id for o in found.values()}
    assert None not in ids and len(ids) == len(found)
    assert w.workspace.get_status(f"{folder}/nb.py").object_id == found["nb.py"].object_id


@pytest.mark.workflow
def test_update_follows_a_branch_and_a_tag(workspace_client, git, repo):
    w = workspace_client
    second = git.commit({"README.md": "two", "new.txt": "n"})
    git.commit({"README.md": "dev"}, "refs/heads/dev")
    git.commit({"README.md": "tagged"}, "refs/tags/v1")
    w.repos.update(repo.id, branch="main")
    assert w.repos.get(repo.id).head_commit_id == second
    assert read(w, f"{repo.path}/README.md") == "two"
    assert [o.path for o in w.workspace.list(repo.path)] == [f"{repo.path}/README.md", f"{repo.path}/new.txt"]
    w.repos.update(repo.id, branch="dev")
    assert (w.repos.get(repo.id).branch, read(w, f"{repo.path}/README.md")) == ("dev", "dev")
    w.repos.update(repo.id, tag="v1")
    assert (w.repos.get(repo.id).branch, read(w, f"{repo.path}/README.md")) == (None, "tagged")


@pytest.mark.workflow
def test_update_keeps_the_changes_of_the_user(workspace_client, git, repo):
    w = workspace_client
    w.workspace.upload(f"{repo.path}/docs/a.md", b"mine", format=ImportFormat.RAW, overwrite=True)
    w.workspace.upload(f"{repo.path}/notes.txt", b"notes", format=ImportFormat.RAW)
    git.commit({**FILES, "README.md": "two"})
    w.repos.update(repo.id, branch="main")
    assert [read(w, f"{repo.path}/{name}") for name in ("README.md", "docs/a.md", "notes.txt")] == [
        "two",
        "mine",
        "notes",
    ]
    before = w.repos.get(repo.id).head_commit_id
    git.commit({**FILES, "docs/a.md": "theirs", "notes.txt": "theirs"})
    with pytest.raises(BadRequest, match="docs/a.md, notes.txt"):
        w.repos.update(repo.id, branch="main")
    assert w.repos.get(repo.id).head_commit_id == before
    assert read(w, f"{repo.path}/docs/a.md") == "mine"
    w.repos.update(repo.id, branch="main", dangerously_force_discard_all=True)
    assert read(w, f"{repo.path}/docs/a.md") == read(w, f"{repo.path}/notes.txt") == "theirs"


@pytest.mark.workflow
def test_sparse_checkout_has_the_files_of_its_folders(workspace_client, git):
    w = workspace_client
    info = w.repos.create(git.url, "gitHub", path="/Repos/me/sparse", sparse_checkout=SparseCheckout(patterns=["src"]))
    try:
        assert info.sparse_checkout.patterns == ["src"]
        found = {o.path for o in w.workspace.list(info.path, recursive=True)}
        assert found == {f"{info.path}/{name}" for name in ("README.md", "src/deep/x.txt", "src/job.py")}
    finally:
        w.repos.delete(info.id)


@pytest.mark.workflow
def test_a_private_repository_needs_the_saved_token(workspace_client, git):
    w = workspace_client
    git.password = "synthetic-token"
    with pytest.raises(PermissionDenied, match="git-credentials"):
        w.repos.create(git.url, "gitLab")
    saved = w.git_credentials.create("gitLab", git_username="me", personal_access_token="synthetic-token")
    try:
        info = w.repos.create(git.url, "gitLab")
        assert info.head_commit_id == git.first
        w.repos.delete(info.id)
    finally:
        w.git_credentials.delete(saved.credential_id)


@pytest.mark.workflow
def test_a_link_cannot_leave_the_folder(workspace_client, git):
    w = workspace_client
    git.commit(FILES, links={"inside": "README.md", "outside": "../../../../etc/hosts", "absolute": "/etc/hosts"})
    info = w.repos.create(git.url, "gitHub")
    try:
        assert read(w, f"{info.path}/inside") == "one"
        assert read(w, f"{info.path}/outside") == "../../../../etc/hosts"
        assert read(w, f"{info.path}/absolute") == "/etc/hosts"
    finally:
        w.repos.delete(info.id)


@pytest.mark.error
@pytest.mark.parametrize(
    "url, provider, message",
    [
        ("git@github.com:a/b.git", "gitHub", "https://"),
        ("file:///etc", "gitHub", "https://"),
        ("https://me:secret@github.com/a/b", "gitHub", "git-credentials"),
        ("https://git.example.com/a/b", "other", "provider is one of"),
        ("https://git.example.com/a/b", "", "provider is required"),
    ],
)
def test_create_refuses_a_bad_address(workspace_client, url, provider, message):
    with pytest.raises(BadRequest, match=message) as error:
        workspace_client.repos.create(url, provider)
    assert "secret" not in str(error.value)


@pytest.mark.error
def test_errors_of_create_and_update(workspace_client, git, repo):
    w = workspace_client
    with pytest.raises(ResourceAlreadyExists):
        w.repos.create(git.url, "gitHub", path=repo.path)
    with pytest.raises(BadRequest, match="for example"):
        w.repos.create(git.url, "gitHub", path="/top")
    with pytest.raises(NotFound, match="no Git repository"):
        w.repos.create(git.url.replace("project", "other"), "gitHub", path="/Repos/me/other")
    with pytest.raises(NotFound, match="no branch 'nope'"):
        w.repos.update(repo.id, branch="nope")
    for body in ({}, {"branch": "main", "tag": "v1"}):
        with pytest.raises(BadRequest):
            w.repos.update(repo.id, **body)
    with pytest.raises(DatabricksError):
        w.repos.update(999999, branch="main")
    # The folder of a clone that failed is not there.
    with pytest.raises(NotFound):
        w.workspace.get_status("/Repos/me/other")


@pytest.mark.workflow
def test_a_folder_that_the_workspace_api_deletes_is_gone_here_too(workspace_client, repo):
    workspace_client.workspace.delete(repo.path, recursive=True)
    with pytest.raises(NotFound):
        workspace_client.repos.get(repo.id)


# Jobs with a git_source


def wait(w, run_id):
    return w.jobs.wait_get_run_job_terminated_or_skipped(run_id, timeout=timedelta(seconds=90))


def sql_task(warehouse_id="none", path="sql/check.sql", source=None):
    file = jobs.SqlTaskFile(path=path, source=source)
    return jobs.Task(task_key="check", sql_task=jobs.SqlTask(warehouse_id=warehouse_id, file=file))


@pytest.mark.workflow
@pytest.mark.parametrize("ref", [{"git_branch": "main"}, {"git_tag": "v1"}, {"git_commit": ""}, {}])
def test_a_job_runs_the_files_of_the_repository(workspace_client, git, ref):
    w = workspace_client
    commit = git.commit({"sql/check.sql": "SELECT 41 + 1 AS n"})
    git.commit({"sql/check.sql": "SELECT 41 + 1 AS n"}, "refs/tags/v1")
    ref = {"git_commit": commit} if "git_commit" in ref else ref
    source = jobs.GitSource(git_url=git.url, git_provider=jobs.GitProvider.GIT_HUB, **ref)
    warehouse = w.warehouses.create(name="git").id
    job = w.jobs.create(name="git", git_source=source, tasks=[sql_task(warehouse)])
    try:
        run = wait(w, w.jobs.run_now(job.job_id).run_id)
        assert run.state.result_state == jobs.RunResultState.SUCCESS
        assert len(run.git_source.git_snapshot.used_commit) == 40
        assert "42" in w.jobs.get_run_output(run.tasks[0].run_id).logs
        git.commit({"sql/check.sql": "SELECT 'new' AS n"})
        run = wait(w, w.jobs.run_now(job.job_id).run_id)
        newest = "new" in w.jobs.get_run_output(run.tasks[0].run_id).logs
        assert newest == (ref in ({}, {"git_branch": "main"}))
    finally:
        w.jobs.delete(job.job_id)
        w.warehouses.delete(warehouse)


@pytest.mark.error
def test_errors_of_a_git_source(workspace_client, git):
    w = workspace_client
    source = jobs.GitSource(git_url=git.url, git_provider=jobs.GitProvider.GIT_HUB, git_branch="nope")
    run = wait(w, w.jobs.submit(tasks=[submit_task()], git_source=source).run_id)
    assert run.state.result_state == jobs.RunResultState.FAILED
    assert "no branch 'nope'" in run.state.state_message
    with pytest.raises(BadRequest, match="no git_source"):
        w.jobs.create(name="x", tasks=[sql_task(source=jobs.Source.GIT)])
    with pytest.raises(BadRequest, match="must be a path in the Git repository"):
        w.jobs.create(name="x", git_source=source, tasks=[sql_task(path="../../secret.sql")])


def submit_task():
    return jobs.SubmitTask(task_key="check", sql_task=sql_task().sql_task)
