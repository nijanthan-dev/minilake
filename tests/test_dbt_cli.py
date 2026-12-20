"""`minilake dbt`: what it does before dbt starts. `tests/serverless/test_dbt_live.py` runs the real dbt."""

import pytest

from minilake import dbt_cli


@pytest.fixture
def project(tmp_path):
    (tmp_path / "dbt_project.yml").write_text("name: shop\nprofile: shop\n")
    (tmp_path / "models" / "a b").mkdir(parents=True)
    (tmp_path / "models" / "a b" / "größe.sql").write_text("select 1 as id")
    for folder in ("target", "logs", ".git"):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / "old").write_text("x")
    return tmp_path


@pytest.mark.error
@pytest.mark.parametrize(
    ("words", "message"),
    [
        ([], "Name a dbt command"),
        (["docs", "serve"], "docs generate --static"),
        (["run"], "Use --catalog"),
    ],
)
def test_a_wrong_command(project, capsys, words, message):
    assert dbt_cli.main(["--project", str(project), *words]) == 2
    assert message in capsys.readouterr().err


@pytest.mark.error
def test_no_project_and_no_server(project, tmp_path, capsys):
    assert dbt_cli.main(["--project", str(tmp_path / "models"), "run"]) == 2
    assert "There is no dbt_project.yml" in capsys.readouterr().err
    words = ["--url", "http://127.0.0.1:9", "--project", str(project), "--catalog", "demo", "run"]
    assert dbt_cli.main(words) == 1
    assert "Cannot reach MiniLake" in capsys.readouterr().err


@pytest.mark.workflow
def test_the_packages_of_the_project_come_first(project):
    def commands(*words):
        args = type("Args", (), {"project": project, "command": list(words)})
        return dbt_cli._commands(args)

    assert commands("run", "--vars", "{a: 1}") == ["dbt run --vars '{a: 1}'"]
    (project / "packages.yml").write_text("packages: []")
    assert commands("run") == ["dbt deps", "dbt run"]
    assert commands("deps") == ["dbt deps"]
    (project / "dbt_packages").mkdir()
    assert commands("run") == ["dbt run"]


@pytest.mark.workflow
def test_the_project_goes_to_the_workspace_and_away_again(minilake_server, workspace_client, project, monkeypatch):
    seen = {}

    def look(client, run_id, _):
        folder = workspace_client.jobs.get_run(run_id).tasks[0].dbt_task.project_directory
        seen["folder"] = folder
        seen["files"] = {o.path.removeprefix(folder) for o in workspace_client.workspace.list(folder, recursive=True)}
        return 0

    monkeypatch.setattr(dbt_cli, "_result", look)
    assert dbt_cli.main(["--url", minilake_server, "--project", str(project), "--catalog", "demo", "run"]) == 0
    assert seen["files"] == {"/dbt_project.yml", "/models/a b/größe.sql"}
    found = [o.path for o in workspace_client.workspace.list("/Workspace/Shared/.minilake-dbt")]
    assert seen["folder"] not in found
