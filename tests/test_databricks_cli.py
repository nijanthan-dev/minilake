"""The official `databricks` CLI against MiniLake, bundles included.

Skipped when the CLI is not installed. It gets its own empty config file, so it cannot read a
profile of the user, and the address of the test server.
"""

import json
import os
import shutil
import subprocess
import uuid

import pytest

CLI = shutil.which("databricks")
pytestmark = pytest.mark.skipif(not CLI, reason="the databricks CLI is not installed")


@pytest.fixture
def cli(minilake_server, tmp_path):
    (tmp_path / "empty.cfg").touch()
    env = {key: value for key, value in os.environ.items() if not key.startswith(("DATABRICKS_", "BUNDLE_"))}
    env |= {
        "DATABRICKS_HOST": minilake_server,
        "DATABRICKS_TOKEN": "test-token",
        "DATABRICKS_CONFIG_FILE": str(tmp_path / "empty.cfg"),
        # Deploy without a download of Terraform.
        "DATABRICKS_BUNDLE_ENGINE": "direct",
    }

    def run(*args, cwd=tmp_path):
        done = subprocess.run([CLI, *args], capture_output=True, text=True, env=env, cwd=cwd, timeout=300)
        assert done.returncode == 0, f"databricks {' '.join(args)}\n{done.stdout}\n{done.stderr}"
        return done.stdout

    return run


@pytest.mark.workflow
def test_cluster(cli):
    cli("clusters", "create", "15.4.x-scala2.12", "--cluster-name", "c", "--num-workers", "1")
    cluster = json.loads(cli("clusters", "list", "-o", "json"))[0]
    assert (cluster["cluster_name"], cluster["state"]) == ("c", "RUNNING")
    cli("clusters", "delete", cluster["cluster_id"])
    assert json.loads(cli("clusters", "get", cluster["cluster_id"], "-o", "json"))["state"] == "TERMINATED"
    cli("clusters", "start", cluster["cluster_id"])


@pytest.mark.workflow
def test_unity_catalog_and_files(cli, tmp_path):
    role = {"name": "cli_cred", "aws_iam_role": {"role_arn": "arn:aws:iam::123456789012:role/data"}}
    cli("storage-credentials", "create", "--json", json.dumps(role))
    cli("external-locations", "create", "cli-raw", "s3://bucket/raw", "cli_cred")
    assert [x["name"] for x in json.loads(cli("external-locations", "list", "-o", "json"))] == ["cli-raw"]
    cli("external-locations", "delete", "cli-raw")
    cli("storage-credentials", "delete", "cli_cred")

    catalog = f"cli_{uuid.uuid4().hex[:8]}"
    cli("catalogs", "create", catalog)
    cli("schemas", "create", "s", catalog)
    cli("volumes", "create", catalog, "s", "v", "MANAGED")
    (tmp_path / "f.txt").write_text("hello")
    for folder in (f"dbfs:/Volumes/{catalog}/s/v", "dbfs:/tmp"):
        cli("fs", "cp", "f.txt", f"{folder}/f.txt", "--overwrite")
        assert cli("fs", "cat", f"{folder}/f.txt").strip() == "hello"


@pytest.mark.workflow
def test_bundle_with_a_location_deploys_and_changes_nothing_the_second_time(cli, tmp_path):
    bundle = tmp_path / "bundle"
    (bundle / "src").mkdir(parents=True)
    (bundle / "src/main.py").write_text("print('hello from the bundle')\n")
    (bundle / "databricks.yml").write_text("""
bundle: {name: demo}
resources:
  external_locations:
    raw: {name: bundle-raw, url: "s3://bucket/bundle", credential_name: bundle_cred}
  jobs:
    demo:
      name: demo
      tasks:
        - task_key: main
          environment_key: default
          spark_python_task: {python_file: ./src/main.py}
      environments:
        - {environment_key: default, spec: {environment_version: "6"}}
targets:
  dev: {default: true}
""")
    role = {"name": "bundle_cred", "aws_iam_role": {"role_arn": "arn:aws:iam::123456789012:role/data"}}
    cli("storage-credentials", "create", "--json", json.dumps(role))
    cli("bundle", "validate", "--strict", cwd=bundle)
    cli("bundle", "deploy", cwd=bundle)
    plan = cli("bundle", "plan", cwd=bundle)
    assert "0 to add, 0 to change, 0 to delete" in plan
    resources = json.loads(cli("bundle", "summary", "-o", "json", cwd=bundle))["resources"]
    assert resources["jobs"]["demo"]["id"] and resources["external_locations"]["raw"]["url"] == "s3://bucket/bundle"
    if os.getenv("MINILAKE_TEST_SERVERLESS") == "6":
        assert "hello from the bundle" in cli("bundle", "run", "demo", cwd=bundle)
    cli("bundle", "destroy", "--auto-approve", cwd=bundle)
    assert json.loads(cli("external-locations", "list", "-o", "json")) == []


@pytest.mark.workflow
def test_sql_query(cli):
    cli("warehouses", "create", "--name", "cli_wh", "--cluster-size", "Small", "--no-wait")
    answer = json.loads(cli("experimental", "aitools", "tools", "query", "SELECT 41 + 1 AS n", "-o", "json"))
    assert answer == [{"n": "42"}]
