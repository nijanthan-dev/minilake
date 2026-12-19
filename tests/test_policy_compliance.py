"""Policy families and policy compliance, through the real SDK."""

import json

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound
from databricks.sdk.service import compute, jobs

VERSION = "13.3.x-scala2.12"
RULES = {
    "autotermination_minutes": {"type": "range", "maxValue": 60, "defaultValue": 30},
    "custom_tags.team": {"type": "fixed", "value": "data"},
    "spark_conf.spark.sql.shuffle.partitions": {"type": "fixed", "value": "8"},
    "node_type_id": {"type": "allowlist", "values": ["small", "medium"], "defaultValue": "small"},
    "docker_image.url": {"type": "forbidden"},
}


@pytest.fixture
def policy_id(workspace_client: WorkspaceClient) -> str:
    return workspace_client.cluster_policies.create(name="rules", definition=json.dumps(RULES)).policy_id


@pytest.mark.workflow
def test_enforce_a_policy_on_a_cluster(workspace_client: WorkspaceClient, policy_id: str):
    api = workspace_client.policy_compliance_for_clusters
    cluster_id = workspace_client.clusters.create_and_wait(
        VERSION, num_workers=0, node_type_id="huge", autotermination_minutes=600, policy_id=policy_id
    ).cluster_id
    found = api.get_compliance(cluster_id)
    assert not found.is_compliant and set(found.violations) == set(RULES) - {"docker_image.url"}
    planned = api.enforce_compliance(cluster_id, validate_only=True)
    assert planned.has_changes and not api.get_compliance(cluster_id).is_compliant
    changes = {c.field: (c.previous_value, c.new_value) for c in api.enforce_compliance(cluster_id).changes}
    assert changes["node_type_id"] == ("huge", "small") and changes["autotermination_minutes"] == ("600", "30")
    cluster = workspace_client.clusters.get(cluster_id)
    assert cluster.spark_conf == {"spark.sql.shuffle.partitions": "8"} and cluster.custom_tags == {"team": "data"}
    assert [c.is_compliant for c in api.list_compliance(policy_id)] == [True]
    assert not api.get_compliance(cluster_id).violations


@pytest.mark.workflow
def test_policy_defaults_fill_a_new_cluster(workspace_client: WorkspaceClient, policy_id: str):
    made = workspace_client.clusters.create(
        VERSION, num_workers=0, policy_id=policy_id, apply_policy_default_values=True
    ).response.cluster_id
    cluster = workspace_client.clusters.get(made)
    assert (cluster.node_type_id, cluster.autotermination_minutes) == ("small", 30)
    assert workspace_client.policy_compliance_for_clusters.get_compliance(made).is_compliant


@pytest.mark.workflow
def test_enforce_a_policy_on_a_job(workspace_client: WorkspaceClient, policy_id: str):
    api = workspace_client.policy_compliance_for_jobs
    spec = compute.ClusterSpec(spark_version=VERSION, num_workers=0, node_type_id="huge", policy_id=policy_id)
    job_id = workspace_client.jobs.create(
        name="j",
        job_clusters=[jobs.JobCluster(job_cluster_key="main", new_cluster=spec)],
        tasks=[
            jobs.Task(
                task_key="t",
                job_cluster_key="main",
                notebook_task=jobs.NotebookTask(notebook_path="/Shared/n"),
            )
        ],
    ).job_id
    assert "main.node_type_id" in api.get_compliance(job_id).violations
    assert [(j.job_id, j.is_compliant) for j in api.list_compliance(policy_id)] == [(job_id, False)]
    answer = api.enforce_compliance(job_id)
    assert answer.settings.job_clusters[0].new_cluster.node_type_id == "small"
    assert api.get_compliance(job_id).is_compliant


@pytest.mark.error
def test_compliance_errors(workspace_client: WorkspaceClient):
    api = workspace_client.policy_compliance_for_clusters
    cluster_id = workspace_client.clusters.create(VERSION, num_workers=0).response.cluster_id
    with pytest.raises(BadRequest, match="no policy"):
        api.get_compliance(cluster_id)
    with pytest.raises(NotFound):
        api.cancel_pending_cluster_enforcement(cluster_id)
    api.cancel_pending_cluster_enforcement(cluster_id, allow_missing=True)
    with pytest.raises(NotFound):
        list(api.list_compliance("no-such-policy"))


@pytest.mark.crud
def test_policy_families(workspace_client: WorkspaceClient):
    families = {f.policy_family_id: f for f in workspace_client.policy_families.list()}
    assert {"personal-vm", "job-cluster"} <= set(families)
    assert json.loads(workspace_client.policy_families.get("personal-vm").definition)["num_workers"]["value"] == 0
    with pytest.raises(NotFound):
        workspace_client.policy_families.get("no-such-family")
