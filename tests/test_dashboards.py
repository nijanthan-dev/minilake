"""AI/BI dashboards, and the job tasks that refresh a dashboard, through the real SDK."""

import json

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound, ResourceAlreadyExists, ResourceConflict
from databricks.sdk.service import dashboards as d
from databricks.sdk.service import jobs


def content(*queries: str) -> str:
    datasets = [{"name": f"d{n}", "displayName": f"set {n}", "queryLines": [q]} for n, q in enumerate(queries)]
    return json.dumps({"datasets": datasets, "pages": []})


@pytest.fixture
def warehouse_id(workspace_client: WorkspaceClient) -> str:
    return workspace_client.warehouses.create(name="dash", cluster_size="Small").id


@pytest.fixture
def dashboard(workspace_client: WorkspaceClient, warehouse_id: str) -> d.Dashboard:
    return workspace_client.lakeview.create(
        d.Dashboard(
            display_name="Sales",
            parent_path="/Shared/boards",
            warehouse_id=warehouse_id,
            serialized_dashboard=content("SELECT 1 AS a"),
        )
    )


@pytest.mark.workflow
def test_dashboard_is_a_workspace_file(workspace_client: WorkspaceClient, dashboard: d.Dashboard):
    assert dashboard.path == "/Shared/boards/Sales.lvdash.json"
    assert workspace_client.workspace.get_status(dashboard.path).object_type.value == "DASHBOARD"
    renamed = workspace_client.lakeview.update(dashboard.dashboard_id, d.Dashboard(display_name="Profit"))
    assert renamed.path == "/Shared/boards/Profit.lvdash.json" and renamed.serialized_dashboard == content(
        "SELECT 1 AS a"
    )
    with pytest.raises(NotFound):
        workspace_client.workspace.get_status(dashboard.path)
    with pytest.raises(ResourceConflict):
        workspace_client.lakeview.update(dashboard.dashboard_id, d.Dashboard(etag=dashboard.etag))
    workspace_client.lakeview.trash(dashboard.dashboard_id)
    assert workspace_client.lakeview.get(dashboard.dashboard_id).lifecycle_state == d.LifecycleState.TRASHED
    assert not list(workspace_client.lakeview.list())
    assert len(list(workspace_client.lakeview.list(show_trashed=True))) == 1


@pytest.mark.workflow
def test_publish_and_revert(workspace_client: WorkspaceClient, dashboard: d.Dashboard):
    api = workspace_client.lakeview
    with pytest.raises(NotFound):
        api.get_published(dashboard.dashboard_id)
    assert api.publish(dashboard.dashboard_id, embed_credentials=False).embed_credentials is False
    api.update(dashboard.dashboard_id, d.Dashboard(serialized_dashboard=content("SELECT 2")))
    assert api.revert(dashboard.dashboard_id).dashboard.serialized_dashboard == dashboard.serialized_dashboard
    api.unpublish(dashboard.dashboard_id)
    with pytest.raises(BadRequest):
        api.revert(dashboard.dashboard_id)


@pytest.mark.crud
def test_schedule_and_subscription(workspace_client: WorkspaceClient, dashboard: d.Dashboard):
    api, key = workspace_client.lakeview, dashboard.dashboard_id
    cron = d.CronSchedule(quartz_cron_expression="0 0 8 * * ?", timezone_id="UTC")
    made = api.create_schedule(key, d.Schedule(cron_schedule=cron, display_name="daily"))
    paused = d.Schedule(cron_schedule=cron, pause_status=d.SchedulePauseStatus.PAUSED, etag=made.etag)
    assert api.update_schedule(key, made.schedule_id, paused).pause_status == d.SchedulePauseStatus.PAUSED
    subscriber = d.Subscriber(user_subscriber=d.SubscriptionSubscriberUser(user_id=1))
    subscription = api.create_subscription(key, made.schedule_id, d.Subscription(subscriber=subscriber))
    assert [s.subscription_id for s in api.list_subscriptions(key, made.schedule_id)] == [subscription.subscription_id]
    api.delete_schedule(key, made.schedule_id)
    assert not list(api.list_schedules(key))


@pytest.mark.error
def test_dashboard_errors(workspace_client: WorkspaceClient, dashboard: d.Dashboard):
    api = workspace_client.lakeview
    with pytest.raises(ResourceAlreadyExists):
        api.create(d.Dashboard(display_name="Sales", parent_path="/Shared/boards"))
    with pytest.raises(BadRequest, match="JSON"):
        api.create(d.Dashboard(display_name="bad", serialized_dashboard="no json"))
    with pytest.raises(NotFound):
        api.get("no-such-dashboard")


def run_task(client: WorkspaceClient, **task) -> tuple[jobs.Run, jobs.RunOutput]:
    run_id = client.jobs.submit(tasks=[jobs.SubmitTask(task_key="t", **task)]).response.run_id
    run = client.jobs.wait_get_run_job_terminated_or_skipped(run_id)
    return run, client.jobs.get_run_output(run.tasks[0].run_id)


@pytest.mark.workflow
def test_dashboard_task_runs_each_query(workspace_client: WorkspaceClient, dashboard: d.Dashboard):
    task = jobs.DashboardTask(dashboard_id=dashboard.dashboard_id)
    run, output = run_task(workspace_client, dashboard_task=task)
    assert run.state.result_state == jobs.RunResultState.SUCCESS and "set 0: 1 rows" in output.logs
    wrong = d.Dashboard(serialized_dashboard=content("SELECT 1", "SELECT * FROM no_such_table"))
    workspace_client.lakeview.update(dashboard.dashboard_id, wrong)
    run, output = run_task(workspace_client, dashboard_task=task)
    assert run.state.result_state == jobs.RunResultState.FAILED
    details = output.dashboard_output.page_snapshots[0].widget_error_details
    assert len(details) == 1 and "no_such_table" in details[0].message


@pytest.mark.workflow
def test_legacy_dashboard_in_a_sql_task_and_migrated(workspace_client: WorkspaceClient, warehouse_id: str):
    post = workspace_client.api_client.do
    query = workspace_client.queries_legacy.create(name="q", query="SELECT 1 AS a UNION ALL SELECT 2")
    chart = workspace_client.query_visualizations_legacy.create(options={}, query_id=query.id, type="TABLE")
    board = post("POST", "/api/2.0/preview/sql/dashboards", body={"name": "Old"})
    post("POST", "/api/2.0/preview/sql/widgets", body={"dashboard_id": board["id"], "visualization_id": chart.id})
    task = jobs.SqlTask(warehouse_id=warehouse_id, dashboard=jobs.SqlTaskDashboard(dashboard_id=board["id"]))
    run, output = run_task(workspace_client, sql_task=task)
    assert run.state.result_state == jobs.RunResultState.SUCCESS, run.tasks[0].state.state_message
    assert output.sql_output.dashboard_output.widgets[0].widget_title == "q"
    migrated = workspace_client.lakeview.migrate(board["id"], display_name="New")
    assert "UNION ALL" in json.loads(migrated.serialized_dashboard)["datasets"][0]["queryLines"][0]
