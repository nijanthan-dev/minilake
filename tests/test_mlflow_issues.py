"""MLflow issues of an experiment, with the calls of the SDK."""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.common.types.fieldmask import FieldMask
from databricks.sdk.errors import AlreadyExists, InvalidParameterValue, NotFound
from databricks.sdk.service import ml


@pytest.fixture
def w(minilake_server):
    return WorkspaceClient(host=minilake_server, token="x")


@pytest.fixture
def parent(w):
    return f"experiments/{w.experiments.create_experiment('/issues').experiment_id}"


@pytest.mark.crud
def test_create_change_and_delete(w, parent):
    api, made_id = w.experiments, f"iss-{'0' * 32}"
    issue = ml.Issue("Slow answers", ml.IssueSeverity.LOW, categories=[" speed "], metadata={"a": "1", "b": "2"})
    made = api.create_issue(parent, issue, issue_id=made_id)
    assert (made.name, made.status, made.source_type) == (
        f"{parent}/issues/{made_id}",
        ml.IssueStatus.PENDING,
        ml.IssueSourceType.MANUAL,
    )
    assert (made.categories, made.last_seen_time) == (["speed"], made.create_time)
    with pytest.raises(AlreadyExists):
        api.create_issue(parent, issue, issue_id=made_id)
    change = ml.Issue("ignored", ml.IssueSeverity.HIGH, status=ml.IssueStatus.RESOLVED, metadata={"a": "3"})
    changed = api.update_issue(made.name, change, FieldMask(["severity", "status", "metadata.a", "metadata.b"]))
    assert (changed.title, changed.severity, changed.metadata) == ("Slow answers", ml.IssueSeverity.HIGH, {"a": "3"})
    assert api.get_issue(made.name) == changed
    api.delete_issue(made.name)
    with pytest.raises(NotFound):
        api.get_issue(made.name)


@pytest.mark.workflow
def test_search(w, parent):
    api = w.experiments
    for title, severity, tags in (
        ("First", "LOW", {"team": "a"}),
        ("Second", "HIGH", {"team": "b"}),
        ("Third", "HIGH", {}),
    ):
        api.create_issue(parent, ml.Issue(title, ml.IssueSeverity(severity), tags=tags, description="long"))
    done = next(api.search_issues(parent, query="third"))
    api.update_issue(done.name, ml.Issue("", done.severity, status=ml.IssueStatus.REJECTED), FieldMask(["status"]))

    def titles(**options):
        return [issue.title for issue in api.search_issues(parent, page_size=1, **options)]

    assert titles() == ["Second", "First", "Third"]
    assert titles(sort_key=ml.IssueSortKey.CREATE_TIME, sort_order=ml.SortOrder.ASCENDING) == [
        "First",
        "Second",
        "Third",
    ]
    assert titles(statuses=[ml.IssueStatus.PENDING], severities=[ml.IssueSeverity.HIGH]) == ["Second"]
    assert titles(tag_filters=[ml.IssueTagFilter("team")]) == ["Second", "First"]
    assert titles(tag_filters=[ml.IssueTagFilter("team", ["a"])]) == ["First"]
    assert titles(categories=["none"]) == []
    assert {issue.description for issue in api.search_issues(parent)} == {None}
    assert {issue.description for issue in api.search_issues(parent, view=ml.IssueView.FULL)} == {"long"}


@pytest.mark.error
def test_wrong_issues(w, parent):
    api = w.experiments
    good = ml.Issue("Good", ml.IssueSeverity.LOW)
    made = api.create_issue(parent, good)
    with pytest.raises(InvalidParameterValue, match="title"):
        api.create_issue(parent, ml.Issue("", ml.IssueSeverity.LOW))
    with pytest.raises(InvalidParameterValue, match="issue_id"):
        api.create_issue(parent, good, issue_id="mine")
    with pytest.raises(InvalidParameterValue, match="last_seen_time"):
        api.create_issue(parent, ml.Issue("Run", ml.IssueSeverity.LOW, source_type=ml.IssueSourceType.ADHOC_RUN))
    with pytest.raises(InvalidParameterValue, match="cannot change"):
        api.update_issue(made.name, good, FieldMask(["metadata"]))
    with pytest.raises(NotFound):
        api.create_issue("experiments/1", good)
    with pytest.raises(NotFound):
        api.get_issue(f"experiments/1/issues/{made.issue_id}")
