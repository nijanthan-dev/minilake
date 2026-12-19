"""Constraints, summaries and monitors of tables, through the real SDK."""

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound, NotImplemented, ResourceAlreadyExists, ResourceConflict
from databricks.sdk.service import catalog as uc


@pytest.fixture
def shop(workspace_client: WorkspaceClient) -> str:
    """A schema with two tables that only SQL made."""
    workspace_client.catalogs.create(name="shop")
    workspace_client.schemas.create(name="main", catalog_name="shop")
    warehouse = workspace_client.warehouses.create(name="shop", cluster_size="Small").id
    for table in ("customers (id INT, name STRING)", "orders (id INT, customer INT)"):
        made = workspace_client.statement_execution.execute_statement(f"CREATE TABLE shop.main.{table}", warehouse)
        assert made.status.error is None, made.status.error
    return "shop.main"


def primary_key(*columns: str) -> uc.TableConstraint:
    return uc.TableConstraint(primary_key_constraint=uc.PrimaryKeyConstraint(name="pk", child_columns=list(columns)))


def foreign_key(parent: str) -> uc.TableConstraint:
    key = uc.ForeignKeyConstraint(name="fk", child_columns=["customer"], parent_table=parent, parent_columns=["id"])
    return uc.TableConstraint(foreign_key_constraint=key)


@pytest.mark.workflow
def test_primary_and_foreign_key(workspace_client: WorkspaceClient, shop: str):
    api = workspace_client.table_constraints
    api.create(f"{shop}.customers", primary_key("id"))
    api.create(f"{shop}.orders", foreign_key(f"{shop}.customers"))
    shown = workspace_client.tables.get(f"{shop}.orders").table_constraints
    assert shown[0].foreign_key_constraint.parent_table == f"{shop}.customers"
    with pytest.raises(ResourceConflict, match="cascade"):
        api.delete(f"{shop}.customers", "pk", cascade=False)
    api.delete(f"{shop}.customers", "pk", cascade=True)
    assert not workspace_client.tables.get(f"{shop}.orders").table_constraints


@pytest.mark.error
def test_wrong_constraints(workspace_client: WorkspaceClient, shop: str):
    api = workspace_client.table_constraints
    with pytest.raises(BadRequest, match="no column 'nope'"):
        api.create(f"{shop}.customers", primary_key("nope"))
    api.create(f"{shop}.customers", primary_key("id"))
    with pytest.raises(ResourceAlreadyExists):
        api.create(f"{shop}.customers", primary_key("name"))
    with pytest.raises(NotFound):
        api.create(f"{shop}.orders", foreign_key(f"{shop}.no_such_table"))


@pytest.mark.crud
def test_table_summaries(workspace_client: WorkspaceClient, shop: str):
    found = workspace_client.tables.list_summaries("shop", schema_name_pattern="m%", table_name_pattern="%ers")
    assert sorted(t.full_name for t in found) == [f"{shop}.customers", f"{shop}.orders"]
    one = workspace_client.tables.list_summaries("shop", table_name_pattern="cust%")
    assert [t.full_name for t in one] == [f"{shop}.customers"]


@pytest.mark.crud
def test_table_monitor_is_a_record(workspace_client: WorkspaceClient, shop: str):
    api, table = workspace_client.quality_monitors, f"{shop}.orders"
    made = api.create(table, output_schema_name=shop, assets_dir="/Shared/m", snapshot=uc.MonitorSnapshot())
    assert made.profile_metrics_table_name == f"{shop}.orders_profile_metrics"
    assert api.update(table, output_schema_name=shop, snapshot=uc.MonitorSnapshot()).monitor_version == 1
    with pytest.raises(NotImplemented):
        api.run_refresh(table)
    workspace_client.tables.delete(table)
    with pytest.raises(NotFound):
        api.get(table)
