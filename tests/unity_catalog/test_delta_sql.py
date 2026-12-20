"""SQL that Spark runs on a real Delta table. These tests start Spark containers."""

import io
import os
import time
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from databricks.sdk.errors import BadRequest
from databricks.sdk.service.catalog import VolumeType
from deltalake import write_deltalake

DATA = Path(os.getenv("MINILAKE_DATA_DIR", "/data"))


class Sql:
    def __init__(self, client):
        self.client = client
        self.warehouse = client.warehouses.create(name=f"w_{uuid4().hex[:6]}").id
        self.catalog = f"c_{uuid4().hex[:6]}"
        client.catalogs.create(name=self.catalog)
        client.schemas.create(name="s", catalog_name=self.catalog)
        self.location = str(DATA / "delta" / self.catalog / "people")
        write_deltalake(self.location, pa.table({"id": [1, 2], "name": ["Alice", "Bob"]}))
        self("CREATE TABLE people USING DELTA LOCATION '" + self.location + "'")

    def run(self, statement: str):
        result = self.client.statement_execution.execute_statement(
            warehouse_id=self.warehouse, statement=statement, catalog=self.catalog, schema="s"
        )
        while result.status.state.value in ("PENDING", "RUNNING"):  # a slow machine needs longer than one call waits
            time.sleep(0.5)
            result = self.client.statement_execution.get_statement(result.statement_id)
            if result.status.state.value == "FAILED":
                raise BadRequest(result.status.error.message)
        assert result.status.state.value == "SUCCEEDED", result.status.error
        return result

    def __call__(self, statement: str) -> list:
        result = self.run(statement)
        return (result.result.data_array if result.result else None) or []

    def dicts(self, statement: str) -> list[dict]:
        result = self.run(statement)
        names = [column.name for column in result.manifest.schema.columns]
        return [dict(zip(names, row)) for row in result.result.data_array or []]

    @property
    def people(self) -> list:
        return self("SELECT id, name FROM people ORDER BY id")


@pytest.fixture
def sql(workspace_client):
    found = Sql(workspace_client)
    yield found
    workspace_client.catalogs.delete(name=found.catalog, force=True)


@pytest.mark.serial
@pytest.mark.workflow
def test_write_statements(sql):
    sql("CREATE TABLE new AS SELECT 2 AS id, 'Bo' AS name UNION ALL SELECT 3, 'Cy'")

    merged = sql.dicts(
        "MERGE INTO people USING new ON people.id = new.id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    assert merged[0]["num_updated_rows"] == "1" and merged[0]["num_inserted_rows"] == "1"
    assert sql.people == [["1", "Alice"], ["2", "Bo"], ["3", "Cy"]]

    assert sql("UPDATE people SET name = 'New' WHERE id > 1") == [["2"]]
    with pytest.raises(BadRequest, match="DELTA_UNSUPPORTED_SUBQUERY"):  # a limit of the open source Delta
        sql("UPDATE people SET name = 'New' WHERE id IN (SELECT id FROM new)")
    sql("INSERT INTO people REPLACE WHERE id = 1 SELECT 1, 'Ann'")
    sql("INSERT INTO people BY NAME SELECT 'Di' AS name, 4 AS id")
    assert sql.people == [["1", "Ann"], ["2", "New"], ["3", "New"], ["4", "Di"]]

    sql("INSERT OVERWRITE people SELECT * FROM new WHERE id = 3")
    assert sql.people == [["3", "Cy"]]
    sql("TRUNCATE TABLE people")
    assert sql.people == []

    operations = [row["operation"] for row in sql.dicts("DESCRIBE HISTORY people")]
    assert operations[-2:] == ["MERGE", "WRITE"]
    assert operations[0] == "DELETE"
    assert len(sql("SELECT * FROM people VERSION AS OF 1")) == 3


@pytest.mark.serial
@pytest.mark.workflow
def test_maintenance_statements(sql):
    sql("INSERT INTO people VALUES (3, 'Cy')")

    optimized = sql.dicts("OPTIMIZE people ZORDER BY (id)")
    assert optimized[0]["path"].endswith(sql.location)
    detail = sql.dicts("DESCRIBE DETAIL people")[0]
    assert detail["format"] == "delta" and detail["numFiles"] == "1"
    assert sql("VACUUM people DRY RUN") == []

    sql("ALTER TABLE people ADD COLUMN age INT")
    sql("ALTER TABLE people SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    sql("INSERT INTO people VALUES (4, 'Di', 40)")
    assert sql("SELECT * FROM people WHERE id = 4") == [["4", "Di", "40"]]

    # The setting above is one that delta-rs does not write, so Spark restores the table.
    restored = sql.dicts("RESTORE TABLE people TO VERSION AS OF 0")[0]
    assert restored["num_of_files_after_restore"] == "1"
    assert sql.people == [["1", "Alice"], ["2", "Bob"]]


@pytest.mark.serial
@pytest.mark.workflow
def test_copy_into_adds_a_column(sql, workspace_client):
    workspace_client.volumes.create(
        catalog_name=sql.catalog, schema_name="s", name="raw", volume_type=VolumeType.MANAGED
    )
    path = f"/Volumes/{sql.catalog}/s/raw/a.json"
    workspace_client.files.upload(path, io.BytesIO(b'{"id": 3, "name": "Cy", "tags": ["x"]}\n'))
    copy = f"COPY INTO people FROM '{path}' FILEFORMAT = JSON COPY_OPTIONS ('mergeSchema' = 'true')"

    assert sql(copy) == [["1", "1", "0"]]
    assert sql(copy) == [["0", "0", "0"]]
    assert sql("SELECT id, name FROM people WHERE tags IS NOT NULL") == [["3", "Cy"]]
