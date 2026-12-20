"""Run the commands of a dbt task with the real dbt, on the Spark of this container.

Usage: dbt_task.py RUN_FOLDER. The folder has `run.json` and the project. The packages come from the
environment of the task. `dbt-databricks` sends its SQL through the Databricks SQL connector. This
file puts a connection to the local Spark in the place of that connector, and answers the queries on
`information_schema` from the catalog of MiniLake. So a profile for a real workspace also runs here,
and nothing goes to that workspace.
"""

import datetime
import decimal
import json
import os
import re
import shlex
import sys
import threading
import traceback
import urllib.parse
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession

INFORMATION_SCHEMA = re.compile(r"(?:`?[\w-]+`?\s*\.\s*)?`?information_schema`?\s*\.\s*`?(\w+)`?", re.IGNORECASE)
SET_TAGS = re.compile(
    r"ALTER\s+(?:TABLE|VIEW)\s+(?P<table>\S+)\s+(?:ALTER\s+COLUMN\s+(?P<column>\S+)\s+)?SET\s+TAGS\s*\((?P<tags>.*)\)\s*$",
    re.IGNORECASE | re.DOTALL,
)
PIPELINE_TABLE = re.compile(
    r"^\s*(?:CREATE|ALTER|REFRESH)\s+(?:OR\s+REFRESH\s+|OR\s+REPLACE\s+)?(STREAMING TABLE|MATERIALIZED VIEW)\b",
    re.IGNORECASE,
)
STRING = re.compile(r"'((?:[^'\\]|\\.|'')*)'", re.DOTALL)
COMMENT = re.compile(r"^\s*(?:/\*.*?\*/\s*)+", re.DOTALL)
IN_TABLE = "table_catalog STRING, table_schema STRING, table_name STRING"
IN_CONSTRAINT = f"constraint_catalog STRING, constraint_schema STRING, constraint_name STRING, {IN_TABLE}"
# The views of `information_schema` that dbt reads, with their columns.
VIEWS = {
    "schemata": "catalog_name STRING, schema_name STRING, schema_owner STRING, comment STRING",
    "tables": f"{IN_TABLE}, table_type STRING, table_owner STRING, comment STRING, created TIMESTAMP, "
    "last_altered TIMESTAMP, data_source_format STRING",
    "views": f"{IN_TABLE}, view_definition STRING, check_option STRING, is_updatable STRING, is_materialized BOOLEAN",
    "columns": f"{IN_TABLE}, column_name STRING, ordinal_position INT, is_nullable STRING, full_data_type STRING, "
    "data_type STRING, comment STRING",
    "table_constraints": f"{IN_CONSTRAINT}, constraint_type STRING",
    "key_column_usage": f"{IN_CONSTRAINT}, column_name STRING, ordinal_position INT",
    "referential_constraints": "constraint_catalog STRING, constraint_schema STRING, constraint_name STRING, "
    "unique_constraint_catalog STRING, unique_constraint_schema STRING, unique_constraint_name STRING",
    "table_tags": "catalog_name STRING, schema_name STRING, table_name STRING, tag_name STRING, tag_value STRING",
    "column_tags": "catalog_name STRING, schema_name STRING, table_name STRING, column_name STRING, tag_name STRING, "
    "tag_value STRING",
    "row_filters": f"{IN_TABLE}, filter_catalog STRING, filter_schema STRING, filter_name STRING, target_columns STRING",
    "column_masks": f"{IN_TABLE}, column_name STRING, mask_catalog STRING, mask_schema STRING, mask_name STRING, "
    "using_columns STRING",
}


def api(method, path, body=None, **query):
    """Call the Unity Catalog API of MiniLake."""
    url = f"{os.environ['DATABRICKS_HOST'].rstrip('/')}/api/2.1/unity-catalog/{path}?{urllib.parse.urlencode(query)}"
    headers = {"Authorization": f"Bearer {os.environ.get('DATABRICKS_TOKEN', '')}", "Content-Type": "application/json"}
    data = None if body is None else json.dumps(body).encode()
    with urllib.request.urlopen(urllib.request.Request(url, data, headers, method=method), timeout=60) as response:
        return json.loads(response.read() or b"{}")


def every(path, key, **query):
    """All the pages of a list."""
    token = None
    while token != "":
        page = api("GET", path, **query, **({"page_token": token} if token else {}))
        yield from page.get(key) or []
        token = page.get("next_page_token") or ""


def named(sql, *columns):
    """The values that a query compares these columns with, or None if it reads everything."""
    found = re.findall(rf"\b(?:{'|'.join(columns)})\b\s*(?:=|IN)\s*(\([^)]*\)|'[^']*')", sql, re.IGNORECASE)
    return {value.lower() for part in found for value in re.findall(r"'([^']*)'", part)} or None


def moment(milliseconds):
    return None if milliseconds is None else datetime.datetime.fromtimestamp(milliseconds / 1000, datetime.timezone.utc)


class Catalog:
    """The rows of the `information_schema` views, for the catalogs and the schemas that a query names."""

    def __init__(self, sql):
        catalogs = named(sql, "table_catalog", "catalog_name", "constraint_catalog")
        schemas = named(sql, "table_schema", "schema_name", "constraint_schema")
        catalogs = [c["name"] for c in every("catalogs", "catalogs") if not catalogs or c["name"].lower() in catalogs]
        self.schemas = [
            schema
            for catalog in catalogs
            for schema in every("schemas", "schemas", catalog_name=catalog)
            if not schemas or schema["name"].lower() in schemas
        ]
        self.names = named(sql, "table_name")

    def tables(self):
        for schema in self.schemas:
            for table in every("tables", "tables", catalog_name=schema["catalog_name"], schema_name=schema["name"]):
                if not self.names or table["name"].lower() in self.names:
                    # dbt compares with names in lower case, which Databricks keeps.
                    yield tuple(table[k].lower() for k in ("catalog_name", "schema_name", "name")), table

    def constraints(self):
        for key, table in self.tables():
            for item in api("GET", f"tables/{table['full_name']}").get("table_constraints") or []:
                for kind, constraint in item.items():
                    yield key, kind, constraint

    def tags(self, kind, name):
        path = f"entity-tag-assignments/{kind}/{urllib.parse.quote(name)}/tags"
        return [(tag["tag_key"], tag.get("tag_value") or "") for tag in every(path, "tag_assignments")]

    def rows(self, view):
        if view == "schemata":
            return [(s["catalog_name"], s["name"], s.get("owner"), s.get("comment")) for s in self.schemas]
        if view == "tables":
            return [
                (*key, t["table_type"], t.get("owner"), t.get("comment"), moment(t.get("created_at")))
                + (moment(t.get("updated_at") or t.get("created_at")), t.get("data_source_format"))
                for key, t in self.tables()
            ]
        if view == "views":
            return [
                (*key, t.get("view_definition"), "NONE", "NO", t["table_type"] == "MATERIALIZED_VIEW")
                for key, t in self.tables()
                if "VIEW" in t["table_type"]
            ]
        if view == "columns":
            return [
                (*key, c["name"], position, "NO" if c.get("nullable") is False else "YES", c.get("type_text"))
                + (c.get("type_name"), c.get("comment"))
                for key, t in self.tables()
                for position, c in enumerate(t.get("columns") or [])
            ]
        if view == "table_constraints":
            kinds = {"primary_key_constraint": "PRIMARY KEY", "foreign_key_constraint": "FOREIGN KEY"}
            return [(*k[:2], c["name"], *k, kinds[kind]) for k, kind, c in self.constraints() if kind in kinds]
        if view == "key_column_usage":
            return [
                (*k[:2], c["name"], *k, column, position)
                for k, _, c in self.constraints()
                for position, column in enumerate(c.get("child_columns") or [], 1)
            ]
        if view == "referential_constraints":
            found = []
            for k, kind, c in self.constraints():
                if kind == "foreign_key_constraint":
                    for item in api("GET", f"tables/{c['parent_table']}").get("table_constraints") or []:
                        if parent := item.get("primary_key_constraint"):
                            found.append((*k[:2], c["name"], *c["parent_table"].lower().split(".")[:2], parent["name"]))
            return found
        if view == "table_tags":
            return [(*key, *tag) for key, t in self.tables() for tag in self.tags("tables", t["full_name"])]
        if view == "column_tags":
            return [
                (*key, c["name"], *tag)
                for key, t in self.tables()
                for c in t.get("columns") or []
                for tag in self.tags("columns", f"{t['full_name']}.{c['name']}")
            ]
        return []


def set_tags(match):
    table = match["table"].replace("`", "")
    kind, name = ("columns", f"{table}.{match['column'].strip('`')}") if match["column"] else ("tables", table)
    path = f"entity-tag-assignments/{kind}/{urllib.parse.quote(name)}/tags"
    existing = {tag["tag_key"] for tag in every(path, "tag_assignments")}
    words = [unquoted(word) for word in STRING.findall(match["tags"])]
    for key, value in zip(words[::2], words[1::2], strict=False):
        body = {"entity_type": kind, "entity_name": name, "tag_key": key, "tag_value": value}
        if key in existing:
            api("PATCH", f"{path}/{urllib.parse.quote(key)}", body, update_mask="tag_value")
        else:
            api("POST", "entity-tag-assignments", body)


def unquoted(text):
    return re.sub(r"\\(.)", r"\1", text.replace("''", "'"))


def literal(value):
    """A value of a seed or of a snapshot, as SQL."""
    if value is None:
        return "NULL"
    if isinstance(value, (bool, int, float, decimal.Decimal)):
        return str(value)
    if isinstance(value, (list, tuple)):
        return f"({', '.join(map(literal, value))})"
    text = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{text}'"


class Cursor:
    """The part of `databricks.sql.client.Cursor` that dbt uses."""

    arraysize = 10000

    def __init__(self, connection):
        self.connection, self.spark = connection, connection.spark
        self.description, self.query_id = None, None
        self._rows, self._next = [], 0

    def execute(self, sql, parameters=None):
        if parameters:
            sql = sql % tuple(map(literal, parameters))
        plain = COMMENT.sub("", sql)
        if pipeline := PIPELINE_TABLE.match(plain):
            raise RuntimeError(
                f"MiniLake cannot make a {pipeline[1].upper()} from dbt. Use the materialization table or "
                "incremental, or a pipeline_task."
            )
        if tags := SET_TAGS.match(plain):
            set_tags(tags)
            return self.answer([], None)
        if INFORMATION_SCHEMA.search(sql):
            sql = self.local_views(sql)
        frame = self.spark.sql(sql)
        return self.answer([tuple(row) for row in frame.collect()], frame.schema)

    def local_views(self, sql):
        catalog = Catalog(sql)

        def view(match):
            name = match[1].lower()
            if name not in VIEWS:
                raise RuntimeError(f"MiniLake has no information_schema.{name} for dbt.")
            self.spark.createDataFrame(catalog.rows(name), VIEWS[name]).createOrReplaceTempView(f"__{name}")
            return f"`__{name}`"

        return INFORMATION_SCHEMA.sub(view, sql)

    def answer(self, rows, schema):
        self._rows, self._next = rows, 0
        fields = schema.fields if schema is not None else []
        self.description = [(f.name, f.dataType.simpleString(), None, None, None, None, None) for f in fields] or None
        return self

    def schemas(self, catalog_name=None, schema_name=None):
        catalog = Catalog(f"table_catalog = '{catalog_name}'" if catalog_name else "")
        rows = [(s["name"], s["catalog_name"]) for s in catalog.schemas if schema_name in (None, s["name"])]
        return self.answer(rows, self.spark.createDataFrame([], "TABLE_SCHEM STRING, TABLE_CATALOG STRING").schema)

    def fetchall(self):
        return self.fetchmany(len(self._rows))

    def fetchmany(self, size):
        rows = self._rows[self._next : self._next + size]
        self._next += len(rows)
        return rows

    def fetchone(self):
        return next(iter(self.fetchmany(1)), None)

    def cancel(self):
        self.spark.interruptAll()

    def close(self):
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class Connection:
    """A Spark session of its own, with the catalog and the schema of the profile."""

    lock = threading.Lock()

    def __init__(self, catalog=None, schema=None, session_configuration=None, **_):
        with self.lock:
            self.spark = SparkSession.builder.getOrCreate().newSession()
        for key, value in (session_configuration or {}).items():
            if key != "QUERY_TAGS":
                self.spark.conf.set(key, str(value))
        if catalog and catalog != "hive_metastore":
            self.spark.catalog.setCurrentCatalog(catalog)

    def cursor(self, *_, **__):
        return Cursor(self)

    def get_session_id_hex(self):
        return self.spark.session_id.replace("-", "")

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def use_local_spark():
    """Change `dbt-databricks` so that it can only reach this container and MiniLake."""
    import databricks.sql
    from dbt.adapters.databricks.credentials import DatabricksCredentials

    databricks.sql.connect = Connection
    read = DatabricksCredentials.__pre_deserialize__.__func__

    def local(cls, data):
        data = {
            k: v for k, v in data.items() if k in ("catalog", "database", "schema", "session_properties", "threads")
        }
        data |= {"host": os.environ["DATABRICKS_HOST"], "token": os.environ.get("DATABRICKS_TOKEN") or "minilake"}
        return read(cls, {**data, "http_path": "/sql/1.0/warehouses/minilake"})

    DatabricksCredentials.__pre_deserialize__ = classmethod(local)
    use_plain_describe()
    use_no_probe()


def use_no_probe():
    """dbt asks a workspace which kind it is, at an `https` address that MiniLake does not have."""
    try:
        from dbt.adapters.databricks.spog import probe
    except ImportError:
        return  # An older version, which does not ask.
    probe.probe_host = lambda host: probe.HostMetadata(host_type=None)


def use_plain_describe():
    """Open source Spark has no DESCRIBE ... AS JSON for these tables. dbt also knows the older form."""
    try:
        from dbt.adapters.databricks.dbr_capabilities import DBRCapabilities
    except ImportError:
        return  # An older version, which only has the older form.
    known = DBRCapabilities.has_capability
    missing = ("json_column_metadata", "describe_table_extended_as_json")

    def has_capability(self, capability):
        return capability.value not in missing and known(self, capability)

    DBRCapabilities.has_capability = has_capability


def profiles(run, project):
    """The folder with the profiles. Databricks writes one when the task names a warehouse."""
    given = project / (run.get("profiles_directory") or ".")
    if not run.get("warehouse_id"):
        if (given / "profiles.yml").exists():
            return given
        raise SystemExit("The task has no warehouse_id, so the project needs a profiles.yml.")
    import yaml

    name = yaml.safe_load((project / "dbt_project.yml").read_text(encoding="utf-8")).get("profile") or "default"
    output = {"type": "databricks", "catalog": run["catalog"], "schema": run["schema"], "threads": 4}
    folder = Path(run["folder"]) / "profiles"
    folder.mkdir(exist_ok=True)
    text = yaml.safe_dump({name: {"target": "databricks_cluster", "outputs": {"databricks_cluster": output}}})
    (folder / "profiles.yml").write_text(text, encoding="utf-8")
    return folder


def main():
    os.umask(0)  # MiniLake uses the files of this container, as another user
    run = json.loads((Path(sys.argv[1]) / "run.json").read_text(encoding="utf-8"))
    run["folder"] = sys.argv[1]
    project = Path(run["project"])
    if not (project / "dbt_project.yml").exists():
        raise SystemExit("There is no dbt_project.yml in the project directory.")
    os.chdir(project)
    # dbt sends statistics of its use to its makers, if nothing turns that off.
    os.environ.update(DBT_SEND_ANONYMOUS_USAGE_STATS="false", DO_NOT_TRACK="1", DBT_USE_COLORS="false")
    # The process ends at once, see `leave`, and Python would warn about that after the output of dbt.
    os.environ["PYTHONWARNINGS"] = "ignore::UserWarning:multiprocessing.resource_tracker"
    os.environ.update(DBT_PROJECT_DIR=str(project), DBT_PROFILES_DIR=str(profiles(run, project)))
    try:
        from dbt.cli.main import dbtRunner

        use_local_spark()
    except ImportError as e:
        traceback.print_exc()
        raise SystemExit("The environment of the task needs the dependency dbt-databricks.") from e
    for command in run["commands"]:
        print(f"+ {command}", flush=True)
        result = dbtRunner().invoke(shlex.split(command)[1:])
        sys.stdout.flush()
        if not result.success:
            if result.exception:
                print(result.exception, file=sys.stderr)
            raise SystemExit(f"The command '{command}' failed.")


def leave(error=None):
    """End the process now. dbt and Spark leave threads that would keep it alive after an error."""
    code = 1
    if error is None:
        code = 0
    elif not isinstance(error, SystemExit):
        traceback.print_exception(error)
    elif isinstance(error.code, str):
        print(error.code, file=sys.stderr)
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


if __name__ == "__main__":
    try:
        main()
    except BaseException as e:
        leave(e)
    leave()
