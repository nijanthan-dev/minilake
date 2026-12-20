"""Run one update of a pipeline, with the Declarative Pipelines of open source Spark.

Usage: pipeline.py RUN_FOLDER. The folder has `run.json`, and gets `events.jsonl` and `graph.json`.

Open source Spark has the tables, the views, the flows and the sinks. This file adds what
Databricks has in addition: the module `dlt`, expectations, `@table` for a query without a
stream, Auto CDC for Delta tables, flows that run once, batch sinks, Auto Loader without a schema
location, and updates that go on until somebody stops them.
"""

import functools
import glob
import hashlib
import json
import os
import re
import shutil
import sys
import time
import traceback
import types
from datetime import datetime, timezone
from pathlib import Path

import dbruntime
from pyspark import cloudpickle
from pyspark import pipelines as dp
from pyspark.pipelines.add_pipeline_analysis_context import add_pipeline_analysis_context
from pyspark.pipelines.graph_element_registry import graph_element_registration_context
from pyspark.pipelines.spark_connect_graph_element_registry import SparkConnectGraphElementRegistry
from pyspark.pipelines.spark_connect_pipeline import create_dataflow_graph, start_run
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.connect import proto as pb2
from pyspark.sql.connect.streaming.readwriter import DataStreamReader

SPARK = types.SimpleNamespace(
    **{name: getattr(dp, name) for name in dp.__all__},
)
# What Databricks accepts, and what has no effect here.
IGNORED_OPTIONS = {"cluster_by_auto", "path", "private", "refresh_policy", "row_filter", "temporary"}
LOAD_STREAM = DataStreamReader.load
FILE_ENDINGS = {"jsonl": "json", "ndjson": "json", "txt": "text"}
SECONDS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
FLOW_STATE = re.compile(r"Flow '?([\w.`-]+)'? (?:is|has) ([A-Z_]+)")


class Unsupported(Exception):
    """Something of Databricks that MiniLake cannot do."""


def column_names(columns):
    """The names in a list that can have names and columns."""
    if columns is None:
        return None
    columns = [columns] if isinstance(columns, str) else columns
    return [c if isinstance(c, str) else str(c._expr).strip("`'") for c in columns]


def format_of_files(path):
    """The format that the endings of the files say, for `read_files` without the option `format`."""
    pattern = re.sub(r"^(dbfs|file):/*", "/", path)
    found = [Path(name) for name in glob.glob(pattern)]
    files = (file for start in found for file in ([start] if start.is_file() else sorted(start.rglob("*"))))
    for file in files:
        if file.is_file() and not file.name.startswith(("_", ".")):
            ending = re.sub(r"\.(gz|bz2|zst|snappy|lz4|deflate)$", "", file.name.lower()).rpartition(".")[2]
            ending = FILE_ENDINGS.get(ending, ending)
            if ending in ("csv", "json", "parquet", "avro", "orc", "xml", "text"):
                return ending
    raise Unsupported(f"read_files needs the option format, because the files in {path} do not show it.")


def seconds_between(text):
    """The seconds in a setting such as `10 seconds` or `1 hour`."""
    found = re.fullmatch(r"(\d+)\s*(second|minute|hour|day)s?", text.strip().lower())
    if not found:
        raise Unsupported(f"pipelines.trigger.interval is a time such as '10 seconds', not '{text}'.")
    return int(found[1]) * SECONDS[found[2]]


def expression(value):
    return value if value is None or not isinstance(value, str) else F.expr(value)


class Pipeline:
    def __init__(self, folder, run, spark, previous=None):
        self.folder = Path(folder)
        self.run = run
        self.spark = spark
        self.previous = previous  # a continuous pipeline: the pass before this one
        self.quality = previous.quality if previous else {}
        self.after = []
        self.views = {}
        self.batch_sinks = {}
        self.batch_flows = []
        self.storage = Path(self.run["storage"])
        self.later = []
        self.streaming_tables = {}
        self.cdc_flows = {}
        self.rules = {}
        self.datasets = {}
        self.flows = []
        self.current = None

    # Events

    def event(self, message, kind="update_progress", level="INFO", **more):
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        print(f"{now} {message}", flush=True)
        line = {"timestamp": now, "event_type": kind, "level": level, "message": message, **more}
        with (self.folder / "events.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(line) + "\n")

    # Names

    def full_name(self, name):
        parts = re.sub(r"^LIVE\.", "", name.replace("`", ""), flags=re.IGNORECASE).lower().split(".")
        return ".".join([self.run["catalog"], self.run["schema"]][: 3 - len(parts)] + parts)

    def dataset(self, name, kind, private=False):
        self.datasets[self.full_name(name)] = {"type": kind, "private": private}

    # Expectations

    def add_rules(self, name, rules, action):
        for rule, condition in (rules or {}).items():
            self.rules.setdefault(self.full_name(name), []).append(
                {"name": rule, "condition": condition, "action": action}
            )

    def expectation(self, action, many):
        def expect(*arguments, **named):
            rules = {**dict(zip(("name", "condition"), arguments, strict=False)), **named}
            rules = (arguments or tuple(named.values()))[0] if many else {rules["name"]: rules["condition"]}

            def decorate(function):
                function.__dict__.setdefault("_rules", []).append((rules, action))
                return function

            return decorate

        return expect

    def guard_condition(self, name):
        """The filter that the expectations of a dataset make, or None."""
        conditions = []
        for rule in self.rules.get(self.full_name(name), []):
            if rule["action"] == "drop":
                conditions.append(f"({rule['condition']})")
            elif rule["action"] == "fail":
                text = f"Expectation {rule['name']} of {name} was violated: {rule['condition']}".replace("'", "''")
                conditions.append(f"CASE WHEN ({rule['condition']}) THEN true ELSE raise_error('{text}') END")
        return " AND ".join(conditions) or None

    def guarded(self, name, function):
        """The function of a dataset, with its expectations."""

        @functools.wraps(function)
        def query():
            self.current = self.full_name(name)
            frame = function()
            condition = self.guard_condition(name)
            return frame.where(condition) if condition else frame

        return query

    # The Python API

    def api(self):
        def decorator(define, function=None, **options):
            def decorate(function):
                self.later.append(lambda: define(function, dict(options)))
                return function

            return decorate(function) if callable(function) else decorate

        names = {
            "table": functools.partial(decorator, functools.partial(self.define_table, None)),
            "materialized_view": functools.partial(decorator, functools.partial(self.define_table, False)),
            "temporary_view": functools.partial(decorator, self.define_view),
            "append_flow": self.append_flow,
            "create_streaming_table": self.create_streaming_table,
            "create_auto_cdc_flow": self.create_auto_cdc_flow,
            "create_auto_cdc_from_snapshot_flow": self.create_auto_cdc_from_snapshot_flow,
            "create_sink": self.create_sink,
            "foreach_batch_sink": functools.partial(decorator, self.define_batch_sink),
            "expect": self.expectation("warn", False),
            "expect_or_drop": self.expectation("drop", False),
            "expect_or_fail": self.expectation("fail", False),
            "expect_all": self.expectation("warn", True),
            "expect_all_or_drop": self.expectation("drop", True),
            "expect_all_or_fail": self.expectation("fail", True),
            "read": lambda name: self.spark.read.table(name),
            "read_stream": lambda name: self.spark.readStream.table(name),
        }
        names["view"] = names["temporary_view"]
        names["apply_changes"] = names["create_auto_cdc_flow"]
        names["apply_changes_from_snapshot"] = names["create_auto_cdc_from_snapshot_flow"]
        names["create_target_table"] = names["create_streaming_live_table"] = names["create_streaming_table"]
        return names

    def install_api(self):
        dlt = types.ModuleType("dlt")
        for name, function in self.api().items():
            setattr(dp, name, function)
            setattr(dlt, name, function)
        sys.modules["dlt"] = dlt

        def load_files(reader, path=None, format=None, schema=None, **options):
            """Auto Loader on Databricks keeps the schema with the pipeline. No option is necessary."""
            chosen = {str(key).lower() for key in (*reader._options, *options)}
            if (format or reader._format or "").lower() == "cloudfiles" and not schema and not reader._schema:
                if "cloudfiles.schemalocation" not in chosen:
                    place = hashlib.sha256(str(path).encode()).hexdigest()[:8]
                    reader.option("cloudFiles.schemaLocation", self.schemas(self.current) + "/" + place)
            return LOAD_STREAM(reader, path, format, schema, **options)

        DataStreamReader.load = load_files

    def state_folder(self, kind, dataset, name):
        """Where the pipeline keeps something for the next update. A full refresh of the dataset removes it."""
        run, folder = self.run, self.storage / kind / name
        if run["full_refresh_all"] or dataset in {self.full_name(other) for other in run["full_refresh"]}:
            if not run["dry"]:
                shutil.rmtree(folder, ignore_errors=True)
        return folder

    def use_schema(self):
        """Short names outside of the graph are names in the schema of the pipeline, as in it."""
        self.spark.catalog.setCurrentCatalog(self.run["catalog"])
        self.spark.catalog.setCurrentDatabase(self.run["schema"])

    def schemas(self, dataset):
        return f"{self.storage}/_schemas/{dataset or 'pipeline'}"

    def take_rules(self, name, function):
        for rules, action in function.__dict__.pop("_rules", []):
            self.add_rules(name, rules, action)

    def define_table(self, streaming, function, options):
        name = options.pop("name", None) or function.__name__
        private = bool(options.get("private") or options.get("temporary"))
        self.take_rules(name, function)
        query = self.guarded(name, function)
        if streaming is None:
            with self.analysis(name):
                streaming = is_streaming(query(), self.spark)
        options = {key: value for key, value in options.items() if key not in IGNORED_OPTIONS}
        (SPARK.table if streaming else SPARK.materialized_view)(name=name, **options)(query)
        self.dataset(name, "STREAMING_TABLE" if streaming else "MATERIALIZED_VIEW", private)
        self.flows.append({"name": name, "target": name, "type": "APPEND" if streaming else "COMPLETE"})

    def define_view(self, function, options):
        name = options.pop("name", None) or function.__name__
        self.take_rules(name, function)
        self.views[name] = self.guarded(name, function)
        SPARK.temporary_view(name=name, **options)(self.views[name])
        self.dataset(name, "VIEW", True)
        self.flows.append({"name": name, "target": name, "type": "VIEW"})

    def create_streaming_table(self, name, **options):
        for action, key in (("warn", "expect_all"), ("drop", "expect_all_or_drop"), ("fail", "expect_all_or_fail")):
            self.add_rules(name, options.pop(key, None), action)
        self.streaming_tables[self.full_name(name)] = {k: v for k, v in options.items() if k not in IGNORED_OPTIONS}

    def create_sink(self, name, format, options=None):  # noqa: A002, the name that Databricks has
        SPARK.create_sink(name=name, format=format, options=options)

    def append_flow(self, *, target, name=None, once=False, spark_conf=None, **_):
        def decorate(function):
            def define():
                flow = name or function.__name__
                self.flows.append({"name": flow, "target": target, "type": "APPEND"})
                if target in self.batch_sinks:
                    self.batch_flows.append((flow, target, function))
                    return
                query = self.rows_once(flow, target, function) if once else function
                SPARK.append_flow(target=target, name=flow, spark_conf=spark_conf)(self.guarded(target, query))

            self.later.append(define)
            return function

        return decorate

    def rows_once(self, flow, target, function):
        """The query of a flow with `once=True`. Spark has only flows that read a stream, so the rows of
        the first update stay in a table of their own, and the flow reads this table as a stream."""
        folder = self.state_folder("_once", self.full_name(target), flow)
        folder = self.folder / "_once" / flow if self.run["dry"] else folder
        if not list(folder.glob("_delta_log/*.json")):
            self.use_schema()
            function().write.format("delta").mode("overwrite").save(folder.as_uri())
        return lambda: self.spark.readStream.format("delta").load(folder.as_uri())

    # Batch sinks. Spark pipelines have none, so these flows run after the tables are ready.

    def define_batch_sink(self, function, options):
        self.batch_sinks[options.get("name") or function.__name__] = function

    def run_batch_flows(self):
        self.use_schema()
        for name, query in self.views.items():
            query().createOrReplaceTempView(name)
        for flow, sink, function in self.batch_flows:
            self.event(f"Flow '{flow}' is RUNNING.", "flow_progress", flow_name=flow)
            writer = function().writeStream.queryName(flow).foreachBatch(self.batch_sinks[sink])
            folder = self.state_folder("_sinks", None, flow)
            query = writer.option("checkpointLocation", folder.as_uri()).trigger(availableNow=True).start()
            query.awaitTermination()
            self.event(f"Flow '{flow}' has COMPLETED.", "flow_progress", flow_name=flow)

    # Auto CDC. Spark can only merge into a table whose format has row operations, and Delta Lake
    # does not give them to Spark pipelines. So a streaming table keeps each change, as on
    # Databricks, and the target is computed from these changes.

    def create_auto_cdc_flow(self, target, source, keys, sequence_by, **options):
        if options.pop("once", False):
            raise Unsupported("MiniLake cannot run an Auto CDC flow with once=True.")
        self.add_cdc_flow(target, keys, {**options, "source": source, "sequence_by": expression(sequence_by)})

    def create_auto_cdc_from_snapshot_flow(self, target, source, keys, stored_as_scd_type=1, **options):
        options = {**options, "source": source, "stored_as_scd_type": stored_as_scd_type, "snapshots": True}
        self.add_cdc_flow(target, keys, options)

    def add_cdc_flow(self, target, keys, options):
        flow = {**options, "keys": column_names(keys)}
        for field in ("column_list", "except_column_list"):
            flow[field] = column_names(options.get(field))
            flow[f"track_history_{field}"] = column_names(options.get(f"track_history_{field}"))
        flow["scd"] = str(options.get("stored_as_scd_type") or 1)
        if flow["scd"] not in ("1", "2"):
            raise Unsupported(f"stored_as_scd_type is 1 or 2, not {flow['scd']}.")
        if flow["scd"] == "2" and flow.get("apply_as_truncates") is not None:
            raise Unsupported("apply_as_truncates is only for SCD type 1.")
        self.cdc_flows.setdefault(self.full_name(target), []).append(flow)

    def changes_table(self, target):
        catalog, schema, table = target.split(".")
        return f"{catalog}.{schema}.__apply_changes_storage_{table}"

    def define_cdc(self, target, define_target):
        """Keep the changes of all flows into this target, and compute the target from them."""
        storage, flows = self.changes_table(target), self.cdc_flows[target]
        from_snapshots = any(flow.get("snapshots") for flow in flows)
        if from_snapshots:
            if len(flows) > 1:
                raise Unsupported(f"The target {target} can have one flow from snapshots, and then no other flow.")
            SPARK.materialized_view(name=storage)(self.snapshot_changes(target, storage, flows[0]))
        else:
            SPARK.create_streaming_table(storage)
        self.dataset(storage, "MATERIALIZED_VIEW" if from_snapshots else "STREAMING_TABLE", True)
        for number, flow in enumerate(flows):
            name = flow.get("name") or (f"{target}_{number}" if number else target)
            if from_snapshots:
                self.flows.append({"name": name, "target": target, "type": "SNAPSHOT_CHANGE"})
                continue
            SPARK.append_flow(target=storage, name=f"{storage.rsplit('.', 1)[-1]}_{number}")(
                functools.partial(self.changes, flow)
            )
            self.flows.append({"name": name, "target": target, "type": "CHANGE"})
        define_target(self.guarded(target, functools.partial(self.current_rows, storage, flows[0])))
        self.dataset(target, "STREAMING_TABLE")

    def changes(self, flow):
        self.current = flow["source"]
        source = self.spark.readStream.table(flow["source"])
        if flow.get("where"):
            source = source.where(flow["where"])
        return self.as_changes(flow, source, flow["sequence_by"])

    def as_changes(self, flow, source, sequence):
        """Each row of a source, with its key, its place in the sequence and what it does."""

        def fields(names, excluded):
            if names:
                return F.struct(*(F.col(name) for name in names))
            return F.expr(f"struct(* EXCEPT ({', '.join(f'`{n}`' for n in excluded)}))" if excluded else "struct(*)")

        def condition(name):
            value = expression(flow.get(name))
            return F.lit(False) if value is None else F.coalesce(value, F.lit(False))

        names, without = flow["track_history_column_list"], flow["track_history_except_column_list"]
        if without and flow["column_list"]:
            names, without = [n for n in flow["column_list"] if n.lower() not in lower(without)], None
        elif without:
            # Only columns of the target can start a new period.
            without = [*without, *(n for n in flow["except_column_list"] or [] if n.lower() not in lower(without))]
        tracked = fields(names, without)
        return source.select(
            F.struct(*(F.col(key) for key in flow["keys"])).alias("key"),
            sequence.alias("sequence"),
            condition("apply_as_deletes").alias("deleted"),
            condition("apply_as_truncates").alias("truncated"),
            fields(flow["column_list"], flow["except_column_list"]).alias("data"),
            (tracked if has_tracked(flow) else F.lit(None).cast("string")).alias("tracked"),
        )

    # Snapshots. A snapshot has all rows of its source. MiniLake compares it with the rows that it has
    # already, and keeps the difference as changes in a folder of the pipeline.

    def snapshot_changes(self, target, storage, flow):
        """The query for all changes of the snapshots, for the table that keeps them."""
        folder = self.state_folder("_snapshots", target, target)
        changes, versions = folder / "changes", folder / "versions"

        def kept():
            exists = list(changes.glob("_delta_log/*.json"))
            return self.spark.read.format("delta").load(changes.as_uri()) if exists else None

        def keep(rows, place):
            rows.write.format("delta").mode("append").option("mergeSchema", "true").save(place.as_uri())

        def with_rows(old, rows):
            return old.unionByName(rows, allowMissingColumns=True) if old is not None else rows

        if not callable(flow["source"]):
            now = datetime.now(timezone.utc)

            def query():
                self.current = target
                old = kept()
                return with_rows(old, self.difference(flow, self.spark.read.table(flow["source"]), old, now))

            self.after.append(
                lambda: keep(self.spark.read.table(storage).where(F.col("sequence") == F.lit(now)), changes)
            )
            return query

        self.use_schema()
        last = None
        if list(versions.glob("_delta_log/*.json")):
            last = self.spark.read.format("delta").load(versions.as_uri()).agg(F.max("version")).first()[0]
        while (found := flow["source"](last)) is not None:
            frame, version = found
            if last is not None and not version > last:
                raise Unsupported(f"The snapshot {version} of {target} is not newer than the snapshot {last}.")
            rows = self.difference(flow, frame, kept(), version)
            if self.run["dry"]:
                return lambda: with_rows(kept(), rows)
            keep(rows, changes)
            keep(self.spark.range(1).select(F.lit(version).alias("version")), versions)
            last = version
        if last is None:
            raise Unsupported(f"The function for {target} gave no first snapshot.")
        return kept

    def difference(self, flow, snapshot, old, version):
        """The changes that make a snapshot out of the old changes."""
        rows = self.as_changes(flow, snapshot, F.lit(version))
        if old is None:
            return rows
        newest = Window.partitionBy("key").orderBy(F.col("sequence").desc())
        before = old.withColumn("n", F.row_number().over(newest)).where("n = 1 AND NOT deleted").drop("n")
        both = rows.alias("new").join(before.alias("old"), F.col("new.key").eqNullSafe(F.col("old.key")), "full_outer")
        changed = F.col("old.key").isNull() | (F.to_json("new.data") != F.to_json("old.data"))
        gone = both.where("new.key IS NULL").select(
            F.col("old.key"),
            F.lit(version).alias("sequence"),
            F.lit(True).alias("deleted"),
            F.lit(False).alias("truncated"),
            F.col("old.data"),
            F.col("old.tracked"),
        )
        present = both.where(F.col("new.key").isNotNull() & changed).select("new.*")
        return present.unionByName(gone, allowMissingColumns=True)

    def current_rows(self, storage, flow):
        rows = self.spark.read.table(storage)
        if flow.get("apply_as_truncates") is not None:
            rows = rows.withColumn(
                "cut", F.max(F.when(F.col("truncated"), F.col("sequence"))).over(Window.partitionBy())
            )
            rows = rows.where("NOT truncated AND (cut IS NULL OR sequence > cut)")
        # Two changes with the same sequence: only one of them counts.
        same = Window.partitionBy("key", "sequence").orderBy(F.col("deleted").desc())
        rows = rows.withColumn("n", F.row_number().over(same)).where("n = 1")
        by_time = Window.partitionBy("key").orderBy("sequence")
        tracked = F.col("tracked") if has_tracked(flow) else F.col("data")
        if flow.get("ignore_null_updates"):
            names = flow["column_list"] or self.names_of(flow)
            so_far = by_time.rowsBetween(Window.unboundedPreceding, Window.currentRow)
            rows = rows.withColumn("life", F.sum(F.col("deleted").cast("int")).over(so_far))
            life = (
                Window.partitionBy("key", "life")
                .orderBy("sequence")
                .rowsBetween(Window.unboundedPreceding, Window.currentRow)
            )
            known = [F.last(F.when(~F.col("deleted"), F.col("data")[n]), ignorenulls=True).over(life) for n in names]
            rows = rows.withColumn("data", F.struct(*(c.alias(n) for c, n in zip(known, names, strict=True))))
        if flow["scd"] == "1":
            newest = Window.partitionBy("key").orderBy(F.col("sequence").desc())
            return rows.withColumn("n", F.row_number().over(newest)).where("n = 1 AND NOT deleted").select("data.*")
        rows = rows.withColumn("hash", F.xxhash64(tracked))
        before = {name: F.lag(name).over(by_time) for name in ("hash", "deleted")}
        starts = before["hash"].isNull() | F.col("deleted") | before["deleted"] | (before["hash"] != F.col("hash"))
        rows = rows.withColumn("starts", starts.cast("int"))
        rows = rows.withColumn("period", F.sum("starts").over(by_time))
        periods = rows.groupBy("key", "period").agg(
            F.max_by("data", "sequence").alias("data"),
            F.min("sequence").alias("__START_AT"),
            F.first("deleted").alias("deleted"),
        )
        following = Window.partitionBy("key").orderBy("period")
        periods = periods.withColumn("__END_AT", F.lead("__START_AT").over(following))
        return periods.where("NOT deleted").select("data.*", "__START_AT", "__END_AT")

    def names_of(self, flow):
        """The columns of a source that this pipeline does not make."""
        excluded = {name.lower() for name in flow["except_column_list"] or []}
        if self.full_name(flow["source"]) in self.datasets:
            raise Unsupported(
                "MiniLake needs column_list with ignore_null_updates, because the source is a dataset of this pipeline."
            )
        return [c for c in self.spark.table(flow["source"]).columns if c.lower() not in excluded]

    # The sources

    def analysis(self, flow):
        """In a flow, Spark does not resolve `spark.sql(...)` yet. The tables can come later."""
        return add_pipeline_analysis_context(spark=self.spark, dataflow_graph_id=self.graph, flow_name=flow)

    def load_python(self, path, code):
        module = types.ModuleType(Path(path).stem)
        module.__file__ = path
        sys.modules.setdefault(module.__name__, module)
        # The workers of Spark do not have this module, so its functions go to them as a whole.
        cloudpickle.register_pickle_by_value(sys.modules[module.__name__])
        runtime = dbruntime.Runtime({"path": path, "data_dir": os.environ["MINILAKE_DATA_DIR"], "spark": "connect"})
        dbruntime._runtime = runtime
        module.__dict__.update(runtime.names(), spark=self.spark)
        exec(compile(code, path, "exec"), module.__dict__)

    def load_sql(self, entry):
        views = self.add_files(entry)
        if entry.get("once"):

            def rows():
                for name, read in views.items():
                    read().createOrReplaceTempView(name)
                return self.spark.sql(entry["query"])

            self.append_flow(target=entry["target"], name=entry["name"], once=True)(rows)
            return
        for rule in entry["expectations"]:
            self.add_rules(entry["name"], {rule["name"]: rule["condition"]}, rule["action"])
        if cdc := dict(entry.get("cdc") or {}):
            if snapshot := cdc.pop("snapshot", None):
                cdc["source"] = f"__snapshot_{hashlib.sha256(cdc['target'].encode()).hexdigest()[:8]}"
                SPARK.temporary_view(name=cdc["source"])(lambda: self.spark.sql(snapshot))
                self.create_auto_cdc_from_snapshot_flow(**cdc)
            else:
                self.create_auto_cdc_flow(**cdc)
        if not cdc or entry["kind"] != "CDC":
            self.later.append(lambda: self.define_sql(entry))

    def add_files(self, entry):
        """Make a view for each `read_files` and `read_kafka` of a query. Returns what the views read."""
        views = {}
        for files in entry["files"]:
            options = dict(files["options"])
            infer = options.pop("inferColumnTypes", "false")
            file_format = options.pop("format", None) or options.pop("cloudFiles.format", None)
            file_format = file_format or format_of_files(files["path"])

            def read(files=files, options=options, infer=infer, file_format=file_format, dataset=entry["name"]):
                self.current = self.full_name(dataset)
                if file_format == "kafka":
                    reader = self.spark.readStream if files["stream"] else self.spark.read
                    return reader.format("kafka").options(**options).load()
                if files["stream"]:
                    reader = self.spark.readStream.format("cloudFiles").option("cloudFiles.format", file_format)
                    reader = reader.option("cloudFiles.inferColumnTypes", infer)
                else:
                    reader = self.spark.read.format(file_format).option("inferSchema", infer)
                return reader.options(**options).load(files["path"])

            views[files["view"]] = read
            if not entry.get("once"):
                SPARK.temporary_view(name=files["view"])(read)
        return views

    def define_sql(self, entry):
        kind, name, query = entry["kind"], entry["name"], entry["query"]
        sql = entry["sql"]
        if kind == "STREAMING TABLE" and self.full_name(name) in self.cdc_flows:
            target, view = self.full_name(name), f"__cdc_{self.full_name(name).replace('.', '_')}"
            self.define_cdc(target, lambda rows: SPARK.temporary_view(name=view)(rows))
            sql = sql.replace("STREAMING TABLE", "MATERIALIZED VIEW", 1) + f" AS SELECT * FROM {view}"
        elif kind:
            condition = self.guard_condition(entry.get("target") or name)
            if query and condition:
                query = f"SELECT * FROM (\n{query}\n) WHERE {condition}"
            if kind == "FLOW":
                self.flows.append({"name": name, "target": entry["target"], "type": "APPEND"})
            else:
                views = ("VIEW", "TEMPORARY VIEW")
                self.dataset(name, "VIEW" if kind in views else kind.replace(" ", "_"), bool(entry.get("private")))
                if query:
                    flow = "VIEW" if kind in views else "APPEND" if kind.startswith("STREAM") else "COMPLETE"
                    self.flows.append({"name": name, "target": name, "type": flow})
            sql = f"{sql}\n{query}" if query else sql
        self.registry.register_sql(sql, Path(entry["file"]))

    def define_streaming_tables(self):
        for name, options in self.streaming_tables.items():
            if name not in self.cdc_flows:
                SPARK.create_streaming_table(name, **options)
                self.dataset(name, "STREAMING_TABLE")
                continue
            self.define_cdc(name, lambda rows, n=name, o=options: SPARK.materialized_view(name=n, **o)(rows))
        for target in self.cdc_flows:
            if self.datasets.get(target) is None:
                raise Unsupported(f"The Auto CDC flow needs its target. Create the streaming table '{target}' first.")

    # The update

    def selection(self, names):
        """The names of a selection, with the tables that keep the changes of Auto CDC."""
        chosen = [self.full_name(name) for name in names]
        if unknown := [name for name in chosen if name not in self.datasets]:
            raise Unsupported(f"The pipeline has no dataset '{unknown[0]}'.")
        return chosen + [self.changes_table(name) for name in chosen if name in self.cdc_flows]

    def update(self):
        run = self.run
        catalog, schema = run["catalog"], run["schema"]
        self.graph = create_dataflow_graph(
            self.spark, default_catalog=catalog, default_database=schema, sql_conf=run["configuration"]
        )
        self.registry = SparkConnectGraphElementRegistry(self.spark, self.graph)
        self.install_api()
        # The engine does not show these tables until the datasets are defined. `MiniLakeCatalog` says why.
        made = [name for name, d in self.previous.datasets.items() if d["type"] != "VIEW"] if self.previous else []
        self.spark.conf.set("minilake.hiddenTables", ",".join([*run["tables"], *made]).lower())
        with graph_element_registration_context(self.registry):
            for source in run["sources"]:
                if "code" in source:
                    self.load_python(source["path"], source["code"])
                for entry in source.get("sql", []):
                    self.load_sql(entry)
            for define in self.later:
                define()
            self.define_streaming_tables()
        self.spark.conf.unset("minilake.hiddenTables")
        graph = {"datasets": self.datasets, "flows": self.flows}
        (self.folder / "graph.json").write_text(json.dumps(graph), encoding="utf-8")
        if not self.previous:
            self.event(f"Found {len(self.datasets)} datasets and {len(self.flows)} flows.", "graph_created")
        full, some = self.selection(run["full_refresh"]), self.selection(run["refresh"])
        for dataset in self.datasets if run["full_refresh_all"] else full:
            shutil.rmtree(self.schemas(dataset), ignore_errors=True)
        if not self.previous:
            self.event("Update is RUNNING.")
        events = start_run(
            self.spark,
            self.graph,
            full_refresh=full,
            full_refresh_all=run["full_refresh_all"],
            refresh=some,
            dry=run["dry"],
            storage=self.storage.as_uri(),
        )
        for result in events:
            if "pipeline_event_result" in result:
                self.show(result["pipeline_event_result"].event.message)
        if not run["dry"]:
            for finish in self.after:
                finish()
            if self.batch_flows:
                self.run_batch_flows()
            self.check_quality()

    def drop_graph(self):
        command = pb2.Command()
        command.pipeline_command.drop_dataflow_graph.dataflow_graph_id = self.graph
        self.spark.client.execute_command(command)

    def show(self, message):
        state = FLOW_STATE.search(message)
        more = {"flow_name": state[1].replace("`", "")} if state else {}
        bad = "FAILED" in message or "Error" in message
        if self.previous and not bad:
            return  # the same for each pass of a continuous pipeline
        self.event(message, "flow_progress" if state else "update_progress", "ERROR" if bad else "INFO", **more)

    def check_quality(self):
        """Count the rows that do not meet an expectation, and that stay in their table."""
        for name, rules in self.rules.items():
            kept = [rule for rule in rules if rule["action"] == "warn"]
            if not kept or self.datasets.get(name, {}).get("type") in (None, "VIEW"):
                continue
            counts = [f"count_if(NOT coalesce({rule['condition']}, false))" for rule in kept]
            total, *failed = self.spark.table(name).selectExpr("count(*)", *counts).first()
            if self.quality.get(name) == (total, *failed):
                continue
            self.quality[name] = (total, *failed)
            for rule, bad in zip(kept, failed, strict=True):
                quality = {"name": rule["name"], "dataset": name, "passed_records": total - bad, "failed_records": bad}
                self.event(
                    f"Expectation {rule['name']} of {name}: {bad} of {total} rows in the table do not meet it.",
                    "flow_progress",
                    "WARN" if bad else "INFO",
                    dataset_name=name,
                    details={"flow_progress": {"data_quality": {"expectations": [quality]}}},
                )


def lower(names):
    return {name.lower() for name in names}


def has_tracked(flow):
    return bool(flow["track_history_column_list"] or flow["track_history_except_column_list"])


def is_streaming(frame, spark):
    """Whether a query reads a stream. Spark cannot say it yet: its tables do not exist before the update."""
    plan = str(frame._plan.plan(spark.client))
    return "is_streaming: true" in plan or bool(re.search(r"\bSTREAM\b\s*[(\w`]", plan))


def main():
    os.umask(0)  # MiniLake and other containers use the files of this one, as other users
    run = json.loads((Path(sys.argv[1]) / "run.json").read_text(encoding="utf-8"))
    pipeline = Pipeline(sys.argv[1], run, None)
    try:
        pause = seconds_between(run["configuration"].get("pipelines.trigger.interval", "10 seconds"))
        pipeline.spark = spark = SparkSession.builder.getOrCreate()
        for key, value in run["configuration"].items():
            spark.conf.set(key, value)
        sys.path[:0] = [run["root"], *(str(Path(s["path"]).parent) for s in run["sources"] if "code" in s)]
        os.chdir(run["root"])
        pipeline.update()
        if run["continuous"]:
            pipeline.event(f"The tables have all data. MiniLake looks for new data every {pause} seconds.")
            run.update(full_refresh_all=False, full_refresh=[])
        while run["continuous"]:
            time.sleep(pause)
            pipeline.drop_graph()
            pipeline = Pipeline(sys.argv[1], run, spark, previous=pipeline)
            pipeline.previous.previous = None
            pipeline.update()
        spark.stop()
    except SystemExit:
        raise
    except BaseException as e:
        traceback.print_exc()
        error = {"fatal": True, "exceptions": [{"class_name": type(e).__name__, "message": str(e).strip()}]}
        pipeline.event(f"Update has FAILED: {str(e).strip()}", level="ERROR", error=error)
        sys.exit(1)


if __name__ == "__main__":
    main()
