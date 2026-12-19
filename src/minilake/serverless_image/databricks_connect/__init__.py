"""`databricks.connect` for local runs: the same entry point, on the open source Spark client.

This is MiniLake's own code, not the Databricks Connect package. It gives code that starts with
`DatabricksSession.builder...getOrCreate()` a session on the local engine, without changes.
"""

import os

from pyspark.sql import SparkSession

__all__ = ["DatabricksSession"]


class _Builder:
    """Accepts the calls that choose a Databricks compute. There is only one engine here."""

    def __init__(self):
        self._options = {}
        self._remote = None

    def remote(self, conn_string=None, **_kwargs):
        if conn_string:
            self._remote = conn_string
        return self

    def config(self, key=None, value=None, **_kwargs):
        if key is not None:
            self._options[key] = value
        return self

    def appName(self, name):
        return self.config("spark.app.name", name)

    def _same_engine(self, *_args, **_kwargs):
        return self

    serverless = clusterId = profile = host = token = sdkConfig = userAgent = _same_engine
    validateSession = withEnvironment = _same_engine

    def _session_builder(self):
        address = self._remote or os.environ.get("SPARK_REMOTE") or "sc://localhost:15002"
        builder = SparkSession.builder.remote(address)
        for key, value in self._options.items():
            builder = builder.config(key, value)
        return builder

    def getOrCreate(self):
        return self._session_builder().getOrCreate()

    def create(self):
        return self._session_builder().create()


class _BuilderProperty:
    def __get__(self, instance, owner):
        return _Builder()


class DatabricksSession:
    builder = _BuilderProperty()
