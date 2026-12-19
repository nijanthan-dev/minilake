"""Runs at the start of each kernel of the embedded JupyterLab, and gives it `dbutils`."""

import sys

from minilake.serverless_image import dbruntime

# The Databricks SDK finds `dbutils` here: `from databricks.sdk.runtime import dbutils`.
sys.modules.setdefault("dbruntime", dbruntime)
dbutils = dbruntime.current_runtime().dbutils

del sys, dbruntime
