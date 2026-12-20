"""Programs that MiniLake starts in the container of a serverless environment.

They run there as plain scripts, so they import nothing from MiniLake.
"""

from pathlib import Path

PIPELINE = Path(__file__).with_name("pipeline.py")
DBT = Path(__file__).with_name("dbt_task.py")
