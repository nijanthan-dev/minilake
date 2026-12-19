"""JSON as Databricks sends it: a field without a value is not there.

Newer Databricks clients, such as the VS Code extension, check the type of each field and refuse a `null`.
"""

from typing import Any

from fastapi.responses import JSONResponse


def without_nulls(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: without_nulls(item) for key, item in value.items() if item is not None}
    # Other lists hold plain values or the rows of a result, where a null is data.
    if isinstance(value, list) and value and isinstance(value[0], dict):
        return [without_nulls(item) for item in value]
    return value


class DatabricksJSONResponse(JSONResponse):
    def render(self, content: Any) -> bytes:
        return super().render(without_nulls(content))
