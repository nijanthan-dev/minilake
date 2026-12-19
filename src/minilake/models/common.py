"""Common Pydantic models shared across service groups."""

from typing import TypeVar

from pydantic import BaseModel

T = TypeVar("T")


class ErrorResponse(BaseModel):
    """Standard Databricks API error response."""

    error_code: str
    message: str
