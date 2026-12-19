"""Pydantic models for ai_query."""

from typing import Any, Dict, Optional

from pydantic import BaseModel


class AiQueryRequest(BaseModel):
    endpoint: str
    request: str
    model_parameters: Dict[str, Any] = {}
    response_format: str = ""

    model_config = {"protected_namespaces": ()}


class AiQueryResponse(BaseModel):
    response: Optional[str] = None
    error: Optional[str] = None
