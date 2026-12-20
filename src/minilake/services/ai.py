"""`ai_query` and embeddings, with a model server that the user runs.

Databricks has its own models. MiniLake has none, so both are off until the user sets
MINILAKE_AI_URL to an OpenAI-compatible server. The address must be on this machine or in a private
network: the requests can hold the data of the user, and MiniLake never sends that to the internet.
"""

import asyncio
import ipaddress
import json
import logging
import socket
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

import httpx
from fastapi import APIRouter

from minilake.config import settings
from minilake.errors import DatabricksError
from minilake.models.ai import AiQueryRequest, AiQueryResponse

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/_minilake/ai", tags=["ai"])

_TIMEOUT_SECONDS = 600


def _setting_error(message: str) -> DatabricksError:
    return DatabricksError("INVALID_PARAMETER_VALUE", message)


async def _local_address(user: str = "ai_query") -> str:
    """The address of the model server. Raises if it is not set, or not local."""
    url = settings.ai_url.strip().rstrip("/")
    if not url:
        raise _setting_error(
            f"{user} needs a model server. Set MINILAKE_AI_URL to one that you run, for example "
            "http://host.docker.internal:11434/v1 for a server on the machine that runs Docker"
        )
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise _setting_error("MINILAKE_AI_URL must start with http:// or https:// and have a host")
    try:
        found = await asyncio.to_thread(socket.getaddrinfo, parts.hostname, None)
    except OSError as e:
        raise _setting_error(f"Cannot find the host '{parts.hostname}' of MINILAKE_AI_URL: {e}") from e
    for address in {entry[4][0].split("%")[0] for entry in found}:
        ip = ipaddress.ip_address(address)
        if not (ip.is_loopback or ip.is_private or ip.is_link_local):
            raise _setting_error(
                f"MINILAKE_AI_URL points to '{parts.hostname}', which is not on this machine or in a private network. "
                "MiniLake does not send data to the internet"
            )
    return url


def _json_schema(ddl: str) -> Dict[str, Any]:
    """The JSON schema for a type such as `STRUCT<name: STRING, tags: ARRAY<STRING>>`."""
    from sqlglot import exp

    def convert(node: exp.Expression) -> Dict[str, Any]:
        kind = node.this
        if kind == exp.DataType.Type.STRUCT:
            fields = {field.name: convert(field.args["kind"]) for field in node.expressions}
            if not fields:
                raise ValueError("a STRUCT needs fields")
            return {"type": "object", "properties": fields, "required": list(fields), "additionalProperties": False}
        if kind == exp.DataType.Type.ARRAY:
            return {"type": "array", "items": convert(node.expressions[0])}
        if kind == exp.DataType.Type.BOOLEAN:
            return {"type": "boolean"}
        if kind in exp.DataType.INTEGER_TYPES:
            return {"type": "integer"}
        return {"type": "number" if kind in exp.DataType.NUMERIC_TYPES else "string"}

    return convert(exp.DataType.build(ddl, dialect="databricks"))


def _response_format(text: str) -> Optional[Dict[str, Any]]:
    """A JSON text as it is. Databricks also takes the type of the answer."""
    if not text.strip():
        return None
    try:
        if text.lstrip().startswith("{"):
            return json.loads(text)
        schema = _json_schema(text)
    except Exception as e:
        raise _setting_error(f"The parameter 'responseFormat' of ai_query is not valid: {e}") from e
    return {"type": "json_schema", "json_schema": {"name": "response", "schema": schema, "strict": True}}


def _messages(request: str) -> Any:
    """`request` is a prompt, or a JSON object that already has the messages."""
    if request.lstrip().startswith("{"):
        try:
            messages = json.loads(request).get("messages")
        except ValueError:
            messages = None
        if isinstance(messages, list):
            return messages
    return [{"role": "user", "content": request}]


@router.post("/query", response_model=AiQueryResponse)
async def ai_query(req: AiQueryRequest) -> AiQueryResponse:
    """Send one request to the model. An error of the model server comes back as `error`."""
    url = await _local_address()
    parameters = {name: value for name, value in req.model_parameters.items() if value is not None}
    body = {"temperature": 0.0, **parameters, "model": settings.ai_model or req.endpoint}
    body["messages"] = _messages(req.request)
    if response_format := _response_format(req.response_format):
        body["response_format"] = response_format
    try:
        # No proxy and no redirect: the data must stay at the address that was checked.
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=_TIMEOUT_SECONDS) as client:
            answer = await client.post(f"{url}/chat/completions", json=body)
        if answer.status_code != 200:
            return AiQueryResponse(
                error=f"The model server returned HTTP status {answer.status_code}: {answer.text[:500]}"
            )
        return AiQueryResponse(response=answer.json()["choices"][0]["message"]["content"] or "")
    except httpx.HTTPError as e:
        hint = ""
        if urlsplit(url).hostname in ("localhost", "127.0.0.1", "::1"):
            hint = ". In a container, localhost is the container itself. Use host.docker.internal in MINILAKE_AI_URL"
        return AiQueryResponse(error=f"Cannot reach the model server: {type(e).__name__}{hint}")
    except (ValueError, LookupError, TypeError):
        return AiQueryResponse(error="The answer of the model server does not have the format of OpenAI")


_EMBEDDING_BATCH = 64


async def embeddings(endpoint: str, texts: List[str]) -> List[List[float]]:
    """One vector for each text, from the model server. Raises if there is no server, or no answer."""
    url = await _local_address("An index that makes its own embeddings")
    model = settings.ai_embedding_model or endpoint
    found: List[List[float]] = []
    try:
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=_TIMEOUT_SECONDS) as client:
            for start in range(0, len(texts), _EMBEDDING_BATCH):
                some = texts[start : start + _EMBEDDING_BATCH]
                answer = await client.post(f"{url}/embeddings", json={"model": model, "input": some})
                if answer.status_code != 200:
                    raise _setting_error(
                        f"The model server returned HTTP status {answer.status_code} for the embedding model '{model}': "
                        f"{answer.text[:500]}"
                    )
                vectors = [one["embedding"] for one in sorted(answer.json()["data"], key=lambda one: one["index"])]
                if len(vectors) != len(some):
                    raise ValueError("wrong number of vectors")
                found += vectors
    except httpx.HTTPError as e:
        raise _setting_error(f"Cannot reach the model server of MINILAKE_AI_URL: {type(e).__name__}") from e
    except (ValueError, LookupError, TypeError) as e:
        raise _setting_error("The answer of the model server does not have the format of OpenAI") from e
    return found
