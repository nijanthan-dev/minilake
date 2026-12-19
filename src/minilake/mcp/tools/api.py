"""MCP tools that reach every call MiniLake serves, and its guides.

The other modules have a tool for the usual work. A tool for each of the 750 calls would fill the
context of an agent, so these find a call, describe it and make it.

`api_index.json` has the names, paths and fields of the calls of the Databricks SDK. Update it
with `scripts/mcp_api_index.py`.
"""

import json
import posixpath
import re
from functools import cache
from pathlib import Path
from typing import Any, Optional
from urllib.parse import unquote

from mcp.server.fastmcp.exceptions import ToolError

from minilake.mcp.client import MinilakeClient, url_name, url_path

_PACKAGE = Path(__file__).parents[2]
_PARAMETER = re.compile(r"\{(\w+)\}")
_TYPE_NAME = re.compile(r"\w+")
_RAW_CALL = re.compile(r"(GET|HEAD|POST|PUT|PATCH|DELETE) (/(?:api|_minilake)/\S+)")
_MAX_ANSWER = 40_000

# These values hold slashes, and the route takes the rest of the path.
_WITH_SLASHES = ("name", "parent", "file_path", "directory_path", "resource")


@cache
def _index() -> dict[str, Any]:
    return json.loads((_PACKAGE / "mcp" / "api_index.json").read_text())


def _shape(path: str) -> str:
    return _PARAMETER.sub("{}", path)


def _words(text: str) -> list[str]:
    return [word.rstrip("s") for word in re.findall(r"[a-z0-9]+", text.lower())]


def _guides() -> dict[str, Path]:
    """The pages of `docs/`, which is `minilake/docs` in the package."""
    folder = _PACKAGE / "docs"
    return {page.relative_to(folder).with_suffix("").as_posix(): page for page in sorted(folder.glob("**/*.md"))}


def _types(names: Any, depth: int) -> dict[str, Any]:
    """The types that a request uses, and the types that these use, down to `depth`."""
    known, found, new = _index()["types"], {}, [names]
    for _ in range(depth):
        used = {name for value in new for name in _TYPE_NAME.findall(json.dumps(value))}
        new = []
        for name in sorted(used & known.keys() - found.keys()):
            found[name] = known[name]
            new.append(known[name])
    return found


class _Calls:
    """The calls of the SDK, and those of them that this MiniLake serves."""

    def __init__(self, client: MinilakeClient) -> None:
        self._client = client
        self._served: Optional[dict[str, list[list[str]]]] = None

    def serves(self, method: str, path: str) -> bool:
        if self._served is None:
            self._served = {}
            for served_method, served_path in self._client.operations:
                self._served.setdefault(served_method, []).append(_shape(served_path).split("/"))
        parts = _shape(path).split("/")
        return any(
            len(served) == len(parts) and all(a in (b, "{}") for a, b in zip(served, parts, strict=True))
            for served in self._served.get(method, [])
        )

    def get(self, name: str) -> dict[str, Any]:
        calls = _index()["calls"]
        if call := calls.get(name):
            return call
        if match := _RAW_CALL.fullmatch(name):
            return {"method": match[1], "path": match[2]}
        service, _, method = name.rpartition(".")
        near = [known for known in calls if known.startswith(f"{service}.")] or [
            known for known in calls if known.endswith(f".{method}")
        ]
        hint = f" Calls with a similar name: {', '.join(near[:20])}." if near else " Find it with find_api."
        raise ToolError(f"There is no call {name!r}.{hint}")


def register(mcp: Any, client: MinilakeClient) -> None:
    calls = _Calls(client)

    @mcp.tool()
    async def find_api(query: str, include_not_served: bool = False, max_results: int = 25) -> dict[str, Any]:
        """Find a call of the Databricks API by words, such as "repair run" or "external location".

        Each result has the name of the call in the Databricks SDK for Python, its method and its
        path. Continue with `describe_api`, then with `call_api`. Calls of the account API start
        with `account.`. Set `include_not_served` to see also what minilake does not emulate.
        """
        wanted = _words(query)
        if not wanted:
            raise ToolError("Give one or more words, such as 'alert' or 'cluster policy'.")
        ranked = []
        for name, call in _index()["calls"].items():
            own, words = _words(name), _words(f"{name} {call['path']}")
            if not all(any(word.startswith(want) for word in words) for want in wanted):
                continue
            exact = sum(want in own for want in wanted)
            ranked.append((-exact, "legacy" in own, "account" in own, len(own), name, call))
        ranked.sort(key=lambda item: item[:5])
        found = []
        for *_, name, call in ranked:
            served = calls.serves(call["method"], call["path"])
            if served or include_not_served:
                found.append({"call": name, "method": call["method"], "path": call["path"], "served": served})
        for method, path in client.operations:  # MiniLake's own routes, such as GET /_minilake/services.
            if path.startswith("/_minilake") and all(any(w.startswith(want) for w in _words(path)) for want in wanted):
                found.append({"call": f"{method} {path}", "method": method, "path": path, "served": True})
        result: dict[str, Any] = {"calls": found[:max_results], "total": len(found)}
        if not found:
            result["hint"] = (
                f"minilake does not serve the {len(ranked)} calls with these words."
                if ranked
                else "No call has all of these words. Use fewer words."
            )
        return result

    @mcp.tool()
    async def describe_api(call: str, depth: int = 2) -> dict[str, Any]:
        """Show the fields of a call, before you make it with `call_api`.

        `call` is a name from `find_api`, such as `jobs.create`. A `*` marks a field that is
        necessary. `[Task]` is a list of `Task`, and `{str}` is a map from text to text. `types`
        explains the types: a map of fields, or the list of permitted values. With a larger
        `depth`, it also explains the types in those types.
        """
        known = calls.get(call)
        request = {
            "path": _PARAMETER.findall(known["path"]),
            "query": known.get("query", {}),
            "body": known.get("body", {}),
        }
        return {
            "call": call,
            "method": known["method"],
            "url": known["path"],
            "served": calls.serves(known["method"], known["path"]),
            "arguments": {place: fields for place, fields in request.items() if fields},
            "returns": known.get("returns"),
            "types": _types([request["query"], request["body"]], max(1, min(depth, 6))),
        }

    @mcp.tool()
    async def call_api(call: str, arguments: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        """Make any call that minilake serves.

        `call` is a name from `find_api`, such as `jobs.repair_run`. `arguments` has the values of
        the path, the query and the body together, with the names that `describe_api` shows:
        `{"run_id": 1, "rerun_all_failed_tasks": true}`. Values in the body use the JSON form
        of the REST API.

        `call` can also be a method and a path, such as `GET /_minilake/services`. Then `arguments` is
        the query of a GET or a DELETE, and the body of the others.

        It changes data as the call does, without a question. It does not read the value of a
        secret. To upload a file, use `upload_file`.
        """
        known, values = calls.get(call), dict(arguments or {})
        method, path = known["method"], known["path"]
        missing = [name for name in _PARAMETER.findall(path) if name not in values]
        places = {place: known.get(place, {}) for place in ("query", "body")}
        for fields in places.values():
            if isinstance(fields, dict):
                missing += [name for name, kind in fields.items() if kind.endswith("*") and name not in values]
        if missing:
            raise ToolError(f"{call} also needs: {', '.join(missing)}. See describe_api.")
        path = _PARAMETER.sub(
            lambda match: (url_path if match[1] in _WITH_SLASHES else url_name)(str(values.pop(match[1]))), path
        )
        if posixpath.normpath(unquote(path.partition("?")[0])) == "/api/2.0/secrets/get":
            raise ToolError("The value of a secret does not go to a model. Job code reads it with dbutils.secrets.get.")

        query: dict[str, Any] = {}
        if call not in _index()["calls"]:
            if method in ("GET", "HEAD", "DELETE"):
                query, values = values, {}
        else:
            query = {name: values.pop(name) for name in places["query"] if name in values}
            body = places["body"]
            # A type in place of fields means that the body is one object, which can also come whole.
            allowed = body if isinstance(body, dict) else _index()["types"].get(body.rstrip("*"))
            if isinstance(allowed, dict) and (unknown := [name for name in values if name not in allowed]):
                names = ", ".join([*_PARAMETER.findall(known["path"]), *places["query"], *allowed])
                raise ToolError(f"{call} has no field {', '.join(unknown)}. It has: {names or 'no fields'}.")
        answer = await client.request(
            method,
            path,
            params=query or None,
            json=values if values or method in ("POST", "PUT", "PATCH") else None,
        )
        text = answer if isinstance(answer, str) else json.dumps(answer)
        if len(text) > _MAX_ANSWER:
            return {
                "truncated": f"The answer has {len(text)} characters. Ask for less, for example with a page size.",
                "start": text[:_MAX_ANSWER],
            }
        return {"result": answer}

    @mcp.tool()
    async def read_docs(page: Optional[str] = None, search: Optional[str] = None) -> dict[str, Any]:
        """Read the guides of minilake: how to use each part, and what differs from Databricks.

        Without arguments, it lists the pages. `page` gives one page, such as `serverless`.
        `search` gives the lines of all pages with that text.
        """
        guides = _guides()
        if page is not None:
            if page not in guides:
                raise ToolError(
                    f"There is no page {page!r}. Pages: {', '.join(guides) or 'none in this installation'}."
                )
            return {"page": page, "text": guides[page].read_text()}
        if search:
            lines = [
                {"page": name, "line": line.strip()}
                for name, path in guides.items()
                for line in path.read_text().splitlines()
                if search.lower() in line.lower()
            ]
            return {"lines": lines[:40], "total": len(lines)}
        return {"pages": {name: path.read_text().partition("\n")[0].lstrip("# ") for name, path in guides.items()}}

    @mcp.resource("minilake://docs/{page}", mime_type="text/markdown")
    def docs(page: str) -> str:
        """One guide of minilake. The `read_docs` tool lists the pages."""
        guides = _guides()
        name = unquote(page)
        if name not in guides:
            raise ValueError(f"There is no page {name!r}. Pages: {', '.join(guides)}")
        return guides[name].read_text()
