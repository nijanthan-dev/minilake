#!/usr/bin/env python3
"""Write `src/minilake/mcp/api_index.json`: the calls of the Databricks SDK, for the MCP tools.

An agent finds a call there by its name in the SDK, and gets its path, its fields and their
types. The index has only names and types, which the program reads from the source code of the
installed `databricks-sdk`. Run it again after an update of the SDK:

    uv run python scripts/mcp_api_index.py
"""

import ast
import importlib.metadata
import json
import re
import sys
from pathlib import Path
from typing import Any, Optional

from cli_coverage import _GLUED_PARAM_RE, REPO_ROOT, _with_resource_name, sdk_service_dir

OUTPUT = REPO_ROOT / "src" / "minilake" / "mcp" / "api_index.json"

_LIST = re.compile(r"^(?:List|Iterator|Iterable)\[(.*)\]$")
_DICT = re.compile(r"^Dict\[\w+, ?(.*)\]$")
_NAME = re.compile(r"[A-Za-z_]\w*")


def _type(annotation: Optional[ast.expr]) -> str:
    """The type of a field in short form: `str`, `[Task]`, `{str}` for a map."""
    if annotation is None:
        return "any"
    text = ast.unparse(annotation).replace("'", "").replace('"', "")
    while text.startswith("Optional[") and text.endswith("]"):
        text = text[len("Optional[") : -1]
    for pattern, form in ((_LIST, "[{}]"), (_DICT, "{{{}}}")):
        if match := pattern.match(text):
            return form.format(_type(ast.parse(match[1], mode="eval").body))
    return {"Any": "any", "datetime": "timestamp", "dict": "{any}", "list": "[any]"}.get(text, text.split(".")[-1])


def _assigned(function: ast.AST, target: str) -> dict[str, str]:
    """`body["run_id"] = run_id` gives {"run_id": "run_id"}: the key in JSON, and the name in Python."""
    found = {}
    for node in ast.walk(function):
        if not isinstance(node, ast.Assign) or not isinstance(node.targets[0], ast.Subscript):
            continue
        item = node.targets[0]
        if isinstance(item.value, ast.Name) and item.value.id == target and isinstance(item.slice, ast.Constant):
            names = [n.attr for n in ast.walk(node.value) if isinstance(n, ast.Attribute) and n.attr != "as_dict"]
            names += [n.id for n in ast.walk(node.value) if isinstance(n, ast.Name) and n.id not in ("self", "v")]
            found[item.slice.value] = next((n for n in names if n not in ("value", "isoformat")), item.slice.value)
    return found


def _read_type(node: ast.ClassDef) -> Any:
    """The fields of a dataclass, or the values of an enum. None for another class."""
    if any(isinstance(base, ast.Name) and base.id == "Enum" for base in node.bases):
        return [item.value.value for item in node.body if isinstance(item, ast.Assign)]
    fields = {
        item.target.id: _type(item.annotation) + ("" if item.value else "*")
        for item in node.body
        if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name)
    }
    as_dict = next((f for f in node.body if isinstance(f, ast.FunctionDef) and f.name == "as_dict"), None)
    if as_dict is None:
        return None
    return {key: fields.get(name, "any") for key, name in _assigned(as_dict, "body").items()}


def _read_call(function: ast.FunctionDef, source: str, offset: int) -> Optional[dict[str, Any]]:
    """The HTTP call that a method of the SDK makes. None if it makes none."""
    calls = [
        node
        for node in ast.walk(function)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "do"
    ]
    if not calls or len(calls[0].args) < 2 or not isinstance(calls[0].args[0], ast.Constant):
        return None
    call = calls[0]
    path = ast.unparse(call.args[1]).removeprefix("f").strip("'\"")
    # `{_escape_multi_segment_path_parameter(file_path)}` is `{file_path}`.
    path = re.sub(r"\{\w+\((\w+)\)\}", r"{\1}", path)
    path = (
        path.replace("{self._api.account_id}", "{account_id}").replace(".value}", "}").replace("{name_arg}", "{name}")
    )
    if not path.startswith("/api/"):
        return None
    path = _GLUED_PARAM_RE.sub("/{", _with_resource_name(path, source, offset))
    arguments = [*function.args.args[1:], *function.args.kwonlyargs]
    required = {a.arg for a in function.args.args[1 : len(function.args.args) - len(function.args.defaults)]}
    required |= {a.arg for a, d in zip(function.args.kwonlyargs, function.args.kw_defaults, strict=True) if d is None}
    types = {a.arg: _type(a.annotation) + ("*" if a.arg in required else "") for a in arguments}
    result: dict[str, Any] = {"method": call.args[0].value, "path": path}
    if query := {k: types.get(v, "str") for k, v in _assigned(function, "query").items()}:
        result["query"] = query
    if body := {k: types.get(v, "any") for k, v in _assigned(function, "body").items()}:
        result["body"] = body
    else:
        for node in ast.walk(function):
            # `body = alert.as_dict()`: the body is the whole object.
            if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "body" and "as_dict" in ast.dump(node):
                name = next(n.id for n in ast.walk(node.value) if isinstance(n, ast.Name))
                result["body"] = types.get(name, "any")
    returns = _type(function.returns)
    if returns not in ("any", "None"):
        result["returns"] = re.sub(r"^Wait\[(.*)\]$", r"\1", returns)
    return result


def _client_names() -> dict[str, list[str]]:
    """The names of each API class on the clients: {"JobsAPI": ["jobs"]}."""
    import databricks.sdk as sdk

    names: dict[str, list[str]] = {}

    def add(owner: type, prefix: str) -> None:
        for name, member in vars(owner).items():
            annotation = member.fget.__annotations__.get("return") if isinstance(member, property) else None
            if name.startswith("_") or annotation is None:
                continue
            module = vars(sys.modules[owner.__module__])
            api = module.get(annotation) or eval(annotation, module) if isinstance(annotation, str) else annotation
            if not isinstance(api, type):
                continue
            # `JobsExt` adds methods to `JobsAPI`, which makes the calls.
            for base in api.__mro__:
                if base.__module__.startswith("databricks.sdk.service") and base.__name__.endswith("API"):
                    names.setdefault(base.__name__, []).append(prefix + name)
                    add(base, f"{prefix}{name}.")

    add(sdk.WorkspaceClient, "")
    add(sdk.AccountClient, "account.")
    return names


def _names_in(value: Any) -> set[str]:
    return set(_NAME.findall(json.dumps(value)))


def build() -> dict[str, Any]:
    names, types, calls = _client_names(), {}, {}
    for path in sorted(sdk_service_dir().glob("*.py")):
        source = path.read_text()
        lines = [0]
        for line in source.splitlines(keepends=True):
            lines.append(lines[-1] + len(line))
        for node in ast.parse(source).body:
            if not isinstance(node, ast.ClassDef):
                continue
            if not node.name.endswith("API"):
                if (found := _read_type(node)) is not None:
                    types.setdefault(node.name, found)
                continue
            for function in node.body:
                if not isinstance(function, ast.FunctionDef) or function.name.startswith("_"):
                    continue
                if call := _read_call(function, source, lines[function.end_lineno or 0]):
                    for name in names.get(node.name, []):
                        calls[f"{name}.{function.name}"] = call
    used: set[str] = set()
    new = {name for call in calls.values() for name in _names_in([call.get("body"), call.get("query")])} & types.keys()
    while new:
        used |= new
        new = {name for known in new for name in _names_in(types[known])} & types.keys() - used
    return {
        "sdk": importlib.metadata.version("databricks-sdk"),
        "calls": dict(sorted(calls.items())),
        "types": {name: types[name] for name in sorted(used)},
    }


if __name__ == "__main__":
    index = build()
    with Path(OUTPUT).open("w") as file:
        json.dump(index, file, separators=(",", ":"), ensure_ascii=False)
        file.write("\n")
    print(f"{len(index['calls'])} calls and {len(index['types'])} types of SDK {index['sdk']}: {OUTPUT}")
