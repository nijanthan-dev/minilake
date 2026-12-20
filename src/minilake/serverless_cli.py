"""`minilake serverless ...`: create, list and delete local serverless instances.

The commands talk to a running MiniLake server.
"""

import argparse
import sys
import time
from typing import Any, List

import httpx

from minilake.config import settings

_INSTANCES = "/_minilake/serverless/instances"


def main(argv: List[str]) -> int:
    parser = argparse.ArgumentParser(prog="minilake serverless", description="Local Databricks serverless compute")
    parser.add_argument(
        "--url", default=f"http://127.0.0.1:{settings.port}", help="Address of MiniLake (default: %(default)s)"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create", help="Start an instance, and wait until it is ready")
    create.add_argument("--version", default="6", help="Environment version: 4, 5 or 6 (default: 6)")
    create.add_argument("--name", help="Name of the instance (default: serverless-<version>)")
    create.add_argument("--port", type=int, help="Port on this machine (default: the first free one from 15002)")
    create.add_argument(
        "--dependency", action="append", default=[], help="A library to add, as in a requirements file. Can repeat"
    )
    commands.add_parser("list", help="Show the instances")
    delete = commands.add_parser("delete", help="Stop and remove an instance")
    delete.add_argument("name")
    args = parser.parse_args(argv)

    # No proxy from the environment: the server is on this machine or in the same network.
    with httpx.Client(base_url=args.url, timeout=60, trust_env=False) as client:
        try:
            if args.command == "create":
                return _create(client, args)
            if args.command == "delete":
                call(client, "DELETE", f"{_INSTANCES}/{args.name}")
                print(f"Deleted {args.name}")
                return 0
            return _list(client)
        except httpx.TransportError as e:
            print(f"Cannot reach MiniLake at {args.url}: {e}. Start it first, or use --url.", file=sys.stderr)
        except RuntimeError as e:
            print(e, file=sys.stderr)
    return 1


def call(client: httpx.Client, method: str, path: Any, **kwargs: Any) -> Any:
    """The answer of MiniLake. Raises RuntimeError with its message."""
    response = client.request(method, path, **kwargs)
    if response.is_error:
        try:
            message = response.json()["message"]
        except (ValueError, KeyError, TypeError):
            message = f"HTTP {response.status_code}"
        raise RuntimeError(message)
    return response.json()


def _create(client: httpx.Client, args: argparse.Namespace) -> int:
    body = {"environment_version": args.version, "dependencies": args.dependency}
    body.update({key: value for key, value in (("name", args.name), ("port", args.port)) if value})
    instance = call(client, "POST", _INSTANCES, json=body)
    shown = None
    while instance["state"] == "PENDING":
        if instance["state_message"] != shown:
            shown = instance["state_message"]
            print(f"{shown}...", flush=True)
        time.sleep(0.5)
        instance = call(client, "GET", f"{_INSTANCES}/{instance['name']}")
    if instance["state"] != "RUNNING":
        print(instance["state_message"], file=sys.stderr)
        return 1
    print(f"{instance['name']} is ready, with serverless environment version {instance['environment_version']}.")
    print(f'Connect from Python 3.12:  SparkSession.builder.remote("{instance["url"]}").getOrCreate()')
    print(f"Open Python inside it:     docker exec -it {instance['container_name']} python")
    return 0


def _list(client: httpx.Client) -> int:
    instances = call(client, "GET", _INSTANCES)["instances"]
    if not instances:
        print("No serverless instances. Start one with: minilake serverless create --version 6")
    for i in instances:
        print(f"{i['name']:<24} version {i['environment_version']}  {i['state']:<8} {i['url']}  {i['state_message']}")
    return 0
