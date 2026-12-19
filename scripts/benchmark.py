"""Compare the speed of MiniLake source trees, end to end, over loopback.

Each tree gets its own server process, a temporary data folder and synthetic data. The runs
alternate between the trees, so a change in the load of the machine affects all of them.

    .venv/bin/python scripts/benchmark.py --tree before=../minilake-old --tree after=. \
        --runs 30 --json result.json

The table shows wall time in the client (p50 and p95), CPU time of the server process tree for
one operation, the size of the reply, and the highest memory use of the server process tree.
Nothing leaves the machine: the server listens on 127.0.0.1, and Spark prewarming and the
notebook server are off.
"""

import argparse
import asyncio
import json
import logging
import os
import platform
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx
import psutil
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format
from mcp import ClientSession
from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

logging.disable(logging.WARNING)

ROWS = 100_000
PREVIEW_ROWS = 200
BIG_SQL = (
    "SELECT i AS id, DATE '2024-01-01' + (i % 100)::INTEGER AS day, [i, i + 1] AS tags "
    f"FROM range({ROWS}) AS generated(i)"
)
SMALL_SQL = "SELECT 1 AS id, 'fixture' AS label"


class Server:
    """One MiniLake server process, started from the source tree under test."""

    def __init__(self, tree: Path, extra_env: dict[str, str] | None = None) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self._data = tempfile.TemporaryDirectory(prefix="minilake-bench-")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("MINILAKE_", "DATABRICKS_"))}
        env |= {
            "PYTHONPATH": str(tree.resolve() / "src"),
            "MINILAKE_DATA_DIR": self._data.name,
            "MINILAKE_SPARK_PREWARM": "0",
            "MINILAKE_NOTEBOOK": "0",
            "MINILAKE_MCP": "1",
        } | (extra_env or {})
        started = time.perf_counter()
        self._process = subprocess.Popen(
            [sys.executable, "-m", "minilake.cli", "--host", "127.0.0.1", "--port", str(self.port)],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            cwd=self._data.name,
        )
        while True:
            try:
                if httpx.get(f"{self.url}/_minilake/ready", timeout=1).status_code == 200:
                    break
            except httpx.TransportError:
                pass
            if self._process.poll() is not None:
                raise RuntimeError(f"the server of {tree} stopped with code {self._process.returncode}")
            time.sleep(0.005)
        self.startup_ms = (time.perf_counter() - started) * 1000
        # A search for child processes reads the whole process table, so it happens only once.
        # Without Spark and the notebook server, the server starts none later.
        main = psutil.Process(self._process.pid)
        self._processes = [main, *main.children(recursive=True)]

    def cpu_seconds(self) -> float:
        times = [p.cpu_times() for p in self._processes]
        return sum(t.user + t.system for t in times)

    def rss(self) -> int:
        return sum(p.memory_info().rss for p in self._processes)

    def stop(self) -> None:
        self._process.terminate()
        self._process.wait(timeout=20)
        self._data.cleanup()


class PeakMemory:
    """Highest resident memory of a server while the block runs."""

    def __init__(self, server: Server) -> None:
        self._server, self._stop, self.peak = server, threading.Event(), server.rss()

    def _sample(self) -> None:
        while not self._stop.wait(0.005):
            self.peak = max(self.peak, self._server.rss())

    def __enter__(self) -> "PeakMemory":
        self._thread = threading.Thread(target=self._sample, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._thread.join()


class Workloads:
    """The operations to measure. Each returns the size of its reply in bytes."""

    def __init__(self, server: Server) -> None:
        self.server = server
        self.http = httpx.Client(base_url=server.url, timeout=120, headers={"Authorization": "Bearer synthetic"})
        self.sdk = WorkspaceClient(host=server.url, token="synthetic", auth_type="pat")
        self.warehouse = self.sdk.warehouses.create(name="bench", cluster_size="Small").id
        self.sdk.catalogs.create(name="bench")
        for i in range(20):
            self.sdk.schemas.create(name=f"s{i}", catalog_name="bench")

    def _post(self, statement: str, **body: object) -> httpx.Response:
        reply = self.http.post(
            "/api/2.0/sql/statements", json={"warehouse_id": self.warehouse, "statement": statement, **body}
        )
        reply.raise_for_status()
        return reply

    def _export(self, fmt: Format) -> int:
        done = self.sdk.statement_execution.execute_statement(
            statement=BIG_SQL, warehouse_id=self.warehouse, disposition=Disposition.EXTERNAL_LINKS, format=fmt
        )
        data = self.http.get(done.result.external_links[0].external_link)
        data.raise_for_status()
        return len(data.content)

    def sdk_small_query(self) -> int:
        done = self.sdk.statement_execution.execute_statement(statement=SMALL_SQL, warehouse_id=self.warehouse)
        assert done.result.data_array
        return len(json.dumps(done.as_dict()))

    def http_small_query(self) -> int:
        return len(self._post(SMALL_SQL).content)

    def full_result_json(self) -> int:
        reply = self._post(BIG_SQL)
        assert len(reply.json()["result"]["data_array"]) == ROWS
        return len(reply.content)

    def preview(self) -> int:
        """The first rows of a large result, as the SQL editor and `run_sql` ask for them."""
        reply = self._post(BIG_SQL, row_limit=PREVIEW_ROWS)
        assert len(reply.json()["result"]["data_array"]) >= PREVIEW_ROWS
        return len(reply.content)

    def metadata_list(self) -> int:
        reply = self.http.get("/api/2.1/unity-catalog/schemas", params={"catalog_name": "bench"})
        assert len(reply.json()["schemas"]) >= 20
        return len(reply.content)

    def export_csv(self) -> int:
        return self._export(Format.CSV)

    def export_arrow(self) -> int:
        return self._export(Format.ARROW_STREAM)

    def metadata_during_query(self) -> int:
        """A metadata read that starts while the server works on a large result."""
        query = threading.Thread(
            target=lambda: httpx.post(
                f"{self.server.url}/api/2.0/sql/statements",
                json={"warehouse_id": self.warehouse, "statement": BIG_SQL, "row_limit": PREVIEW_ROWS},
                timeout=120,
            )
        )
        query.start()
        time.sleep(0.01)
        started = time.perf_counter()
        size = self.metadata_list()
        self.wall_ms = (time.perf_counter() - started) * 1000
        query.join()
        return size


class McpWorkloads:
    """One MCP session, kept open in its own event loop, as an agent keeps it open."""

    def __init__(self, server: Server, warehouse: str) -> None:
        self._server, self._warehouse = server, warehouse
        self._loop = asyncio.new_event_loop()
        self._ready, self._close = threading.Event(), asyncio.Event()
        self._thread = threading.Thread(target=self._loop.run_until_complete, args=(self._serve(),), daemon=True)
        self._thread.start()
        if not self._ready.wait(30):
            raise RuntimeError("no MCP session")

    async def _serve(self) -> None:
        async with create_mcp_http_client(timeout=httpx.Timeout(120)) as http:
            async with streamable_http_client(f"{self._server.url}/mcp", http_client=http) as (read, write, _):
                async with ClientSession(read, write) as self._session:
                    await self._session.initialize()
                    self._ready.set()
                    await self._close.wait()

    def close(self) -> None:
        self._loop.call_soon_threadsafe(self._close.set)
        self._thread.join(timeout=10)

    def _run_sql(self, statement: str, **arguments: object) -> int:
        call = self._session.call_tool("run_sql", {"statement": statement, **arguments})
        result = asyncio.run_coroutine_threadsafe(call, self._loop).result(120)
        assert not result.isError, result.content
        return len(result.model_dump_json())

    def mcp_small(self) -> int:
        return self._run_sql(SMALL_SQL, warehouse_id=self._warehouse)

    def mcp_small_auto_warehouse(self) -> int:
        return self._run_sql(SMALL_SQL)

    def mcp_capped(self) -> int:
        return self._run_sql(BIG_SQL, warehouse_id=self._warehouse)


NAMES = [
    "sdk_small_query", "http_small_query", "metadata_list", "mcp_small", "mcp_small_auto_warehouse",
    "preview", "mcp_capped", "full_result_json", "export_csv", "export_arrow", "metadata_during_query",
]  # fmt: skip


def percentile(values: list[float], share: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(share * (len(ordered) - 1)))]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--tree", action="append", required=True, metavar="NAME=PATH")
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--only", nargs="*", choices=NAMES, default=NAMES)
    parser.add_argument("--json", type=Path)
    args = parser.parse_args()
    trees = dict(item.split("=", 1) for item in args.tree)

    report: dict = {"python": platform.python_version(), "machine": platform.platform(), "runs": args.runs}
    startup: dict[str, list[float]] = {name: [] for name in trees}
    for _ in range(5):
        for name, path in trees.items():
            server = Server(Path(path))
            startup[name].append(server.startup_ms)
            server.stop()
    report["startup_ms"] = {name: round(statistics.median(v), 1) for name, v in startup.items()}

    for workload in args.only:
        servers, operations, sessions, samples = {}, {}, [], {}
        for name, path in trees.items():
            servers[name] = Server(Path(path))
            group: Workloads | McpWorkloads = Workloads(servers[name])
            if workload.startswith("mcp_"):
                group = McpWorkloads(servers[name], group.warehouse)
                sessions.append(group)
            operations[name] = (group, getattr(group, workload))
            samples[name] = {"first": 0.0, "wall": [], "cpu": [], "bytes": 0, "peak": 0}
        for run in range(args.runs + 3):  # the first run is reported apart, two more warm up
            for name, (group, operation) in operations.items():
                cpu, started = servers[name].cpu_seconds(), time.perf_counter()
                size = operation()
                wall = getattr(group, "wall_ms", (time.perf_counter() - started) * 1000)
                cpu = (servers[name].cpu_seconds() - cpu) * 1000
                row = samples[name]
                row["bytes"] = size
                if run == 0:
                    row["first"] = wall
                elif run >= 3:
                    row["wall"].append(wall)
                    row["cpu"].append(cpu)
        for name, (_, operation) in operations.items():  # not timed: the sampler takes CPU time
            with PeakMemory(servers[name]) as memory:
                for _ in range(3):
                    operation()
            samples[name]["peak"] = memory.peak
        for session in sessions:
            session.close()
        report[workload] = {}
        for name, row in samples.items():
            servers[name].stop()
            report[workload][name] = {
                "first_ms": round(row["first"], 2),
                "p50_ms": round(statistics.median(row["wall"]), 2),
                "p95_ms": round(percentile(row["wall"], 0.95), 2),
                "cpu_ms": round(statistics.mean(row["cpu"]), 2),
                "bytes": row["bytes"],
                "peak_rss_mb": round(row["peak"] / 1e6, 1),
            }
            print(f"{workload:26} {name:10} {report[workload][name]}", flush=True)
    print("startup_ms", report["startup_ms"])
    if args.json:
        args.json.write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
