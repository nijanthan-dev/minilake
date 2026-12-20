#!/usr/bin/env bash
#
# Checks that MiniLake works in Podman, as docs/podman.md describes it.
#
# It starts MiniLake on a network of its own, and then on the default network, where rootless
# Podman gives a container no address. Each time it runs a Spark job that writes a Delta table and
# reads it again, a notebook that calls MiniLake, and a Spark job that reads and writes Kafka. With MINILAKE_SERVERLESS_IMAGE set, it also
# runs two serverless tasks at the same time, and an instance.
#
# Usage: ./scripts/verify-podman.sh <image>

set -euo pipefail

IMAGE="${1:?Give the image of MiniLake}"
NAME=minilake-podman-check
SOCKET="$(podman info --format '{{.Host.RemoteSocket.Path}}')"

clean_up() {
    podman rm -f "${NAME}" > /dev/null 2>&1 || true
    podman volume rm "${NAME}" > /dev/null 2>&1 || true
    podman network rm "${NAME}" > /dev/null 2>&1 || true
}
trap clean_up EXIT
clean_up
podman network create "${NAME}" > /dev/null

for network in "${NAME}" default; do
    echo "==> MiniLake on the network: ${network}"
    options=(--security-opt label=disable)
    [ "${network}" = default ] || options+=(--network "${network}")
    [ -z "${MINILAKE_SERVERLESS_IMAGE:-}" ] || options+=(-e MINILAKE_SERVERLESS_IMAGE)
    podman run -d --name "${NAME}" "${options[@]}" -v "${SOCKET#unix://}:/var/run/docker.sock" \
        -v "${NAME}:/data" "${IMAGE}" > /dev/null
    if ! podman exec -i -e "NETWORK=${network}" -e "SERVERLESS=${MINILAKE_SERVERLESS_IMAGE:-}" "${NAME}" python - <<'PY'
import base64
import json
import os
import time
import urllib.request

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute, jobs, workspace

for _ in range(120):
    try:
        urllib.request.urlopen("http://127.0.0.1:8000/_minilake/health")
        break
    except OSError:
        time.sleep(0.5)

w = WorkspaceClient(host="http://127.0.0.1:8000", token="dev")
location = "/data/podman"


def add(file, code):
    content = base64.b64encode(code.encode()).decode()
    w.workspace.import_(
        f"/Shared/{file}", content=content, format=workspace.ImportFormat.SOURCE, language=workspace.Language.PYTHON,
        overwrite=True,
    )


add("spark.py", f"""
import sys
location = "{location}/" + sys.argv[1]
spark.range(5).write.format("delta").save(location)
print("rows", spark.read.format("delta").load(location).count())
""")
add("notebook", """# Databricks notebook source
import json, os, urllib.request
url = os.environ["DATABRICKS_HOST"] + "/api/2.0/preview/scim/v2/Me"
dbutils.notebook.exit(json.load(urllib.request.urlopen(url))["userName"])
""")
delta = [
    compute.Library(maven=compute.MavenLibrary(coordinates="io.delta:delta-spark_2.12:3.2.1")),
]


def run(tasks, **options):
    ended = w.jobs.submit(run_name="podman", tasks=tasks, **options).result()
    return [w.jobs.get_run_output(task.run_id) for task in ended.tasks]


def script(folder):
    return jobs.SparkPythonTask(python_file="/Shared/spark.py", parameters=[folder])


notebook = jobs.NotebookTask(notebook_path="/Shared/notebook")
written, called = run([
    jobs.SubmitTask(task_key="spark", spark_python_task=script("classic"), libraries=delta),
    jobs.SubmitTask(task_key="notebook", notebook_task=notebook),
])
assert "rows 5" in written.logs, written.logs[-3000:]
assert called.notebook_output and called.notebook_output.result == w.current_user.me().user_name, called
print("    Spark job and notebook: pass")


def kafka(method, path="", body=None):
    request = urllib.request.Request(
        f"http://127.0.0.1:8000/_minilake/kafka{path}", method=method, data=json.dumps(body).encode() if body else None,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=60) as answer:
        return json.load(answer)


broker = kafka("POST", "/start")
while broker["state"] == "PENDING":
    time.sleep(0.5)
    broker = kafka("GET")
assert broker["state"] == "RUNNING", broker
kafka("POST", "/topics/in/messages", {"messages": [{"value": "a"}, {"value": "b"}]})
add("kafka.py", """
import os
servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
rows = spark.read.format("kafka").option("kafka.bootstrap.servers", servers).option("subscribe", "in").load()
rows.select("value").write.format("kafka").option("kafka.bootstrap.servers", servers).option("topic", "out").save()
""")
run([jobs.SubmitTask(task_key="kafka", spark_python_task=jobs.SparkPythonTask(python_file="/Shared/kafka.py"))])
messages = kafka("GET", "/topics/out/messages")["messages"]
assert sorted(message["value"] for message in messages) == ["a", "b"], messages
kafka("POST", "/stop")
print("    Spark job with Kafka: pass")

if os.environ["SERVERLESS"]:
    environment = jobs.JobEnvironment(environment_key="e", spec=compute.Environment(environment_version="6"))
    outputs = run(
        [jobs.SubmitTask(task_key=key, spark_python_task=script(key), environment_key="e") for key in ("a", "b")],
        environments=[environment],
    )
    assert all("rows 5" in output.logs for output in outputs), outputs
    print("    Two serverless tasks at the same time: pass")
PY
    then
        podman logs "${NAME}" | tail -50
        exit 1
    fi
    if [ -n "${MINILAKE_SERVERLESS_IMAGE:-}" ]; then
        if [ "${network}" = default ]; then
            refusal="$(podman exec "${NAME}" minilake serverless create --version 6 2>&1 || true)"
            grep -q "podman network create" <<< "${refusal}"
            echo "    The instance is refused with the reason: pass"
        else
            podman exec "${NAME}" minilake serverless create --version 6 > /dev/null
            podman exec minilake-serverless-6 python -c '
from databricks.connect import DatabricksSession
assert DatabricksSession.builder.serverless().getOrCreate().range(3).count() == 3'
            podman exec "${NAME}" minilake serverless delete serverless-6 > /dev/null
            echo "    A serverless instance: pass"
        fi
    fi
    podman rm -f "${NAME}" > /dev/null
    podman volume rm "${NAME}" > /dev/null
done
echo "==> Podman: every check passed"
