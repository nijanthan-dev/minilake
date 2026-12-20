"""Make a pipeline and run an update, for the tests with and without Spark."""

import io
import time
from contextlib import contextmanager

from databricks.sdk.service import pipelines as p
from databricks.sdk.service.workspace import ImportFormat

ROOT = "/Workspace/Shared/pipelines"


@contextmanager
def pipelines(w):
    """A function that makes a pipeline from {file name: text}. The pipelines are gone at the end."""
    made = []

    def make(files, name="test", **settings):
        folder = f"{ROOT}/{name}"
        for file, text in files.items():
            path = f"{folder}/{file}"
            w.workspace.mkdirs(path.rsplit("/", 1)[0])
            w.workspace.upload(path, io.BytesIO(text.encode()), format=ImportFormat.RAW, overwrite=True)
        libraries = [p.PipelineLibrary(glob=p.PathPattern(include=f"{folder}/**"))]
        settings = {
            "libraries": libraries,
            "catalog": "main",
            "schema": "pipes",
            "allow_duplicate_names": True,
        } | settings
        made.append(w.pipelines.create(name=name, serverless=True, **settings).pipeline_id)
        return made[-1]

    yield make
    for pipeline_id in made:
        if pipeline_id in [found.pipeline_id for found in w.pipelines.list_pipelines()]:
            w.pipelines.delete(pipeline_id)


def update(w, pipeline_id, **options):
    """Run an update. Returns its state and its messages."""
    update_id = w.pipelines.start_update(pipeline_id, **options).update_id
    end = time.monotonic() + 240
    while time.monotonic() < end:
        info = w.pipelines.get_update(pipeline_id, update_id).update
        if info.state.value in ("COMPLETED", "FAILED", "CANCELED"):
            events = w.pipelines.list_pipeline_events(pipeline_id, filter=f"update_id = '{update_id}'")
            return info.state.value, "\n".join(event.message for event in events)
        time.sleep(0.3)
    raise AssertionError("The update did not end")
