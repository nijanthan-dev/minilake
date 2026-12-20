# Two build arguments choose the optional parts. The defaults give the full image.
#   core image:  docker build --build-arg EXTRAS= --build-arg SPARK_JARS=no-jars .
# The core image has the REST API, the web UI, DuckDB SQL and Delta reads. Without the jars, a
# Spark job gets them from Maven Central on its first run.
ARG EXTRAS=mcp,notebook
ARG SPARK_JARS=sparkjars

# Build the embedded web UI (Next.js static export). Its `build` script also copies
# Monaco out of node_modules into public/, so the SQL editor is served by minilake
# rather than fetched from a CDN at runtime: the image is meant to work offline.
FROM node:24-slim AS frontend-builder
WORKDIR /app/ui
RUN corepack enable
COPY ui/package.json ui/pnpm-lock.yaml ui/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile
COPY ui/ ./
RUN pnpm run build

# Resolve the Delta and Unity Catalog connector jars at build time, using the same Ivy
# resolver spark-submit uses at runtime, so a job container never needs Maven Central.
# Reusing spark-submit (rather than curl-ing jars by hand) is deliberate: it writes the
# ivy-*.xml metadata alongside the jars, and without that metadata Ivy goes back to the
# network even when the jar is already on disk.
#
# --platform=$BUILDPLATFORM: jars are architecture-independent, so this stage does not need
# to run under QEMU during the multi-arch release build.
FROM --platform=$BUILDPLATFORM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu AS sparkjars

USER root

# Keep these in step with docker_executor.DEFAULT_DELTA_PACKAGE and the connector coordinate
# documented for spark.table() resolution.
ARG DELTA_PACKAGE=io.delta:delta-spark_2.12:3.2.1
ARG UC_PACKAGE=io.unitycatalog:unitycatalog-spark_2.12:0.2.1
# As docker_executor.KAFKA_PACKAGE, AVRO_PACKAGE and NOT_NEEDED_PACKAGES. Spark already has what the last one names.
ARG FORMAT_PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.spark:spark-avro_2.12:3.5.3
ARG NOT_NEEDED=org.apache.hadoop:hadoop-client-runtime,org.apache.hadoop:hadoop-client-api,org.lz4:lz4-java,org.xerial.snappy:snappy-java,org.slf4j:slf4j-api,com.google.code.findbugs:jsr305,commons-logging:commons-logging

# Maven Central sometimes refuses a download, so this tries three times, each time from an empty folder.
# The next tries also ask Google's copy of it.
RUN echo 'pass' > /tmp/warmup.py && mirror='' && \
    for try in 1 2 3; do \
        rm -rf /opt/ivy && mkdir -p /opt/ivy/cache /opt/ivy/jars && \
        /opt/spark/bin/spark-submit \
            --packages "${DELTA_PACKAGE},${UC_PACKAGE},${FORMAT_PACKAGES}" \
            --exclude-packages "${NOT_NEEDED}" \
            --conf spark.jars.ivy=/opt/ivy $mirror \
            /tmp/warmup.py && \
        ls /opt/ivy/jars/*.jar > /dev/null && exit 0; \
        mirror='--repositories https://maven-central.storage-download.googleapis.com/maven2'; \
        sleep $((try * 20)); \
    done; exit 1

# Ivy keeps every jar twice: in `cache/` and, under another name, in `jars/`. Keep one copy
# and a link, which halves this layer. docker_executor._seed_ivy_cache copies the content
# behind a link, so a job container still gets both files.
RUN for jar in /opt/ivy/jars/*.jar; do \
        original=$(find /opt/ivy/cache -name '*.jar' -size "$(stat -c %s "$jar")c" -exec cmp -s {} "$jar" \; -print -quit) && \
        ln -srf "${original:?no copy of $jar in the Ivy cache}" "$jar" || exit 1; \
    done && \
    test -z "$(find /opt/ivy/jars -type f)"

# A jar is a zip file, and compressed data does not compress again. Store the same classes
# without zip compression, so that the compression of the image layer works on them: that
# halves the download of this layer. On disk the jars take about 130 MB more.
COPY <<'PY' /tmp/store_jars.py
import os, pathlib, zipfile

for jar in pathlib.Path("/opt/ivy/cache").rglob("*.jar"):
    stored = f"{jar}.stored"
    with zipfile.ZipFile(jar) as source, zipfile.ZipFile(stored, "w") as target:
        for entry in source.infolist():
            data = source.read(entry)
            entry.compress_type = zipfile.ZIP_STORED
            target.writestr(entry, data)
    os.replace(stored, jar)
PY
RUN python3 /tmp/store_jars.py

FROM python:3.14-slim AS no-jars
RUN mkdir -p /opt/ivy

FROM ${SPARK_JARS} AS jars

# pyproject.toml with a fixed version number. Each release changes the version, and without
# this stage every release would install and publish all Python packages again.
FROM python:3.14-slim AS dependencies
COPY pyproject.toml /
RUN sed -i 's/^version = .*/version = "0"/' /pyproject.toml

FROM python:3.14-slim AS binutils
RUN apt-get update && apt-get install -y --no-install-recommends binutils

FROM python:3.14-slim

WORKDIR /opt/minilake

# The layers below go from "changes rarely" to "changes with every commit". An update of the
# image then downloads only the last layers.

# curl is for health checks. There is no compiler: every dependency has a wheel.
RUN apt-get update && apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

# Delta / Unity Catalog jars resolved in the sparkjars stage above. Copied into the volume
# shared with job containers on first use (see docker_executor._seed_ivy_cache).
COPY --from=jars /opt/ivy /opt/ivy-cache
ENV MINILAKE_IVY_SEED=/opt/ivy-cache

# Install minilake with the MCP and notebook extras. Both are baked into the image so
# MINILAKE_MCP=1 is all that's needed to turn the MCP server on and JupyterLab is there
# by default; the extras stay optional for PyPI installs.
#
# The notebook extra brings JupyterLab but deliberately no pyspark: notebooks reach real
# Spark through the Jobs API, in the same sibling containers a job uses, so the image
# never carries a second Spark.
#
# The install is editable and needs only a package folder, so the source code can come
# later, in its own small layer.
COPY --from=dependencies /pyproject.toml ./
ARG EXTRAS
#
# uv does the work of pip in about a third of the time. `strip` removes the symbol tables of
# the native libraries, about 55 MB that only a debugger reads. The attach_linux_* files of
# debugpy are for several processors, and strip knows only one. Both tools are mounted for
# this step only, so they are not in the image.
RUN --mount=from=ghcr.io/astral-sh/uv:0.13.10,source=/uv,target=/usr/local/bin/uv \
    --mount=from=binutils,source=/usr,target=/binutils \
    mkdir -p src/minilake && touch src/minilake/__init__.py README.md && \
    uv pip install --system --no-cache --compile-bytecode --only-binary :all: -e ".[${EXTRAS}]" && \
    LD_LIBRARY_PATH="$(echo /binutils/lib/*-linux-gnu)" \
        find /usr/local/lib/python3.14/site-packages -type f \( -name '*.so' -o -name '*.so.*' \) \
        ! -name 'attach_linux_*' -exec /binutils/bin/strip --strip-unneeded {} +

# Pre-install DuckDB's `delta` extension. Without this the server downloads it from
# extensions.duckdb.org on every first boot, into a $HOME path that is not a volume, so it
# is re-fetched for each new container, and fails outright with no internet access.
# The directory is explicit rather than $HOME/.duckdb so it survives `docker run --user`, and
# sits outside WORKDIR so a bind-mount over the source tree cannot shadow it.
ENV MINILAKE_DUCKDB_EXTENSION_DIR=/opt/duckdb-extensions
RUN python -c "import duckdb, os; duckdb.connect(config={'extension_directory': os.environ['MINILAKE_DUCKDB_EXTENSION_DIR']}).execute('INSTALL delta')" && \
    find "$MINILAKE_DUCKDB_EXTENSION_DIR" -name 'delta.duckdb_extension' | grep -q . && \
    chmod -R a+rX "$MINILAKE_DUCKDB_EXTENSION_DIR"

# Inside the package, not beside it: `app.py` looks for `minilake/ui_static` first,
# which is also where the wheel's force-include puts it, so the container and a
# `pip install minilake` resolve the UI the same way.
COPY --from=frontend-builder /app/ui/out /opt/minilake/src/minilake/ui_static
COPY LICENSE THIRD_PARTY.md README.md pyproject.toml ./
# The MCP server gives these guides to an agent, through the link src/minilake/docs.
COPY docs/ docs/
COPY src/ src/

# Install the package itself again, now with its real version, which the server reports.
# pip would also leave 7 MB of its own compiled files in this layer.
RUN --mount=from=ghcr.io/astral-sh/uv:0.13.10,source=/uv,target=/usr/local/bin/uv \
    uv pip install --system --no-cache --no-deps -e .

# Create data directory
RUN mkdir -p /data

# Expose ports (HTTP + HTTPS)
EXPOSE 8000 8443

# Set environment variables
ENV PYTHONUNBUFFERED=1
ENV MINILAKE_DATA_DIR=/data
ENV MINILAKE_HOST=0.0.0.0
ENV MINILAKE_PORT=8000
# Native HTTPS is opt-in: set MINILAKE_TLS=1 to also serve TLS on :8443 (an
# auto-generated self-signed cert lands under /data/certs). To bring your own
# cert, set MINILAKE_SSL_CERTFILE / MINILAKE_SSL_KEYFILE.

# Health check
HEALTHCHECK --interval=10s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:8000/_minilake/health || exit 1

# Run minilake server
CMD ["minilake", "--host", "0.0.0.0", "--port", "8000"]
