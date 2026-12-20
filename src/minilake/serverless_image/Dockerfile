# A local copy of one Databricks serverless environment, with a Spark engine in it.
#
#   docker build --build-arg ENVIRONMENT=6 -t minilake-serverless:6 src/minilake/serverless_image
#
# MiniLake pulls this image, or builds it from this folder when it cannot pull it. It needs no
# BuildKit, because the Docker API that MiniLake uses for the build does not have it.
#
# The same image is the engine and the place where the code runs. Python functions (UDFs) run in
# the engine, so they must find the same libraries as the code that defines them.
ARG ENVIRONMENT=6

FROM apache/spark:4.3.0-scala2.13-java17-ubuntu AS spark
USER root
RUN cd /opt/spark && rm -rf R data examples kubernetes yarn jars/kubernetes-* jars/spark-kubernetes_*
# Maven Central sometimes refuses the downloads of a shared address, so the next tries also ask Google's copy of it.
RUN mirror=''; for try in 1 2 3; do \
        /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy $mirror \
            --packages io.delta:delta-spark_2.13:4.5.0,io.delta:delta-connect-server_2.13:4.5.0,io.unitycatalog:unitycatalog-spark_4.3_2.13:0.8.0,com.google.protobuf:protobuf-java:4.37.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.spark:spark-avro_2.13:4.3.0 \
            --class org.apache.spark.sql.catalyst.util.package \
            local:///dev/null > /tmp/resolve.log 2>&1; \
        ls /tmp/ivy/jars/io.delta_delta-connect-server_2.13-4.5.0.jar /tmp/ivy/jars/io.unitycatalog_unitycatalog-spark_*.jar \
           /tmp/ivy/jars/org.apache.kafka_kafka-clients-*.jar /tmp/ivy/jars/org.apache.spark_spark-avro_*.jar && exit 0; \
        mirror='--repositories https://maven-central.storage-download.googleapis.com/maven2'; \
        sleep $((try * 20)); \
    done; cat /tmp/resolve.log; exit 1
# Only these: Spark has its own versions of the other jars that the download brings.
RUN cp /tmp/ivy/jars/io.delta_*.jar /tmp/ivy/jars/io.unitycatalog_*.jar \
       /tmp/ivy/jars/com.google.protobuf_protobuf-java-*.jar /tmp/ivy/jars/org.apache.kafka_kafka-clients-*.jar \
       /tmp/ivy/jars/org.apache.commons_commons-pool2-*.jar /tmp/ivy/jars/org.apache.spark_spark-avro_*.jar \
       /tmp/ivy/jars/org.apache.spark_spark-sql-kafka-*.jar /tmp/ivy/jars/org.apache.spark_spark-token-provider-kafka-*.jar \
       /opt/spark/jars/
COPY *.java /tmp/java/
RUN cd /tmp/java && javac -nowarn -cp '/opt/spark/jars/*' -d classes *.java && \
    jar --create --date 1980-01-01T00:00:02Z --file /opt/spark/jars/minilake-catalog.jar -C classes .

# Some libraries have no ready build for every processor type, so this stage has a compiler.
FROM ubuntu:24.04 AS tools
RUN apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends python3 python3-dev gcc g++ libpq-dev ca-certificates > /dev/null

# With fixed file times, this folder is the same layer in the images of all environments.
FROM tools AS engine
COPY --from=spark /opt/spark /opt/spark
COPY slim_jars.py /tmp/slim_jars.py
# With fixed dates each build gives the same layer, so versions 4, 5 and 6 share it. A layer holds the date of /opt too.
RUN python3 /tmp/slim_jars.py /opt/spark/jars && find /opt -exec touch --no-dereference --date=@0 {} +

FROM tools AS libraries
ARG ENVIRONMENT
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /usr/local/bin/uv
COPY requirements-${ENVIRONMENT}.txt /tmp/requirements.txt
# delta-spark asks for the full pyspark package, which has a second engine in it.
RUN export UV_BREAK_SYSTEM_PACKAGES=1 UV_LINK_MODE=copy && \
    uv pip install --system --no-cache -r /tmp/requirements.txt && \
    case "$ENVIRONMENT" in 4) delta=4.0.1 ;; 5) delta=4.1.0 ;; 6) delta=4.5.0 ;; esac && \
    uv pip install --system --no-cache --no-deps "delta-spark==$delta" && \
    find /usr/local/lib/python3.12 -type f \( -name '*.so' -o -name '*.so.*' \) ! -name 'attach_linux_*' \
        -exec strip --strip-unneeded {} +
COPY databricks_connect/ /usr/local/lib/python3.12/dist-packages/databricks/connect/

FROM ubuntu:24.04
COPY --from=engine /opt /opt
ARG ENVIRONMENT
RUN apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends python3 openjdk-17-jre-headless libpq5 libgomp1 ca-certificates git procps > /dev/null && \
    rm -rf /var/lib/apt/lists/* && \
    ln -s /usr/bin/python3 /usr/local/bin/python && \
    useradd --uid 185 --gid 0 --create-home spark && \
    mkdir -m 777 /run/minilake && ln -s /run/minilake/Volumes /Volumes && ln -s /run/minilake/Workspace /Workspace
COPY --from=libraries /usr/local/lib/python3.12 /usr/local/lib/python3.12
COPY --from=libraries /usr/local/bin /usr/local/bin
COPY minilake_serverless.py /opt/minilake/minilake_serverless.py
COPY dbruntime.py /usr/local/lib/python3.12/dist-packages/dbruntime.py
RUN cd /usr/local/lib/python3.12/dist-packages && echo 'from dbruntime import DBUtils' > pyspark/dbutils.py && \
    mkdir /licenses && cp -r pyspark_client-*.dist-info/licenses /licenses/spark
# Four of these variables stop libraries that would send usage data or download at an import.
ENV SPARK_HOME=/opt/spark \
    SPARK_REMOTE=sc://localhost:15002 \
    MINILAKE_ENVIRONMENT_VERSION=${ENVIRONMENT} \
    PIP_BREAK_SYSTEM_PACKAGES=1 \
    DO_NOT_TRACK=1 \
    MLFLOW_DISABLE_TELEMETRY=true \
    HF_HUB_DISABLE_TELEMETRY=1 \
    LITELLM_LOCAL_MODEL_COST_MAP=True \
    TZ=Etc/UTC \
    PYTHONUNBUFFERED=1
USER 185
WORKDIR /home/spark
EXPOSE 15002
ENTRYPOINT ["/usr/bin/python3", "/opt/minilake/minilake_serverless.py"]
CMD ["engine"]
