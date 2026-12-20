# Kafka streaming

MiniLake starts a real Apache Kafka broker on your machine. Spark in jobs, notebooks and pipelines reads from it and
writes to it. The broker is off until you start it, and it needs Docker or [Podman](podman.md).

## Start it

Use one of these ways:

- The page **Kafka** in the web UI (`/ui/kafka`).
- `curl -X POST http://localhost:8000/_minilake/kafka/start`
- `MINILAKE_KAFKA=1`, which starts it together with MiniLake.

The first start downloads `apache/kafka-native`, about 60 MB. The broker has two addresses:

| Where your program runs | `bootstrap.servers` |
|---|---|
| A job, a serverless notebook or a pipeline | `minilake-kafka:9092`, also in the variable `KAFKA_BOOTSTRAP_SERVERS` |
| A program on your computer | `127.0.0.1:9092` |

Start the broker before a serverless instance. An instance that runs already does not know the name `minilake-kafka`.

## Put messages into a topic

Any Kafka client works. Without one, use the web UI or `curl`:

```bash
curl -X POST http://localhost:8000/_minilake/kafka/topics/orders/messages \
  -H 'Content-Type: application/json' \
  -d '{"messages": [{"key": "1", "value": "{\"id\": 1, \"amount\": 10}"}, {"key": "2", "value": "{\"id\": 2, \"amount\": 25}"}]}'
```

Kafka makes the topic if it does not exist. `GET` on the same address shows the newest messages.

## Read it in a job

The code is the same as on Databricks. MiniLake adds the Kafka package to a job without an `environment_key` when its
file names the format `"kafka"`. The serverless images have it already.

```python
import os
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.getOrCreate()
orders = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
    .select(F.from_json(F.col("value").cast("string"), "id INT, amount INT").alias("o"))
    .select("o.*"))
(orders.writeStream
    .option("checkpointLocation", "/Volumes/demo/default/files/checkpoints/orders")
    .trigger(availableNow=True)
    .toTable("demo.default.orders")
    .awaitTermination())
```

`availableNow` reads what is there and ends. For a stream that goes on, give the job a
[continuous trigger](job-triggers.md).

## Read it in a pipeline

```sql
CREATE OR REFRESH STREAMING TABLE raw_orders AS
SELECT from_json(CAST(value AS STRING), 'id INT, amount INT') AS o
FROM STREAM read_kafka(
  bootstrapServers => 'minilake-kafka:9092', subscribe => 'orders', startingOffsets => 'earliest');
```

In Python, use `spark.readStream.format("kafka")`. `dp.create_sink(name=..., format="kafka", options={...})` with a
`dp.append_flow` writes to a topic. An update ends when it has read all messages, and the next one reads only new ones.

## Look at it with SQL

A SQL warehouse reads all messages that the topic has now:

```sql
SELECT CAST(value AS STRING), timestamp
FROM read_kafka(bootstrapServers => 'minilake-kafka:9092', subscribe => 'orders');
```

This form has the options `bootstrapServers` and `subscribe` only, and it reads only the broker of MiniLake or the one
in `MINILAKE_KAFKA_BOOTSTRAP_SERVERS`. `key` and `value` are text here when all of them are text. On Databricks they are
binary, so keep the `CAST`.

## Use your own broker

Set `MINILAKE_KAFKA_BOOTSTRAP_SERVERS=my-broker:9092`. MiniLake then starts no broker, and jobs find this address in
`KAFKA_BOOTSTRAP_SERVERS`. The containers of the jobs must be able to reach it.

## Settings

| Variable | Default | Purpose |
|---|---|---|
| `MINILAKE_KAFKA` | unset | `1` starts the broker together with MiniLake |
| `MINILAKE_KAFKA_PORT` | `9092` | The port on your computer. It listens on `127.0.0.1` only |
| `MINILAKE_KAFKA_IMAGE` | `apache/kafka-native:4.4.0` | The image of the broker |
| `MINILAKE_KAFKA_BOOTSTRAP_SERVERS` | unset | Your own broker. MiniLake starts none |

Topics stay after a stop only with `MINILAKE_PERSIST=1`. A reset of MiniLake deletes them.

## Differences from Databricks

- One broker without a password and without encryption. `security.protocol` options are for your own broker.
- There is no Schema Registry. Avro works with `from_avro` and a schema in your code.
- `kafkashaded.org.apache.kafka...PlainLoginModule` and `ScramLoginModule` have the same names as on Databricks, in
  serverless jobs and pipelines. A job without an `environment_key` needs the names without `kafkashaded.`.
- The options for cloud login, such as `databricks.serviceCredential`, do not work.
