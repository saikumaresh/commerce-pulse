"""Streaming job: Kafka -> Iceberg Bronze, Silver and dead letters.

Run with spark-submit and the Kafka and Iceberg packages, for example:

    spark-submit --packages $SPARK_PACKAGES -m commercepulse.streaming.job --trigger 10s

`--trigger available-now` drains everything currently in Kafka and stops, which is how the
acceptance tests and scheduled backfills run it.
"""

from __future__ import annotations

import argparse
import logging
import os
from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession

from commercepulse.streaming.lakehouse import (
    CATALOG,
    DeadLetterTopic,
    batch_log_line,
    ensure_tables,
    process_batch,
)

log = logging.getLogger("commercepulse.streaming")

SPARK_PACKAGES = ",".join(
    (
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1",
        "org.apache.iceberg:iceberg-aws-bundle:1.6.1",
    )
)


def catalog_conf(env: dict[str, str] | None = None) -> dict[str, str]:
    """Iceberg REST catalog on S3-compatible storage. Same keys work for AWS by env only."""
    env = dict(os.environ if env is None else env)
    prefix = f"spark.sql.catalog.{CATALOG}"
    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": env.get("ICEBERG_REST_URI", "http://localhost:8181"),
        f"{prefix}.warehouse": env.get(
            "ICEBERG_WAREHOUSE", f"s3://{env.get('LAKE_BUCKET', 'commercepulse-lake')}/warehouse"
        ),
        f"{prefix}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": env.get("SPARK_SHUFFLE_PARTITIONS", "4"),
    }
    endpoint = env.get("S3_ENDPOINT_URL")
    if endpoint:  # local S3 stand-in; leave unset on AWS
        conf[f"{prefix}.s3.endpoint"] = endpoint
        conf[f"{prefix}.s3.path-style-access"] = "true"
    return conf


def build_session(app_name: str = "commercepulse-streaming") -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    for key, value in catalog_conf().items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="commercepulse-stream")
    parser.add_argument(
        "--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    parser.add_argument("--topic-prefix", default=os.getenv("KAFKA_TOPIC_PREFIX", "northstar"))
    parser.add_argument(
        "--checkpoint", default=os.getenv("STREAM_CHECKPOINT", "/checkpoints/bronze-silver")
    )
    parser.add_argument(
        "--trigger", default="10s", help="processing interval like 10s, or 'available-now'"
    )
    parser.add_argument("--max-offsets-per-trigger", type=int, default=20_000)
    parser.add_argument("--starting-offsets", default="earliest")
    return parser


_UNITS = {"s": "seconds", "m": "minutes", "h": "hours"}


def processing_interval(value: str) -> str:
    """Accept shorthand like '10s' or '5m' and return Spark's '10 seconds' form."""
    value = value.strip()
    if value[:-1].isdigit() and value[-1] in _UNITS:
        return f"{int(value[:-1])} {_UNITS[value[-1]]}"
    return value


def source_pattern(topic_prefix: str) -> str:
    """Every event topic for the prefix, never the dead-letter topic itself."""
    return rf"{topic_prefix}\.(?!dlq$).+"


def main(argv: Sequence[str] | None = None) -> int:  # pragma: no cover - needs Kafka/Iceberg
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    args = build_parser().parse_args(argv)
    spark = build_session()
    ensure_tables(spark)
    dlq = DeadLetterTopic(args.bootstrap, f"{args.topic_prefix}.dlq")

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribePattern", source_pattern(args.topic_prefix))
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .load()
    )

    def handle(batch: DataFrame, batch_id: int) -> None:
        stats = process_batch(batch, batch_id, dlq)
        log.info(batch_log_line(batch_id, stats))

    writer = source.writeStream.foreachBatch(handle).option("checkpointLocation", args.checkpoint)
    if args.trigger == "available-now":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=processing_interval(args.trigger))
    writer.start().awaitTermination()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
