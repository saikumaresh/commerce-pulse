"""Iceberg tables and the idempotent micro-batch writer.

Exactly-once comes from two layers:
1. Spark checkpoints track which Kafka offsets each micro-batch covered.
2. Every write is a MERGE on a natural key, so a replayed batch (after a crash between
   the Iceberg commit and the checkpoint commit) inserts nothing twice.

Bronze and dead letters are keyed by (topic, partition, offset). Silver is keyed by event_id,
which also removes duplicate deliveries of the same event at different offsets.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commercepulse.streaming.contracts import CONTRACTS, SILVER_METADATA_COLUMNS, Contract
from commercepulse.streaming.transforms import (
    dedup,
    detect_schema_drift,
    parse_envelope,
    split_valid,
    to_dead_letters,
    to_raw,
    to_silver,
)

CATALOG = "lake"
BRONZE_EVENTS = f"{CATALOG}.bronze.events"
DEAD_LETTERS = f"{CATALOG}.bronze.dead_letters"
SCHEMA_DRIFT = f"{CATALOG}.ops.schema_drift"


def silver_table(contract: Contract) -> str:
    return f"{CATALOG}.silver.{contract.table}"


def ensure_tables(spark: SparkSession) -> None:
    for namespace in ("bronze", "silver", "ops"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{namespace}")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_EVENTS} (
            raw_value STRING, kafka_key STRING, kafka_topic STRING, kafka_partition INT,
            kafka_offset BIGINT, kafka_timestamp TIMESTAMP, ingested_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true')
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {DEAD_LETTERS} (
            kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP, event_id STRING, event_type STRING,
            dlq_reason STRING, raw_value STRING, ingested_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA_DRIFT} (
            event_type STRING, field STRING, occurrences BIGINT, first_seen TIMESTAMP,
            last_batch_id BIGINT, updated_at TIMESTAMP
        ) USING iceberg
    """)
    meta = ", ".join(f"{name} {dtype}" for name, dtype in SILVER_METADATA_COLUMNS[:4])
    tail = ", ".join(f"{name} {dtype}" for name, dtype in SILVER_METADATA_COLUMNS[4:])
    for contract in CONTRACTS.values():
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {silver_table(contract)} (
                {meta}, {contract.ddl}, {tail}
            ) USING iceberg
            PARTITIONED BY (days(event_time))
        """)


def _merge_insert_new(df: DataFrame, table: str, keys: tuple[str, ...]) -> None:
    view = f"_src_{table.replace('.', '_')}"
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    df.sparkSession.sql(
        f"MERGE INTO {table} t USING {view} s ON {on} WHEN NOT MATCHED THEN INSERT *"
    )


@dataclass(frozen=True)
class DeadLetterTopic:
    bootstrap_servers: str
    topic: str


def _publish_dead_letters(dead: DataFrame, target: DeadLetterTopic) -> None:
    """At-least-once copy to Kafka for alerting. The Iceberg table is the exactly-once record."""
    (
        dead.select(
            F.coalesce(F.col("event_id"), F.lit("")).alias("key"),
            F.to_json(F.struct(*dead.columns)).alias("value"),
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", target.bootstrap_servers)
        .option("topic", target.topic)
        .save()
    )


def process_batch(
    kafka_batch: DataFrame, batch_id: int, dead_letter_topic: DeadLetterTopic | None = None
) -> dict[str, int]:
    """Write one micro-batch to Bronze, dead letters, Silver and the drift log."""
    raw = to_raw(kafka_batch).persist()
    try:
        stats = {"bronze": raw.count()}
        if stats["bronze"] == 0:
            return stats
        _merge_insert_new(raw, BRONZE_EVENTS, ("kafka_topic", "kafka_partition", "kafka_offset"))

        parsed = parse_envelope(raw).persist()
        valid, invalid = split_valid(parsed)

        dead = to_dead_letters(invalid).persist()
        stats["dead_letters"] = dead.count()
        if stats["dead_letters"]:
            _merge_insert_new(
                dead, DEAD_LETTERS, ("kafka_topic", "kafka_partition", "kafka_offset")
            )
            if dead_letter_topic is not None:
                _publish_dead_letters(dead, dead_letter_topic)
        dead.unpersist()

        for contract in CONTRACTS.values():
            rows = dedup(to_silver(valid, contract))
            _merge_insert_new(rows, silver_table(contract), ("event_id",))

        drift = detect_schema_drift(valid).withColumn("last_batch_id", F.lit(batch_id))
        drift.createOrReplaceTempView("_drift_batch")
        kafka_batch.sparkSession.sql(f"""
            MERGE INTO {SCHEMA_DRIFT} t USING _drift_batch s
            ON t.event_type = s.event_type AND t.field = s.field
            WHEN MATCHED AND t.last_batch_id < s.last_batch_id THEN UPDATE SET
                occurrences = t.occurrences + s.occurrences,
                first_seen = least(t.first_seen, s.first_seen),
                last_batch_id = s.last_batch_id,
                updated_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT
                (event_type, field, occurrences, first_seen, last_batch_id, updated_at)
                VALUES (s.event_type, s.field, s.occurrences, s.first_seen, s.last_batch_id,
                        current_timestamp())
        """)
        parsed.unpersist()
        return stats
    finally:
        raw.unpersist()


def batch_log_line(batch_id: int, stats: dict[str, int]) -> str:
    return json.dumps({"batch_id": batch_id, **stats}, sort_keys=True)
