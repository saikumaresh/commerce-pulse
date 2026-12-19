"""Pure DataFrame transforms for the streaming lakehouse.

Every function takes and returns a DataFrame and has no side effects, so the same code
runs in the streaming job (inside foreachBatch) and in fast local unit tests.

Flow:
    Kafka records -> to_raw -> Bronze (every record, untouched)
                  -> parse_envelope -> split_valid
                        valid   -> to_silver(contract) -> dedup -> Silver tables
                        invalid -> to_dead_letters     -> dead-letter topic and table
                        valid   -> detect_schema_drift -> drift log
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from commercepulse.streaming.contracts import (
    CONTRACTS,
    EVENT_TYPES,
    SUPPORTED_SCHEMA_VERSIONS,
    Contract,
    DLQReason,
)

ENVELOPE_DDL = (
    "event_id STRING, event_type STRING, schema_version INT, event_time STRING, "
    "emitted_at STRING, key STRING, payload STRING"
)

BRONZE_COLUMNS = (
    "raw_value",
    "kafka_key",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "ingested_at",
)


def to_raw(kafka_df: DataFrame) -> DataFrame:
    """Kafka source rows -> Bronze rows. Nothing is dropped or interpreted here."""
    return kafka_df.select(
        F.col("value").cast("string").alias("raw_value"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
    )


def _missing_required(event_type: Column, payload: Column) -> Column:
    """True when the payload lacks a field its contract requires."""
    checks = []
    for contract in CONTRACTS.values():
        missing = reduce(
            lambda acc, field: acc | F.get_json_object(payload, f"$.{field}").isNull(),
            contract.required[1:],
            F.get_json_object(payload, f"$.{contract.required[0]}").isNull(),
        )
        checks.append(F.when(event_type == contract.event_type, missing))
    return F.coalesce(*checks, F.lit(False))


def parse_envelope(raw: DataFrame) -> DataFrame:
    """Adds parsed envelope columns and a `dlq_reason` (null when the record is valid)."""
    env = F.from_json(F.col("raw_value"), ENVELOPE_DDL)
    parsed = raw.withColumn("_env", env).select(
        "*",
        F.col("_env.event_id").alias("event_id"),
        F.col("_env.event_type").alias("event_type"),
        F.col("_env.schema_version").alias("schema_version"),
        F.col("_env.event_time").cast("timestamp").alias("event_time"),
        F.col("_env.emitted_at").cast("timestamp").alias("emitted_at"),
        F.col("_env.payload").alias("payload"),
        F.get_json_object(F.col("raw_value"), "$").isNotNull().alias("_is_json"),
    )
    payload = F.col("payload")
    event_type = F.col("event_type")
    is_object = F.trim(payload).startswith("{")
    reason = (
        F.when(~F.col("_is_json") | F.col("_env").isNull(), F.lit(DLQReason.UNPARSEABLE_JSON))
        .when(F.col("event_id").isNull(), F.lit(DLQReason.MISSING_EVENT_ID))
        .when(
            ~event_type.isin(*EVENT_TYPES) | event_type.isNull(),
            F.lit(DLQReason.UNKNOWN_EVENT_TYPE),
        )
        .when(
            ~F.col("schema_version").isin(*SUPPORTED_SCHEMA_VERSIONS)
            | F.col("schema_version").isNull(),
            F.lit(DLQReason.UNSUPPORTED_SCHEMA_VERSION),
        )
        .when(F.col("event_time").isNull(), F.lit(DLQReason.INVALID_EVENT_TIME))
        .when(payload.isNull() | ~is_object, F.lit(DLQReason.PAYLOAD_NOT_OBJECT))
        .when(_missing_required(event_type, payload), F.lit(DLQReason.MISSING_REQUIRED_FIELD))
    )
    return parsed.withColumn("dlq_reason", reason).drop("_env", "_is_json")


def split_valid(parsed: DataFrame) -> tuple[DataFrame, DataFrame]:
    return (
        parsed.filter(F.col("dlq_reason").isNull()),
        parsed.filter(F.col("dlq_reason").isNotNull()),
    )


def to_dead_letters(invalid: DataFrame) -> DataFrame:
    return invalid.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "event_id",
        "event_type",
        "dlq_reason",
        "raw_value",
        "ingested_at",
    )


def to_silver(valid: DataFrame, contract: Contract) -> DataFrame:
    """Typed Silver rows for one event type. Unknown payload fields are not carried."""
    typed = F.from_json(F.col("payload"), contract.ddl)
    return (
        valid.filter(F.col("event_type") == contract.event_type)
        .withColumn("_p", typed)
        .select(
            "event_id",
            "schema_version",
            "event_time",
            "emitted_at",
            *[F.col(f"_p.{name}").alias(name) for name in contract.field_names],
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "ingested_at",
        )
    )


def dedup(df: DataFrame) -> DataFrame:
    """Keep one row per event_id: the earliest Kafka offset wins, so replays are stable."""
    first = F.row_number().over(
        Window.partitionBy("event_id").orderBy("kafka_partition", "kafka_offset")
    )
    return df.withColumn("_rn", first).filter(F.col("_rn") == 1).drop("_rn")


def detect_schema_drift(valid: DataFrame) -> DataFrame:
    """Payload fields that are not in the contract, with counts and first sighting."""
    known = F.create_map(
        *[
            item
            for c in CONTRACTS.values()
            for item in (F.lit(c.event_type), F.array(*[F.lit(f) for f in c.field_names]))
        ]
    )
    keys = F.expr("json_object_keys(payload)")
    return (
        valid.select(
            "event_type",
            "event_time",
            F.explode(F.array_except(keys, known[F.col("event_type")])).alias("field"),
        )
        .groupBy("event_type", "field")
        .agg(F.count("*").alias("occurrences"), F.min("event_time").alias("first_seen"))
    )
