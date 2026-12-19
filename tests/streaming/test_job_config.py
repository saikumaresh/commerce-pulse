from __future__ import annotations

import re

from commercepulse.streaming.job import (
    build_parser,
    catalog_conf,
    processing_interval,
    source_pattern,
)


def test_source_pattern_excludes_dead_letter_topic() -> None:
    pattern = re.compile(source_pattern("northstar"))
    assert pattern.fullmatch("northstar.order_placed")
    assert pattern.fullmatch("northstar.payment")
    assert not pattern.fullmatch("northstar.dlq")
    assert not pattern.fullmatch("other.order_placed")


def test_catalog_conf_local_uses_minio_endpoint() -> None:
    conf = catalog_conf(
        {"S3_ENDPOINT_URL": "http://minio:9000", "ICEBERG_REST_URI": "http://iceberg-rest:8181"}
    )
    assert conf["spark.sql.catalog.lake.uri"] == "http://iceberg-rest:8181"
    assert conf["spark.sql.catalog.lake.s3.endpoint"] == "http://minio:9000"
    assert conf["spark.sql.catalog.lake.s3.path-style-access"] == "true"
    assert conf["spark.sql.catalog.lake.warehouse"] == "s3://commercepulse-lake/warehouse"


def test_catalog_conf_aws_has_no_endpoint_override() -> None:
    conf = catalog_conf({"LAKE_BUCKET": "prod-lake"})
    assert "spark.sql.catalog.lake.s3.endpoint" not in conf
    assert conf["spark.sql.catalog.lake.warehouse"] == "s3://prod-lake/warehouse"


def test_parser_defaults() -> None:
    args = build_parser().parse_args(["--trigger", "available-now"])
    assert args.trigger == "available-now"
    assert args.max_offsets_per_trigger == 20_000


def test_processing_interval_shorthand() -> None:
    assert processing_interval("2s") == "2 seconds"
    assert processing_interval("5m") == "5 minutes"
    assert processing_interval("1h") == "1 hours"
    assert processing_interval("30 seconds") == "30 seconds"
