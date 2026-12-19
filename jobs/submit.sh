#!/usr/bin/env bash
# Thin spark-submit wrapper: local master, Kafka + Iceberg packages, shared Ivy cache.
set -euo pipefail
exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER:-local[4]}" \
  --packages "${SPARK_PACKAGES}" \
  --conf spark.jars.ivy=/opt/ivy \
  --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-2g}" \
  --conf spark.ui.enabled=false \
  "$@"
