#!/usr/bin/env bash
# Phase 2 acceptance run: T-1 exactly once (with a hard kill mid-stream), T-2 dead letters,
# T-3 schema drift. Needs Docker. Usage: scripts/acceptance_phase2.sh [events]
set -euo pipefail

EVENTS="${1:-30000}"
SEED=42
FAULTS=(--duplicates 0.02 --late 0.01 --late-by 900 --malformed 0.01
        --schema-drift-at 2026-12-01T00:03:00+00:00)
DC=(docker compose --profile demo)
STREAM_NAME=cp-stream-killed

log() { printf '\n== %s\n' "$*"; }

log "Fresh stack"
"${DC[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${DC[@]}" up -d --wait kafka
"${DC[@]}" up -d objectstore
"${DC[@]}" up -d iceberg-rest
for _ in $(seq 1 60); do
  curl -sf http://localhost:8181/v1/config >/dev/null && break
  sleep 2
done
curl -sf http://localhost:8181/v1/config >/dev/null || { echo "Iceberg catalog not up" >&2; exit 1; }
"${DC[@]}" build stream generator

log "Produce ${EVENTS} records with faults into Kafka"
"${DC[@]}" run --rm generator --events="${EVENTS}" --seed="${SEED}" --sink=kafka "${FAULTS[@]}"

log "Start the stream in small batches, then kill it hard mid-stream"
"${DC[@]}" run -d --name "${STREAM_NAME}" stream \
  /app/jobs/stream.py --trigger 2s --max-offsets-per-trigger 2000
commits=0
for _ in $(seq 1 150); do
  if [ "$(docker inspect -f '{{.State.Running}}' "${STREAM_NAME}")" != "true" ]; then
    echo "stream job exited before it could be killed; its log:" >&2
    docker logs "${STREAM_NAME}" 2>&1 | grep -vE "^\s*at |Ivy|resolving|found org|downloading|:: " | tail -80 >&2
    exit 1
  fi
  commits=$(docker exec "${STREAM_NAME}" sh -c \
    'ls /checkpoints/bronze-silver/commits 2>/dev/null | grep -c "^[0-9]*$"' || echo 0)
  [ "${commits}" -ge 3 ] && break
  sleep 2
done
docker kill --signal KILL "${STREAM_NAME}" >/dev/null
docker rm "${STREAM_NAME}" >/dev/null
total_batches=$(( (EVENTS + 1999) / 2000 ))
echo "killed after ${commits} committed micro-batches (a full run needs at least ${total_batches})"
if [ "${commits}" -lt 1 ] || [ "${commits}" -ge "${total_batches}" ]; then
  echo "kill did not land mid-stream; cannot prove recovery" >&2
  exit 1
fi

log "Restart from the checkpoint and drain everything"
"${DC[@]}" run --rm stream /app/jobs/stream.py --trigger available-now \
  --max-offsets-per-trigger 2000

log "Verify T-1, T-2, T-3"
"${DC[@]}" run --rm stream /app/tests/integration/acceptance.py \
  --events "${EVENTS}" --seed "${SEED}" "${FAULTS[@]}"
