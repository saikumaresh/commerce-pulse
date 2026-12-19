# ADR 0002: Seeded, simulated event stream with injectable faults

**Status:** Accepted

## Context

The platform must prove exactly-once ingestion, schema evolution, data-quality detection and incident triage. Production data cannot be used in development, and real incidents cannot be scheduled.

## Decision

A seeded simulator generates the Northstar event stream on a simulated clock. Faults are explicit switches: duplicates, late events, malformed records, schema drift, regional sales drops and stock-outs. Each fault maps to an acceptance test.

## Consequences

- Any run can be reproduced exactly from its seed and flags.
- Every guarantee is tested against a known, injected fault, so detection can be measured as precision and recall.
- Simulated behaviour is simpler than real customers; the anomaly model's results are reported as results on simulated data.
