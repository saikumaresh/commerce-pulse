# CommercePulse

Real-time commerce analytics and AI incident intelligence for **Northstar Commerce**, a direct-to-consumer brand.

CommercePulse turns a live stream of orders, payments, inventory, returns and clicks into trusted, minutes-fresh metrics. On top of that data, an AI incident assistant explains what went wrong (a sales drop, a stock-out, a broken feed) and proposes fixes for an engineer to approve.

## Objectives

| Objective | Target |
| --- | --- |
| Fresh numbers | Order and revenue metrics under 5 minutes behind live events |
| Trusted data | Every injected data fault caught and logged before it reaches a dashboard |
| Faster triage | A first root-cause answer with sources in under 2 minutes |
| Safe automation | No AI-proposed change runs without human approval |
| Portable | The same code runs locally and on AWS by configuration only |

## Architecture

```
Generator ──> Kafka ──> Spark Structured Streaming ──> Iceberg (Bronze / Silver / Gold) ──> dbt marts
                │                                                                            │
           dead-letter                          Airflow: dbt, quality checks, compaction, backfills
                                                                                             │
        LangChain RAG ─┐                                                                     ▼
        PyTorch model ─┼──> LangGraph supervisor (approval gate) ──> FastAPI ──> Streamlit
        Tools + MCP  ──┘            │
                                  Tracing, eval gate in CI
```

| Component | Local | AWS |
| --- | --- | --- |
| Object storage | SeaweedFS (S3 API) | Amazon S3 |
| Streaming | Kafka (KRaft) | Amazon MSK Serverless |
| Table format | Apache Iceberg, REST catalog | Iceberg on Glue Data Catalog or S3 Tables |
| Orchestration | Airflow | Amazon MWAA |
| Containers | Kubernetes (kind) + Helm | Amazon EKS |
| Infrastructure | Terraform against LocalStack | Terraform against AWS |
| LLM | Ollama, plus Gemini, Groq, OpenRouter | Amazon Bedrock (optional) |

## Delivery status

| Phase | Scope | Status |
| --- | --- | --- |
| 1. Foundation | Repo, Compose stack, event generator with faults, CI | Done |
| 2. Streaming lakehouse | Kafka, dead-letter topic, Spark Structured Streaming, Iceberg Bronze and Silver | Done |
| 3. Model and govern | Iceberg Gold, dbt star schema with SCD2, quality checks, Airflow | Planned |
| 4. Retrieval and evals | RAG, golden set, RAGAS, A/B tests, CI eval gate | Planned |
| 5. Agents and interface | LangGraph, approval queue, MCP server, FastAPI, Streamlit | Planned |
| 6. Anomaly model | PyTorch detector against a z-score baseline | Planned |
| 7. Platform | Helm on kind, Terraform for AWS, deployment guide | Planned |

Results in this README are measured, never targets. Each phase is accepted only when its tests pass in CI.

### Measured results: Phase 2 acceptance (CI, 19 Dec 2026)

30,000 records with 2% duplicates, 1% late events, 1% malformed records and a schema change three minutes in. The Spark job was killed with SIGKILL after 3 of at least 15 micro-batches, then restarted from its checkpoint.

| Check | Result |
| --- | --- |
| T-1 Bronze holds every record once | 30,000 of 30,000, no repeated offsets |
| T-1 Silver exactly once, all six tables | 29,142 events, each once |
| T-1 Duplicate deliveries removed | 567 |
| T-2 Malformed records dead-lettered | 291 of 291 (180 invalid time, 111 bad payload) |
| T-3 Schema drift logged | `coupon_code` on orders, 3,181 of 3,181; Silver schema unchanged |
| Total | 12 of 12 checks pass |

## Quickstart

```bash
cp .env.example .env            # add free LLM keys later; blank keys fall back to Ollama
make install                    # creates .venv and installs the package with dev tools
make test                       # lint, type check, tests

# Generate events to local files
make generate EVENTS=50000

# Or run the stack and stream into Kafka
make up                         # Kafka, S3 object store, Iceberg catalog
make stream                     # generator -> Kafka topics northstar.<event_type>
```

## The event generator

A seeded simulator produces a realistic Northstar event stream: clicks, orders (each followed by its payment), restocks, returns and customer address changes across five regions. The clock is simulated, so runs are fast and fully repeatable.

Faults can be switched on to prove the platform's guarantees:

| Fault | Flag | Proves |
| --- | --- | --- |
| Duplicate delivery | `--duplicates 0.02` | Exactly-once dedup |
| Late events | `--late 0.01 --late-by 900` | Watermark handling |
| Malformed records | `--malformed 0.005` | Dead-letter routing |
| Schema drift | `--schema-drift-at <time>` | Schema evolution and drift checks |
| Regional sales drop | `--sales-drop South:0.3:<time>` | Anomaly detection and incident triage |
| Stock-out | `--stock-out P00007:<time>` | Quality checks and incident triage |

```bash
commercepulse-gen --events 100000 --sink file --out data/landing \
  --duplicates 0.02 --late 0.01 --malformed 0.005 \
  --sales-drop South:0.3:2026-12-01T06:00:00+00:00 \
  --stock-out P00007:2026-12-01T03:00:00+00:00 \
  --schema-drift-at 2026-12-01T08:00:00+00:00
```

## Data

All data is simulated for development and demos. No customer data is used anywhere in the platform.

## Decision records

Architecture decisions live in [`docs/adr`](docs/adr).
