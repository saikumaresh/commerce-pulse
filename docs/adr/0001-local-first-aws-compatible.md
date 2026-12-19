# ADR 0001: Local-first, AWS-compatible runtime

**Status:** Accepted

## Context

Northstar needs the platform to run on AWS in production. Engineers also need a fast, free and repeatable environment to develop and test every component, including failure scenarios.

## Decision

Every service runs locally behind an API that AWS also offers:

- SeaweedFS speaks the S3 API, so the same code writes to Amazon S3.
- A KRaft Kafka broker stands in for Amazon MSK Serverless.
- An Iceberg REST catalog stands in for AWS Glue Data Catalog or S3 Tables.
- Airflow maps to Amazon MWAA, and kind maps to Amazon EKS.

Endpoints and credentials live only in `.env`. Terraform modules describe the AWS version and are validated against LocalStack in CI.

## Consequences

- Moving to AWS is a configuration change, not a rewrite.
- No cloud bill during development, and every test runs on a laptop or in CI.
- Local scale is limited, so throughput figures measured locally are labelled as local.
