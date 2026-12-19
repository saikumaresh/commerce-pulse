PY ?= python3
VENV ?= .venv
BIN := $(VENV)/bin
EVENTS ?= 10000

.PHONY: help install lint format typecheck test check generate up stream down clean

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

install:  ## Create the virtualenv and install with dev tools
	$(PY) -m venv $(VENV)
	$(BIN)/pip install -e '.[dev,kafka]'

lint:  ## Ruff lint and format check
	$(BIN)/ruff check .
	$(BIN)/ruff format --check .

format:  ## Auto-format
	$(BIN)/ruff format .
	$(BIN)/ruff check --fix .

typecheck:  ## Strict mypy
	$(BIN)/mypy

test:  ## Unit tests with coverage gate
	$(BIN)/pytest

check: lint typecheck test  ## Everything CI runs

generate:  ## Write EVENTS simulated events to data/landing
	$(BIN)/commercepulse-gen --events $(EVENTS) --sink file --out data/landing \
		--duplicates 0.01 --late 0.005 --malformed 0.002

up:  ## Start Kafka, the S3 object store and the Iceberg catalog
	docker compose --profile data up -d

stream:  ## Stream simulated events into Kafka
	docker compose --profile demo up -d generator

down:  ## Stop the stack
	docker compose --profile demo down

clean:  ## Remove local data and caches
	rm -rf data .pytest_cache .mypy_cache .ruff_cache .coverage
