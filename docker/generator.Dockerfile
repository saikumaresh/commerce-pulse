FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install ".[kafka]" \
    && useradd --create-home --uid 10001 app

USER app
ENTRYPOINT ["commercepulse-gen"]
CMD ["--events=1000", "--sink=stdout"]
