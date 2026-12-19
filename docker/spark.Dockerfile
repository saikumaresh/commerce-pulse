FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY jobs ./jobs
COPY tests/integration ./tests/integration
# pyspark ships with the image; install only our package.
RUN pip install --no-cache-dir --no-deps . \
    && mkdir -p /checkpoints /opt/ivy \
    && chown -R spark:spark /checkpoints /opt/ivy /app

USER spark
ENV SPARK_PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,org.apache.iceberg:iceberg-aws-bundle:1.6.1" \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["/app/jobs/submit.sh"]
CMD ["/app/jobs/stream.py", "--trigger", "10s"]
