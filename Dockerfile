FROM nedbank-de-challenge/base:1.0

WORKDIR /app

# Install pinned dbt + Delta deps at build time. No internet at runtime.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pipeline code (the four required entry points + dbt project + shared runner)
COPY pipeline/ pipeline/
COPY config/ config/
COPY adr/ adr/

# dbt looks here for profiles.yml unless overridden at runtime.
ENV DBT_PROFILES_DIR=/app/pipeline/dbt_project

# Unbuffered stdout/stderr so progress messages show up in docker logs even
# if the container is killed (OOM, timeout) before Python flushes its buffers.
ENV PYTHONUNBUFFERED=1

# Default mount paths — pipeline_config.yaml at runtime can override.
ENV CUSTOMERS_PATH=/data/input/customers.csv
ENV ACCOUNTS_PATH=/data/input/accounts.csv
ENV TRANSACTIONS_PATH=/data/input/transactions.jsonl
ENV DBT_DUCKDB_PATH=/data/output/dbt_warehouse.duckdb

# The challenge invocation `docker run mphakaj-submission:latest` calls
# this CMD. run_all.py orchestrates the four required pipeline entry points.
CMD ["python", "-m", "pipeline.run_all"]
