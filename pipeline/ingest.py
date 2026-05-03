"""
Bronze layer ingestion.

Reads three source files (customers.csv, accounts.csv, transactions.jsonl)
into the Bronze layer using DuckDB's parallel native readers (read_csv_auto,
read_json_auto). Adds an ingestion_timestamp column. Writes the Bronze tables
to /data/output/bronze/ in Delta Parquet format.

This module is a thin orchestrator over a dbt project rooted at
pipeline/dbt_project/. The Bronze SQL models live there; this entry point
exists because the challenge spec (§3.6) requires pipeline/ingest.py to be
present.
"""

from pipeline._runner import (
    configure_environment,
    dbt_run,
    export_layer_to_delta,
    load_config,
)


def run_ingestion() -> None:
    config = load_config()
    configure_environment(config)
    print("=" * 60)
    print("INGEST — Bronze layer")
    print("=" * 60)
    dbt_run(select="tag:bronze")
    export_layer_to_delta("bronze", config)


if __name__ == "__main__":
    run_ingestion()
