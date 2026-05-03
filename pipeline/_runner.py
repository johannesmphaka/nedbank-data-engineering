"""
Shared infrastructure for the three pipeline entry points.

All three entry points (ingest.py, transform.py, provision.py) delegate to
helpers here. This module:

  * Loads pipeline_config.yaml from the runtime mount point or the baked-in
    fallback. The runtime config can override input paths and output paths
    without rebuilding the image — this is what lets the pipeline survive
    "new data arrived at a different path" curveballs.
  * Wraps `dbt run --select tag:<layer>` and `dbt test` so each entry point
    runs only its layer.
  * Streams DuckDB tables to Delta Parquet via pyarrow RecordBatchReader to
    keep peak memory under the 2 GB cap on Stage 2 / 3 volumes.
  * Builds the dq_report.json artefact required by Stage 2.

The pipeline detects DQ issues unconditionally. Clean data produces zero
flags, so no code or config change is required when new data ships.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import yaml
from deltalake import write_deltalake


# ─── Paths ───────────────────────────────────────────────────────────────────

_THIS_DIR = Path(__file__).resolve().parent
DBT_PROJECT_DIR = _THIS_DIR / "dbt_project"

CONFIG_RUNTIME_PATH = "/data/config/pipeline_config.yaml"
CONFIG_BAKED_PATH = _THIS_DIR.parent / "config" / "pipeline_config.yaml"

DEFAULT_DUCKDB_PATH = "/data/output/dbt_warehouse.duckdb"
DEFAULT_OUTPUT_ROOT = "/data/output"


# ─── Layer / table catalog ───────────────────────────────────────────────────

LAYER_MODELS = {
    "bronze": ["bronze_customers", "bronze_accounts", "bronze_transactions"],
    "silver": ["stg_customers", "stg_accounts", "stg_transactions"],
    "gold":   ["dim_customers", "dim_accounts", "fact_transactions"],
}

TABLE_OUTPUT_NAMES = {
    "bronze_customers":     "customers",
    "bronze_accounts":      "accounts",
    "bronze_transactions":  "transactions",
    "stg_customers":        "customers",
    "stg_accounts":         "accounts",
    "stg_transactions":     "transactions",
    "dim_customers":        "dim_customers",
    "dim_accounts":         "dim_accounts",
    "fact_transactions":    "fact_transactions",
}


# ─── Config ──────────────────────────────────────────────────────────────────

def load_config() -> dict:
    """Load pipeline_config.yaml from the runtime mount, else the baked copy."""
    if os.path.exists(CONFIG_RUNTIME_PATH):
        path = CONFIG_RUNTIME_PATH
    else:
        path = CONFIG_BAKED_PATH
    with open(path) as f:
        return yaml.safe_load(f)


def configure_environment(config: dict) -> None:
    """Export the env vars the dbt models read for input paths and DuckDB path."""
    os.environ["CUSTOMERS_PATH"] = config["input"]["customers_path"]
    os.environ["ACCOUNTS_PATH"] = config["input"]["accounts_path"]
    os.environ["TRANSACTIONS_PATH"] = config["input"]["transactions_path"]
    os.environ["DBT_DUCKDB_PATH"] = config["output"].get(
        "warehouse_path", DEFAULT_DUCKDB_PATH
    )
    os.environ["DBT_PROFILES_DIR"] = str(DBT_PROJECT_DIR)
    # Ensure output directories exist
    output_root = config["output"].get("root", DEFAULT_OUTPUT_ROOT)
    Path(output_root).mkdir(parents=True, exist_ok=True)
    Path(os.environ["DBT_DUCKDB_PATH"]).parent.mkdir(parents=True, exist_ok=True)


# ─── dbt invocation ──────────────────────────────────────────────────────────

def _dbt(*args: str) -> None:
    cmd = ["dbt", *args, "--project-dir", str(DBT_PROJECT_DIR),
           "--profiles-dir", str(DBT_PROJECT_DIR), "--no-partial-parse"]
    print(f"\n>>> {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(DBT_PROJECT_DIR))
    if result.returncode != 0:
        sys.exit(f"dbt command failed: {' '.join(cmd)}")


def dbt_run(select: str | None = None) -> None:
    args = ["run", "--target", "prod"]
    if select:
        args += ["--select", select]
    _dbt(*args)


def dbt_test(select: str | None = None) -> None:
    args = ["test", "--target", "prod"]
    if select:
        args += ["--select", select]
    _dbt(*args)


# ─── Delta export (streaming) ────────────────────────────────────────────────

def _coerce_null_schema(schema: pa.Schema) -> pa.Schema:
    """Replace pyarrow null types with large_string (Delta Lake disallows null)."""
    fields = []
    for field in schema:
        if pa.types.is_null(field.type):
            fields.append(pa.field(field.name, pa.large_string(), nullable=True))
        else:
            fields.append(field)
    return pa.schema(fields)


def _coerce_batch(batch: pa.RecordBatch, target: pa.Schema) -> pa.RecordBatch:
    cols = []
    for i, field in enumerate(target):
        if pa.types.is_null(batch.schema.field(i).type):
            cols.append(pa.array([None] * len(batch), type=field.type))
        else:
            cols.append(batch.column(i))
    return pa.RecordBatch.from_arrays(cols, schema=target)


def export_table_to_delta(layer: str, table_name: str, output_root: str,
                          duckdb_path: str) -> str:
    """Stream a DuckDB table to Delta Parquet via RecordBatchReader."""
    out_name = TABLE_OUTPUT_NAMES[table_name]
    out_path = os.path.join(output_root, layer, out_name)
    os.makedirs(out_path, exist_ok=True)

    con = duckdb.connect(duckdb_path, read_only=True)
    try:
        rel = con.execute(f"SELECT * FROM main_{layer}.{table_name}")
        reader = rel.fetch_record_batch(rows_per_batch=200_000)
        target_schema = _coerce_null_schema(reader.schema)

        def coerced_batches():
            for batch in reader:
                yield _coerce_batch(batch, target_schema)

        coerced_reader = pa.RecordBatchReader.from_batches(
            target_schema, coerced_batches()
        )
        write_deltalake(out_path, coerced_reader, mode="overwrite")
        row_count = con.execute(
            f"SELECT COUNT(*) FROM main_{layer}.{table_name}"
        ).fetchone()[0]
    finally:
        con.close()

    return f"  [{layer:6s}] {table_name:25s} -> {out_path}  ({row_count:,} rows)"


def export_layer_to_delta(layer: str, config: dict) -> None:
    """Export every table in a layer to Delta Parquet sequentially.

    Sequential rather than parallel — the Stage 2 fact_transactions is large
    enough that two concurrent exports would push past the 2 GB cap.
    """
    print(f"\n=== EXPORT [{layer}] -> Delta Parquet ===")
    output_root = config["output"].get("root", DEFAULT_OUTPUT_ROOT)
    duckdb_path = os.environ["DBT_DUCKDB_PATH"]
    for tbl in LAYER_MODELS[layer]:
        print(export_table_to_delta(layer, tbl, output_root, duckdb_path))


# ─── DQ report (Stage 2 §5) ──────────────────────────────────────────────────

def emit_dq_report(config: dict, run_started_at: datetime) -> None:
    """Build /data/output/dq_report.json from warehouse counts.

    Reads handling_action per code from config/dq_rules.yaml so the report
    stays aligned with the externalised rules (Stage 2 §6).
    """
    print("\n=== DQ REPORT ===")
    output_root = config["output"].get("root", DEFAULT_OUTPUT_ROOT)
    report_path = os.path.join(output_root, "dq_report.json")
    duckdb_path = os.environ["DBT_DUCKDB_PATH"]

    rules_path = config.get("dq", {}).get("rules_path", str(
        Path(__file__).resolve().parent.parent / "config" / "dq_rules.yaml"
    ))
    if not os.path.exists(rules_path):
        rules_path = str(Path(__file__).resolve().parent.parent / "config" / "dq_rules.yaml")
    with open(rules_path) as f:
        rules = {r["code"]: r for r in yaml.safe_load(f)["rules"]}

    con = duckdb.connect(duckdb_path, read_only=True)
    try:
        source_counts = {
            "customers":    con.execute("SELECT COUNT(*) FROM main_bronze.bronze_customers").fetchone()[0],
            "accounts":     con.execute("SELECT COUNT(*) FROM main_bronze.bronze_accounts").fetchone()[0],
            "transactions": con.execute("SELECT COUNT(*) FROM main_bronze.bronze_transactions").fetchone()[0],
        }
        gold_counts = {
            "dim_customers":     con.execute("SELECT COUNT(*) FROM main_gold.dim_customers").fetchone()[0],
            "dim_accounts":      con.execute("SELECT COUNT(*) FROM main_gold.dim_accounts").fetchone()[0],
            "fact_transactions": con.execute("SELECT COUNT(*) FROM main_gold.fact_transactions").fetchone()[0],
        }
        flag_counts = {
            row[0]: row[1]
            for row in con.execute("""
                SELECT dq_flag, COUNT(*)
                FROM main_gold.fact_transactions
                WHERE dq_flag IS NOT NULL
                GROUP BY dq_flag
            """).fetchall()
        }
        bronze_txn = source_counts["transactions"]
        silver_txn = con.execute("SELECT COUNT(*) FROM main_silver.stg_transactions").fetchone()[0]
        fact_txn = gold_counts["fact_transactions"]
        bronze_acct = source_counts["accounts"]
        silver_acct = con.execute("SELECT COUNT(*) FROM main_silver.stg_accounts").fetchone()[0]
    finally:
        con.close()

    # ORPHANED_ACCOUNT count = silver - fact (rows dropped at INNER JOIN with dim_accounts)
    orphan_count = max(silver_txn - fact_txn, 0)
    if orphan_count > 0:
        flag_counts["ORPHANED_ACCOUNT"] = orphan_count

    # DUPLICATE_DEDUPED count = bronze - silver (rows dropped at WHERE rn=1)
    duplicate_dropped = max(bronze_txn - silver_txn, 0)
    if duplicate_dropped > 0:
        flag_counts["DUPLICATE_DEDUPED"] = (
            flag_counts.get("DUPLICATE_DEDUPED", 0) + duplicate_dropped
        )

    # NULL_REQUIRED on accounts: bronze - silver
    null_acct_dropped = max(bronze_acct - silver_acct, 0)

    dq_issues = []
    for code in [
        "DUPLICATE_DEDUPED", "ORPHANED_ACCOUNT", "TYPE_MISMATCH",
        "DATE_FORMAT", "CURRENCY_VARIANT", "NULL_REQUIRED",
    ]:
        count = flag_counts.get(code, 0)
        if code == "NULL_REQUIRED" and null_acct_dropped > 0:
            count += null_acct_dropped
        if count == 0:
            continue
        rule = rules.get(code, {})
        dq_issues.append({
            "issue_code": code,
            "records_affected": int(count),
            "percentage_of_total": round(100.0 * count / max(bronze_txn, 1), 4),
            "handling_action": rule.get("handling_action", "FLAGGED"),
            "detection_summary": rule.get("detection_summary", ""),
        })

    finished_at = datetime.now(timezone.utc)
    duration = (finished_at - run_started_at).total_seconds()

    report = {
        "run_timestamp": run_started_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "stage": str(_infer_stage(source_counts, dq_issues)),
        "source_record_counts": source_counts,
        "dq_issues": dq_issues,
        "gold_layer_record_counts": gold_counts,
        "execution_duration_seconds": round(duration, 2),
    }

    os.makedirs(os.path.dirname(report_path), exist_ok=True)
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2, default=str)

    # ── Consolidated, human-readable companion artefacts ────────────────────
    # dq_flagged_summary.txt:  flag distribution table (one glance overview)
    # dq_flagged_sample.csv :  10 example rows per flag for inspection
    summary_path = os.path.join(output_root, "dq_flagged_summary.txt")
    sample_path = os.path.join(output_root, "dq_flagged_sample.csv")
    _write_flagged_summary_files(
        duckdb_path=duckdb_path,
        summary_path=summary_path,
        sample_path=sample_path,
        report=report,
    )

    print(f"  Stage:         {report['stage']}")
    print(f"  Source counts: {source_counts}")
    print(f"  Gold counts:   {gold_counts}")
    print(f"  DQ issues:     {len(dq_issues)}")
    for issue in dq_issues:
        print(f"    {issue['issue_code']:18s} {issue['records_affected']:>10,}  "
              f"({issue['percentage_of_total']}%)  {issue['handling_action']}")
    print(f"  Wrote {report_path}")
    print(f"  Wrote {summary_path}")
    print(f"  Wrote {sample_path}")


def _write_flagged_summary_files(*, duckdb_path: str, summary_path: str,
                                 sample_path: str, report: dict) -> None:
    """Write a human-readable summary + a sample CSV of flagged rows."""
    con = duckdb.connect(duckdb_path, read_only=True)
    try:
        flag_breakdown = con.execute("""
            SELECT
                COALESCE(dq_flag, 'CLEAN') AS dq_flag,
                COUNT(*) AS row_count
            FROM main_gold.fact_transactions
            GROUP BY 1
            ORDER BY 2 DESC
        """).fetchdf()
        # Sample 10 rows per flag (excluding clean) for quick inspection
        sample = con.execute("""
            WITH ranked AS (
                SELECT *,
                       ROW_NUMBER() OVER (PARTITION BY dq_flag ORDER BY transaction_id) AS rn
                FROM main_gold.fact_transactions
                WHERE dq_flag IS NOT NULL
            )
            SELECT transaction_sk, transaction_id, account_sk, customer_sk,
                   transaction_date, transaction_type, amount, currency, dq_flag
            FROM ranked
            WHERE rn <= 10
            ORDER BY dq_flag, transaction_id
        """).fetchdf()
    finally:
        con.close()

    # Pretty plain-text summary
    lines = [
        "=" * 70,
        f"DQ FLAGGED-ROWS SUMMARY — stage {report['stage']}",
        "=" * 70,
        "",
        f"Run timestamp:                     {report['run_timestamp']}",
        f"Source transaction count:          {report['source_record_counts']['transactions']:,}",
        f"Gold fact_transactions row count:  {report['gold_layer_record_counts']['fact_transactions']:,}",
        f"Pipeline duration (seconds):       {report['execution_duration_seconds']}",
        "",
        "Flag distribution in fact_transactions:",
        "-" * 70,
        f"  {'dq_flag':<22} {'row_count':>14}    {'% of fact':>10}",
        "-" * 70,
    ]
    fact_total = report["gold_layer_record_counts"]["fact_transactions"]
    for _, row in flag_breakdown.iterrows():
        pct = (row["row_count"] / fact_total * 100) if fact_total else 0.0
        lines.append(
            f"  {row['dq_flag']:<22} {row['row_count']:>14,}    {pct:>9.2f}%"
        )
    lines += [
        "-" * 70,
        "",
        "Quarantined / rejected counts (NOT in fact_transactions):",
        "-" * 70,
    ]
    for issue in report["dq_issues"]:
        if issue["handling_action"] in ("QUARANTINED", "REJECTED"):
            lines.append(
                f"  {issue['issue_code']:<22} {issue['records_affected']:>14,}  "
                f"({issue['handling_action']})"
            )
    lines += [
        "-" * 70,
        "",
        f"See dq_report.json for the full machine-readable report.",
        f"See dq_flagged_sample.csv for 10 example rows per flag.",
    ]
    with open(summary_path, "w") as f:
        f.write("\n".join(lines) + "\n")

    sample.to_csv(sample_path, index=False)


def _infer_stage(source_counts: dict, dq_issues: list) -> str:
    """Heuristic stage inference from data shape — no env var required.
    Stage 1 has ~1M transactions, Stage 2 has ~3M+ transactions and DQ issues.
    """
    if source_counts.get("transactions", 0) > 2_000_000 or dq_issues:
        return "2"
    return "1"
