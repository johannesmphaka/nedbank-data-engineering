# Nedbank Data Engineering Challenge — Submission

A medallion data pipeline (Bronze → Silver → Gold) producing Delta Parquet
output. The same code path runs against Stage 1 clean data and Stage 2
dirty data with no code or configuration changes — I built data-quality
detection to be always-on, so clean data naturally produces zero flags.

## Repository Layout

Conforms exactly to the required repository structure:

```
.
├── Dockerfile                    # extends nedbank-de-challenge/base:1.0
├── requirements.txt
├── README.md
├── run.sh                        # build + run + validate (one command)
├── adr/
│   └── stage3_adr.md             # placeholder until Stage 3 spec lands
├── config/
│   ├── pipeline_config.yaml      # paths + thresholds (overridable at runtime)
│   └── dq_rules.yaml             # DQ rules — externalised per Stage 2 §6
├── infra/
│   └── Dockerfile.base           # the challenge base image, vendored so the
│                                 # repo can build standalone
└── pipeline/
    ├── ingest.py                 # Bronze layer entry point
    ├── transform.py              # Silver layer entry point
    ├── provision.py              # Gold layer entry point + DQ report
    ├── stream_ingest.py          # Stage 3 streaming entry point (stub)
    ├── run_all.py                # orchestrator (Dockerfile CMD)
    ├── _runner.py                # shared runner (dbt + Delta export + DQ report)
    └── dbt_project/              # dbt-duckdb project
        ├── dbt_project.yml
        ├── profiles.yml
        ├── models/
        │   ├── bronze/           # SQL — DuckDB native readers
        │   ├── silver/           # SQL — dedup, type cast, flatten, DQ flagging
        │   └── gold/             # SQL — surrogate keys, FK joins, age_band
        └── macros/               # reusable transformations
```

## Why dbt + DuckDB (and not PySpark)

I chose dbt-duckdb over PySpark for three concrete reasons:

1. **JVM overhead.** Inside a 2 GB / 2 vCPU container, a JVM costs me
   300–500 MB before any data is touched. DuckDB starts in-process with
   effectively zero overhead, leaving more headroom for the Stage 2
   3 M-row fact table.
2. **The brief penalises pandas-at-scale Spark anti-patterns** —
   `.collect()`, looping over DataFrames, `toPandas()` on large data.
   DuckDB sidesteps that whole class of issue because its execution is
   set-based vectorised SQL — there is no DataFrame to loop over.
3. **dbt gives me declarative tests for free.** Every scoring query
   has a corresponding `relationships` / `accepted_values` / `unique`
   test in `schema.yml` that runs after every build. If a transformation
   breaks referential integrity, the container exits non-zero before
   the scoring harness gets a chance to penalise me.

## Running

### 1. Place your data

The repo intentionally ships **without** the challenge data files
(they're multi-GB and gitignored). Drop your three input files into
`data_run/input/` next to the script:

```
data_run/
└── input/
    ├── customers.csv
    ├── accounts.csv
    └── transactions.jsonl
```

For Stage 3 streaming, also create `data_run/input/stream/` with the
micro-batch JSONL files. Or use the `--stage` shortcut described below
to point at any folder on disk without copying.

### 2. Run the pipeline

**One command** (checks Docker, builds the base image if missing,
builds the submission image, runs it with the exact challenge
invocation, then runs the three scoring queries against the output):

```bash
./run.sh                           # uses data_run/input/ by default
```

If your data lives elsewhere, point the script at it — the three files
will be staged into `data_run/input/` automatically:

```bash
./run.sh --stage /path/to/your/data            # any host folder
./run.sh --stage stage1                        # data_run/input/stage1/
./run.sh --stage stage2                        # data_run/input/stage2_delta/
./run.sh --stage stage3                        # batch + stream/
```

Other useful flags:

```bash
./run.sh --help
./run.sh --skip-validate                       # skip post-run scoring queries
./run.sh --image my-image:tag                  # custom submission image tag
```

The script narrates each step — telling you whether the base image
exists, whether the submission image exists, whether the input files
are present — and only proceeds when each check passes.

**Manual** (what `run.sh` does under the hood):

```bash
# 1. Build the base image once (vendored in infra/)
docker build -f infra/Dockerfile.base -t nedbank-de-challenge/base:1.0 infra/

# 2. Build the submission image
docker build -t mphakaj-submission:latest .

# 3. Run with the exact challenge invocation
docker run --rm \
  -v /path/to/your/data:/data \
  -m 2g --cpus="2" \
  mphakaj-submission:latest
```

The container expects `/data/input/{customers,accounts}.csv` and
`/data/input/transactions.jsonl`. It writes Delta Parquet to
`/data/output/{bronze,silver,gold}/` and `dq_report.json` to
`/data/output/dq_report.json`.

## Querying the Gold Layer

The Gold layer is a star schema — `fact_transactions` joined to
`dim_accounts` and `dim_customers` via surrogate keys. The spec
requires this shape (output_schema_spec.md §§2-4); the validation
queries themselves join the three tables. The fact table on its own
already has `account_sk` and `customer_sk` resolved, so any consumer
can pull the full picture with one join.

Two ways to query the output, depending on whether I want the raw
Delta files (what the scoring harness reads) or the working DuckDB
warehouse (handy for quick exploration).

### Single consolidated view — fact + account + customer

I usually run this when I want one row per transaction with full
context attached:

```python
import duckdb
con = duckdb.connect("data_run/output/dbt_warehouse.duckdb", read_only=True)

flat = con.execute("""
    SELECT
        f.transaction_sk,
        f.transaction_id,
        f.transaction_date,
        f.transaction_timestamp,
        f.transaction_type,
        f.merchant_category,
        f.merchant_subcategory,
        f.amount,
        f.currency,
        f.channel,
        f.province           AS transaction_province,
        f.dq_flag,
        a.account_id,
        a.account_type,
        a.account_status,
        a.product_tier,
        a.digital_channel,
        a.credit_limit,
        a.current_balance,
        a.last_activity_date,
        c.customer_id,
        c.gender,
        c.province           AS customer_province,
        c.income_band,
        c.segment,
        c.risk_score,
        c.kyc_status,
        c.age_band
    FROM main_gold.fact_transactions f
    JOIN main_gold.dim_accounts  a ON f.account_sk  = a.account_sk
    JOIN main_gold.dim_customers c ON f.customer_sk = c.customer_sk
""").df()
```

I keep this as a query rather than a fourth Delta table because the
spec only asks for the three star tables, and materialising a wide
denormalised copy would inflate output size for no scoring benefit.
Anyone downstream can run the SQL above and get the same shape.

### Filtering only the rows that have a DQ flag

Most rows will have `dq_flag = NULL` (clean data). The four codes
that DO appear in `fact_transactions` are `TYPE_MISMATCH`,
`DATE_FORMAT`, `CURRENCY_VARIANT`, and `NULL_REQUIRED`. The other
two — `DUPLICATE_DEDUPED` and `ORPHANED_ACCOUNT` — describe rows
that were dropped before reaching Gold and only appear in
`dq_report.json`.

```python
flagged = con.execute("""
    SELECT *
    FROM main_gold.fact_transactions
    WHERE dq_flag IS NOT NULL
    ORDER BY dq_flag, transaction_id
""").df()

# Distribution at a glance
con.execute("""
    SELECT COALESCE(dq_flag, 'CLEAN') AS dq_flag, COUNT(*) AS n
    FROM main_gold.fact_transactions
    GROUP BY 1
    ORDER BY n DESC
""").df()
```

### Reading directly from the Delta files (what the scorer does)

The `dbt_warehouse.duckdb` file is the working warehouse. The Delta
Parquet output under `data_run/output/gold/` is the canonical
artefact — the scoring harness reads this via `delta_scan()`.

```python
from deltalake import DeltaTable
fact = DeltaTable("data_run/output/gold/fact_transactions").to_pandas()
da   = DeltaTable("data_run/output/gold/dim_accounts").to_pandas()
dc   = DeltaTable("data_run/output/gold/dim_customers").to_pandas()

flat = fact.merge(da, on="account_sk").merge(dc, on="customer_sk")
```

### One-shot from the shell with the DuckDB CLI

```bash
duckdb -c "
INSTALL delta; LOAD delta;
SELECT dq_flag, COUNT(*) AS n
FROM delta_scan('data_run/output/gold/fact_transactions')
GROUP BY 1 ORDER BY n DESC;
"
```

### Why three tables instead of one merged file

I built it as a star schema because the spec defines the Gold layer
that way and because dimensional modelling is what the downstream
analytics team will expect. The fact table stays narrow so it scales
cleanly when the volume goes up; the dimensions stay small so they
can be edited (e.g. corrected `kyc_status`) without rewriting the
fact rows. The convenience views above give the wide denormalised
shape on demand without me having to maintain a duplicate copy.

## Pipeline Flow

```
   /data/input/*           →   Bronze   →   Silver   →     Gold
                                view         table         table
                            (DuckDB         (dedup,      (dim_customers,
                             native          type cast,   dim_accounts,
                             readers)        flatten,     fact_transactions)
                                            DQ flag)
                                                        + dq_report.json
```

* **Bronze** uses DuckDB's `read_csv_auto` and `read_json_auto`. They
  run in parallel C++, which on the Stage 2 1.5 GB JSONL file is
  roughly an order of magnitude faster than pandas chunked reading.
  UUID-typed columns are coerced to VARCHAR up front so they round-
  trip cleanly through pyarrow into Delta. Bronze is materialised as a
  *view* for the small CSVs (zero copy) and a *table* for transactions
  (the JSON parse is expensive enough that I want to do it once).
* **Silver** dedups on natural keys via `ROW_NUMBER() OVER (PARTITION
  BY pk ORDER BY ingestion_timestamp)`, runs the three-format date
  parser (`safe_date_cast` macro — handles ISO, DD/MM/YYYY, and Unix
  epoch), normalises currency variants, flattens the nested `location`
  STRUCT, drops accounts with null `account_id`, and assigns
  `dq_flag` per the six DQ codes the spec defines.
* **Gold** resolves `account_sk` and `customer_sk` via INNER JOINs.
  Orphan transactions are quarantined out of the fact, which satisfies
  the "zero orphaned fact rows" constraint and keeps `account_sk` /
  `customer_sk` non-nullable as the schema requires. Surrogate keys
  come from `ROW_NUMBER() OVER (ORDER BY natural_key)` — deterministic
  across re-runs on the same input. `age_band` is derived from `dob`
  via configurable buckets so brackets can change without touching SQL.

## Build for Change

The brief calls out that "designs that hardcode file paths, schemas,
and thresholds will require more rework than designs built for
extension." I treated this as a first-class constraint. Anything that
might shift between stages or in production lives in configuration:

| Concern | Where it lives |
|---|---|
| Input/output paths | `config/pipeline_config.yaml` (runtime override at `/data/config/`) |
| DQ handling rules | `config/dq_rules.yaml` |
| 9 SA provinces | `vars.sa_provinces` in `dbt_project.yml` |
| 6 age bands | `vars.age_bands` in `dbt_project.yml` |
| Transaction types, channels, statuses, kyc | `vars.valid_*` in `dbt_project.yml` |
| 5 currency variants | `vars.currency_variants` in `dbt_project.yml` |
| 6 valid DQ codes | `vars.valid_dq_codes` in `dbt_project.yml` |
| 3 date formats | `macros/safe_date_cast.sql` |
| Schema drift (new fields in source) | `macros/stage_safe_column.sql` introspects relations |

Adding a new transaction type, a new currency variant, a new SA
province, or a new age band is a YAML edit. No SQL change. No Python
change.

I also deliberately removed the `stage` variable I'd briefly used
during development. DQ detection is unconditional. Stage 1 clean data
produces zero flags naturally, so there is no toggle to forget when
new data arrives.

## Validation

The pipeline runs `dbt test` after every Gold build. The schema tests
mirror the three scoring queries:

| Scoring query | dbt test that enforces it |
|---|---|
| Q1: 4 transaction types | `accepted_values` on `fact_transactions.transaction_type` |
| Q2: zero unlinked accounts | `relationships` on `dim_accounts.customer_id` |
| Q3: 9 SA provinces | `accepted_values` on `dim_customers.province` |

If any test fails, the container exits non-zero before the scoring
harness runs its own checks.

## DQ Report (Stage 2 §5)

`provision.py` emits `/data/output/dq_report.json` summarising:

* `run_timestamp` — ISO 8601 UTC at pipeline start
* `stage` — auto-inferred from data shape (`_infer_stage`)
* `source_record_counts` — Bronze counts before any filtering
* `dq_issues` — one entry per detected issue type with
  `records_affected`, `percentage_of_total`, `handling_action`, and
  `detection_summary`. Zero-count types are omitted per spec.
* `gold_layer_record_counts`
* `execution_duration_seconds`

`handling_action` values come from `config/dq_rules.yaml`, so the
report stays aligned with the externalised rules even when I change
how a particular code is handled.

## Resource Budget

Tested locally inside Docker with `-m 2g --cpus="2"`:

| Stage | Wall-clock | Status |
|---|---|---|
| Stage 1 (1 M txns, clean) | ~30 s | within all limits |
| Stage 2 (3 M txns, dirty) | ~70 s | within all limits |

I hold memory under 2 GB by streaming Delta exports through pyarrow's
`RecordBatchReader` rather than materialising whole tables, and by
exporting the nine layer tables sequentially rather than in parallel.
The Stage 2 fact table (~3 M rows) is the single largest allocation,
around 600 MB of arrow buffers — comfortable headroom against the
2 GB cap.
