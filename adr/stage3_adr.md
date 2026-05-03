# Architecture Decision Record — Stage 3 Streaming

**Status:** Draft (placeholder until Stage 3 specification is released)
**Date:** Stage 1 submission
**Decision Owners:** Submission author

> The challenge spec (challenge_rules.md §3.6) requires `adr/stage3_adr.md`
> to be present from Stage 1. The full ADR lands at Stage 3 once the
> streaming spec is published. This document captures the design intent so
> the eventual implementation is a targeted addition, not a rewrite.

## Context

Stage 3 will introduce a real-time event stream alongside the batch files.
Per the data dictionary, the stream uses the same JSONL transaction schema,
arrives as micro-batch files in `/data/stream/`, and must produce two
streaming Gold tables (`current_balances`, `recent_transactions`) under a
5-minute SLA. Resource constraints (2 GB RAM, 2 vCPU, 30-minute wall
clock) carry over from Stage 2.

## Three Required Questions

### Q1: How will streaming integrate with the existing batch pipeline?

**Decision:** dbt incremental materialisations triggered by a polling loop
in `pipeline/stream_ingest.py`.

The existing batch Bronze/Silver/Gold runs unchanged. The streaming layer
adds two new dbt incremental models:

```
models/stream_gold/
  current_balances.sql       (incremental, unique_key=account_id)
  recent_transactions.sql    (incremental, unique_key=[account_id, transaction_id])
```

`stream_ingest.py` polls `/data/stream/` every 10 seconds, reads each new
JSONL file via `read_json_auto`, INSERTs into a staging table, then runs
`dbt run --select tag:stream_gold` which performs the upsert/merge.

**Why this over an alternative:** dbt's incremental materialisation handles
the merge semantics declaratively (filter on `is_incremental()` blocks).
Hand-rolling MERGE statements in Python would duplicate dbt's lineage and
lose the test framework. PySpark Structured Streaming was rejected because
the JVM startup cost is incompatible with the 5-minute SLA budget.

### Q2: How will the 5-minute SLA be enforced and measured?

**Decision:** Each row in `current_balances` and `recent_transactions`
carries an `updated_at` timestamp set at write time. The dbt incremental
model joins on `event_timestamp` from the source and sets `updated_at =
CURRENT_TIMESTAMP` so the SLA can be queried directly.

A dbt test (`max_age_below_300_seconds`) on `updated_at` enforces the SLA
inline. The polling loop logs every batch's end-to-end latency to stderr
for observability.

### Q3: How does the design avoid breaking Stage 2 batch correctness?

**Decision:** Strict separation of warehouse schemas — `main_gold.*` for
batch, `main_stream_gold.*` for streaming. They never share materialisations.

The batch pipeline writes to `/data/output/gold/`. The stream pipeline
writes to `/data/output/stream_gold/`. The scoring system reads each via
`delta_scan()` independently. A failure in the stream pipeline (e.g. a
malformed micro-batch) cannot corrupt the batch Gold tables because they
are produced from a separate dbt run targeting different models.

`run_all.py` calls `run_stream_ingestion()` only after the batch pipeline
exits successfully, so streaming never runs against a broken batch state.
If `/data/stream/` is empty (Stage 1 / Stage 2 evaluation), the stream
function is a no-op.

## Consequences

* The batch pipeline stays untouched between Stage 2 and Stage 3 — only
  new files are added (stream models, ADR, polling loop).
* Stream tests reuse the same dbt test framework (relationships,
  accepted_values), keeping the maintainability score high.
* The 5-minute SLA is a queryable invariant, not just a runtime hope.

## Open Questions Pending Stage 3 Spec

* Exact micro-batch arrival cadence (we assume ~5 min based on the
  data dictionary).
* Whether a single stream_ingest run must exit after one pass or run as a
  long-lived daemon. The current stub assumes one-shot per container
  invocation; if long-lived, we add a watchdog timer respecting the
  30-minute container limit.
