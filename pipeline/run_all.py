"""
Pipeline entry point — invoked by the Dockerfile CMD.

Orchestrates Bronze -> Silver -> Gold in sequence. Each stage is a separate
required entry point per challenge_rules.md §3.6:

    pipeline/ingest.py       — run_ingestion()
    pipeline/transform.py    — run_transformation()
    pipeline/provision.py    — run_provisioning()
    pipeline/stream_ingest.py — run_stream_ingestion() (Stage 3)

Stream ingestion runs at the end. It is a no-op when no /data/stream input
is present, so this orchestrator is safe to use across all stages without
modification.
"""

import sys
import time

from pipeline._assertions import assert_gold_contract
from pipeline._runner import load_config
from pipeline.ingest import run_ingestion
from pipeline.transform import run_transformation
from pipeline.provision import run_provisioning
from pipeline.stream_ingest import run_stream_ingestion


def main() -> int:
    started = time.time()
    print("=" * 60)
    print("MEDALLION PIPELINE — START")
    print("=" * 60)
    try:
        run_ingestion()
        run_transformation()
        run_provisioning()
        run_stream_ingestion()
        # Final gate: re-open the Delta files (the same way the scoring
        # harness will) and assert every contract before exiting 0.
        # If any contract fails, this raises and the container exits 1.
        assert_gold_contract(load_config())
    except SystemExit:
        raise
    except Exception as exc:
        print(f"PIPELINE FAILED: {exc}", file=sys.stderr)
        import traceback
        traceback.print_exc()
        return 1

    print("\n" + "=" * 60)
    print(f"MEDALLION PIPELINE — SUCCESS in {time.time() - started:.1f}s")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
