"""
Silver layer transformation.

Bronze -> Silver: deduplicates on natural keys, standardises types and date
formats, flattens nested JSON (location, metadata), normalises currency
variants, and assigns dq_flag values for the six DQ codes per the spec.
NULL_REQUIRED rows in accounts are dropped at the Silver boundary.

DQ detection is always-on. Clean data produces zero flags so this is safe
for both Stage 1 and Stage 2 inputs without configuration changes.
"""

from pipeline._runner import (
    configure_environment,
    dbt_run,
    export_layer_to_delta,
    load_config,
)


def run_transformation() -> None:
    config = load_config()
    configure_environment(config)
    print("=" * 60)
    print("TRANSFORM — Silver layer")
    print("=" * 60)
    dbt_run(select="tag:silver")
    export_layer_to_delta("silver", config)


if __name__ == "__main__":
    run_transformation()
