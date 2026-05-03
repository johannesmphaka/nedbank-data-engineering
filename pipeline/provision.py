"""
Gold layer provisioning.

Silver -> Gold: builds the dimensional model — dim_customers (with derived
age_band), dim_accounts (with customer_ref renamed to customer_id), and
fact_transactions (with resolved account_sk and customer_sk via INNER JOIN).
Orphan transactions whose account_id has no match in dim_accounts are
quarantined out of fact_transactions and counted in the dq_report.

Also runs `dbt test` (48 schema/relationship/accepted-values tests) and
emits /data/output/dq_report.json per Stage 2 §5.
"""

from datetime import datetime, timezone

from pipeline._runner import (
    configure_environment,
    dbt_run,
    dbt_test,
    emit_dq_report,
    export_layer_to_delta,
    load_config,
)


def run_provisioning() -> None:
    started_at = datetime.now(timezone.utc)
    config = load_config()
    configure_environment(config)
    print("=" * 60)
    print("PROVISION — Gold layer")
    print("=" * 60)
    dbt_run(select="tag:gold")
    dbt_test()
    export_layer_to_delta("gold", config)
    emit_dq_report(config, started_at)


if __name__ == "__main__":
    run_provisioning()
