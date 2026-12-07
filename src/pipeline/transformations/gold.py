"""Gold: the tables people and applications read. Entity row filter on the fact tables,
so a country controller sees only their entities, whatever tool they query from.

Downstream gold tables recompute from silver rather than reading gl_monthly: reading a
row-filtered table inside the pipeline would apply the filter to the pipeline's own
identity and force full refreshes downstream."""

from kestrel_config import IC_TOLERANCE_EUR, ROW_FILTER, spark, t
from pyspark import pipelines as dp

from kestrel_lakehouse import transforms as T


@dp.materialized_view(
    name=t("gold", "gl_monthly"),
    comment="P&L by entity, group account and month. pl_amount_eur in natural sign.",
    cluster_by=["entity", "period_month"],
    row_filter=ROW_FILTER,
)
def gl_monthly():
    return T.gl_monthly(spark.read.table(t("silver", "journal_eur")))


@dp.materialized_view(
    name=t("gold", "pnl_consolidated"),
    comment="Group P&L by month, intercompany eliminated.",
)
def pnl_consolidated():
    return T.pnl_consolidated(
        T.gl_monthly(spark.read.table(t("silver", "journal_eur"))),
        spark.read.table(t("silver", "group_accounts")),
    )


@dp.materialized_view(
    name=t("gold", "budget_vs_actual"),
    comment="Budget vs actual, management view. Same columns as kestrel-finance-dbt "
            "fct_budget_vs_actual; source for the finance_kpis metric view and fpa-ai-toolkit.",
    cluster_by=["period", "entity"],
    row_filter=ROW_FILTER,
)
def budget_vs_actual():
    return T.budget_vs_actual(
        T.gl_monthly(spark.read.table(t("silver", "journal_eur"))),
        spark.read.table(t("silver", "budget")),
        spark.read.table(t("silver", "entities")),
        spark.read.table(t("silver", "group_accounts")),
    )


@dp.materialized_view(name=t("gold", "ic_reconciliation"),
                      comment="Holding fee income vs subsidiary fee expense, per subsidiary and month.")
@dp.expect("ic_matched", "status = 'matched'")  # warn: a break is a close task, not broken data
def ic_reconciliation():
    return T.ic_reconciliation(spark.read.table(t("silver", "journal_eur")), IC_TOLERANCE_EUR)


@dp.materialized_view(name=t("gold", "unmapped_accounts"),
                      comment="Close checklist: local accounts posting into suspense 9999.")
def unmapped_accounts():
    return T.unmapped_accounts(spark.read.table(t("silver", "journal_eur")))
