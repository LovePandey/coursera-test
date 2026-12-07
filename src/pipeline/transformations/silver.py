"""Silver: one journal shape for all nine entities, deduplicated, mapped, in EUR.

Three source formats fan into one append-only table (one append flow each, no UNION),
then Auto CDC keeps the latest delivery of every journal line: when DATEV re-delivers
December, those lines are replaced rather than doubled.
"""

from kestrel_config import spark, t
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from kestrel_lakehouse import transforms as T

KEYS = ["entity", "doc_id", "line_no"]

dp.create_streaming_table(
    name=t("silver", "journal_lines_all"),
    comment="Every delivered journal line, all formats, normalised. Append-only audit trail.",
    expect_all_or_fail={
        "has_key": "entity IS NOT NULL AND doc_id IS NOT NULL AND line_no IS NOT NULL",
        "has_amount": "amount_local IS NOT NULL",
        "has_date": "posting_date IS NOT NULL",
    },
)


@dp.append_flow(target=t("silver", "journal_lines_all"), name="from_datev")
def from_datev():
    return T.normalise_datev(spark.readStream.table(t("bronze", "datev_journal")))


@dp.append_flow(target=t("silver", "journal_lines_all"), name="from_debit_credit")
def from_debit_credit():
    return T.normalise_debit_credit(spark.readStream.table(t("bronze", "dc_journal")))


@dp.append_flow(target=t("silver", "journal_lines_all"), name="from_signed")
def from_signed():
    return T.normalise_signed(spark.readStream.table(t("bronze", "signed_journal")))


# latest delivery wins, per journal line (SCD type 1)
dp.create_streaming_table(
    name=t("silver", "journal_lines"),
    comment="Current state of every journal line: re-deliveries replace earlier copies.",
    cluster_by=["entity", "posting_date"],
)
dp.create_auto_cdc_flow(
    target=t("silver", "journal_lines"),
    source=t("silver", "journal_lines_all"),
    keys=KEYS,
    sequence_by=F.struct("_loaded_at", "_source_file"),
    stored_as_scd_type=1,
)


@dp.materialized_view(name=t("silver", "fx_rates"), comment="Average and closing rates per currency and month.")
@dp.expect_or_fail("positive_rates", "avg_rate > 0 AND closing_rate > 0")
def fx_rates():
    return T.parse_fx(spark.read.table(t("bronze", "fx_rates")))


@dp.materialized_view(name=t("silver", "budget"), comment="Budget by entity, month and group account, EUR.")
def budget():
    return T.parse_budget(spark.read.table(t("bronze", "budget")))


@dp.materialized_view(
    name=t("silver", "journal_eur"),
    comment="Journal lines with the group account valid on the posting date, translated to EUR.",
    cluster_by=["entity", "period_month"],
)
@dp.expect_or_fail("fx_rate_present", "amount_eur IS NOT NULL")
@dp.expect("mapped_to_group_account", "is_mapped")  # warn: unmapped lines are parked in 9999
def journal_eur():
    return T.map_and_translate(
        spark.read.table(t("silver", "journal_lines")),
        spark.read.table(t("silver", "entities")),
        spark.read.table(t("silver", "coa_mapping")),
        spark.read.table(t("silver", "group_accounts")),
        spark.read.table(t("silver", "fx_rates")),
    )


# Dataset-level check: expectations run per row, so aggregate into one row and test that.
@dp.materialized_view(name="check_journals_balance", private=True)
@dp.expect_or_fail("every_journal_balances", "unbalanced_documents = 0")
def check_journals_balance():
    return (T.unbalanced_documents(spark.read.table(t("silver", "journal_lines")))
             .agg(F.count("*").alias("unbalanced_documents")))
