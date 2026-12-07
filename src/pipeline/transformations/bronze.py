"""Bronze: every extract lands as delivered, all STRING, with file path and arrival time.

Auto Loader watches one Volume folder per source and only picks up new files. Unknown
columns go to _rescued_data instead of failing the stream, and an expectation counts them.
"""

from kestrel_config import LANDING, spark, t
from pyspark import pipelines as dp
from pyspark.sql import functions as F

SOURCES = {
    # bronze table: (landing folder, delimiter, description)
    "datev_journal": ("datev", ";", "DATEV export for DE01, DE02, AT01 (SKR04). Decimal comma, dd.mm.yyyy, S/H flag."),
    "dc_journal": ("debit_credit", ",", "ERP export for FR01, ES01, RO01. Separate debit and credit columns."),
    "signed_journal": ("signed", ",", "ERP export for UK01, NL01, CH01. One signed amount, debit positive."),
    "budget": ("budget", ",", "Planning-tool export, EUR, group accounts."),
    "fx_rates": ("fx", ",", "Treasury rates, local currency per EUR."),
}


def _auto_loader(folder: str, sep: str):
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("sep", sep)
            .option("encoding", "UTF-8")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .load(f"{LANDING}/{folder}")
            .withColumn("_source_file", F.col("_metadata.file_name"))
            .withColumn("_loaded_at", F.col("_metadata.file_modification_time")))


def _register(table: str, folder: str, sep: str, comment: str):
    @dp.table(name=t("bronze", table), comment=comment)
    @dp.expect("no_unexpected_columns", "_rescued_data IS NULL")
    def _bronze():
        return _auto_loader(folder, sep)


for _table, (_folder, _sep, _comment) in SOURCES.items():
    _register(_table, _folder, _sep, _comment)


# Reference data is small and maintained by finance: a static read, refreshed each run.
def _reference(name: str):
    return spark.read.option("header", "true").csv(f"{LANDING}/reference/{name}.csv")


@dp.materialized_view(name=t("silver", "entities"), comment="Entity master: chart, currency, source format.")
def entities():
    return _reference("entities").withColumn("is_holding", F.col("is_holding") == "True")


@dp.materialized_view(name=t("silver", "group_accounts"), comment="Group chart of accounts.")
def group_accounts():
    return _reference("group_accounts").withColumn("is_intercompany", F.col("is_intercompany") == "True")


@dp.materialized_view(name=t("silver", "coa_mapping"), comment="Local -> group account, effective-dated.")
@dp.expect_or_fail("valid_range", "valid_to IS NULL OR valid_to >= valid_from")
def coa_mapping():
    return (_reference("coa_mapping")
            .withColumn("valid_from", F.to_date("valid_from"))
            .withColumn("valid_to", F.to_date("valid_to")))
