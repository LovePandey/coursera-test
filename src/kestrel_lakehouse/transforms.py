"""Finance logic for the Kestrel lakehouse, as plain PySpark DataFrame functions.

The Lakeflow pipeline in src/pipeline/ is a thin layer of decorators around these
functions. Keeping the logic here means it runs unchanged in a local SparkSession,
so every rule is unit-tested without a workspace, and the pipeline files only
decide *how* each dataset is materialised (streaming table, materialized view,
Auto CDC) and which expectations guard it.

Conventions:
  amount_local / amount_eur  signed, debit positive (as in the ledger)
  pl_amount_eur              natural sign: revenue and costs both positive
  FX rates                   local currency units per EUR
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

DEC = "decimal(18,2)"
FAR_FUTURE = "9999-12-31"

JOURNAL_COLUMNS = [
    "entity", "doc_id", "line_no", "posting_date", "local_account", "local_account_name",
    "amount_local", "description", "partner_entity", "_source_file", "_loaded_at",
]


def _blank_to_null(c: str) -> Column:
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def parse_german_decimal(c: str) -> Column:
    """'1.234,56' -> 1234.56: drop thousands dots, then swap the decimal comma."""
    return F.regexp_replace(F.regexp_replace(F.trim(F.col(c)), r"\.", ""), ",", ".").cast(DEC)


# ------------------------------------------------------------------ silver: one journal shape

def normalise_datev(df: DataFrame) -> DataFrame:
    """DATEV: unsigned amount + Soll/Haben flag, dd.MM.yyyy dates, decimal comma."""
    amount = parse_german_decimal("umsatz")
    return df.select(
        F.col("mandant").alias("entity"),
        F.col("belegfeld1").alias("doc_id"),
        F.col("zeile").cast("int").alias("line_no"),
        F.to_date("belegdatum", "dd.MM.yyyy").alias("posting_date"),
        F.trim("konto").alias("local_account"),
        F.col("kontobezeichnung").alias("local_account_name"),
        F.when(F.col("soll_haben") == "S", amount)
         .when(F.col("soll_haben") == "H", -amount).alias("amount_local"),
        F.col("buchungstext").alias("description"),
        _blank_to_null("partner").alias("partner_entity"),
        "_source_file", "_loaded_at",
    )


def normalise_debit_credit(df: DataFrame) -> DataFrame:
    """Debit/credit ledgers (FR, ES, RO): one signed amount, debit positive."""
    return df.select(
        "entity", "doc_id",
        F.col("line_no").cast("int").alias("line_no"),
        F.to_date("posting_date").alias("posting_date"),
        F.trim("account").alias("local_account"),
        F.col("account_name").alias("local_account_name"),
        (F.col("debit").cast(DEC) - F.col("credit").cast(DEC)).cast(DEC).alias("amount_local"),
        "description",
        _blank_to_null("partner_entity").alias("partner_entity"),
        "_source_file", "_loaded_at",
    )


def normalise_signed(df: DataFrame) -> DataFrame:
    """Signed ledgers (UK, NL, CH): already debit positive, different column names."""
    return df.select(
        F.col("company").alias("entity"),
        F.col("journal_id").alias("doc_id"),
        F.col("line").cast("int").alias("line_no"),
        F.to_date("date").alias("posting_date"),
        F.trim("gl_account").alias("local_account"),
        F.col("gl_name").alias("local_account_name"),
        F.col("amount").cast(DEC).alias("amount_local"),
        F.col("narrative").alias("description"),
        _blank_to_null("ic_partner").alias("partner_entity"),
        "_source_file", "_loaded_at",
    )


def latest_per_line(df: DataFrame) -> DataFrame:
    """Re-delivered extracts replace earlier copies of the same journal line.

    In the pipeline this is Auto CDC (SCD type 1, sequenced by load time); this batch
    version gives identical results and is what the local tests run.
    """
    w = Window.partitionBy("entity", "doc_id", "line_no").orderBy(
        F.col("_loaded_at").desc(), F.col("_source_file").desc()
    )
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def unbalanced_documents(lines: DataFrame) -> DataFrame:
    """Documents that don't net to zero in local currency. Should always be empty."""
    return (lines.groupBy("entity", "doc_id")
                 .agg(F.sum("amount_local").alias("imbalance"))
                 .where(F.abs("imbalance") > 0.005))


def map_and_translate(
    lines: DataFrame, entities: DataFrame, mapping: DataFrame,
    accounts: DataFrame, fx: DataFrame,
) -> DataFrame:
    """Local account -> group account valid on the posting date, then EUR.

    Mapping is keyed by chart (DE01, DE02, AT01 share SKR04). Unmapped lines go to
    suspense 9999 so totals still tie to the ledger. P&L at the monthly average rate,
    balance sheet at the closing rate (IAS 21).
    """
    j = lines.withColumn("period_month", F.trunc("posting_date", "month"))
    j = j.join(entities.select("entity", "local_chart", "currency"), "entity")

    m = mapping.select(
        F.col("local_chart").alias("m_chart"), F.col("local_account").alias("m_account"),
        "group_account", "valid_from", "valid_to",
    )
    j = j.join(
        m,
        (j.local_chart == m.m_chart) & (j.local_account == m.m_account)
        & (j.posting_date >= m.valid_from)
        & (j.posting_date <= F.coalesce(m.valid_to, F.lit(FAR_FUTURE).cast("date"))),
        "left",
    ).drop("m_chart", "m_account", "valid_from", "valid_to")
    j = (j.withColumn("is_mapped", F.col("group_account").isNotNull())
          .withColumn("group_account", F.coalesce("group_account", F.lit("9999"))))

    a = accounts.select("group_account", "statement", "pl_line", "normal_balance", "is_intercompany")
    j = j.join(a, "group_account")

    r = fx.select(
        F.col("currency").alias("fx_currency"), F.col("period_month").alias("fx_month"),
        "avg_rate", "closing_rate",
    )
    j = j.join(r, (j.currency == r.fx_currency) & (j.period_month == r.fx_month), "left")
    rate = (F.when(F.col("currency") == "EUR", F.lit(1))
             .when(F.col("statement") == "PL", F.col("avg_rate"))
             .otherwise(F.col("closing_rate")))
    return (j.withColumn("fx_rate", rate)
             .withColumn("amount_eur", (F.col("amount_local") / F.col("fx_rate")).cast(DEC))
             .drop("fx_currency", "fx_month", "avg_rate", "closing_rate"))


def parse_budget(df: DataFrame) -> DataFrame:
    """Planning export. Pre-2025 UK budgeted cloud inside software, so aggregate."""
    return (df.select(
                "entity",
                F.to_date(F.concat(F.col("period"), F.lit("-01"))).alias("period_month"),
                "group_account",
                F.col("amount_eur").cast(DEC).alias("budget_eur"))
              .groupBy("entity", "period_month", "group_account")
              .agg(F.sum("budget_eur").cast(DEC).alias("budget_eur")))


def parse_fx(df: DataFrame) -> DataFrame:
    return df.select(
        "currency",
        F.to_date(F.concat(F.col("period"), F.lit("-01"))).alias("period_month"),
        F.col("avg_rate").cast("decimal(18,6)").alias("avg_rate"),
        F.col("closing_rate").cast("decimal(18,6)").alias("closing_rate"),
    )


# ------------------------------------------------------------------ gold

def gl_monthly(eur: DataFrame) -> DataFrame:
    """P&L by entity x group account x month; pl_amount_eur in natural sign."""
    natural = F.when(F.col("normal_balance") == "credit", -F.col("amount_eur")).otherwise(F.col("amount_eur"))
    return (eur.where("statement = 'PL'")
               .groupBy("entity", "period_month", "group_account", "pl_line", "is_intercompany", "currency")
               .agg(F.sum("amount_local").cast(DEC).alias("amount_local"),
                    F.sum("amount_eur").cast(DEC).alias("amount_eur"),
                    F.sum(natural).cast(DEC).alias("pl_amount_eur"),
                    F.count("*").alias("line_count"),
                    F.max(F.when(F.col("is_mapped"), 0).otherwise(1)).cast("boolean").alias("has_unmapped_lines")))


def pnl_consolidated(gl: DataFrame, accounts: DataFrame) -> DataFrame:
    """Group P&L with intercompany eliminated."""
    return (gl.where(~F.col("is_intercompany"))
              .join(accounts.select("group_account", "group_account_name"), "group_account")
              .groupBy("period_month", "group_account", "group_account_name", "pl_line")
              .agg(F.sum("pl_amount_eur").cast(DEC).alias("pl_amount_eur"),
                   F.countDistinct("entity").alias("entities_reporting")))


def budget_vs_actual(gl: DataFrame, budget: DataFrame, entities: DataFrame, accounts: DataFrame) -> DataFrame:
    """Management view, same columns as kestrel-finance-dbt's fct_budget_vs_actual and
    the input fpa-ai-toolkit expects. Intercompany excluded, suspense kept."""
    ic = accounts.select("group_account", "is_intercompany")
    actual = (gl.where(~F.col("is_intercompany"))
                .groupBy("entity", "period_month", "group_account")
                .agg(F.sum("pl_amount_eur").alias("actual")))
    plan = (budget.join(ic, "group_account").where(~F.col("is_intercompany"))
                  .select("entity", "period_month", "group_account", F.col("budget_eur").alias("budget")))
    j = actual.join(plan, ["entity", "period_month", "group_account"], "full_outer")
    return (j.join(entities.select("entity", "entity_name"), "entity")
             .join(accounts.select("group_account", "group_account_name", "pl_line"), "group_account")
             .select(
                 "entity", "entity_name",
                 F.col("group_account").alias("account"),
                 F.col("group_account_name").alias("account_name"),
                 "pl_line",
                 F.col("period_month").alias("period"),
                 F.coalesce("budget", F.lit(0)).cast(DEC).alias("budget"),
                 F.coalesce("actual", F.lit(0)).cast(DEC).alias("actual")))


def ic_reconciliation(eur: DataFrame, tolerance_eur: float = 1.0) -> DataFrame:
    """Holding's fee income per subsidiary vs that subsidiary's fee expense, in EUR."""
    income = (eur.where("group_account = '4900'")
                 .groupBy(F.col("partner_entity").alias("subsidiary"), "period_month")
                 .agg((-F.sum("amount_eur")).alias("holding_income_eur")))
    expense = (eur.where("group_account = '7950'")
                  .groupBy(F.col("entity").alias("subsidiary"), "period_month")
                  .agg(F.sum("amount_eur").alias("subsidiary_expense_eur")))
    j = (income.join(expense, ["subsidiary", "period_month"], "full_outer")
               .withColumn("has_income", F.col("holding_income_eur").isNotNull())
               .withColumn("has_expense", F.col("subsidiary_expense_eur").isNotNull())
               .fillna(0, ["holding_income_eur", "subsidiary_expense_eur"])
               .withColumn("difference_eur",
                           (F.col("holding_income_eur") - F.col("subsidiary_expense_eur")).cast(DEC)))
    status = (F.when(F.abs("difference_eur") <= tolerance_eur, "matched")
               .when(~F.col("has_expense"), "expense_missing")
               .when(~F.col("has_income"), "income_missing")
               .otherwise("amount_mismatch"))
    return j.withColumn("status", status).drop("has_income", "has_expense")


def unmapped_accounts(eur: DataFrame) -> DataFrame:
    """Close checklist: local accounts posting into suspense."""
    return (eur.where(~F.col("is_mapped"))
               .groupBy("entity", "local_chart", "local_account")
               .agg(F.max("local_account_name").alias("local_account_name"),
                    F.min("posting_date").alias("first_posting"),
                    F.max("posting_date").alias("last_posting"),
                    F.count("*").alias("line_count"),
                    F.sum("amount_eur").cast(DEC).alias("amount_eur")))
