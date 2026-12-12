import csv
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from kestrel_lakehouse import transforms as T

FIXTURES = Path(__file__).parent / "fixtures"


# ------------------------------------------------------------------ unit: parsing and mapping

def test_datev_soll_haben_and_german_formats(spark):
    df = spark.createDataFrame(
        [("DE02", "D1", "1", "31.12.2025", "6600", "Werbekosten", "1.234,56", "S", "x", ""),
         ("DE02", "D1", "2", "31.12.2025", "3300", "VLL", "1.234,56", "H", "x", "  ")],
        "mandant string, belegfeld1 string, zeile string, belegdatum string, konto string, "
        "kontobezeichnung string, umsatz string, soll_haben string, buchungstext string, partner string",
    ).withColumn("_source_file", F.lit("f")).withColumn("_loaded_at", F.current_timestamp())
    rows = T.normalise_datev(df).orderBy("line_no").collect()
    assert [r.amount_local for r in rows] == [Decimal("1234.56"), Decimal("-1234.56")]
    assert rows[0].posting_date == date(2025, 12, 31)
    assert rows[0].partner_entity is None and rows[1].partner_entity is None


def test_mapping_follows_posting_date(spark):
    lines = spark.createDataFrame(
        [("UK01", "a", 1, date(2024, 12, 31), "7506", Decimal("100.00")),
         ("UK01", "b", 1, date(2025, 1, 1), "7506", Decimal("100.00")),
         ("RO01", "c", 1, date(2025, 11, 20), "628300", Decimal("100.00"))],
        "entity string, doc_id string, line_no int, posting_date date, local_account string, amount_local decimal(18,2)",
    )
    entities = spark.createDataFrame(
        [("UK01", "UK_NOMINAL", "GBP"), ("RO01", "OMFP", "RON")], "entity string, local_chart string, currency string")
    mapping = spark.createDataFrame(
        [("UK_NOMINAL", "7506", "7000", date(2000, 1, 1), date(2024, 12, 31)),
         ("UK_NOMINAL", "7506", "7100", date(2025, 1, 1), None)],
        "local_chart string, local_account string, group_account string, valid_from date, valid_to date")
    accounts = spark.createDataFrame(
        [(a, "PL", "x", "debit", False) for a in ("7000", "7100", "9999")],
        "group_account string, statement string, pl_line string, normal_balance string, is_intercompany boolean")
    fx = spark.createDataFrame(
        [(c, date(y, m, 1), Decimal("1"), Decimal("1")) for c in ("GBP", "RON") for y, m in ((2024, 12), (2025, 1), (2025, 11))],
        "currency string, period_month date, avg_rate decimal(18,6), closing_rate decimal(18,6)")
    out = {r.doc_id: (r.group_account, r.is_mapped)
           for r in T.map_and_translate(lines, entities, mapping, accounts, fx).collect()}
    assert out == {"a": ("7000", True), "b": ("7100", True), "c": ("9999", False)}


# ------------------------------------------------------------------ the full dataset

def test_redelivery_is_deduplicated(bronze, silver):
    datev_bronze = bronze["datev"].count()
    datev_silver = silver["lines"].where(F.col("entity").isin("DE01", "DE02", "AT01")).count()
    assert datev_bronze - datev_silver == 100
    assert silver["lines"].groupBy("entity", "doc_id", "line_no").count().where("count > 1").count() == 0


def test_every_journal_balances(silver):
    assert T.unbalanced_documents(silver["lines"]).count() == 0


def test_fx_complete(silver):
    assert silver["eur"].where("amount_eur is null").count() == 0


def test_unmapped_romanian_account_lands_in_suspense(gold):
    rows = gold["unmapped"].collect()
    assert len(rows) == 1
    r = rows[0]
    assert (r.entity, r.local_account, r.amount_eur) == ("RO01", "628300", Decimal("12400.00"))


def test_ic_break_is_romania_december_only(gold):
    breaks = gold["ic"].where("status <> 'matched'").collect()
    assert [(b.subsidiary, b.period_month, b.status, b.difference_eur) for b in breaks] == [
        ("RO01", date(2025, 12, 1), "expense_missing", Decimal("6426.63"))
    ]
    worst = gold["ic"].where("status = 'matched'").agg(F.max(F.abs("difference_eur"))).first()[0]
    assert worst <= Decimal("0.01")


def test_uk_cloud_only_from_2025(gold):
    years = {r.y for r in gold["gl"].where("entity = 'UK01' and group_account = '7100'")
                                    .select(F.year("period_month").alias("y")).distinct().collect()}
    assert years == {2025}


def test_gold_ties_to_silver_per_entity_month(silver, gold):
    s = (silver["eur"].where("statement = 'PL'").groupBy("entity", "period_month")
                      .agg(F.sum("amount_eur").alias("s")))
    g = gold["gl"].groupBy("entity", "period_month").agg(F.sum("amount_eur").alias("g"))
    diff = s.join(g, ["entity", "period_month"], "full_outer").where("coalesce(s, 0) <> coalesce(g, 0)")
    assert diff.count() == 0


def test_bva_matches_consolidated(gold):
    b = gold["bva"].groupBy("period").agg(F.sum("actual").alias("b"))
    c = gold["consolidated"].groupBy(F.col("period_month").alias("period")).agg(F.sum("pl_amount_eur").alias("c"))
    assert b.join(c, "period", "full_outer").where("abs(coalesce(b,0) - coalesce(c,0)) > 0.01").count() == 0


def test_bva_has_toolkit_shape(gold):
    assert gold["bva"].columns == ["entity", "entity_name", "account", "account_name", "pl_line", "period", "budget", "actual"]


# ------------------------------------------------------------------ parity with kestrel-finance-dbt

def _dbt_totals():
    with open(FIXTURES / "dbt_bva_totals.csv", newline="") as f:
        return {(r["entity"], int(r["year"]), r["pl_line"]): (Decimal(r["budget"]), Decimal(r["actual"]))
                for r in csv.DictReader(f)}


def test_same_answers_as_dbt_and_snowflake_version(gold):
    """Spark and dbt implement the same rules independently; every entity x year x
    P&L line must agree to the cent. The fixture is exported from the dbt mart."""
    spark_totals = {
        (r.entity, r.year, r.pl_line): (r.budget, r.actual)
        for r in gold["bva"].groupBy("entity", F.year("period").alias("year"), "pl_line")
                            .agg(F.sum("budget").alias("budget"), F.sum("actual").alias("actual")).collect()
    }
    expected = _dbt_totals()
    assert spark_totals.keys() == expected.keys()
    mismatches = {k: (spark_totals[k], v) for k, v in expected.items() if spark_totals[k] != v}
    assert not mismatches, list(mismatches.items())[:5]


def _dbt_rows(name):
    with open(FIXTURES / name, newline="") as f:
        return list(csv.DictReader(f))


def test_ic_reconciliation_matches_dbt(gold):
    """Every subsidiary x month: both sides, the difference and the status."""
    expected = {
        (r["subsidiary"], date.fromisoformat(r["period_month"])): (
            Decimal(r["holding_income_eur"]), Decimal(r["subsidiary_expense_eur"]),
            Decimal(r["difference_eur"]), r["status"])
        for r in _dbt_rows("dbt_ic_reconciliation.csv")
    }
    spark_rows = {
        (r.subsidiary, r.period_month): (r.holding_income_eur, r.subsidiary_expense_eur, r.difference_eur, r.status)
        for r in gold["ic"].collect()
    }
    assert spark_rows.keys() == expected.keys()
    mismatches = {k: (spark_rows[k], v) for k, v in expected.items() if spark_rows[k] != v}
    assert not mismatches, list(mismatches.items())[:5]


def test_unmapped_accounts_matches_dbt(gold):
    expected = [
        (r["entity"], r["local_chart"], r["local_account"], r["local_account_name"],
         date.fromisoformat(r["first_posting"]), date.fromisoformat(r["last_posting"]),
         int(r["line_count"]), Decimal(r["amount_eur"]))
        for r in _dbt_rows("dbt_unmapped_accounts.csv")
    ]
    spark_rows = sorted(
        (r.entity, r.local_chart, r.local_account, r.local_account_name,
         r.first_posting, r.last_posting, r.line_count, r.amount_eur)
        for r in gold["unmapped"].collect()
    )
    assert spark_rows == expected


@pytest.mark.parametrize("entity", ["DE01", "FR01", "RO01", "UK01", "CH01"])
def test_revenue_positive_in_natural_sign(gold, entity):
    rev = gold["bva"].where(f"entity = '{entity}' and pl_line = 'Revenue'").agg(F.sum("actual")).first()[0]
    assert rev > 0
