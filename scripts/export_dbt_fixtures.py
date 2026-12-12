"""Export the parity fixtures from a kestrel-finance-dbt build.

Run `make all` in kestrel-finance-dbt first, then point this at its DuckDB file. Needs
the duckdb package, which that repo installs.

    python scripts/export_dbt_fixtures.py ../finance-ai-portfolio-New/kestrel.duckdb
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

FIXTURES = Path(__file__).resolve().parents[1] / "tests" / "fixtures"

QUERIES = {
    "dbt_bva_totals.csv": """
        select entity, year(period) as year, pl_line, sum(budget) as budget, sum(actual) as actual
        from gold.fct_budget_vs_actual
        group by all
        order by entity, year, pl_line
    """,
    "dbt_ic_reconciliation.csv": """
        select subsidiary, period_month, holding_income_eur, subsidiary_expense_eur, difference_eur, status
        from gold.ic_reconciliation
        order by subsidiary, period_month
    """,
    "dbt_unmapped_accounts.csv": """
        select entity, local_chart, local_account, local_account_name,
               first_posting, last_posting, line_count, amount_eur
        from gold.audit_unmapped_accounts
        order by entity, local_chart, local_account
    """,
}


def export(db: Path, out: Path = FIXTURES) -> list[Path]:
    import duckdb

    con = duckdb.connect(str(db), read_only=True)
    written = []
    for name, sql in QUERIES.items():
        rel = con.sql(sql)
        path = out / name
        with open(path, "w", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(rel.columns)
            w.writerows(rel.fetchall())
        written.append(path)
    return written


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("db", type=Path, help="kestrel.duckdb built by kestrel-finance-dbt")
    for path in export(p.parse_args().db):
        print(path)
