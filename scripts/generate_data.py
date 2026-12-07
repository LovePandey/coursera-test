"""Generate synthetic ledger extracts for the Kestrel Group, the way they'd really arrive.

Three source formats, because no group ever has one:
  datev         DE01, DE02, AT01  semicolon CSV, decimal comma, dd.mm.yyyy, S/H flag
  debit_credit  FR01, ES01, RO01  separate debit and credit columns, ISO dates
  signed        UK01, NL01, CH01  one signed amount (debit +), different column names

Plus a planning-tool budget export (EUR, group accounts), monthly FX rates, and the
dbt seeds (entities, group CoA, effective-dated mapping). Every journal is a balanced
double entry. Deterministic for a given seed.

Usage: python scripts/generate_data.py [--out data/raw] [--seeds kestrel_finance/seeds]
"""

from __future__ import annotations

import argparse
import csv
import math
from datetime import date
from pathlib import Path

import numpy as np
from reference import (
    ANOMALIES,
    CHARTS,
    ENTITIES,
    ENTITY_SCALE,
    FX_DRIFT,
    FX_START,
    GROUP_ACCOUNTS,
    HOLDING,
    MAPPING_CHANGES,
    MISSING_IC_BOOKING,
    UNMAPPED_ACCOUNT,
)

MONTHS = [(y, m) for y in (2023, 2024, 2025) for m in range(1, 13)]
PL_ACCOUNTS = [a for a, v in GROUP_ACCOUNTS.items() if v[2] == "PL" and v[3] > 0]
IC_FEE_EUR = 18_000  # per subsidiary per month, scaled by entity size
CASH_SETTLED = {"6000", "6100"}  # payroll goes straight to bank


def fx_rates() -> dict[tuple[str, str], tuple[float, float]]:
    out = {}
    for ccy, start in FX_START.items():
        for i, (y, m) in enumerate(MONTHS):
            wobble = 0.006 * math.sin(i / 2.3) * start
            avg = start + FX_DRIFT[ccy] * i * start + wobble
            close = avg * (1 + 0.004 * math.cos(i / 1.7))
            out[(ccy, f"{y}-{m:02d}")] = (round(avg, 4), round(close, 4))
    return out


def plan_amount(entity: str, account: str, i: int, month: int) -> float:
    _, pl_line, _, base = GROUP_ACCOUNTS[account]
    is_rev = pl_line == "Revenue"
    growth = (1.018 if is_rev else 1.009) ** i
    season = 1 + (0.08 if is_rev else 0.03) * math.sin(2 * math.pi * (month - 3) / 12)
    if pl_line == "Marketing" and month in (3, 9):
        season += 0.35
    return base * ENTITY_SCALE[entity] * growth * season


def split(total: float, k: int, rng: np.random.Generator) -> list[float]:
    w = rng.dirichlet(np.ones(k) * 3)
    parts = [round(total * x, 2) for x in w]
    parts[-1] = round(total - sum(parts[:-1]), 2)
    return parts


def local_accounts(chart: str, group: str, period: str) -> list[tuple[str, str]]:
    """Local accounts the ledger posts to for spend that belongs to this group account.

    The ledger doesn't know about group policy: UK cloud spend always sits on 7506.
    Only the mapping decides whether that counts as software (pre-2025) or cloud.
    """
    return list(CHARTS[chart].get(group, []))


def generate(seed: int = 11):
    rng = np.random.default_rng(seed)
    fx = fx_rates()
    ent = {e[0]: e for e in ENTITIES}
    lines: list[dict] = []
    budget: list[dict] = []
    doc_seq = {e: 0 for e in ent}

    def post(entity, period, day, entries, text, partner=""):
        """entries: list of (local_account, local_name, signed_local_amount) summing to zero."""
        doc_seq[entity] += 1
        y, m = map(int, period.split("-"))
        doc_id = f"{entity}-{y}{m:02d}-{doc_seq[entity]:05d}"
        for n, (acct, name, amt) in enumerate(entries, start=1):
            lines.append(dict(entity=entity, doc_id=doc_id, line_no=n, posting_date=date(y, m, day),
                              account=acct, account_name=name, amount=amt, text=text, partner=partner))
        return doc_id

    anomalies = {(e, a, p): mult for e, a, p, mult, _ in ANOMALIES}

    for i, (y, m) in enumerate(MONTHS):
        period = f"{y}-{m:02d}"
        for code, _, _, ccy, chart, _ in ENTITIES:
            rate = 1.0 if ccy == "EUR" else fx[(ccy, period)][0]
            c = CHARTS[chart]

            for acct in PL_ACCOUNTS:
                pl_line = GROUP_ACCOUNTS[acct][1]
                plan = plan_amount(code, acct, i, m)

                # budget is set in the group CoA; before the 2025 policy change UK cloud was budgeted as software
                b_acct = acct
                if code == "UK01" and acct == "7100" and period < "2025-01":
                    b_acct = "7000"
                budget.append(dict(entity=code, period=period, group_account=b_acct, amount_eur=round(plan, 2)))

                drift = rng.normal(0, 0.035)
                if pl_line == "Revenue" and period >= "2025-07":
                    drift -= 0.04
                if pl_line == "Personnel" and y == 2025:
                    drift += 0.03
                actual_eur = plan * (1 + drift)
                mult = anomalies.get((code, acct, period))
                if isinstance(mult, float):
                    actual_eur *= mult
                actual_local = actual_eur * rate

                targets = local_accounts(chart, acct, period)
                k = int(rng.integers(2, 6))
                for j, amt in enumerate(split(actual_local, k, rng)):
                    la, ln = targets[j % len(targets)]
                    day = int(rng.integers(1, 29))
                    if pl_line == "Revenue":
                        ra, rn = c["1400"][0]
                        post(code, period, day, [(la, ln, -amt), (ra, rn, amt)], f"{ln} {period}")
                    else:
                        ca, cn = c["1800" if acct in CASH_SETTLED else "3300"][0]
                        post(code, period, day, [(la, ln, amt), (ca, cn, -amt)], f"{ln} {period}")

                if mult == "duplicate":
                    la, ln = targets[0]
                    ca, cn = c["3300"][0]
                    dup = round(actual_local / k, 2)
                    for _ in range(2):  # same invoice, keyed twice
                        post(code, period, 15, [(la, ln, dup), (ca, cn, -dup)], f"{ln} Kampagne Q4 RE-88231")

            # management fee from the holding to every subsidiary
            if code != HOLDING:
                fee_eur = round(IC_FEE_EUR * ENTITY_SCALE[code] * (1.01 ** (i // 12)), 2)
                budget.append(dict(entity=code, period=period, group_account="7950", amount_eur=fee_eur))
                budget.append(dict(entity=HOLDING, period=period, group_account="4900", amount_eur=fee_eur))
                h = CHARTS[ent[HOLDING][4]]
                post(HOLDING, period, 28, [(h["4900"][0][0], h["4900"][0][1], -fee_eur),
                                           (h["1400"][0][0], h["1400"][0][1], fee_eur)],
                     f"Konzernumlage {code} {period}", partner=code)
                if (code, period) != MISSING_IC_BOOKING:
                    fee_local = round(fee_eur * rate, 2)
                    post(code, period, 28, [(c["7950"][0][0], c["7950"][0][1], fee_local),
                                            (c["3300"][0][0], c["3300"][0][1], -fee_local)],
                         f"Management fee {HOLDING} {period}", partner=HOLDING)

            # new local account nobody mapped
            u_ent, _, u_acct, u_name, u_from = UNMAPPED_ACCOUNT
            if code == u_ent and period >= u_from:
                amt = round(6_200 * rate, 2)
                cr = c["3300"][0]
                post(code, period, 20, [(u_acct, u_name, amt), (cr[0], cr[1], -amt)], f"{u_name} {period}")

    return lines, budget, fx


def write_extracts(lines, budget, fx, out: Path):
    out.mkdir(parents=True, exist_ok=True)
    fmt = {e[0]: e[5] for e in ENTITIES}
    ccy = {e[0]: e[3] for e in ENTITIES}

    def de_num(x: float) -> str:
        return f"{abs(x):.2f}".replace(".", ",")

    datev = [ln for ln in lines if fmt[ln["entity"]] == "datev"]
    header = ["mandant", "belegfeld1", "zeile", "belegdatum", "konto", "kontobezeichnung",
              "umsatz", "soll_haben", "buchungstext", "partner"]

    def datev_row(ln):
        return [ln["entity"], ln["doc_id"], ln["line_no"], ln["posting_date"].strftime("%d.%m.%Y"),
                ln["account"], ln["account_name"], de_num(ln["amount"]),
                "S" if ln["amount"] >= 0 else "H", ln["text"], ln["partner"]]

    with open(out / "datev_journal_2026-01-05.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(header)
        w.writerows(datev_row(ln) for ln in datev)

    # DATEV re-delivers December for DE02 after a correction: same rows again, loaded later
    redelivery = [ln for ln in datev if ln["entity"] == "DE02" and ln["posting_date"] >= date(2025, 12, 1)]
    with open(out / "datev_journal_2026-01-12_redelivery.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(header)
        w.writerows(datev_row(ln) for ln in redelivery)

    with open(out / "dc_journal.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["entity", "doc_id", "line_no", "posting_date", "account", "account_name",
                    "debit", "credit", "description", "partner_entity", "currency"])
        for ln in lines:
            if fmt[ln["entity"]] != "debit_credit":
                continue
            a = ln["amount"]
            w.writerow([ln["entity"], ln["doc_id"], ln["line_no"], ln["posting_date"].isoformat(),
                        ln["account"], ln["account_name"], f"{a:.2f}" if a >= 0 else "0.00",
                        f"{-a:.2f}" if a < 0 else "0.00", ln["text"], ln["partner"], ccy[ln["entity"]]])

    with open(out / "signed_journal.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["company", "journal_id", "line", "date", "gl_account", "gl_name",
                    "amount", "narrative", "ic_partner", "ccy"])
        for ln in lines:
            if fmt[ln["entity"]] != "signed":
                continue
            w.writerow([ln["entity"], ln["doc_id"], ln["line_no"], ln["posting_date"].isoformat(),
                        ln["account"], ln["account_name"], f"{ln['amount']:.2f}", ln["text"],
                        ln["partner"], ccy[ln["entity"]]])

    with open(out / "budget.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["entity", "period", "group_account", "amount_eur"])
        w.writeheader()
        w.writerows(budget)

    with open(out / "fx_rates.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["currency", "period", "avg_rate", "closing_rate"])
        for (c, p), (avg, close) in sorted(fx.items()):
            w.writerow([c, p, avg, close])


def write_seeds(seeds: Path):
    seeds.mkdir(parents=True, exist_ok=True)
    with open(seeds / "entities.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["entity", "entity_name", "country", "currency", "local_chart", "source_format", "is_holding"])
        for e in ENTITIES:
            w.writerow([*e, e[0] == HOLDING])

    with open(seeds / "group_accounts.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["group_account", "group_account_name", "pl_line", "statement", "normal_balance",
                    "is_intercompany"])
        credit_normal = {"4000", "4100", "4900", "3300"}
        for a, (name, pl_line, stmt, _) in GROUP_ACCOUNTS.items():
            w.writerow([a, name, pl_line, stmt, "credit" if a in credit_normal else "debit",
                        pl_line == "Intercompany"])

    changes = {(c, la): (old, new, d) for c, la, old, new, d in MAPPING_CHANGES}
    with open(seeds / "coa_mapping.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["local_chart", "local_account", "local_account_name", "group_account", "valid_from", "valid_to"])
        for chart, groups in CHARTS.items():
            for group, accts in groups.items():
                for la, ln in accts:
                    if (chart, la) in changes:
                        old, new, d = changes[(chart, la)]
                        prev_end = (np.datetime64(d) - np.timedelta64(1, "D")).astype(str)
                        w.writerow([chart, la, ln, old, "2000-01-01", prev_end])
                        w.writerow([chart, la, ln, new, d, ""])
                    else:
                        w.writerow([chart, la, ln, group, "2000-01-01", ""])


if __name__ == "__main__":
    here = Path(__file__).resolve().parent
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(here.parent / "data" / "raw"))
    ap.add_argument("--seeds", default=str(here.parent / "kestrel_finance" / "seeds"))
    args = ap.parse_args()
    lines, budget, fx = generate()
    write_extracts(lines, budget, fx, Path(args.out))
    write_seeds(Path(args.seeds))
    print(f"{len(lines):,} journal lines, {len(budget):,} budget rows, {len(fx):,} FX rates -> {args.out}")
