# kestrel-lakehouse

[![ci](https://github.com/LovePandey/coursera-test/actions/workflows/ci.yml/badge.svg)](https://github.com/LovePandey/coursera-test/actions/workflows/ci.yml)
![databricks](https://img.shields.io/badge/Databricks-Lakeflow%20%C2%B7%20Unity%20Catalog%20%C2%B7%20Genie-FF3621)
![spark](https://img.shields.io/badge/PySpark-4.1-E25A1C)

The Kestrel Group finance platform rebuilt on Databricks: the same 9 entities, 7 local charts of accounts and 3 ledger formats as [kestrel-finance-dbt](https://github.com/LovePandey/finance-ai-portfolio-New), as a Lakeflow pipeline with Unity Catalog governance, a metric view for governed KPIs, a Genie agent, and `ai_classify` proposing group mappings for accounts nobody has mapped yet.

Two independent implementations of the same finance rules, one in dbt SQL and one in PySpark, and a test that makes them agree to the cent on every entity, year and P&L line.

```bash
pip install -e ".[dev]"     # needs Java 17+ for local Spark
pytest -q                   # 22 tests, ~30 s
```

## What's in it

| Layer | Databricks feature | What it does here |
|---|---|---|
| Bronze | Auto Loader streaming tables | One Volume folder per source; everything lands as STRING with file name and arrival time. New columns go to `_rescued_data` and an expectation counts them, so a changed extract never kills the stream |
| Silver | Append flows | Three ledger formats fan into one append-only table, one flow each, no UNION |
| Silver | Auto CDC (SCD type 1) | DATEV re-delivers December: those 100 lines replace the earlier copies instead of doubling them |
| Silver | Materialized views + expectations | Effective-dated CoA mapping and IAS 21 FX in one step. Missing FX rate fails the update; unmapped lines warn and park in suspense 9999 |
| Silver | Private check view | Every journal must balance: aggregated to one row, `expect_or_fail` on it |
| Gold | Materialized views, liquid clustering, row filters | P&L by entity, consolidated P&L with intercompany eliminated, budget vs actual, IC reconciliation, unmapped-account audit |
| Governance | Unity Catalog | Schemas per layer, tags, gold-only grants, a row filter function so controllers see only their entities in SQL, dashboards and Genie |
| Semantics | Metric view `finance_kpis` | Revenue, operating costs, EBITDA, margin and a sign-aware favourable variance, defined once with synonyms for Genie |
| AI | `ai_classify` | Proposes a group account for each new unmapped local account from its name and booking texts, in any of five languages. Lands as `pending_review`; a controller approves |
| AI | Genie agent | Instructions, sample questions and trusted queries in [`genie/`](genie) |
| Delivery | Declarative Automation Bundle | Serverless pipeline plus a month-end job: refresh → redeploy metric view → suggest mappings, 06:30 Berlin |

## How the code is split

```
src/kestrel_lakehouse/transforms.py   every finance rule as a plain DataFrame function
src/pipeline/transformations/*.py     thin Lakeflow layer: dataset types, flows, expectations
src/sql/                              Unity Catalog setup, metric view, AI mapping
genie/                                Genie agent instructions and trusted queries
resources/ + databricks.yml           bundle: pipeline and month-end job
tests/                                local PySpark tests and static checks
```

The rules live in `transforms.py`, not in the pipeline files. The pipeline decides *how* each dataset is materialised (streaming table, Auto CDC, materialized view) and which expectations guard it; the logic itself runs in any SparkSession. That's what makes it testable without a workspace, and it's the part of a Databricks codebase that usually ends up untested.

## Tests

`tests/test_transforms.py` runs the full 30,000-line dataset through local Spark:

- `1.234,56` with `H` becomes `-1234.56`; UK 7506 maps to software on 31 December 2024 and to cloud on 1 January 2025
- the re-delivery removes exactly 100 duplicates; every journal balances; every line gets an FX rate
- the unmapped Romanian account lands in suspense with €12,400; the only IC break is Romania's missing December fee of €6,426.63
- gold ties to silver per entity and month; budget vs actual ties to the consolidated P&L
- **parity:** budget and actual per entity, year and P&L line match the dbt/Snowflake build exactly ([`tests/fixtures/dbt_bva_totals.csv`](tests/fixtures/dbt_bva_totals.csv) is exported from that repo's mart)

`tests/test_bundle.py` covers what can only run on Databricks: the bundle and job YAML parse and their references resolve, every column in the metric view exists in the gold table, every `MEASURE()` reference points at a real measure, every bronze source has a landing folder, and the AI mapping labels are real group accounts.

## Running it on Databricks

Everything fits within [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations): serverless pipeline, one 2X-Small SQL warehouse, one job.

1. Run `src/sql/00_setup_unity_catalog.sql` in the SQL editor. Create the four account groups it names, and add yourself to `finance_analysts`.
2. `python scripts/build_landing.py`, then upload: `databricks fs cp -r data/landing dbfs:/Volumes/kestrel/landing/files`
3. `databricks bundle deploy --var warehouse_id=<your warehouse id>`
4. `databricks bundle run kestrel_month_end`

After the run, the pipeline's data quality tab shows the two close findings as warning expectations: unmapped lines in `journal_eur` and the IC break in `ic_reconciliation`. `kestrel.governance.mapping_suggestions` has the model's proposal for the Romanian account.

The local tests prove the finance logic and the parity with dbt. They don't execute the Lakeflow decorators, the metric view or `ai_classify`; those run only in a workspace.

## Design decisions

| Decision | Why | Cost |
|---|---|---|
| Logic in a package, pipeline files thin | Unit-testable rules, one place to change them | Two places to look when reading the pipeline |
| Append flows + Auto CDC rather than UNION + dedup | Each source checkpoints independently; re-deliveries handled by the platform | Two silver tables instead of one (`journal_lines_all` doubles as the delivery audit trail) |
| Gold recomputes from silver instead of reading the filtered `gl_monthly` | A row filter inside the pipeline would apply to the pipeline's own identity | A few seconds of repeated aggregation |
| Unmapped warns, unbalanced fails | Missing mapping is a close task; an unbalanced journal means the data is broken | Warnings need an owner |
| AI suggests mappings, never applies them | A wrong mapping moves money between P&L lines silently | One human step per new account |
| KPI definitions in a metric view, not in Genie prompts | Genie, dashboards and SQL all get the same EBITDA | Metric views need DBR 17.2+ |

All companies, accounts and figures are synthetic.

---

Built by [Love Pandey](https://github.com/LovePandey). Part of a three-repo platform with [kestrel-finance-dbt](https://github.com/LovePandey/finance-ai-portfolio-New) (dbt + Snowflake) and [fpa-ai-toolkit](https://github.com/LovePandey/finance-ai-portfolio) (grounded LLM commentary). MIT licence.
