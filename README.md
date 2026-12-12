# kestrel-lakehouse

[![ci](https://github.com/LovePandey/coursera-test/actions/workflows/ci.yml/badge.svg)](https://github.com/LovePandey/coursera-test/actions/workflows/ci.yml)

The Kestrel group finance platform on Databricks: the same 9 entities, 7 local charts and 3 ledger formats as [kestrel-finance-dbt](https://github.com/LovePandey/finance-ai-portfolio-New), built as a Lakeflow pipeline with Unity Catalog, a metric view, a Genie agent and an `ai_classify` step for new account mappings.

The finance rules are plain PySpark functions in `src/kestrel_lakehouse/transforms.py`. The pipeline files only wrap them, so the rules run under pytest in a local SparkSession. Three tests compare the Spark output with the dbt build: budget and actual for every entity, year and P&L line (217 rows), the IC reconciliation for every subsidiary and month (288 rows), and the unmapped accounts list. All three match to the cent.

```bash
pip install -e ".[dev]"    # needs Java 17+
pytest -q                  # 24 tests, about 30 seconds
```

## Pipeline

Bronze is Auto Loader, one Volume folder per source, everything as STRING with file name and arrival time. Unexpected columns go to `_rescued_data` and an expectation counts them, so a changed extract doesn't stop the stream.

In silver, the three formats append into `journal_lines_all` through one append flow each. Auto CDC (SCD type 1, sequenced by load time) keeps the latest delivery per line, which is how the DATEV December re-delivery replaces its 100 lines instead of doubling them. `journal_eur` applies the effective-dated mapping and IAS 21 FX. It fails the update if an FX rate is missing, and warns when a line lands in suspense. A private check view aggregates unbalanced documents to one row and fails the update if there are any.

Gold has P&L by entity, the consolidated P&L, budget vs actual, IC reconciliation and unmapped accounts, with liquid clustering and an entity row filter on the fact tables. Gold tables recompute from silver rather than reading `gl_monthly`, because reading a row-filtered table inside the pipeline would apply the filter to the pipeline's own identity.

## Around the pipeline

`src/sql/00_setup_unity_catalog.sql` creates the catalog, schemas, landing volume, tags, grants and the row filter function. Controllers see their own entities in SQL, dashboards and Genie; group roles see everything.

`src/sql/10_metric_view_finance_kpis.sql` defines revenue, operating costs, EBITDA, margin and favourable variance once, with synonyms for Genie. Favourable variance is positive when revenue beats budget or costs come in under it.

`src/sql/20_ai_mapping_suggestions.sql` runs `ai_classify` on each unmapped account's name and booking texts, with the group account codes as labels. Suggestions are stored as `pending_review`; a controller approves them before anything changes.

`genie/` has the agent instructions, sample questions and trusted queries. `databricks.yml` and `resources/` define a serverless pipeline and a month-end job: refresh, redeploy the metric view, suggest mappings, daily at 06:30 Berlin time.

## Running on Databricks

Everything fits in [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

1. Run `src/sql/00_setup_unity_catalog.sql`, create the four groups it names and add yourself to `finance_analysts`.
2. `python scripts/build_landing.py`, then `databricks fs cp -r data/landing dbfs:/Volumes/kestrel/landing/files`
3. `databricks bundle deploy --var warehouse_id=<warehouse id>`
4. `databricks bundle run kestrel_month_end`

After a run, the pipeline's data quality tab shows the two close findings as warnings, and `kestrel.governance.mapping_suggestions` holds the proposal for the Romanian account.

## Tests

`tests/test_transforms.py` runs the full dataset through local Spark: German number and date parsing, effective-dated mapping, exactly 100 duplicates removed, every journal balanced, the €12,400 in suspense, the single IC break (RO01, December, €6,426.63), gold tying to silver, and the parity checks against dbt. The three `tests/fixtures/dbt_*.csv` files are exported from a kestrel-finance-dbt build with `python scripts/export_dbt_fixtures.py <path to kestrel.duckdb>`.

`tests/test_bundle.py` covers what only runs in a workspace: the bundle and job YAML, every column and `MEASURE()` reference in the metric view, a landing folder for every bronze source, and AI mapping labels that are real group accounts. The pipeline decorators, metric view and `ai_classify` themselves are not executed locally.

Synthetic data. MIT licence.
