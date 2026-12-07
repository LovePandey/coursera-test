-- Governed finance KPIs as a Unity Catalog metric view over gold.budget_vs_actual.
-- One definition of revenue, EBITDA and variance for Genie, AI/BI dashboards and SQL.
-- Deployed by the kestrel_month_end job after each pipeline run.
--
-- Favourable variance is sign-aware: revenue above budget is good, cost above budget is bad.
-- Query: SELECT `Month`, MEASURE(`EBITDA`), MEASURE(`EBITDA vs budget`)
--        FROM kestrel.gold.finance_kpis GROUP BY ALL ORDER BY 1;

CREATE OR REPLACE VIEW kestrel.gold.finance_kpis
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: kestrel.gold.budget_vs_actual
comment: "Kestrel Group management P&L KPIs, EUR. Intercompany eliminated; unmapped spend shows as Suspense."
dimensions:
  - name: Month
    expr: period
    synonyms: ["period", "posting month"]
  - name: Year
    expr: YEAR(period)
    synonyms: ["fiscal year", "FY"]
  - name: Quarter
    expr: "CONCAT(YEAR(period), '-Q', QUARTER(period))"
  - name: Entity
    expr: entity_name
    synonyms: ["company", "legal entity", "subsidiary"]
  - name: Entity code
    expr: entity
  - name: Line
    expr: pl_line
    synonyms: ["P&L line", "cost category"]
  - name: Account
    expr: "CONCAT(account, ' ', account_name)"
    synonyms: ["group account", "GL account"]
measures:
  - name: Actual
    expr: SUM(actual)
    synonyms: ["actuals"]
    format: {type: currency, currency_code: EUR}
  - name: Budget
    expr: SUM(budget)
    synonyms: ["plan"]
    format: {type: currency, currency_code: EUR}
  - name: Revenue
    expr: SUM(actual) FILTER (WHERE pl_line = 'Revenue')
    synonyms: ["sales", "turnover"]
    format: {type: currency, currency_code: EUR}
  - name: Budget revenue
    expr: SUM(budget) FILTER (WHERE pl_line = 'Revenue')
    format: {type: currency, currency_code: EUR}
  - name: Operating costs
    expr: SUM(actual) FILTER (WHERE pl_line <> 'Revenue')
    synonyms: ["opex", "costs"]
    format: {type: currency, currency_code: EUR}
  - name: Budget operating costs
    expr: SUM(budget) FILTER (WHERE pl_line <> 'Revenue')
    format: {type: currency, currency_code: EUR}
  - name: EBITDA
    expr: "MEASURE(`Revenue`) - MEASURE(`Operating costs`)"
    format: {type: currency, currency_code: EUR}
  - name: Budget EBITDA
    expr: "MEASURE(`Budget revenue`) - MEASURE(`Budget operating costs`)"
    format: {type: currency, currency_code: EUR}
  - name: EBITDA vs budget
    expr: "MEASURE(`EBITDA`) - MEASURE(`Budget EBITDA`)"
    comment: "Positive is favourable"
    format: {type: currency, currency_code: EUR}
  - name: EBITDA margin
    expr: "MEASURE(`EBITDA`) / MEASURE(`Revenue`)"
    format: {type: percentage, decimal_places: {type: exact, places: 1}}
  - name: Favourable variance
    expr: SUM(CASE WHEN pl_line = 'Revenue' THEN actual - budget ELSE budget - actual END)
    comment: "Sign-aware: positive means better than budget for both revenue and cost lines"
    synonyms: ["variance", "budget variance"]
    format: {type: currency, currency_code: EUR}
  - name: Variance pct
    expr: "MEASURE(`Favourable variance`) / ABS(MEASURE(`Budget`))"
    format: {type: percentage, decimal_places: {type: exact, places: 1}}
  - name: Suspense spend
    expr: SUM(actual) FILTER (WHERE pl_line = 'Suspense')
    comment: "Spend on local accounts with no group mapping. Should be zero at close."
    format: {type: currency, currency_code: EUR}
$$;
