-- Trusted queries for the Genie agent (Genie > Instructions > SQL queries).
-- Genie reuses these verbatim when a question matches, so the numbers stay consistent.

-- EBITDA vs budget by quarter
SELECT `Quarter`,
       MEASURE(`EBITDA`)           AS ebitda,
       MEASURE(`Budget EBITDA`)    AS budget_ebitda,
       MEASURE(`EBITDA vs budget`) AS vs_budget,
       MEASURE(`EBITDA margin`)    AS margin
FROM kestrel.gold.finance_kpis
WHERE `Year` = :year
GROUP BY ALL
ORDER BY `Quarter`;

-- Biggest adverse variances in the latest closed month, by entity and line
SELECT `Entity`, `Line`, MEASURE(`Favourable variance`) AS favourable_variance
FROM kestrel.gold.finance_kpis
WHERE `Month` = (SELECT MAX(period) FROM kestrel.gold.budget_vs_actual WHERE actual <> 0)
GROUP BY ALL
HAVING MEASURE(`Favourable variance`) < 0
ORDER BY favourable_variance
LIMIT 10;

-- Intercompany breaks
SELECT subsidiary, period_month, holding_income_eur, subsidiary_expense_eur, difference_eur, status
FROM kestrel.gold.ic_reconciliation
WHERE status <> 'matched'
ORDER BY period_month DESC;

-- Suspense: what is unmapped and how much
SELECT entity, local_chart, local_account, local_account_name, first_posting, line_count, amount_eur
FROM kestrel.gold.unmapped_accounts
ORDER BY amount_eur DESC;
