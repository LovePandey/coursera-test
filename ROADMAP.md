# Roadmap

Worked top to bottom, one item per pull request. Tick the box in the same PR that does the work.

- [ ] **Wider parity test.** Extend the dbt parity check to `ic_reconciliation` and `unmapped_accounts`, with a fixture exported from kestrel-finance-dbt. Done when both match exactly.
- [ ] **One-off cleaning in PySpark.** Port the one-off adjustment from kestrel-forecasting (robust z on actual/budget, replace with budget × median ratio) to `transforms.py` as a gold table, with a test that finds the four planted one-offs.
- [ ] **Data quality summary.** A SQL file that reads the pipeline event log and summarises expectation pass/fail counts per dataset and update, plus a static test that the query references real dataset and expectation names.
- [ ] **AI/BI dashboard.** A Lakeview dashboard definition over the `finance_kpis` metric view (EBITDA vs budget by quarter, variance by entity and line), added to the bundle. Done when the bundle YAML test covers it.
