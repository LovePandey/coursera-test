"""Static checks for the parts that only run on Databricks.

The pipeline decorators, metric view and SQL tasks can't execute outside a workspace,
so these tests catch the mistakes that would otherwise only show up at deploy time:
a YAML typo, a measure referencing a measure that doesn't exist, a metric view column
that the gold table doesn't have, or a landing folder nobody writes to.
"""

import ast
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
BVA_COLUMNS = {"entity", "entity_name", "account", "account_name", "pl_line", "period", "budget", "actual"}


def _metric_view_yaml() -> dict:
    sql = (ROOT / "src/sql/10_metric_view_finance_kpis.sql").read_text()
    body = re.search(r"\$\$(.*)\$\$", sql, re.DOTALL).group(1)
    return yaml.safe_load(body)


def test_bundle_yaml_parses_and_references_resolve():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    pipeline = yaml.safe_load((ROOT / "resources/kestrel_finance.pipeline.yml").read_text())
    job = yaml.safe_load((ROOT / "resources/kestrel_month_end.job.yml").read_text())

    assert set(bundle["variables"]) == {"catalog", "warehouse_id"}
    p = pipeline["resources"]["pipelines"]["kestrel_finance"]
    assert p["serverless"] is True and p["continuous"] is False
    assert (ROOT / "resources" / p["root_path"]).resolve() == ROOT / "src/pipeline"

    tasks = job["resources"]["jobs"]["kestrel_month_end"]["tasks"]
    keys = {t["task_key"] for t in tasks}
    for t in tasks:
        for dep in t.get("depends_on", []):
            assert dep["task_key"] in keys
        if "sql_task" in t:
            assert (ROOT / "resources" / t["sql_task"]["file"]["path"]).resolve().exists()


def test_metric_view_columns_exist_in_gold_table():
    mv = _metric_view_yaml()
    assert mv["source"] == "kestrel.gold.budget_vs_actual"
    exprs = [d["expr"] for d in mv["dimensions"]] + [m["expr"] for m in mv["measures"]]
    words = {w.lower() for e in exprs for w in re.findall(r"\b[a-z_]+\b", re.sub(r"`[^`]*`|'[^']*'", "", e))}
    sql_words = {"sum", "filter", "where", "year", "quarter", "concat", "case", "when", "then", "else",
                 "end", "abs", "measure"}
    unknown = words - sql_words - BVA_COLUMNS
    assert not unknown, unknown


def test_metric_view_measure_references_resolve():
    mv = _metric_view_yaml()
    names = {m["name"] for m in mv["measures"]}
    for m in mv["measures"]:
        for ref in re.findall(r"MEASURE\(`([^`]+)`\)", m["expr"]):
            assert ref in names, f"{m['name']} references unknown measure {ref}"
        if "format" in m:
            assert "type" in m["format"], f"{m['name']} format block needs a type"


def test_every_bronze_source_has_a_landing_folder():
    src = (ROOT / "src/pipeline/transformations/bronze.py").read_text()
    sources = ast.literal_eval(re.search(r"SOURCES = (\{.*?\n\})", src, re.DOTALL).group(1))
    landing = (ROOT / "scripts/build_landing.py").read_text()
    folders = ast.literal_eval(re.search(r"FOLDERS = (\{.*?\n\})", landing, re.DOTALL).group(1))
    assert {v[0] for v in sources.values()} == set(folders.values())


def test_ai_mapping_labels_are_real_group_accounts():
    sql = (ROOT / "src/sql/20_ai_mapping_suggestions.sql").read_text()
    labels = set(re.findall(r'"(\d{4})":', sql))
    accounts = (ROOT / "scripts/reference.py").read_text()
    for code in labels:
        assert f'"{code}": (' in accounts
    assert "4900" not in labels and "7950" not in labels and "9999" not in labels  # no IC or suspense
