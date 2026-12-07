"""Pipeline settings, from the `configuration` block in resources/kestrel_finance.pipeline.yml."""

from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()

CATALOG = spark.conf.get("kestrel.catalog", "kestrel")
LANDING = spark.conf.get("kestrel.landing_path", f"/Volumes/{CATALOG}/landing/files")
IC_TOLERANCE_EUR = float(spark.conf.get("kestrel.ic_tolerance_eur", "1.00"))
ROW_FILTER = f"ROW FILTER {CATALOG}.governance.entity_filter ON (entity)"


def t(layer: str, name: str) -> str:
    """Fully-qualified dataset name: the pipeline publishes into bronze, silver and gold schemas."""
    return f"{CATALOG}.{layer}.{name}"
