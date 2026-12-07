"""Local SparkSession plus the full Kestrel dataset, read the way the pipeline reads it.

Bronze is read as all-string CSV with _source_file and _loaded_at, matching what Auto
Loader produces on Databricks (`_metadata.file_path`, `_metadata.file_modification_time`).
Load time comes from the date in the file name so runs are reproducible.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from build_landing import build  # noqa: E402

from kestrel_lakehouse import transforms as T  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("kestrel-tests")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def landing(tmp_path_factory):
    root = tmp_path_factory.mktemp("kestrel")
    (root / "scripts").mkdir()
    return build(root)


def read_bronze(spark, folder: Path, sep: str = ","):
    df = (spark.read.option("header", True).option("sep", sep).option("encoding", "UTF-8")
          .csv(str(folder / "*.csv")))
    name = F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+)$", 1)
    stamp = F.regexp_extract(name, r"(\d{4}-\d{2}-\d{2})", 1)
    return (df.withColumn("_source_file", name)
              .withColumn("_loaded_at", F.to_timestamp(
                  F.concat(F.when(stamp == "", "2026-01-05").otherwise(stamp), F.lit(" 06:00:00")))))


@pytest.fixture(scope="session")
def bronze(spark, landing):
    return {
        "datev": read_bronze(spark, landing / "datev", sep=";"),
        "dc": read_bronze(spark, landing / "debit_credit"),
        "signed": read_bronze(spark, landing / "signed"),
        "budget": read_bronze(spark, landing / "budget"),
        "fx": read_bronze(spark, landing / "fx"),
    }


@pytest.fixture(scope="session")
def reference(spark, landing):
    ref = landing / "reference"
    read = lambda n: spark.read.option("header", True).csv(str(ref / f"{n}.csv"))  # noqa: E731
    return {
        "entities": read("entities"),
        "accounts": read("group_accounts").withColumn("is_intercompany", F.col("is_intercompany") == "True"),
        "mapping": read("coa_mapping")
            .withColumn("valid_from", F.to_date("valid_from"))
            .withColumn("valid_to", F.to_date("valid_to")),
    }


@pytest.fixture(scope="session")
def silver(bronze, reference):
    unioned = (T.normalise_datev(bronze["datev"])
               .unionByName(T.normalise_debit_credit(bronze["dc"]))
               .unionByName(T.normalise_signed(bronze["signed"])))
    lines = T.latest_per_line(unioned).cache()
    fx = T.parse_fx(bronze["fx"]).cache()
    eur = T.map_and_translate(lines, reference["entities"], reference["mapping"], reference["accounts"], fx).cache()
    return {"unioned": unioned, "lines": lines, "fx": fx, "eur": eur, "budget": T.parse_budget(bronze["budget"])}


@pytest.fixture(scope="session")
def gold(silver, reference):
    gl = T.gl_monthly(silver["eur"]).cache()
    return {
        "gl": gl,
        "consolidated": T.pnl_consolidated(gl, reference["accounts"]),
        "bva": T.budget_vs_actual(gl, silver["budget"], reference["entities"], reference["accounts"]).cache(),
        "ic": T.ic_reconciliation(silver["eur"]),
        "unmapped": T.unmapped_accounts(silver["eur"]),
    }
