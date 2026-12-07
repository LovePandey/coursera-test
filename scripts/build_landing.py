"""Write the synthetic Kestrel extracts into the folder layout the pipeline expects.

One folder per source, because Auto Loader watches a folder per bronze table:

  data/landing/datev/          DATEV exports (two files: main + December re-delivery)
  data/landing/debit_credit/   FR, ES, RO
  data/landing/signed/         UK, NL, CH
  data/landing/budget/         planning tool
  data/landing/fx/             treasury rates
  data/landing/reference/      entities, group accounts, CoA mapping

Same generator and seed as kestrel-finance-dbt, so both platforms see identical ledgers.
Upload with:  databricks fs cp -r data/landing dbfs:/Volumes/kestrel/landing/files --overwrite
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from generate_data import generate, write_extracts, write_seeds  # noqa: E402

FOLDERS = {
    "datev_journal": "datev",
    "dc_journal": "debit_credit",
    "signed_journal": "signed",
    "budget": "budget",
    "fx_rates": "fx",
}


def build(root: Path) -> Path:
    landing = root / "data" / "landing"
    tmp = root / "data" / "_flat"
    shutil.rmtree(landing, ignore_errors=True)
    shutil.rmtree(tmp, ignore_errors=True)

    lines, budget, fx = generate()
    write_extracts(lines, budget, fx, tmp)
    write_seeds(landing / "reference")
    for f in sorted(tmp.glob("*.csv")):
        prefix = next(p for p in FOLDERS if f.name.startswith(p))
        dest = landing / FOLDERS[prefix]
        dest.mkdir(parents=True, exist_ok=True)
        shutil.move(str(f), dest / f.name)
    tmp.rmdir()
    return landing


if __name__ == "__main__":
    out = build(Path(__file__).resolve().parent.parent)
    for d in sorted(out.iterdir()):
        print(f"{d.relative_to(out.parent.parent)}/  " + ", ".join(p.name for p in sorted(d.iterdir())))
