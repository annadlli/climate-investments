"""
Authors: Anna Li
Date: 2026-11-09

Per-property policy span and typical building coverage from the NFIP policy panel, the sidecar
nfip_attom.py reads beside clean/nfip_policies_property.dta to rank homes inside a match cell.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data", required=True, help="Dropbox data root")
    p.add_argument("--out", default=None, help="default {data}/clean/nfip_policy_years.parquet")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    data = Path(args.data)
    out = Path(args.out) if args.out else data / "clean" / "nfip_policy_years.parquet"

    # 11-09: the panel is read in chunks on four columns; coverage is in 2023 $ already
    columns = ["state", "property_id_state", "policy_year", "coverage_building"]
    reader = pd.read_stata(data / "clean" / "nfip_policies_panel.dta", convert_categoricals=False,
                           columns=columns, chunksize=5_000_000)
    parts = []
    for chunk in reader:
        chunk["state"] = chunk["state"].astype("category")
        chunk["property_id_state"] = pd.to_numeric(chunk["property_id_state"], downcast="integer")
        chunk["policy_year"] = pd.to_numeric(chunk["policy_year"], downcast="integer")
        chunk["coverage_building"] = chunk["coverage_building"].astype("float32")
        parts.append(chunk)
        print(f"read {sum(len(p) for p in parts):,} property-years", flush=True)
    panel = pd.concat(parts, ignore_index=True)
    del parts

    # one row per property: first and last policy year, number of years, median building coverage
    # over the property's policy years (coverage is sticky within a property, so the median stands
    # in for the value in any one year)
    panel["coverage_building"] = panel["coverage_building"].where(panel["coverage_building"] > 0)
    keys = ["state", "property_id_state"]
    span = panel.groupby(keys, observed=True).agg(
        policy_year_first=("policy_year", "min"), policy_year_last=("policy_year", "max"),
        n_policy_years=("policy_year", "size"), coverage_building_med=("coverage_building", "median"))
    span = span.reset_index()
    span["state"] = span["state"].astype(str)
    span["property_id_state"] = span["property_id_state"].astype("float64")
    for c in ["policy_year_first", "policy_year_last", "n_policy_years"]:
        span[c] = span[c].astype("int32")
    span["coverage_building_med"] = span["coverage_building_med"].astype("float64")

    print(f"{len(span):,} properties; coverage known for {span['coverage_building_med'].notna().mean():.1%}")
    print(span.groupby("state")["coverage_building_med"].median().round(0).to_dict())
    span.to_parquet(out, index=False)
    print(f"Saved: {out}")


if __name__ == "__main__":
    main()
