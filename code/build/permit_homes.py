"""
Authors: Vendela Norman
Date: 2026-12-23

Description: One row per elevation-permit address with the ATTOM property it was matched to
    (attom_permits.py) and that property's building area, lot size, bedrooms, baths and
    construction year, for impute_elev_cost.do.
"""

import argparse
from pathlib import Path

import duckdb
import pandas as pd

LABELS = {
    "state": "State", "fips_state": "State FIPS", "fips_county": "County FIPS", "zipcode": "ZIP code",
    "street_address": "Street address",
    "attomid": "ATTOM property ID matched to the permit address (empty if unmatched)",
    "attom_match_tier": "How the permit was matched to the ATTOM property",
    "year": "Elevation event year: finaled, else last status, else issue year",
    "year_issued": "Permit issue year",
    "project_value": "Declared job value (2023 $)",
    "total_fees": "Permit fees (2023 $)",
    "funding_type": "Funding source (from permit text)",
    "retrofit": "Elevation permit on an existing structure (any permit)",
    "new_construction": "Elevated new construction (any permit)",
    "lift": "Text states a lift of the existing house (any permit)",
    "lift_no_flood": "Lift-the-house phrase, no flood / FEMA / grant wording (any permit)",
    "ancillary": "Trade or reconnect permit tied to a raise (any permit)",
    "cl_remodel": "ATTOM classifier bathroom, kitchen or multi-room remodel on some permit",
    "cl_home_addition": "ATTOM classifier HOME ADDITION on some permit",
    "cl_foundations": "ATTOM classifier FOUNDATIONS on some permit",
    "cl_demolition": "ATTOM classifier DEMOLITION on some permit",
    "n_permits": "ATTOM permits at this address",
    "completed": "Some permit at the address has a FINAL or COMPLETE row",
    "description": "Permit description",
    "area_building": "ATTOM building area (sq ft), latest tax year with a value",
    "area_lot_acres": "ATTOM lot size (acres), latest tax year with a value",
    "bedrooms": "ATTOM bedrooms, latest tax year with a value",
    "baths": "ATTOM baths, latest tax year with a value",
    "construction_year": "ATTOM construction year",
}


def main():
    p = argparse.ArgumentParser(description="Elevation-permit addresses with ATTOM house characteristics.")
    p.add_argument("--data", required=True, help="Data root (from master.do).")
    p.add_argument("--states", required=True, help="2-letter abbreviations (master.do's `states`).")
    p.add_argument("--memory", default="6GB")
    args = p.parse_args()

    states = [s.strip().lower() for s in args.states.replace(",", " ").split() if s.strip()]
    pipeline = Path(args.data) / "build" / "nfip_attom_pipeline_v2"

    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{args.memory}'")
    con.execute("SET preserve_insertion_order = false")

    frames = []
    for st in states:
        permits = pipeline / "attom_permits" / f"{st}_permits_matched.parquet"
        attom = pipeline / "geocoded" / f"{st}_attom_geocoded.parquet"
        # the ATTOM file is property x tax year: take each characteristic from the latest year that has it
        frame = con.execute(f"""
            WITH p AS (
                SELECT STATE AS state, FIPS_STATE AS fips_state, FIPS_COUNTY AS fips_county,
                       ZIPCODE AS zipcode, STREET_ADDRESS AS street_address,
                       cast(ATTOMID AS varchar) AS attomid, attom_match_tier,
                       YEAR AS year, YEAR_ISSUED AS year_issued,
                       PROJECT_VALUE AS project_value, TOTAL_FEES AS total_fees, FUNDING_TYPE AS funding_type,
                       RETROFIT AS retrofit, NEW_CONSTRUCTION AS new_construction, LIFT AS lift,
                       LIFT_NO_FLOOD AS lift_no_flood, ANCILLARY AS ancillary,
                       CL_REMODEL AS cl_remodel, CL_HOME_ADDITION AS cl_home_addition,
                       CL_FOUNDATIONS AS cl_foundations, CL_DEMOLITION AS cl_demolition,
                       N_PERMITS AS n_permits, COMPLETED AS completed, DESCRIPTION AS description
                FROM read_parquet('{permits}')
            ), a AS (
                SELECT cast(attomid AS varchar) AS attomid,
                       arg_max(area_building, year) FILTER (WHERE area_building > 0) AS area_building,
                       arg_max(area_lot_acres, year) FILTER (WHERE area_lot_acres > 0) AS area_lot_acres,
                       arg_max(bedrooms, year) FILTER (WHERE bedrooms > 0) AS bedrooms,
                       arg_max(baths, year) FILTER (WHERE baths > 0) AS baths,
                       max(construction_year) AS construction_year
                FROM read_parquet('{attom}')
                WHERE cast(attomid AS varchar) IN (SELECT attomid FROM p WHERE attomid IS NOT NULL)
                GROUP BY 1
            )
            SELECT p.*, a.area_building, a.area_lot_acres, a.bedrooms, a.baths, a.construction_year
            FROM p LEFT JOIN a USING (attomid)
            ORDER BY state, fips_county, street_address
        """).df()
        print(f"{st.upper()}: {len(frame):,} permit addresses, {frame.attomid.notna().sum():,} matched to ATTOM, "
              f"{frame.area_building.notna().sum():,} with building area", flush=True)
        frames.append(frame)
    con.close()

    out = pd.concat(frames, ignore_index=True)
    text = [c for c in out.columns if not pd.api.types.is_numeric_dtype(out[c])]
    for c in text:
        out[c] = out[c].astype(object).where(out[c].notna(), "")
    out.to_stata(Path(args.data) / "build" / "permit_homes.dta", write_index=False, version=118,
                 convert_strl=["description"], variable_labels=LABELS)


if __name__ == "__main__":
    main()
