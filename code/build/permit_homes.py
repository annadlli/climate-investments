"""
Authors: Vendela Norman
Date: 2026-12-23

Description: One row per elevation-permit address with the ATTOM property it was matched to
    (attom_permits.py) and that property's building area, lot size, bedrooms, baths and
    construction year, for impute_elev_cost.do. The foundation type is not in the geocoded panel
    and is read from the raw ATTOM property file, which therefore has to be on the machine.
"""

import argparse
from pathlib import Path

import duckdb
import pandas as pd

LABELS = {
    "state": "State", "fips_state": "State FIPS", "county": "County name", "fips_county": "County FIPS",
    "zipcode": "ZIP code", "locality": "Site address city", "street_address": "Street address",
    "attomid": "ATTOM property ID matched to the permit address (empty if unmatched)",
    "attom_match_tier": "How the permit was matched to the ATTOM property",
    "year": "Elevation event year: finaled, else last status, else issue year",
    "year_issued": "Permit issue year",
    "elev_cost": "Contractor's job value estimate, largest over the address's permits (2023 $)",
    "elev_cost_lift": "Contractor's job value estimate on the lift permit itself (2023 $)",
    "total_fees": "Permit fees (2023 $)",
    "funding_type": "Funding source (from permit text)",
    "retrofit": "Elevation permit on an existing structure (any permit)",
    "new_construction": "Elevated new construction (any permit)",
    "elevation": "Text states a lift of the existing house (any permit)",
    "lift_no_flood": "Lift-the-house phrase, no flood / FEMA / grant wording (any permit)",
    "ancillary": "Trade or reconnect permit tied to a raise (any permit)",
    "cl_residential": "ATTOM classifier RESIDENTIAL on some permit",
    "cl_commercial": "ATTOM classifier COMMERCIAL or COMMERCIAL RENOVATION on some permit",
    "cl_mobile_home": "ATTOM classifier MOBILE HOMES on some permit",
    "cl_new_construction": "ATTOM classifier NEW CONSTRUCTION incl. BETA on some permit",
    "cl_remodel": "ATTOM classifier bathroom, kitchen or multi-room remodel on some permit",
    "cl_home_addition": "ATTOM classifier HOME ADDITION on some permit",
    "cl_foundations": "ATTOM classifier FOUNDATIONS on some permit",
    "cl_demolition": "ATTOM classifier DEMOLITION on some permit",
    "n_permits": "ATTOM permits at this address",
    "completed": "Some permit at the address has a FINAL or COMPLETE row",
    "status": "Permit status (snapshot on the permit record)",
    "permit_subtype": "Permit type - subtype",
    "description": "Permit description",
    "area_building": "ATTOM building area (sq ft), latest tax year with a value",
    "area_lot_acres": "ATTOM lot size (acres), latest tax year with a value",
    "bedrooms": "ATTOM bedrooms, latest tax year with a value",
    "baths": "ATTOM baths, latest tax year with a value",
    "construction_year": "ATTOM construction year",
    "foundation": "ATTOM foundation type, earliest tax year with a code",
}

# ATTOM's foundation codes (catalog of elements, tax assessor codes); 0 and 999 are unknown
FOUNDATION = {
    1: "No foundation", 100: "Slab", 101: "Concrete beam and slab", 105: "Concrete", 110: "Mud sill", 115: "Earth",
    120: "Crossed walls", 200: "Footing", 201: "Footing, continuous", 202: "Footing, spread", 300: "Pile",
    301: "Pile, concrete", 302: "Pile, wood", 400: "Pier or post and beam", 401: "Pier or post, wood",
    403: "Open piers", 404: "Closed piers", 501: "Raised", 510: "Stem wall or crawlspace", 920: "Wood",
    921: "Stone", 922: "Masonry", 923: "Block", 924: "Brick", 930: "Retaining wall",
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
        raw = Path(args.data) / "raw" / "attom" / f"attom_{st}.parquet"
        # the ATTOM file is property x tax year: take each characteristic from the latest year that has it
        frame = con.execute(f"""
            WITH p AS (
                -- ATTOM leaves the county code blank on some permits: the state code is filled from the state's other permits
                SELECT STATE AS state,
                       coalesce(nullif(trim(FIPS_STATE), ''),
                                max(nullif(trim(FIPS_STATE), '')) OVER (PARTITION BY STATE)) AS fips_state,
                       COUNTY AS county, FIPS_COUNTY AS fips_county,
                       ZIPCODE AS zipcode, LOCALITY AS locality, STREET_ADDRESS AS street_address,
                       cast(ATTOMID AS varchar) AS attomid, attom_match_tier,
                       YEAR AS year, YEAR_ISSUED AS year_issued,
                       PROJECT_VALUE AS elev_cost, TOTAL_FEES AS total_fees, FUNDING_TYPE AS funding_type,
                       RETROFIT AS retrofit, NEW_CONSTRUCTION AS new_construction, LIFT AS elevation,
                       LIFT_NO_FLOOD AS lift_no_flood, ANCILLARY AS ancillary,
                       CL_RESIDENTIAL AS cl_residential, CL_COMMERCIAL AS cl_commercial,
                       CL_MOBILE_HOME AS cl_mobile_home, CL_NEW_CONSTRUCTION AS cl_new_construction,
                       CL_REMODEL AS cl_remodel, CL_HOME_ADDITION AS cl_home_addition,
                       CL_FOUNDATIONS AS cl_foundations, CL_DEMOLITION AS cl_demolition,
                       N_PERMITS AS n_permits, COMPLETED AS completed, STATUS AS status,
                       PERMIT_SUBTYPE AS permit_subtype, DESCRIPTION AS description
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
            ), f AS (
                -- the earliest code is the closest the assessor record comes to the foundation before the lift
                SELECT cast(ATTOMID AS varchar) AS attomid,
                       arg_min(cast(FOUNDATION AS integer), TAXYEARASSESSED) AS foundation
                FROM read_parquet('{raw}')
                WHERE cast(ATTOMID AS varchar) IN (SELECT attomid FROM p WHERE attomid IS NOT NULL)
                  AND try_cast(FOUNDATION AS integer) NOT IN (0, 999) AND TAXYEARASSESSED > 0
                GROUP BY 1
            )
            SELECT p.*, a.area_building, a.area_lot_acres, a.bedrooms, a.baths, a.construction_year, f.foundation
            FROM p LEFT JOIN a USING (attomid) LEFT JOIN f USING (attomid)
            ORDER BY state, fips_county, street_address
        """).df()
        print(f"{st.upper()}: {len(frame):,} permit addresses, {frame.attomid.notna().sum():,} matched to ATTOM, "
              f"{frame.area_building.notna().sum():,} with building area", flush=True)
        frames.append(frame)
    con.close()

    out = pd.concat(frames, ignore_index=True)

    # the job value on the address's own lift permits, to set beside the largest value over all its permits
    address = ["state", "county", "street_address"]
    permits = pd.concat([pd.read_stata(Path(args.data) / "clean" / "permit_states" / f"permit_elevations_{st}.dta",
                                       columns=address + ["project_value", "lift", "ancillary", "date_issued"],
                                       convert_categoricals=False) for st in states])
    permits = permits[(permits.lift == 1) & (permits.ancillary != 1)].merge(out[address + ["year_issued", "year"]], on=address)
    permits["year"] = (pd.to_numeric(permits.date_issued.str[:4], errors="coerce")
                       .fillna(permits.year_issued).fillna(permits.year))
    permits = permits.merge(pd.read_stata(Path(args.data) / "clean" / "cpi.dta")[["year", "cpi"]], on="year", how="left")
    permits["elev_cost_lift"] = pd.to_numeric(permits.project_value, errors="coerce") / permits.cpi
    lift_cost = permits[permits.elev_cost_lift >= 1000].groupby(address, as_index=False).elev_cost_lift.max()
    out = out.merge(lift_cost, on=address, how="left")
    out.loc[out.new_construction == 1, "elev_cost_lift"] = float("nan")
    columns = list(out.columns[:-1])
    columns.insert(columns.index("elev_cost") + 1, "elev_cost_lift")
    out = out[columns]
    text = [c for c in out.columns if not pd.api.types.is_numeric_dtype(out[c])]
    for c in text:
        out[c] = out[c].astype(object).where(out[c].notna(), "")
    out.to_stata(Path(args.data) / "build" / "permit_homes.dta", write_index=False, version=118,
                 convert_strl=["description"], variable_labels=LABELS, value_labels={"foundation": FOUNDATION})


if __name__ == "__main__":
    main()
