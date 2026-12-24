"""
Authors: Anna Li
Original Date: 2026-08-14
Revised Date: 2026-12-24

Pairs each NFIP-insured property with one ATTOM property, so the insurance
records pick up a property value and an elevation-permit flag. Use NFHL zones and NFIP ratings to get flood zones
"""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

import duckdb
import pandas as pd

# ATTOM property_use_std codes eligible as candidates: the six single-family codes
USE_CODES = ("376", "380", "382", "383", "385", "386")
# ATTOM value fields carried onto the NFIP property
VALUE_COLUMNS = [
    "market_value_total", "market_value_land", "market_value_improvements",
    "assessed_value_total", "assessed_value_improvements",
    "previous_assessed_value", "last_sale_price",
]
# High vs low flood risk, following Wagner classification, where SFHA zones (A/V family) are high, the rest low.
# Unknown codes staymissing rather than being called low risk. 
# A99 and AR (levee zones) exist in NFIP but ot really in the NFHL, so they count as high risk and can only match on risk, not zone.
HIGH_RISK = ("AE", "AH", "AO", "VE", "A99", "AR")
LOW_RISK = ("D", "X", "XE")

# match ladder, tightest first. each tier is (cell keys, name). tiers 2 and 3 pair homes inside a cell
# by rank; a home neither matches stays unmatched
TIERS = [
    (["blockgroup_key", "flood_zone_key", "construction_year"], "2_bg_zone_exact_year"),
    (["blockgroup_key", "construction_year"], "3_bg_exact_year"),
]

# tier 1 is the cell of tier 2 with a date added: an NFIP home takes the ATTOM property in its cell that
# was sold on, or up to DATE_WINDOW days after, one of the home's dates, when the home has one such
# property and the property one such home. the purchase dates are tried first, then the start of the
# home's first policy. in a large cell many homes are sold in the same weeks and a date picks the wrong
# house, so each date is used only in cells of up to its number of ATTOM properties: a pair is then the
# right house about nine times in ten. each is (date, name, largest cell)
DATE_KEYS = ["blockgroup_key", "flood_zone_key", "construction_year"]
DATE_WINDOW = 7
DATE_TIERS = [
    ("purchase_date", "1_bg_zone_exact_year_purchase_date", 15),
    ("start_date", "1_bg_zone_exact_year_start_date", 5),
]

# a county whose assessor reports no construction year for more than this share of its single-family
# ATTOM properties is left out of the match on both sides: its homes cannot be told apart by year
NO_YEAR_CUTOFF = 0.5

# NFIP homes first insured before this year carry 2010-geography block groups, later ones 2020
VINTAGE_SWITCH_YEAR = 2021 

# columns a match fills in, and their types
ASSIGNMENT_COLUMNS = {
    "nfip_attom_merge_status": "integer default 1", "match_tier": "varchar",
    "match_tier_number": "integer", "match_cell_id": "varchar",
    "assigned_attomid": "varchar", "assignment_method": "varchar",
    "nfip_cell_rank": "integer", "attom_cell_rank": "integer",
    "nfip_cell_n": "integer", "attom_cell_n": "integer",
    "permit_attom_cell_n": "integer", "cell_singleton": "integer",
    "attom_flood_zone_original": "varchar", "attom_flood_zone_key": "varchar",
    "attom_flood_risk_key": "varchar", "attom_nfhl_flood_matched": "boolean",
    "attom_property_use_std": "varchar",
    "attom_nfhl_community_matched": "boolean", "elevation": "integer",
    "elev_year": "integer", "permit_n_properties": "integer",
    "permit_merge_status": "integer", "permit_attom_match_tier": "varchar",
    # new-construction flag and the geocode-backfill flag from attom_permits.py
    "permit_new_construction": "integer",
    "permit_geo_backfilled": "integer",
    "permit_built_at_permit": "integer",   # 09-07: permit year within a year of ATTOM year built
    "permit_year_issued": "integer", "permit_status": "varchar",
    "elev_description": "varchar", "permit_subtype": "varchar",   # 11-15: permit text
    "permit_home_addition": "integer", "permit_remodel": "integer",   # 10-19: ATTOM classifier flags
    "permit_foundations": "integer", "permit_demolition": "integer",   
    # 09-12: builty cost and funding source
    "elev_cost": "double", "permit_funding_type": "integer",
    "blockgroup_vintage_used": "varchar",   # 09-21: which ATTOM block-group vintage the cell used
    "nfip_alive_at_permit": "integer",      # 09-22: 1 = insured in the permit year, 0 = not, NULL = no permit house in the cell
    "attom_value_year": "integer", "attom_value_lag": "integer",
    **{f"attom_{c}": "double" for c in VALUE_COLUMNS},
}

# same tidy-up as zone(), in SQL for the ATTOM side.
# goes in as a value, so single braces are fine in the f-strings
_Z = "upper(replace(trim(cast(fld_zone AS varchar)),' ',''))"
ZONE_SQL = f"""
    CASE WHEN regexp_matches({_Z}, '^(AH|AO)B$') THEN substr({_Z}, 1, 2)
         WHEN regexp_matches({_Z}, '^(A|AE|A(0?[1-9]|[12][0-9]|30))$') THEN 'AE'
         WHEN regexp_matches({_Z}, '^(V|VE|V(0?[1-9]|[12][0-9]|30))$') THEN 'VE'
         WHEN {_Z} IN ('B', 'C') THEN 'X'
         ELSE nullif({_Z}, '') END
"""


def q(value: object) -> str:
    # sql-safe string
    return "'" + str(value).replace("'", "''") + "'"


def sql_list(values: tuple[str, ...]) -> str:
    return ",".join(q(v) for v in values)


def norm(series: pd.Series, width: int | None = None) -> pd.Series:
    # tidy a key: trim, upper, drop trailing ".0", pad numeric codes to width
    value = series.astype("string").str.strip().str.upper().str.replace(r"\.0$", "", regex=True)
    value = value.replace({"": pd.NA, "<NA>": pd.NA, "NAN": pd.NA, "NONE": pd.NA})
    if width:
        numeric = value.str.fullmatch(r"\d+").fillna(False)
        value.loc[numeric] = value.loc[numeric].str.zfill(width)
    return value


def to_year(series: pd.Series, label: str) -> pd.Series:
    # year key -> number. bad values become NA and drop the property out of every tier keyed on it, so say how many
    value = pd.to_numeric(series, errors="coerce")
    return value


def zone(series: pd.Series) -> pd.Series:
# Put NFIP policy codes and NFHL map codes on one key 
    out = norm(series).str.replace(" ", "", regex=False)
    out = out.str.replace(r"^(AH|AO)B$", r"\1", regex=True)
    # numbered zones run 1-30 (A99 is its own zone, so no bare \d{1,2})
    out.loc[out.str.fullmatch(r"A|AE|A(0?[1-9]|[12][0-9]|30)").fillna(False)] = "AE"
    out.loc[out.str.fullmatch(r"V|VE|V(0?[1-9]|[12][0-9]|30)").fillna(False)] = "VE"
    out.loc[out.isin(["B", "C"])] = "X"
    return out


def risk(series: pd.Series) -> pd.Series:
    # high/low buckets on the aligned key; map gaps (AREANOTINCLUDED, missing) stay missing
    z = zone(series)
    out = pd.Series(pd.NA, index=z.index, dtype="string")
    out.loc[z.isin(HIGH_RISK)] = "high_risk"
    out.loc[z.isin(LOW_RISK)] = "low_risk"
    return out


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--state", required=True)
    p.add_argument("--data", default=None,
                   help="Data root (from master.do); the four paths below default to their places under it.")
    p.add_argument("--properties", default=None,
                   help="clean/nfip_policies_property.dta (first-policy-year snapshot, all states)")
    p.add_argument("--attom", default=None, help="{state}_attom_geocoded.parquet")
    p.add_argument("--attom-nfhl-permits", default=None)
    p.add_argument("--out", default=None)
    p.add_argument("--tmp", default=None, help="DuckDB spill directory (default: under the system temp folder).")
    p.add_argument("--memory", default="16GB")
    p.add_argument("--threads", type=int, default=8)
    args = p.parse_args()
    st = args.state.lower()
    if args.data:
        data = Path(args.data)
        match = data / "build" / "nfip_attom_pipeline_v2"
        args.properties = args.properties or str(data / "clean" / "nfip_policies_property.dta")
        args.attom = args.attom or str(match / "geocoded" / f"{st}_attom_geocoded.parquet")
        args.attom_nfhl_permits = args.attom_nfhl_permits or str(match / "attom_permits" / f"{st}_attom_permits.parquet")
        args.out = args.out or str(match / "nfip_attom_property" / f"{st}_nfip_attom_property.parquet")
    elif not (args.properties and args.attom and args.attom_nfhl_permits and args.out):
        p.error("give --data, or all of --properties, --attom, --attom-nfhl-permits and --out")
    args.tmp = args.tmp or str(Path(tempfile.gettempdir()) / "climate_investments_matching" / st / "assignment")
    for folder in (Path(args.out).parent, Path(args.tmp)):
        folder.mkdir(parents=True, exist_ok=True)
    return args


def load_properties(path: str, state: str) -> pd.DataFrame: 
    # one row per NFIP property as of its first policy year, built by
    # prep_nfip_policies.do (Section 2). All states in one file; filter to this one.
    columns = ["property_id", "property_id_state", "state", "construction_year",
               "policy_year_init", "zipcode", "censusblockgroupfips", "countycode",
               "nfipratedcommunitynumber", "flood_zone", "post_firm"]
    frame = pd.read_stata(path, convert_categoricals=False, columns=columns)
    frame = frame.loc[frame["state"].astype(str).str.upper().eq(state.upper())].copy()
    frame["matching_policy_year"] = frame["policy_year_init"]

    # one row per property, or nothing downstream is 1:1
    if frame["property_id"].duplicated().any():
        raise ValueError(f"{state}: property_id is not unique in the NFIP property base")

    # every tier key, same shape as the ATTOM side
    frame["zip_key"] = norm(frame["zipcode"], 5)
    frame["county_key"] = norm(frame["countycode"], 5)
    frame["blockgroup_key"] = norm(frame["censusblockgroupfips"], 12)
    # 09-21: which ATTOM vintage to try first (see module docstring)
    init = pd.to_numeric(frame["policy_year_init"], errors="coerce")
    frame["blockgroup_vintage_pref"] = pd.Series(
        ["2010" if (y == y and y < VINTAGE_SWITCH_YEAR) else "2020" for y in init], index=frame.index, dtype="string")
    frame["community_key"] = norm(frame["nfipratedcommunitynumber"], 6)
    frame["construction_year"] = to_year(frame["construction_year"], "construction_year").astype("Int64")
    frame["construction_5yr"] = (frame["construction_year"] // 5) * 5
    frame["construction_decade"] = (frame["construction_year"] // 10) * 10
    frame["nfip_flood_zone_original"] = frame["flood_zone"].astype("string")
    frame["flood_zone_key"] = zone(frame["flood_zone"])
    frame["flood_risk_key"] = risk(frame["flood_zone"])
    frame["postfirm_key"] = to_year(frame["post_firm"], "post_firm").astype("Int64")

    # anchor year for the value lookup
    frame["reference_year"] = to_year(
        frame["matching_policy_year"], "matching_policy_year"
    ).astype("Int64")

    # last policy year, for the permit-aware ranking: nfip_policy_years.parquet sits beside the properties file
    ly = pd.read_parquet(Path(path).with_name("nfip_policy_years.parquet"))
    ly = ly.loc[ly["state"].str.upper() == state.upper(), ["property_id_state", "policy_year_last", "start_date"]]
    ly["property_id_state"] = pd.to_numeric(ly["property_id_state"], errors="coerce")
    frame["property_id_state"] = pd.to_numeric(frame["property_id_state"], errors="coerce")
    frame = frame.merge(ly.drop_duplicates("property_id_state"), on="property_id_state", how="left")
    frame["policy_year_last"] = frame["policy_year_last"].astype("Int64")
    print(f"{state}: last policy year known for {frame['policy_year_last'].notna().mean():.1%} of properties")
    frame["policy_year_init_num"] = to_year(frame["policy_year_init"], "policy_year_init").astype("Int64")
    return frame


def load_purchase_dates(path: str, state: str) -> pd.DataFrame:
    # each home's purchase dates: nfip_purchase_dates.parquet sits beside the properties file
    dates = pd.read_parquet(Path(path).with_name("nfip_purchase_dates.parquet"))
    dates = dates.loc[dates["state"].str.upper() == state.upper(), ["property_id_state", "purchase_date"]]
    dates["property_id_state"] = pd.to_numeric(dates["property_id_state"], errors="coerce")
    return dates


def build_attom(con: duckdb.DuckDBPyConnection, attom: str, enriched: str) -> None:
    # eligible ATTOM pool: one row each, with NFHL flood zone + elevation flag and the flags carried from
    # attom_permits.py; falls back to the permit block group when ATTOM's own geocode fails
    con.execute(f"""
        CREATE TABLE attom AS
        WITH p AS (
          -- geocoded file is property x year, so flatten to properties
          SELECT cast(attomid AS varchar) attomid,
                 max(cast(construction_year AS integer)) construction_year,
                 max(nullif(trim(cast(property_use_std AS varchar)),'')) property_use_std,
                 max(nullif(trim(cast(zip AS varchar)),'')) zip_key,
                 max(nullif(trim(cast(countycode AS varchar)),'')) county_key,
                 max(nullif(trim(cast(censusblockgroupfips AS varchar)),'')) blockgroup_key,
                 max(nullif(trim(cast(censusblockgroupfips2010 AS varchar)),'')) blockgroup_key_2010  
          FROM read_parquet({q(attom)})
          WHERE trim(cast(property_use_std AS varchar)) IN ({sql_list(USE_CODES)})
          GROUP BY 1
        ), e AS (SELECT * FROM read_parquet({q(enriched)}))
        SELECT p.* EXCLUDE(blockgroup_key),
          coalesce(p.blockgroup_key, nullif(trim(cast(e.permit_blockgroup AS varchar)),'')) blockgroup_key,
          cast(e.permit_new_construction AS integer) permit_new_construction,
          cast(e.permit_built_at_permit AS integer) permit_built_at_permit,
          cast(e.elev_cost AS double) elev_cost,
          cast(e.permit_funding_type AS integer) permit_funding_type,
          cast(e.permit_year_issued AS integer) permit_year_issued,    
          cast(e.permit_status AS varchar) permit_status,              
          cast(e.elev_description AS varchar) elev_description,
          cast(e.permit_subtype AS varchar) permit_subtype,
          cast(e.permit_home_addition AS integer) permit_home_addition,  
          cast(e.permit_remodel AS integer) permit_remodel,             
          cast(e.permit_foundations AS integer) permit_foundations,      
          cast(e.permit_demolition AS integer) permit_demolition,       
          coalesce(cast(e.coords_backfilled_permit AS integer),0) permit_geo_backfilled,
          -- pad community number to 6 digits to match NFIP
          CASE WHEN regexp_matches(trim(cast(e.nfip_community_id AS varchar)), '^[0-9]+(\\.0)?$')
                 THEN lpad(regexp_extract(trim(cast(e.nfip_community_id AS varchar)), '^(\\d+)', 1), 6, '0')
               ELSE nullif(upper(trim(cast(e.nfip_community_id AS varchar))),'') END community_key,
          upper(replace(trim(cast(e.fld_zone AS varchar)),' ','')) attom_flood_zone_original,
          ({ZONE_SQL}) flood_zone_key,
          CASE WHEN ({ZONE_SQL}) IN ({sql_list(HIGH_RISK)}) THEN 'high_risk'
               WHEN ({ZONE_SQL}) IN ({sql_list(LOW_RISK)}) THEN 'low_risk' END flood_risk_key,
          (p.construction_year//5)*5 construction_5yr,
          (p.construction_year//10)*10 construction_decade,
          -- post-FIRM = built after the town's first map; 1975 floor if that map
          -- predates the program
          CASE WHEN e.initial_firm_year IS NOT NULL THEN cast(
               p.construction_year >= CASE WHEN cast(e.initial_firm_year AS integer)<1975
                                           THEN 1975 ELSE cast(e.initial_firm_year AS integer)+1 END
               AS integer) END postfirm_key,
          cast(e.nfhl_flood_matched AS boolean) nfhl_flood_matched,
          cast(e.nfhl_community_matched AS boolean) nfhl_community_matched,
          coalesce(cast(e.elevation AS integer),0) elevation,
          cast(e.elev_year AS integer) elev_year,
          coalesce(cast(e.permit_n_properties AS integer),0) permit_n_properties,
          cast(e.permit_merge_status AS integer) permit_merge_status,
          cast(e.permit_attom_match_tier AS varchar) permit_attom_match_tier,
          false assigned
        FROM p INNER JOIN e USING(attomid)
    """)


def apply_tier(con: duckdb.DuckDBPyConnection, keys: list[str], label: str, tier: int,
               bg_vintage: str | None = None, nfip_pref: str | None = None) -> int:
    # 09-21: a block-group tier runs once per (NFIP preferred vintage, ATTOM vintage) pair.
    # bg_vintage picks which ATTOM code stands in for blockgroup_key; nfip_pref restricts
    # the NFIP side to homes that prefer a given vintage. Both None = the plain tier.
    ks = ", ".join(keys)
    valid = " AND ".join(f"{k} IS NOT NULL" for k in keys)
    attom_src = ("(SELECT * EXCLUDE(blockgroup_key), blockgroup_key_2010 AS blockgroup_key FROM attom)"
                 if bg_vintage == "2010" else "attom")
    nfip_where = f" AND blockgroup_vintage_pref = {q(nfip_pref)}" if nfip_pref else ""

    # cell sizes on both sides, before this tier takes anything.
    # inner join keeps only cells with an unmatched NFIP property and a free ATTOM one
    con.execute("DROP TABLE IF EXISTS cell_stats")
    con.execute(f"""
        CREATE TEMP TABLE cell_stats AS
        WITH n AS (
          SELECT {ks}, count(*) nfip_cell_n FROM nfip
          WHERE nfip_attom_merge_status=1 AND {valid}{nfip_where} GROUP BY {ks}
        ), a AS (
          SELECT {ks}, count(*) attom_cell_n, sum((elevation=1)::integer) permit_attom_cell_n,
                 -- 09-22: the cell's permit year (earliest, if several permit houses)
                 min(CASE WHEN elevation=1 THEN elev_year END) permit_year
          FROM {attom_src} WHERE assigned=false AND {valid} GROUP BY {ks}
        )
        SELECT n.*, a.attom_cell_n, a.permit_attom_cell_n, a.permit_year,
               {q(label)}||'|'||md5(concat_ws('|',{ks})) match_cell_id,
               (n.nfip_cell_n=1 AND a.attom_cell_n=1)::integer cell_singleton
        FROM n INNER JOIN a USING({ks})
    """)

    # inside a cell, rank both sides and pair by position. order is a hash of
    # cell id + property id: reproducible, unrelated to sort order, different
    # salt per side. Permit houses ranked first so they win their slot
    con.execute("DROP TABLE IF EXISTS tier_hits")
    con.execute(f"""
        CREATE TEMP TABLE tier_hits AS
        WITH nr AS (
          -- 09-22: in a cell with a permit house, homes insured in the permit year rank first
          -- (they pair with the permit house, which ranks first on the ATTOM side), then homes
          -- built by the permit year, then the hash order
          SELECT n.property_id, {ks}, s.match_cell_id, s.nfip_cell_n, s.attom_cell_n,
                 s.permit_attom_cell_n, s.cell_singleton,
                 CASE WHEN s.permit_year IS NULL THEN NULL
                      WHEN n.policy_year_init_num <= s.permit_year
                       AND coalesce(n.policy_year_last, 9999) >= s.permit_year THEN 1 ELSE 0 END alive_at_permit,
                 row_number() over(partition by {ks}
                   order by CASE WHEN s.permit_year IS NOT NULL AND n.policy_year_init_num <= s.permit_year
                                  AND coalesce(n.policy_year_last, 9999) >= s.permit_year THEN 0 ELSE 1 END,
                            CASE WHEN s.permit_year IS NOT NULL AND n.construction_year <= s.permit_year THEN 0 ELSE 1 END,
                            md5(s.match_cell_id||'|nfip|fixed_seed|'||cast(n.property_id as varchar))) cell_rank
          FROM nfip n INNER JOIN cell_stats s USING({ks})
          WHERE n.nfip_attom_merge_status=1 AND {valid}{nfip_where}
        ), ar AS (
          SELECT a.* EXCLUDE({ks}), {ks},
                 a.flood_zone_key assigned_flood_zone_key,
                 a.flood_risk_key assigned_flood_risk_key,
                 row_number() over(partition by {ks}
                   order by a.elevation desc,
                            md5(s.match_cell_id||'|attom|fixed_seed|'||a.attomid)) cell_rank
          FROM {attom_src} a INNER JOIN cell_stats s USING({ks})
          WHERE a.assigned=false AND {valid}
        )
        SELECT nr.property_id, nr.match_cell_id, nr.nfip_cell_n, nr.attom_cell_n,
               nr.permit_attom_cell_n, nr.cell_singleton, nr.alive_at_permit,
               nr.cell_rank nfip_cell_rank, ar.cell_rank attom_cell_rank,
               ar.* EXCLUDE({ks}, cell_rank)
        FROM nr INNER JOIN ar USING({ks}, cell_rank)
    """)

    assign_hits(con, label, tier, bg_vintage)

    # Report progress; diagnostic tables are generated separately.
    assigned = con.execute("SELECT count(*) FROM tier_hits").fetchone()[0]
    print(f"{label:<38} {'pref ' + nfip_pref + ' on ATTOM ' + bg_vintage if bg_vintage else '':<28} {assigned:>10,}")
    return assigned


def apply_date_tier(con: duckdb.DuckDBPyConnection, date: str, label: str, max_cell: int) -> int:
    # the home's dates: its purchase dates, or the start of its first policy
    dates = ("SELECT property_id_state, purchase_date d FROM nfip_purchase" if date == "purchase_date"
             else "SELECT property_id_state, start_date d FROM nfip WHERE start_date IS NOT NULL")
    ks = ", ".join(DATE_KEYS)
    valid = " AND ".join(f"{k} IS NOT NULL" for k in DATE_KEYS)
    con.execute("DROP TABLE IF EXISTS tier_hits")
    con.execute(f"""
        CREATE TEMP TABLE tier_hits AS
        WITH dated AS (
          SELECT n.property_id, {ks}, d.d
          FROM nfip n INNER JOIN ({dates}) d USING(property_id_state)
          WHERE n.nfip_attom_merge_status=1 AND {valid}
        ), pool AS (
          -- an ATTOM property stands in its 2020 and its 2010 block group
          SELECT attomid, {ks} FROM attom WHERE assigned=false
          UNION
          SELECT attomid, {ks} FROM (SELECT * EXCLUDE(blockgroup_key), blockgroup_key_2010 AS blockgroup_key FROM attom)
          WHERE assigned=false
        ), cell AS (
          -- the cell's size: all its ATTOM properties, matched already or not
          SELECT {ks}, count(*) n FROM (
            SELECT attomid, {ks} FROM attom
            UNION
            SELECT attomid, {ks} FROM (SELECT * EXCLUDE(blockgroup_key), blockgroup_key_2010 AS blockgroup_key FROM attom)
          ) GROUP BY ALL
        ), pairs AS (
          SELECT DISTINCT d.property_id, a.attomid
          FROM dated d INNER JOIN pool a USING({ks})
          INNER JOIN cell c USING({ks})
          INNER JOIN attom_sale s ON s.attomid = a.attomid AND s.sale_date BETWEEN d.d AND d.d + {DATE_WINDOW}
          WHERE c.n <= {max_cell}
        ), one AS (
          SELECT * FROM pairs
          QUALIFY count(*) OVER (PARTITION BY property_id) = 1 AND count(*) OVER (PARTITION BY attomid) = 1
        )
        SELECT o.property_id, {q(label)}||'|'||md5(a.attomid) match_cell_id,
               1 nfip_cell_n, 1 attom_cell_n, (a.elevation=1)::integer permit_attom_cell_n, 1 cell_singleton,
               CASE WHEN a.elevation<>1 THEN NULL
                    WHEN n.policy_year_init_num <= a.elev_year
                     AND coalesce(n.policy_year_last, 9999) >= a.elev_year THEN 1 ELSE 0 END alive_at_permit,
               1 nfip_cell_rank, 1 attom_cell_rank,
               a.flood_zone_key assigned_flood_zone_key, a.flood_risk_key assigned_flood_risk_key, a.*
        FROM one o INNER JOIN nfip n USING(property_id) INNER JOIN attom a USING(attomid)
    """)
    assign_hits(con, label, 1)
    assigned = con.execute("SELECT count(*) FROM tier_hits").fetchone()[0]
    print(f"{label:<38} {assigned:>10,}")
    return assigned


def assign_hits(con: duckdb.DuckDBPyConnection, label: str, tier: int, bg_vintage: str | None = None) -> None:
    # copy the winner's details onto the NFIP property
    assignments = [
        "nfip_attom_merge_status=3", f"match_tier={q(label)}", f"match_tier_number={tier}",
        "match_cell_id=h.match_cell_id", "assigned_attomid=h.attomid",
        "nfip_cell_rank=h.nfip_cell_rank", "attom_cell_rank=h.attom_cell_rank",
        "nfip_cell_n=h.nfip_cell_n", "attom_cell_n=h.attom_cell_n",
        "permit_attom_cell_n=h.permit_attom_cell_n", "cell_singleton=h.cell_singleton",
        "assignment_method=case when h.cell_singleton=1 then 'singleton' else 'deterministic_hash_rank' end",
        "attom_flood_zone_original=h.attom_flood_zone_original",
        "attom_flood_zone_key=h.assigned_flood_zone_key",
        "attom_flood_risk_key=h.assigned_flood_risk_key",
        "attom_property_use_std=h.property_use_std",
        "attom_nfhl_flood_matched=h.nfhl_flood_matched",
        "attom_nfhl_community_matched=h.nfhl_community_matched",
        "elevation=h.elevation", "elev_year=h.elev_year",
        "permit_n_properties=h.permit_n_properties", "permit_merge_status=h.permit_merge_status",
        "permit_attom_match_tier=h.permit_attom_match_tier",
        # 09-06: the three new flags ride onto the NFIP property with the rest
        "permit_new_construction=h.permit_new_construction",
        "permit_geo_backfilled=h.permit_geo_backfilled",
        "permit_built_at_permit=h.permit_built_at_permit",
        "permit_year_issued=h.permit_year_issued",
        "permit_status=h.permit_status",
        "elev_description=h.elev_description", "permit_subtype=h.permit_subtype",  # 11-15
        "permit_home_addition=h.permit_home_addition", 
        "permit_remodel=h.permit_remodel", "permit_foundations=h.permit_foundations",  
        "permit_demolition=h.permit_demolition",  
        "elev_cost=h.elev_cost", "permit_funding_type=h.permit_funding_type",
        f"blockgroup_vintage_used={q(bg_vintage) if bg_vintage else 'NULL'}",
        "nfip_alive_at_permit=h.alive_at_permit",
    ]
    con.execute(f"UPDATE nfip n SET {','.join(assignments)} FROM tier_hits h WHERE n.property_id=h.property_id")

    # mark those ATTOMIDs used, so later tiers can't reuse them
    con.execute("UPDATE attom a SET assigned=true FROM tier_hits h WHERE a.attomid=h.attomid")


def attach_values(con: duckdb.DuckDBPyConnection, attom: str) -> None:
    # value each property: latest ATTOM assessment at or before its matched
    # policy year. unmatched come back blank
    # 09-15:  panel is read once, cut to the  assigned IDs, joined, and a window keeps the latest eligible year: same rows,
    # but it streams under a small memory cap instead of holding the panel
    con.execute(f"""
        CREATE TABLE final AS
        WITH v AS (
          SELECT cast(attomid AS varchar) attomid, cast(year AS integer) value_year,
                 {','.join(VALUE_COLUMNS)}
          FROM read_parquet({q(attom)})
          WHERE cast(year AS integer) BETWEEN 1980 AND 2035
            AND cast(attomid AS varchar) IN (SELECT assigned_attomid FROM nfip
                                             WHERE assigned_attomid IS NOT NULL)
        ), pick AS (
          SELECT n.property_id, v.value_year, {','.join('v.'+c for c in VALUE_COLUMNS)},
                 row_number() OVER (PARTITION BY n.property_id ORDER BY v.value_year DESC) rk
          FROM nfip n JOIN v ON v.attomid = n.assigned_attomid
          WHERE v.value_year <= coalesce(n.elev_year, n.reference_year)
        )
        SELECT n.* EXCLUDE(attom_value_year, attom_value_lag,
                           {','.join('attom_'+c for c in VALUE_COLUMNS)}),
               coalesce(n.elev_year, n.reference_year) value_reference_year,
               p.value_year attom_value_year,
               coalesce(n.elev_year, n.reference_year) - p.value_year attom_value_lag,
               {','.join('p.'+c+' attom_'+c for c in VALUE_COLUMNS)}
        FROM nfip n LEFT JOIN pick p ON p.property_id = n.property_id AND p.rk = 1
    """)


def main() -> None:
    args = parse_args()
    state = args.state.upper()

    # NFIP properties for this state
    properties = load_properties(args.properties, state)
    print(f"{state}: block-group vintage preference: {properties['blockgroup_vintage_pref'].value_counts().to_dict()}")
    print(f"{state}: {len(properties):,} NFIP properties")

    con = duckdb.connect()
    con.execute(f"SET temp_directory={q(args.tmp)}")
    con.execute(f"SET memory_limit={q(args.memory)}")
    con.execute(f"SET threads={args.threads}")
    con.execute("SET preserve_insertion_order=false")

    # everything starts unmatched, columns empty
    con.register("property_frame", properties)
    con.execute("CREATE TABLE nfip AS SELECT * FROM property_frame")
    for name, dtype in ASSIGNMENT_COLUMNS.items():
        con.execute(f"ALTER TABLE nfip ADD COLUMN {name} {dtype}")

    # the ATTOM pool to match against
    build_attom(con, args.attom, args.attom_nfhl_permits)
    print(f"{state}: {con.execute('SELECT count(*) FROM attom').fetchone()[0]:,} single-family ATTOM candidates")

    # counties without construction years leave the match
    con.execute(f"""CREATE TABLE no_year AS SELECT county_key FROM attom WHERE county_key IS NOT NULL
                    GROUP BY 1 HAVING avg((construction_year IS NULL)::integer) > {NO_YEAR_CUTOFF}""")
    for table in ("attom", "nfip"):
        con.execute(f"DELETE FROM {table} WHERE county_key IN (SELECT county_key FROM no_year)")
    print(f"{state}: {con.execute('SELECT count(*) FROM no_year').fetchone()[0]} counties without construction years "
          f"left out; {con.execute('SELECT count(*) FROM nfip').fetchone()[0]:,} NFIP homes and "
          f"{con.execute('SELECT count(*) FROM attom').fetchone()[0]:,} ATTOM properties remain")

    # tier 1: NFIP purchase dates, and the sale dates of the ATTOM pool (the last sale on record in each
    # tax year)
    purchase_frame = load_purchase_dates(args.properties, state)
    con.execute("CREATE TABLE nfip_purchase AS SELECT * FROM purchase_frame")
    con.execute(f"""
        CREATE TABLE attom_sale AS
        SELECT DISTINCT cast(attomid AS varchar) attomid, try_cast(last_sale_date AS date) sale_date
        FROM read_parquet({q(args.attom)})
        WHERE try_cast(last_sale_date AS date) > DATE '1950-01-01'
          AND cast(attomid AS varchar) IN (SELECT attomid FROM attom)
    """)
    for date, label, max_cell in DATE_TIERS:
        apply_date_tier(con, date, label, max_cell)

    # down the ladder; each tier only sees leftovers
    for number, (keys, label) in enumerate(TIERS, start=2):
        if "blockgroup_key" in keys:
            # preferred vintage for each side first, then the other vintage as fallback
            total = 0
            for nfip_pref, bg_vintage in (("2010", "2010"), ("2020", "2020"), ("2010", "2020"), ("2020", "2010")):
                total += apply_tier(con, keys, label, number, bg_vintage=bg_vintage, nfip_pref=nfip_pref)
            print(f"{label:<38} {total:>10,}")
        else:
            apply_tier(con, keys, label, number)

    attach_values(con, args.attom)

    out = Path(args.out)
    # only matched homes are written: complete.do keeps the homes it finds in this file
    con.execute(f"COPY (SELECT * FROM final WHERE assigned_attomid IS NOT NULL ORDER BY property_id) "
                f"TO {q(out)} (FORMAT PARQUET, COMPRESSION ZSTD)")

    con.close()
    print(f"Saved: {out}")


if __name__ == "__main__":
    main()
