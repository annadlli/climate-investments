"""
Authors: Anna Li
Date: 2026-10-02

Links ATTOM building permits (screened to home elevations by clean_permits.do) onto the
ATTOM property file. Join by ATTOMID. then, do address and follow the tiers that Builty did.
"""

from __future__ import annotations

import argparse
import re
import tempfile
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

# the street-type endings removed  for the looser match tiers
STREET_SUFFIXES = ("st|ave|blvd|dr|ct|pl|ln|rd|cir|hwy|pkwy|ter|trl|way|"
                   "sq|loop|cv|xing|xrd|aly|walk|path|pike|rte|route")

# long forms and their USPS abbreviations, applied on both sides so the two match
ABBREVIATIONS = [
    ("street", "st"), ("avenue", "ave"), ("boulevard", "blvd"), ("drive", "dr"),
    ("court", "ct"), ("place", "pl"), ("lane", "ln"), ("road", "rd"), ("circle", "cir"),
    ("highway", "hwy"), ("parkway", "pkwy"), ("terrace", "ter"), ("trail", "trl"),
    ("square", "sq"), ("cove", "cv"), ("crossing", "xing"), ("alley", "aly"),
    ("point", "pt"), ("north", "n"), ("south", "s"), ("east", "e"), ("west", "w"),
    ("apartment", "apt"), ("suite", "ste"), ("unit", "apt"),
]

# ATTOM runs some street names together that Builty spells out (found with Claude)
RUN_TOGETHER = [("groveway", "grove way"), ("soundview", "sound view"),
                ("harborview", "harbor view"), ("farmcreek", "farm creek"),
                ("newmarker", "new marker"), ("highridge", "high ridge")]

# full state names to strip off the end of an address. Bare two-letter codes are left alone as la is real street suffix
STATE_NAMES = {
    "al": "alabama", "ct": "connecticut", "de": "delaware", "fl": "florida",
    "ga": "georgia", "la": "louisiana", "ma": "massachusetts", "md": "maryland",
    "me": "maine", "ms": "mississippi", "nc": "north carolina", "nh": "new hampshire",
    "nj": "new jersey", "ny": "new york", "pa": "pennsylvania", "ri": "rhode island",
    "sc": "south carolina", "tx": "texas", "va": "virginia", "vt": "vermont",
}

# the match ladder: (permit-side keys, ATTOM-side keys, name, with the address must be unique in ATTOM). 
MATCH_TIERS = [
    (["addr_clean", "zip_clean"],      ["addr_clean", "zip_clean"],      "exact",                  False),
    (["addr_nosuffix", "zip_clean"],   ["addr_nosuffix", "zip_clean"],   "unique_no_suffix",       True),
    (["addr_compact", "zip_clean"],    ["addr_compact", "zip_clean"],    "unique_compact",         True),
    (["addr_clean", "county_fips"],    ["addr_clean", "attom_county_fips"],    "unique_addr_county",     True),
    (["addr_nosuffix", "county_fips"], ["addr_nosuffix", "attom_county_fips"], "unique_nosuffix_county", True),
    (["addr_compact", "county_fips"],  ["addr_compact", "attom_county_fips"],  "unique_compact_county",  True),
]

# the key columns, as opposed to the ATTOM values we actually want to carry over
KEY_COLUMNS = ("addr_clean", "addr_nosuffix", "addr_compact", "zip_clean", "attom_county_fips",
               "loose_key", "jw_key", "attomid_key")  

GENERIC_FIRST_WORDS = {"ave", "st", "rd", "dr", "hwy", "highway", "county", "state", "la", "fm", "cr",
                       "route", "rte", "old", "north", "south", "east", "west", "n", "s", "e", "w"}
DIRECTION_RE = r"(?:n|s|e|w|ne|nw|se|sw)"
STREET_TAIL_RE = r"\s+(?:apt|unit|ste|lot|bldg|building|parcel|ub clp|clp)\b.*$"


def loose_key(addr: pd.Series) -> pd.Series:
    # house number + first street word; ordinals stripped ("12th" -> "12"), leading
    # direction skipped, and a generic first word ("ave", "hwy") takes the next word too
    a = addr.fillna("").str.replace(r"\b(\d+)(?:st|nd|rd|th)\b", r"\1", regex=True)
    parts = a.str.extract(rf"^(\d+[a-z]?)\s+(?:{DIRECTION_RE}\s+)?([a-z0-9]+)(?:\s+([a-z0-9]+))?")
    second = parts[2].fillna("")
    word = parts[1].where(~parts[1].isin(GENERIC_FIRST_WORDS) | (second == ""), parts[1] + " " + second)
    key = parts[0] + "|" + word
    return key.where(parts[0].notna() & parts[1].notna(), "")


def street_direction(addr: pd.Series) -> pd.Series:
    # the direction word right after the house number, if any
    return addr.fillna("").str.extract(rf"^\d+[a-z]?\s+({DIRECTION_RE})\s")[0].fillna("")


def street_string(addr: pd.Series) -> pd.Series:
    # what the fuzzy rung compares: no house number, no unit/lot tail, no bare trailing number
    s = addr.fillna("").str.replace(r"^\d+[a-z]?\s+", "", regex=True)
    s = s.str.replace(STREET_TAIL_RE, "", regex=True)
    return s.str.replace(r"\s+\d+\s*$", "", regex=True).str.strip()


def quote_sql(value: str) -> str:
    # escape single quotes so a value is safe to drop into a SQL string
    return "'" + value.replace("'", "''") + "'"


def parse_args() -> argparse.Namespace:
    # the state, the Builty permits, the ATTOM file, and where the output goes
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True)
    parser.add_argument("--data", required=True)
    parser.add_argument("--permits", default=None)
    parser.add_argument("--attom", default=None)
    parser.add_argument("--attom-nfhl", default=None, help="{state}_attom_nfhl.parquet, the property master")
    parser.add_argument("--nfhl", default=None,
                        help="NFHL .gdb or folder of state-FIPS subfolders; when given, backfilled "
                             "points get a flood zone and community the same way attom_nfhl.py does")
    parser.add_argument("--out", default=None)
    parser.add_argument("--permits-out", default=None)
    parser.add_argument("--tmp", default=None, help="DuckDB spill directory (default: under the system temp folder).")
    parser.add_argument("--threads", default=8, type=int)
    parser.add_argument("--memory", default="16GB")
    parser.add_argument("--max-temp", default="200GB")
    parser.add_argument("--exact-only", action="store_true",
                        help="run the six exact tiers only (the pre-09-15 ladder)")
    parser.add_argument("--jw-threshold", type=float, default=0.90)
    parser.add_argument("--jw-margin", type=float, default=0.05)
    args = parser.parse_args()
    # Every path defaults to its place under the data root, so master.do passes the root and the state only
    data, st = Path(args.data), args.state.lower()
    match = data / "build" / "nfip_attom_pipeline_v2"
    args.attom = args.attom or str(match / "geocoded" / f"{st}_attom_geocoded.parquet")
    args.attom_nfhl = args.attom_nfhl or str(match / "nfhl_matches" / f"{st}_attom_nfhl.parquet")
    args.nfhl = args.nfhl or str(data / "raw" / "nfhl" / "nfhl")
    args.out = args.out or str(match / "attom_permits" / f"{st}_attom_permits.parquet")
    args.permits_out = args.permits_out or str(match / "attom_permits" / f"{st}_permits_matched.parquet")
    args.tmp = args.tmp or str(Path(tempfile.gettempdir()) / "climate_investments_matching" / st / "permits")
    for folder in (Path(args.out).parent, Path(args.permits_out).parent, Path(args.tmp)):
        folder.mkdir(parents=True, exist_ok=True)
    return args


def open_duckdb(args: argparse.Namespace) -> duckdb.DuckDBPyConnection:
    # ATTOM is far too big for memory, so give DuckDB a cap and somewhere to spill
    con = duckdb.connect()
    con.execute(f"SET temp_directory={quote_sql(args.tmp)}")
    con.execute(f"SET memory_limit={quote_sql(args.memory)}")
    con.execute(f"SET max_temp_directory_size={quote_sql(args.max_temp)}")
    con.execute(f"SET threads={args.threads}")
    con.execute("SET preserve_insertion_order=false")
    return con


def addr_clean_sql(column: str) -> str:
    # scrub an ATTOM address down to a comparable form: lowercase, no punctuation, single spaces, USPS abbreviations, and run-together street names split apart
    expr = f'replace(replace(lower(trim("{column}")), \',\', \'\'), \'.\', \'\')'
    expr = f"regexp_replace({expr}, '\\s+', ' ', 'g')"
    expr = f"regexp_replace({expr}, '\\s+city of.*$', '', 'g')"
    for long_form, short in ABBREVIATIONS:
        expr = f"regexp_replace({expr}, '\\b{long_form}\\b', '{short}', 'g')"
    expr = f"replace({expr}, '#', 'apt ')"
    for joined, spaced in RUN_TOGETHER:
        expr = f"regexp_replace({expr}, '\\b{joined}\\b', '{spaced}', 'g')"
    return f"trim(regexp_replace({expr}, '\\s+', ' ', 'g'))"


def addr_nosuffix_sql(clean: str) -> str:
    # drop the unit number and the street type, so "12 Main St" and "12 Main" agree
    no_unit = f"regexp_replace({clean}, '\\s+(apt|unit|ste)\\s+.*$', '')"
    return f"regexp_replace({no_unit}, '\\s+({STREET_SUFFIXES})$', '')"


def addr_compact_sql(clean: str) -> str:
    # squeeze the spaces out too, which catches the odd "Grove Way" vs "Groveway"
    return f"replace({addr_nosuffix_sql(clean)}, ' ', '')"


def zip_clean_sql(column: str) -> str:
    # keep the leading five digits and throw away any zip+4 tail
    return (f"coalesce(regexp_extract(replace(upper(trim(\"{column}\")), ' ', ''), "
            f"'^(\\d{{5}})', 1), '')")


def county_clean_sql(column: str, state_fips: str) -> str:
    # ATTOM writes county FIPS a few different ways, so rebuild the 5-digit version
    digits = f"regexp_extract(trim(\"{column}\"), '(\\d+)', 1)"
    return f"""
        coalesce(
            CASE WHEN length({digits}) = 5 THEN {digits}
                 WHEN length({digits}) = 4 AND starts_with({digits}, {quote_sql(state_fips)})
                      THEN {quote_sql(state_fips)} || lpad(substr({digits}, 3), 3, '0')
                 WHEN length({digits}) = 3 THEN {quote_sql(state_fips)} || {digits}
                 ELSE {digits} END, '')
    """

#more clean ups, with a lot being exceptions/cases caught after inspection and with Claude
def clean_address(addresses: pd.Series, locality: pd.Series, state: pd.Series) -> pd.Series:
    # the permit-side twin of addr_clean_sql, plus the extra mess that only Builty has
    text = addresses.fillna("").str.lower().str.strip()

    # anything after the first comma is city/state/zip, not the street address
    text = text.str.split(",").str[0]
    text = text.str.replace(",", "", regex=False).str.replace(".", "", regex=False)

    # strip a trailing zip, in either the zip+4 or the run-together form
    text = text.str.replace(r'\b(\d{5})-\d{4}\b', r'\1', regex=True)
    text = text.str.replace(r'\b(\d{5})\d{4}\b', r'\1', regex=True)
    text = text.str.replace(r'\b\d{4,5}\b\s*$', '', regex=True)

    # some sources tack the state and town onto the end of the street address
    states_short = set(state.fillna("").str.lower().str.strip()) - {""}
    states_full = {STATE_NAMES.get(code, code) for code in states_short}
    for name in sorted(states_full, key=len, reverse=True):
        text = text.str.replace(rf'\b{re.escape(name)}\b\s*$', '', regex=True)

    localities = locality.fillna("").str.lower().str.strip()
    localities = localities.str.replace(r'[/\-()\.,]', ' ', regex=True)
    localities = localities.str.replace(r'\s+', ' ', regex=True).str.strip()
    state_tail = "|".join(re.escape(code) for code in states_short | states_full)
    for town in sorted(set(localities) - {""}, key=len, reverse=True):
        text = text.str.replace(
            rf'\b{re.escape(town)}(?:\s+beach)?(?:\s+(?:{state_tail}))?\b\s*$', '', regex=True)

    # Norwalk exports addresses as "STREET (house number)", so flip those round
    text = text.str.replace(r'^(.+?)\s*\((\d{1,5})\)(?:\s+.*)?$', r'\2 \1', regex=True)
    text = text.str.replace(r'^0+(\d+)\s+', r'\1 ', regex=True)

    # Old Saybrook hangs a parcel marker off the end
    text = text.str.replace(r'-\d+\s*$', '', regex=True)
    text = text.str.replace(r'\s+city of.*$', '', regex=True)

    # now the same abbreviations ATTOM gets, plus a few Builty-only spellings
    for long_form, short in ABBREVIATIONS:
        text = text.str.replace(rf'\b{long_form}\b', short, regex=True)
    text = text.str.replace(r'#', 'apt ', regex=True)
    text = text.str.replace(r'\bcr\b', 'cir', regex=True)
    text = text.str.replace(r'\bpk\b', 'park', regex=True)
    text = text.str.replace(r'\bla\b$', 'ln', regex=True)

    # a doubled-up street type such as "oak trl trl" is a data entry slip
    text = text.str.replace(r'\b(trl|rd|st|ave|dr|ln|ct)\s+\1\b$', r'\1', regex=True)
    text = text.str.replace(r'\btrl\s+trl\b', 'trl', regex=True)

    # two addresses we could only fix by hand
    text = text.str.replace(r'^152 overshores dr e$', '152 overshores e', regex=True)
    text = text.str.replace(r'\s+milton$', '', regex=True)

    return text.str.replace(r'\s+', ' ', regex=True).str.strip()


def recover_zip(zipcodes: pd.Series, addresses: pd.Series) -> pd.Series:
    # use the zip field when it has one, otherwise dig a zip out of the address text
    stated = zipcodes.fillna("").str.strip().str.extract(r'^(\d{5})')[0].fillna("")
    text = addresses.fillna("").astype(str)
    found = (text.str.extract(r'\b(\d{5})-\d{4}\b')[0]
             .fillna(text.str.extract(r'\b(\d{5})\d{4}\b')[0])
             .fillna(text.str.extract(r'\b(\d{5})\b')[0]).fillna(""))
    return stated.mask(stated == "", found)


def load_permits(con: duckdb.DuckDBPyConnection, path: Path, state: str) -> pd.DataFrame:
    # read the permit elevation file and keep this state's rows
    if path.suffix.lower() == ".dta":
        permits = pd.read_stata(path, convert_categoricals=False)
    else:
        permits = con.execute(f"SELECT * FROM read_parquet({quote_sql(str(path))})").df()
    permits.columns = [column.upper() for column in permits.columns]
    return permits[permits["STATE"].fillna("").str.upper().eq(state)].copy()


def add_permit_dates(permits: pd.DataFrame) -> None:
    # the canonical file gives one YEAR per property; older permit-level extracts
    # instead carry three raw date fields, so fall back through those
    if "YEAR" in permits.columns:
        permits["permit_year"] = pd.to_numeric(permits["YEAR"], errors="coerce")
        permits["permit_date"] = pd.to_datetime(
            permits["permit_year"].astype("Int64").astype(str) + "-01-01", errors="coerce")
    else:
        permits["permit_date"] = pd.to_datetime(permits["DATE_ISSUED"], errors="coerce")
        for fallback in ["DATE_SUBMITTED", "DATE_FINALED"]:
            permits["permit_date"] = permits["permit_date"].fillna(
                pd.to_datetime(permits[fallback], errors="coerce"))
        permits["permit_year"] = permits["permit_date"].dt.year


def attom_column_map(con: duckdb.DuckDBPyConnection, attom_input: str) -> tuple[dict, bool]:
    # this runs against either the geocoded panel or the raw ATTOM extract, which
    # name their columns differently, so work out which schema we were handed
    columns = {row[0] for row in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet({quote_sql(attom_input)})").fetchall()}
    raw = "PROPERTYADDRESSFULL" in columns
    if not raw:
        return {"address": "property_address_full", "zip": "zip", "county": "countycode",
                "blockgroup": "censusblockgroupfips", "id": "attomid", "raw": False, "columns": columns}, False
    return {"address": "PROPERTYADDRESSFULL", "zip": "PROPERTYADDRESSZIP",
            "county": "SITUSSTATECOUNTYFIPS", "blockgroup": None, "id": "ATTOMID",
            "raw": True, "columns": columns}, True

#use taxassessed as market value and information is often unavailable and missing
def attom_select_sql(schema: dict) -> str:
    # line up the fields we want under one set of names regardless of which
    # ATTOM file we read. A None source just becomes an empty column
    raw, columns = schema["raw"], schema["columns"]
    optional = lambda name: name if raw and name in columns else (None if raw else name.lower())
    wanted = [
        (schema["address"], schema["address"]),
        (schema["zip"], "attom_zipcode"),
        (schema["county"], schema["county"]),
        ("ATTOMID" if raw else "attomid", "ATTOMID"),
        ("TAXASSESSEDVALUETOTAL" if raw else "assessed_value_total", "TAXASSESSEDVALUETOTAL"),
        ("TAXASSESSEDVALUEIMPROVEMENTS" if raw else "assessed_value_improvements", "TAXASSESSEDVALUEIMPROVEMENTS"),
        ("PREVIOUSASSESSEDVALUE" if raw else "previous_assessed_value", "PREVIOUSASSESSEDVALUE"),
        ("TAXYEARASSESSED" if raw else "year", "TAXYEARASSESSED"),
        ("YEARBUILT" if raw else "construction_year", "YEARBUILT"),
        ("YEARBUILTEFFECTIVE" if raw else "construction_year", "YEARBUILTEFFECTIVE"),
        (schema["blockgroup"], "censusblockgroupfips"),
        (None if raw else "geocode_match", "geocode_match"),
        (optional("LONGITUDE"), "longitude"),
        (optional("LATITUDE"), "latitude"),
    ]
    return ", ".join(f'"{source}" AS "{target}"' if source else f"'' AS \"{target}\""
                     for source, target in wanted)


def load_attom(con: duckdb.DuckDBPyConnection, attom_input: str, schema: dict,
               permits: pd.DataFrame, state_fips: str, loose: bool = False) -> pd.DataFrame:
    # ATTOM has tens of millions of rows and we only care about the oens that show up with permits.
    #ATTOMID or exact address: come back with every assessment year
    #loose house-number + ZIP block: choose the latest assessment year, since the loose rungs only need the address and the id
    keys = permits[["addr_clean", "addr_nosuffix", "addr_compact", "zip_clean", "attomid_key"]].copy()
    keys["house_number"] = keys["addr_clean"].str.extract(r"^(\d+[a-z]?)\s")[0].fillna("")
    con.register("permit_keys", keys.drop_duplicates())
    address, clean = schema["address"], addr_clean_sql(schema["address"])
    rows = f"""
        SELECT {attom_select_sql(schema)},
               {clean} AS addr_clean,
               {addr_nosuffix_sql(clean)} AS addr_nosuffix,
               {addr_compact_sql(clean)} AS addr_compact,
               {zip_clean_sql(schema["zip"])} AS zip_clean,
               {county_clean_sql(schema["county"], state_fips)} AS attom_county_fips,
               1 AS attom_record_present
        FROM read_parquet({quote_sql(attom_input)})
        WHERE "{address}" IS NOT NULL AND trim("{address}") != ''
    """
    exact_hit = """(cast("ATTOMID" AS varchar) IN (SELECT attomid_key FROM permit_keys WHERE attomid_key != '')
                    OR addr_clean IN (SELECT addr_clean FROM permit_keys)
                    OR addr_nosuffix IN (SELECT addr_nosuffix FROM permit_keys)
                    OR addr_compact IN (SELECT addr_compact FROM permit_keys))"""
    attom = con.execute(f"SELECT * FROM ({rows}) WHERE {exact_hit}").df()
    print(f"ATTOM rows on the id and exact keys: {len(attom):,} ({attom['ATTOMID'].nunique():,} properties)")

    if loose:
        loose_hit = """(zip_clean IN (SELECT zip_clean FROM permit_keys WHERE zip_clean != '')
                        AND regexp_extract(addr_clean, '^(\\d+[a-z]?)\\s', 1) IN (SELECT house_number FROM permit_keys WHERE house_number != ''))"""
        others = [c for c in attom.columns if c not in ("ATTOMID", "TAXYEARASSESSED")]
        agg = ", ".join(f'arg_max("{c}", "TAXYEARASSESSED") AS "{c}"' for c in others)
        extra = con.execute(f"""
            SELECT "ATTOMID", max("TAXYEARASSESSED") AS "TAXYEARASSESSED", {agg}
            FROM ({rows}) WHERE {loose_hit} AND NOT {exact_hit} AND "TAXYEARASSESSED" IS NOT NULL
            GROUP BY "ATTOMID"
        """).df()[attom.columns]
        print(f"ATTOM properties in the loose house-number + ZIP block: {len(extra):,}")
        attom = pd.concat([attom, extra], ignore_index=True)

    attom = attom.drop(columns=[schema["address"], schema["county"]], errors="ignore")
    attom["attom_assessment_year"] = pd.to_numeric(attom.pop("TAXYEARASSESSED"), errors="coerce")
    attom["attomid_key"] = clean_id(attom["ATTOMID"]).fillna("")
    return attom


def apply_temporal_match(permits: pd.DataFrame, attom: pd.DataFrame, value_columns: list[str],
                         permit_keys: list[str], attom_keys: list[str],
                         tier: str, require_unique: bool) -> pd.DataFrame:
    # only permits that no earlier tier has claimed are still up for grabs
    unmatched = permits["attom_match_tier"] == "unmatched"

    # a candidate needs both key parts filled in and an assessment year to rank on
    keep = attom["attom_assessment_year"].notna()
    for key in attom_keys:
        keep &= attom[key].astype(str).str.len().gt(0)
    candidates = attom[keep].copy()

    # on the looser tiers, only trust the key when it points at a single property
    if require_unique:
        counts = candidates.groupby(attom_keys)["ATTOMID"].nunique().rename("n").reset_index()
        candidates = candidates.merge(counts, on=attom_keys, how="left")
        candidates = candidates[candidates["n"] <= 1].drop(columns="n")

    candidates = candidates[attom_keys + value_columns].rename(columns=dict(zip(attom_keys, permit_keys)))
    matches = permits.loc[unmatched, ["permit_row_id", "permit_year"] + permit_keys].merge(
        candidates, on=permit_keys, how="left")
    matches = matches[matches["attom_record_present"].notna()]

    # a property has many assessment years, so pick one: the latest year at or before the permit if there is one, otherwise the earliest year after it
    missing_year = matches["permit_year"].isna()
    is_prior = matches["attom_assessment_year"] <= matches["permit_year"]
    matches = matches.assign(
        is_prior=is_prior,
        rank=np.where(missing_year, -matches["attom_assessment_year"],
                      np.where(is_prior, -matches["attom_assessment_year"],
                               matches["attom_assessment_year"])))

    # break any remaining tie on ATTOMID, so reruns give the same answer every time
    matches["attomid_tie"] = matches["ATTOMID"].astype("string").fillna("")
    matches = matches.sort_values(["permit_row_id", "is_prior", "rank", "attomid_tie"],
                                  ascending=[True, False, True, True],
                                  kind="mergesort").drop_duplicates("permit_row_id")
    matches["attom_value_asof"] = np.where(
        missing_year.loc[matches.index], "undated",
        np.where(matches["is_prior"], "prior", "post"))

    # write the winners back onto the permit rows they belong to
    by_id = permits.set_index("permit_row_id", drop=False)
    winners = matches.set_index("permit_row_id")
    for column in value_columns + ["attom_value_asof"]:
        by_id.loc[winners.index, column] = winners[column]
    by_id.loc[winners.index, "attom_match_tier"] = tier
    return by_id.reset_index(drop=True)


def reorder_columns(permits: pd.DataFrame) -> pd.DataFrame:
    # put the interesting columns up front so the file is readable by eye
    front = ["county_fips", "zip_clean", "permit_year", "permit_date", "PERMIT_ID", "ATTOMID", "ATTOMID_PERMIT", "addr_clean",
             "prop_value", "pre_flood_assessed_value", "attom_assessment_year", "attom_value_asof",
             "attom_zipcode", "TAXASSESSEDVALUETOTAL", "TAXASSESSEDVALUEIMPROVEMENTS",
             "PREVIOUSASSESSEDVALUE", "YEARBUILT", "YEARBUILTEFFECTIVE", "attom_match_tier",
             "censusblockgroupfips", "geocode_match", "longitude", "latitude",
             "attom_has_blockgroup", "PROJECT_VALUE", "val_cost_ratio"]
    ordered = [c for c in front if c in permits.columns]
    rest = [c for c in permits.columns if c not in ordered]
    return permits[ordered + rest].sort_values(["county_fips", "permit_year"]).reset_index(drop=True)


def clean_id(series: pd.Series) -> pd.Series:
    # ATTOMIDs sometimes arrive as floats, so "12345.0" needs to become "12345"
    return series.astype("string").str.strip().str.replace(r"\.0$", "", regex=True)


def first_nonblank(series: pd.Series) -> object:
    # first value that is neither null nor an empty string, else None
    values = series.dropna()
    values = values[values.astype(str).str.strip().ne("")]
    return values.iloc[0] if len(values) else None


def join_text(series: pd.Series) -> object:
    # 11-15: distinct non-blank permit texts at the address, in row order, joined with " | "
    values = series.dropna().astype(str).str.strip()
    values = list(dict.fromkeys(values[values.ne("")]))
    return " | ".join(values) if values else None


def collapse_to_properties(permits: pd.DataFrame) -> pd.DataFrame:
    # a property can carry several permits, so squash them down to one row per ATTOMID
    permits = permits.assign(attomid=clean_id(permits["ATTOMID"]))
    permits = permits.loc[permits["attomid"].notna()].copy()
    permits["elevation_year"] = pd.to_numeric(permits["permit_year"], errors="coerce")
    #TO BE REVISED WITH CLASSIFIERS
    # permit files simply lack them and the output carries nulls
    for column in ["RETROFIT", "NEW_CONSTRUCTION"]:
        permits[column] = pd.to_numeric(permits.get(column), errors="coerce")
    #the declared project value and funding source
    for column in ["PROJECT_VALUE", "FUNDING_TYPE"]:
        permits[column] = pd.to_numeric(permits.get(column), errors="coerce")
    # completion flag, issue year and raw status label from clean_permits.do (nulls on older files)
    for column in ["COMPLETED", "YEAR_ISSUED"]:
        permits[column] = pd.to_numeric(permits.get(column), errors="coerce")
    permits["STATUS"] = permits.get("STATUS", pd.Series("", index=permits.index)).fillna("").astype(str).str.strip()
    # 10-16: kill year and last history status for removing dead permits
    permits["YEAR_EXPIRED"] = pd.to_numeric(permits.get("YEAR_EXPIRED"), errors="coerce")
    permits["STATUS_LAST"] = permits.get("STATUS_LAST", pd.Series("", index=permits.index)).fillna("").astype(str).str.strip()
    for column in ["LIFT_NO_FLOOD", "ANCILLARY", "LIFT"]:  # 11-13: LIFT is the lift-rule flag of clean_permits.do
        permits[column] = pd.to_numeric(permits.get(column), errors="coerce")
    # 10-19: ATTOM classifier flags
    for column in ["N_CLASSIFIERS", "CL_HOME_ADDITION", "CL_REMODEL", "CL_FOUNDATIONS", "CL_DEMOLITION"]:
        permits[column] = pd.to_numeric(permits.get(column), errors="coerce")
    permits.loc[permits["PROJECT_VALUE"] <= 0, "PROJECT_VALUE"] = np.nan
    for column in ["LONGITUDE_PERMIT", "LATITUDE_PERMIT"]:
        permits[column] = pd.to_numeric(permits.get(column), errors="coerce")
    permits["CENSUSBLOCKGROUPFIPS_PERMIT"] = permits.get(
        "CENSUSBLOCKGROUPFIPS_PERMIT", pd.Series("", index=permits.index)).fillna("").astype(str)
    # coordinates only count when the Builty geocode was a match
    geo_ok = permits.get("GEOCODE_MATCH_PERMIT", pd.Series("", index=permits.index)).fillna("").astype(str).str.strip().eq("Match")
    permits.loc[~geo_ok, ["LONGITUDE_PERMIT", "LATITUDE_PERMIT"]] = np.nan
    permits.loc[~geo_ok, "CENSUSBLOCKGROUPFIPS_PERMIT"] = ""

    yearbuilt = pd.to_numeric(permits.get("YEARBUILT"), errors="coerce")
    permits["BUILT_AT_PERMIT"] = ((permits["elevation_year"] <= yearbuilt + 1)
                                  & (yearbuilt > 1700)).astype(float)
    permits.loc[permits["elevation_year"].isna() | yearbuilt.isna(), "BUILT_AT_PERMIT"] = np.nan

    # 11-15: permit description and subtype text carried to the property, earliest event year first
    for column in ["DESCRIPTION", "PERMIT_SUBTYPE"]:
        permits[column] = permits.get(column, pd.Series(None, index=permits.index, dtype=object))
    text = (permits.sort_values("elevation_year", kind="stable").groupby("attomid", as_index=False)
            .agg(permit_description=("DESCRIPTION", join_text), permit_subtype=("PERMIT_SUBTYPE", join_text)))

    linked = permits.groupby("attomid", as_index=False).agg(
        permit_elevation_year=("elevation_year", "min"),
        permit_n_properties=("PERMIT_ID", "nunique"),
        permit_attom_match_tier=("attom_match_tier", "first"),
        permit_retrofit=("RETROFIT", "max"),
        permit_new_construction=("NEW_CONSTRUCTION", "max"),
        permit_built_at_permit=("BUILT_AT_PERMIT", "max"),
        permit_project_value=("PROJECT_VALUE", "max"),
        permit_funding_type=("FUNDING_TYPE", "max"),
        permit_completed=("COMPLETED", "max"),
        permit_year_issued=("YEAR_ISSUED", "min"),
        permit_status=("STATUS", first_nonblank),
        permit_year_expired=("YEAR_EXPIRED", "min"),          
        permit_status_last=("STATUS_LAST", first_nonblank),   
        permit_lift_no_flood=("LIFT_NO_FLOOD", "max"),        
        permit_ancillary=("ANCILLARY", "max"),                
        permit_lift=("LIFT", "max"),  # 11-13: lift-rule flag
        permit_n_classifiers=("N_CLASSIFIERS", "max"),        
        permit_cl_home_addition=("CL_HOME_ADDITION", "max"),  
        permit_cl_remodel=("CL_REMODEL", "max"),              
        permit_cl_foundations=("CL_FOUNDATIONS", "max"),      
        permit_cl_demolition=("CL_DEMOLITION", "max"),        
        permit_blockgroup=("CENSUSBLOCKGROUPFIPS_PERMIT", first_nonblank),
        permit_longitude=("LONGITUDE_PERMIT", "first"),
        permit_latitude=("LATITUDE_PERMIT", "first"),
    )
    linked["permit_blockgroup"] = linked["permit_blockgroup"].fillna("").astype(str)
    linked = linked.merge(text, on="attomid", how="left")  # 11-15: permit text
    linked["permit_elevated"] = 1
    return linked


def backfill_geography(result: pd.DataFrame, nfhl: str | None, state: str) -> pd.DataFrame:
# Some ATTOM parcels have no coordinates (ATTOM's geocode failed), so no block group and no NFHL zone, and they cannot reach the block-group or zone tiers of the NFIP match. 
# For permit parcels only, fill the coordinates from the permit's Census geocode and, with  --nfhl, redo the flood-zone / community join for those points.
    result["coords_backfilled_permit"] = 0
    lon = pd.to_numeric(result["longitude"], errors="coerce")
    lat = pd.to_numeric(result["latitude"], errors="coerce")
    match_col = "geocode_match" if "geocode_match" in result else ("match" if "match" in result else None)
    attom_ok = lon.notna() & lat.notna()
    if match_col:
        attom_ok &= result[match_col].fillna("").astype(str).str.strip().eq("Match")
    need = (result["permit_elevated"].eq(1) & ~attom_ok
            & result["permit_longitude"].notna() & result["permit_latitude"].notna())
    n_elev = int(result["permit_elevated"].eq(1).sum())
    n_nocoord = int((result["permit_elevated"].eq(1) & ~attom_ok).sum())
    print(f"{state}: {n_elev:,} permit-elevated properties; {n_nocoord:,} without ATTOM "
          f"coordinates; {int(need.sum()):,} backfilled from the permit geocode")
    if not need.any():
        return result

    result.loc[need, "longitude"] = result.loc[need, "permit_longitude"].astype(float)
    result.loc[need, "latitude"] = result.loc[need, "permit_latitude"].astype(float)
    if match_col:
        result.loc[need, match_col] = "Match"
    result.loc[need, "coords_backfilled_permit"] = 1
    if not nfhl:
        print(f"{state}: --nfhl not given, backfilled points keep no flood zone")
        return result

    import geopandas as gpd
    from attom_nfhl import (COMMUNITY_FIELDS, FLOOD_FIELDS, attach_firm_dates, find_layer,
                            normalize_community_id, resolve_nfhl, spatial_attributes)
    dataset = resolve_nfhl(Path(nfhl), state.lower())
    points = gpd.GeoDataFrame(
        result.loc[need, ["attomid"]].copy(),
        geometry=gpd.points_from_xy(result.loc[need, "longitude"], result.loc[need, "latitude"]),
        crs="EPSG:4326")
    # read only the map tiles around the points; the full state layer is huge
    minx, miny, maxx, maxy = points.total_bounds
    bbox = (minx - 0.05, miny - 0.05, maxx + 0.05, maxy + 0.05)
    flood_layer, community_layer = find_layer(dataset, "S_FLD_HAZ_AR"), find_layer(dataset, "S_POL_AR")
    flood_polygons = gpd.read_file(dataset, layer=flood_layer, engine="pyogrio", bbox=bbox)
    community_polygons = gpd.read_file(dataset, layer=community_layer, engine="pyogrio", bbox=bbox)

    flood = spatial_attributes(points, flood_polygons, FLOOD_FIELDS, "flood")
    flood = flood.rename(columns={"dfirm_id": "flood_dfirm_id"})
    community = spatial_attributes(points, community_polygons, COMMUNITY_FIELDS, "community")
    community = community.rename(columns={"dfirm_id": "community_dfirm_id"})
    community = attach_firm_dates(community, dataset)
    fill = flood.merge(community, on="attomid", how="outer").set_index("attomid")
    for column in ("static_bfe", "depth"):
        if column in fill:
            fill.loc[pd.to_numeric(fill[column], errors="coerce") <= -9990, column] = pd.NA
    fill["nfhl_flood_matched"] = fill["flood_candidate_count"].fillna(0).gt(0)
    fill["nfhl_community_matched"] = fill["community_candidate_count"].fillna(0).gt(0)
    community_id = "cid" if "cid" in fill else "comm_no"
    fill["nfip_community_id"] = normalize_community_id(fill[community_id].fillna("").astype(str))

    # write the joined fields back onto the backfilled rows only
    idx = result.index[need]
    keyed = result.loc[idx, "attomid"].astype(str)
    for column in fill.columns:
        if column not in result.columns:
            result[column] = pd.NA
        result.loc[idx, column] = keyed.map(fill[column]).values
    print(f"{state}: NFHL join on backfilled points -> "
          f"{int(fill['nfhl_flood_matched'].sum()):,} with a flood zone, "
          f"{int(fill['nfhl_community_matched'].sum()):,} with a community")
    return result


def apply_loose_tiers(con: duckdb.DuckDBPyConnection, permits: pd.DataFrame, attom: pd.DataFrame,
                      value_columns: list[str], jw_threshold: float, jw_margin: float, state: str) -> pd.DataFrame:
    before = int((permits["attom_match_tier"] != "unmatched").sum())

    # rung 7: loose key, unique in the ZIP; then undo pairs whose directions disagree
    permits = apply_temporal_match(permits, attom, value_columns, ["loose_key", "zip_clean"],
                                   ["loose_key", "zip_clean"], "loose_key", True)
    permit_dir = street_direction(permits["addr_clean"])
    attom_dir = permits["attom_dir"].fillna("").astype(str)
    conflict = (permits["attom_match_tier"].eq("loose_key") & permit_dir.ne("") & attom_dir.ne("")
                & (permit_dir != attom_dir))
    permits.loc[conflict, value_columns + ["attom_value_asof"]] = pd.NA
    permits.loc[conflict, "attom_match_tier"] = "unmatched"
    n_loose = int(permits["attom_match_tier"].eq("loose_key").sum())

    # rung 8: block on house number + ZIP, Jaro-Winkler on the street string; a prefix  hit (ATTOM street starts the permit street) counts as 1
    left = permits.loc[permits["attom_match_tier"].eq("unmatched"), ["permit_row_id", "addr_clean", "zip_clean"]].copy()
    left["house_number"] = left["addr_clean"].str.extract(r"^(\d+[a-z]?)\s")[0]
    left["street"] = street_string(left["addr_clean"])
    left = left[left["house_number"].notna() & left["zip_clean"].ne("") & left["street"].str.len().ge(3)]
    right = attom[["jw_key", "addr_clean", "zip_clean", "attom_street"]].drop_duplicates("jw_key").copy()
    right["house_number"] = right["addr_clean"].str.extract(r"^(\d+[a-z]?)\s")[0]
    right = right[right["house_number"].notna()]
    con.register("jw_left", left[["permit_row_id", "house_number", "zip_clean", "street"]])
    con.register("jw_right", right[["jw_key", "house_number", "zip_clean", "attom_street"]])
    picks = con.execute(f"""
        WITH cand AS (
          SELECT l.permit_row_id, r.jw_key,
                 CASE WHEN length(r.attom_street) >= 4 AND starts_with(l.street, r.attom_street) THEN 1.0
                      ELSE jaro_winkler_similarity(l.street, r.attom_street) END score
          FROM jw_left l JOIN jw_right r ON r.zip_clean = l.zip_clean AND r.house_number = l.house_number
        ), ranked AS (
          SELECT *, row_number() OVER (PARTITION BY permit_row_id ORDER BY score DESC, jw_key) rk FROM cand
        ), runner AS (
          SELECT permit_row_id, max(score) runner_up FROM ranked WHERE rk = 2 GROUP BY 1
        )
        SELECT b.permit_row_id, b.jw_key FROM ranked b LEFT JOIN runner u USING (permit_row_id)
        WHERE b.rk = 1 AND b.score >= {jw_threshold} AND (u.runner_up IS NULL OR b.score - u.runner_up >= {jw_margin})
    """).df()
    con.unregister("jw_left")
    con.unregister("jw_right")
    chosen = permits["permit_row_id"].map(picks.set_index("permit_row_id")["jw_key"]) if len(picks) else pd.Series("", index=permits.index)
    permits["jw_key"] = chosen.fillna("").astype(str)
    permits = apply_temporal_match(permits, attom, value_columns, ["jw_key", "zip_clean"],
                                   ["jw_key", "zip_clean"], "jaro_winkler", False)
    n_jw = int(permits["attom_match_tier"].eq("jaro_winkler").sum())
    print(f"{state}: loose rungs added {n_loose:,} (loose_key) + {n_jw:,} (jaro_winkler) "
          f"to {before:,} exact matches")
    return permits


def main() -> None:
    args = parse_args()
    state = args.state.upper()
    data = Path(args.data)

    permits_path = Path(args.permits) if args.permits else data / "clean" / "permit_elevations_zipfilled.dta"
    attom_input = args.attom
    out_path = Path(args.out)
    permits_out = Path(args.permits_out)

    con = open_duckdb(args)

    # bring in this state's elevation permits
    permits = load_permits(con, permits_path, state)

    # a couple of states have no elevation permits at all; skip the match and
    # carry an empty permit frame into the property join below
    if len(permits) == 0:
        for column, dtype in [("ATTOMID", "string"), ("PERMIT_ID", "string"),
                              ("permit_year", "float64"), ("attom_match_tier", "string")]:
            permits[column] = pd.Series(dtype=dtype)
        print(f"{state}: 0 permits")
    else:
        # work out when each elevation happened and which county it sits in
        add_permit_dates(permits)
        if "PERMIT_ID" not in permits.columns:   # geocode_permits.py adds the id; a pre-geocode file lacks it
            permits["PERMIT_ID"] = [f"row_{i}" for i in range(len(permits))]
        state_fips = permits["FIPS_STATE"].astype(str).str.replace(r"\.0$", "", regex=True).str.zfill(2)
        county_fips = permits["FIPS_COUNTY"].astype(str).str.replace(r"\.0$", "", regex=True).str.zfill(3)
        permits["county_fips"] = state_fips + county_fips

        # build the three address keys and the zip key the match ladder runs on
        permits["permit_row_id"] = np.arange(len(permits))
        permits["addr_clean"] = clean_address(permits["STREET_ADDRESS"], permits["LOCALITY"], permits["STATE"])
        permits["zip_clean"] = recover_zip(permits["ZIPCODE"], permits["STREET_ADDRESS"])
        permits["addr_nosuffix"] = (permits["addr_clean"]
                                    .str.replace(rf'\s+({STREET_SUFFIXES})$', "", regex=True).str.strip()
                                    .str.replace(r'\s+(apt|unit|ste)\s+.*$', '', regex=True).str.strip())
        permits["addr_compact"] = permits["addr_nosuffix"].str.replace(" ", "", regex=False)
        # ATTOM's own property id on the permit, the first match key; kept as ATTOMID_PERMIT
        # because the matched record's id lands in ATTOMID below
        permits["attomid_key"] = clean_id(permits.get("ATTOMID", pd.Series("", index=permits.index))).fillna("")
        permits["attomid_key"] = permits["attomid_key"].where(permits["attomid_key"].str.fullmatch(r"\d+"), "")
        permits["ATTOMID_PERMIT"] = permits["attomid_key"]
        permits = permits.drop(columns=["ATTOMID"], errors="ignore")

        # pull the matching ATTOM records and clean their addresses the same way
        schema, _ = attom_column_map(con, attom_input)
        loose = not args.exact_only  
        attom = load_attom(con, attom_input, schema, permits, state_fips.iloc[0], loose=loose)

        if loose:
            for frame in (permits, attom):
                frame["loose_key"] = loose_key(frame["addr_clean"])
                frame["jw_key"] = ""
            attom["attom_dir"] = street_direction(attom["addr_clean"])
            attom["attom_street"] = street_string(attom["addr_clean"])
            attom["jw_key"] = clean_id(attom["ATTOMID"])

        # start every permit off unmatched, with blank columns waiting to be filled
        value_columns = [c for c in attom.columns if c not in KEY_COLUMNS]
        for column in value_columns:
            permits[column] = pd.Series(pd.NA, index=permits.index, dtype="object")
        permits["attom_match_tier"] = "unmatched"
        permits["attom_value_asof"] = pd.Series(pd.NA, index=permits.index, dtype="object")

        # ATTOM's own id first, then the address ladder for permits without one; each tier
        # only picks up what the tighter ones left behind
        permits = apply_temporal_match(permits, attom, value_columns, ["attomid_key"], ["attomid_key"], "attomid", False)
        print(f"{state}: {int(permits['attom_match_tier'].eq('attomid').sum()):,} of {len(permits):,} permits "
              f"linked on ATTOMID ({int(permits['attomid_key'].ne('').sum()):,} carry one)")
        for permit_keys, attom_keys, tier, require_unique in MATCH_TIERS:
            permits = apply_temporal_match(permits, attom, value_columns,
                                           permit_keys, attom_keys, tier, require_unique)
        if loose:
            permits = apply_loose_tiers(con, permits, attom, value_columns, args.jw_threshold, args.jw_margin, state)

        # where the permit had no zip but the matched ATTOM record does, borrow theirs
        attom_zip = permits["attom_zipcode"].fillna("").astype(str).str.extract(r"^(\d{5})", expand=False).fillna("")
        borrowed = permits["zip_clean"].eq("") & attom_zip.ne("") & permits["attom_match_tier"].ne("unmatched")
        permits.loc[borrowed, "zip_clean"] = attom_zip[borrowed]
        permits.loc[borrowed, "ZIPCODE"] = attom_zip[borrowed]
        if "ZIPCODE_SOURCE" not in permits.columns:
            permits["ZIPCODE_SOURCE"] = ""
        permits.loc[borrowed, "ZIPCODE_SOURCE"] = "attom"

        # the value columns came back as objects, so make them numbers again
        for column in ["TAXASSESSEDVALUETOTAL", "TAXASSESSEDVALUEIMPROVEMENTS", "PREVIOUSASSESSEDVALUE",
                       "YEARBUILT", "YEARBUILTEFFECTIVE", "attom_assessment_year", "PROJECT_VALUE"]:
            if column not in permits.columns:
                permits[column] = np.nan
            permits[column] = pd.to_numeric(permits[column], errors="coerce")

        # the headline property value, falling back to the prior year where needed
        permits["pre_flood_assessed_value"] = permits["TAXASSESSEDVALUETOTAL"].fillna(permits["PREVIOUSASSESSEDVALUE"])
        permits["prop_value"] = permits["pre_flood_assessed_value"]

        # how the house was worth against what the elevation cost
        usable = ((permits["prop_value"] > 0) & (permits["PROJECT_VALUE"] > 0)).fillna(False)
        permits["val_cost_ratio"] = np.where(usable, permits["prop_value"] / permits["PROJECT_VALUE"], np.nan)
        permits["attom_has_blockgroup"] = (
            permits["censusblockgroupfips"].fillna("").astype(str).str.len() == 12).astype(int)

        # save the matched permits; diagnostics are generated separately in descriptives
        permits = reorder_columns(permits)
        permits.to_parquet(permits_out, index=False)

        matched = int((permits["attom_match_tier"] != "unmatched").sum())
        print(f"{state}: {len(permits):,} permits, {matched:,} matched "
              f"({matched / len(permits):.0%}), saved {permits_out.name}")

    # collapse the matched permits to property level and hang them off the
    # ATTOM--NFHL master; every property survives, permit columns fill where matched
    linked = collapse_to_properties(permits)
    attom_nfhl = pd.read_parquet(args.attom_nfhl)
    attom_nfhl["attomid"] = clean_id(attom_nfhl["attomid"])
    result = attom_nfhl.merge(linked, on="attomid", how="left", validate="one_to_one")

    # properties with no permit are not elevated rather than unknown
    result["permit_elevated"] = result["permit_elevated"].fillna(0).astype("int8")
    result["permit_n_properties"] = result["permit_n_properties"].fillna(0).astype("int16")
    result["permit_merge_status"] = result["permit_elevated"].map({0: 1, 1: 3}).astype("int8")
    result["permit_blockgroup"] = result["permit_blockgroup"].fillna("").astype(str)

    # 2026-09-06 additions: coordinates, block group and flood zone for Builty-elevated houses that ATTOM could not geocode
    result = backfill_geography(result, args.nfhl, state)

    result.to_parquet(out_path, index=False)
    print(f"{state}: {len(result):,} ATTOM properties, "
          f"{int(result['permit_elevated'].sum()):,} with an elevation permit, saved {out_path.name}")


if __name__ == "__main__":
    main()
