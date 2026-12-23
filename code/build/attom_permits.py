"""
Authors: Anna Li, Vendela Norman
Date: 2026-12-23

Links ATTOM building permits (screened to home elevations by clean_permits.do) onto the
ATTOM property file. Join by ATTOMID. then, do address and follow the tiers that Builty did.
Before the match, missing permit ZIP codes are filled and each permit address takes its block
group and coordinates from the address store. After it, the matched permits take the property's
house characteristics, and every state's matched permits are written to build/permit_homes.dta,
one row per permit address, for impute_elev_cost.do. The foundation type is not in the geocoded
panel and is read from the raw ATTOM property file, which therefore has to be on the machine.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
import tempfile
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

# address preparation and the address store live in prepare/ (one flat folder on the cluster)
sys.path[:0] = [str(Path(__file__).resolve().parent.parent / "prepare"), str(Path(__file__).resolve().parent)]
from geocode_addresses import clean_text, prepare_addresses, store_dir  # noqa: E402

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

# Jaro-Winkler rung: the best street must score at least the threshold and beat the runner-up by the margin
JW_THRESHOLD = 0.90
JW_MARGIN = 0.05

# the geocoded panel's columns under the names the match works with
ATTOM_COLUMNS = """
    property_address_full, zip AS attom_zipcode, countycode, attomid AS "ATTOMID",
    assessed_value_total AS "TAXASSESSEDVALUETOTAL",
    assessed_value_improvements AS "TAXASSESSEDVALUEIMPROVEMENTS",
    previous_assessed_value AS "PREVIOUSASSESSEDVALUE", year AS "TAXYEARASSESSED",
    construction_year AS "YEARBUILT", construction_year AS "YEARBUILTEFFECTIVE",
    censusblockgroupfips, geocode_match, longitude, latitude"""

# build/permit_homes.dta: the matched permits' columns under the names impute_elev_cost.do reads
HOME_COLUMNS = """
    STATE AS state,
    -- ATTOM leaves the county code blank on some permits: the state code is filled from the state's other permits
    coalesce(nullif(trim(FIPS_STATE), ''), max(nullif(trim(FIPS_STATE), '')) OVER (PARTITION BY STATE)) AS fips_state,
    COUNTY AS county, FIPS_COUNTY AS fips_county, ZIPCODE AS zipcode, LOCALITY AS locality,
    STREET_ADDRESS AS street_address, cast(ATTOMID AS varchar) AS attomid, attom_match_tier,
    ELEVATION AS elevation, ELEV_YEAR AS elev_year, ELEV_COST AS elev_cost, YEAR_ISSUED AS year_issued,
    TOTAL_FEES AS total_fees, FUNDING_TYPE AS funding_type, NEW_CONSTRUCTION AS new_construction,
    RESIDENTIAL AS residential, COMMERCIAL AS commercial, MOBILE_HOME AS mobile_home, REMODEL AS remodel,
    HOME_ADDITION AS home_addition, FOUNDATIONS AS foundations, DEMOLITION AS demolition,
    N_PERMITS AS n_permits, STATUS AS status, PERMIT_SUBTYPE AS permit_subtype, ELEV_DESCRIPTION AS elev_description,
    area_building, area_lot_acres, bedrooms, baths, construction_year, foundation"""

HOME_LABELS = {
    "state": "State", "fips_state": "State FIPS", "county": "County name", "fips_county": "County FIPS",
    "zipcode": "ZIP code", "locality": "Site address city", "street_address": "Street address",
    "attomid": "ATTOM property ID matched to the permit address (empty if unmatched)",
    "attom_match_tier": "How the permit was matched to the ATTOM property",
    "elevation": "Text states a lift of the existing house (any permit)",
    "elev_year": "Elevation event year: finaled, else last status, else issue year",
    "elev_cost": "Contractor's job value estimate on the lift permit, trade permits aside (2023 $)",
    "year_issued": "Permit issue year",
    "total_fees": "Permit fees (2023 $)",
    "funding_type": "Funding source (from permit text)",
    "new_construction": "Elevated new construction (any permit)",
    "residential": "ATTOM classifier RESIDENTIAL on some permit",
    "commercial": "ATTOM classifier COMMERCIAL or COMMERCIAL RENOVATION on some permit",
    "mobile_home": "ATTOM classifier MOBILE HOMES on some permit",
    "remodel": "ATTOM classifier bathroom, kitchen or multi-room remodel on some permit",
    "home_addition": "ATTOM classifier HOME ADDITION on some permit",
    "foundations": "ATTOM classifier FOUNDATIONS on some permit",
    "demolition": "ATTOM classifier DEMOLITION on some permit",
    "n_permits": "ATTOM permits at this address",
    "status": "Permit status (snapshot on the permit record)",
    "permit_subtype": "Permit type - subtype",
    "elev_description": "Permit description",
    "area_building": "ATTOM building area (sq ft), latest tax year with a value",
    "area_lot_acres": "ATTOM lot size (acres), latest tax year with a value",
    "bedrooms": "ATTOM bedrooms, latest tax year with a value",
    "baths": "ATTOM baths, latest tax year with a value",
    "construction_year": "ATTOM construction year",
    "foundation": "ATTOM foundation type, earliest tax year with a code",
}

# funding source codes set in clean_permits.do
FUNDING = {1: "fema", 2: "bbb", 3: "fma", 4: "hmgp"}

# ATTOM's foundation codes (catalog of elements, tax assessor codes); 0 and 999 are unknown
FOUNDATION = {
    1: "No foundation", 100: "Slab", 101: "Concrete beam and slab", 105: "Concrete", 110: "Mud sill", 115: "Earth",
    120: "Crossed walls", 200: "Footing", 201: "Footing, continuous", 202: "Footing, spread", 300: "Pile",
    301: "Pile, concrete", 302: "Pile, wood", 400: "Pier or post and beam", 401: "Pier or post, wood",
    403: "Open piers", 404: "Closed piers", 501: "Raised", 510: "Stem wall or crawlspace", 920: "Wood",
    921: "Stone", 922: "Masonry", 923: "Block", 924: "Brick", 930: "Retaining wall",
}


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
    parser.add_argument("--raw-attom", default=None, help="attom_{state}.parquet, the raw property file (foundation type)")
    parser.add_argument("--attom-nfhl", default=None, help="{state}_attom_nfhl.parquet, the property master")
    parser.add_argument("--nfhl", default=None,
                        help="NFHL .gdb or folder of state-FIPS subfolders; when given, backfilled "
                             "points get a flood zone and community the same way attom_nfhl.py does")
    parser.add_argument("--out", default=None)
    parser.add_argument("--permits-out", default=None)
    parser.add_argument("--tmp", default=None, help="DuckDB spill directory (default: under the system temp folder).")
    parser.add_argument("--threads", default=8, type=int)
    parser.add_argument("--memory", default="16GB")
    args = parser.parse_args()
    # Every path defaults to its place under the data root, so master.do passes the root and the state only
    data, st = Path(args.data), args.state.lower()
    match = data / "build" / "nfip_attom_pipeline_v2"
    args.attom = args.attom or str(match / "geocoded" / f"{st}_attom_geocoded.parquet")
    args.raw_attom = args.raw_attom or str(data / "raw" / "attom" / f"attom_{st}.parquet")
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


def valid_zip(values: pd.Series) -> pd.Series:
    # Keep only a clean 5-digit ZIP, with the common 00000 case dropped.
    extracted = clean_text(values).str.extract(r"^(\d{5})(?:-\d{4})?$", expand=False).fillna("")
    return extracted.mask(extracted == "00000", "")


def address_key(street: pd.Series, city: pd.Series, state: pd.Series) -> pd.Series:
    # Stable ID for a street-city-state combo to track same-address matches
    joined = (clean_text(street).str.lower() + "|" + clean_text(city).str.lower()
              + "|" + clean_text(state).str.lower())
    return joined.map(lambda value: hashlib.md5(value.encode("utf-8")).hexdigest()[:16])


def fill_zip_and_geography(frame: pd.DataFrame, data: Path) -> pd.DataFrame:
    # fills the missing ZIPs in stages, and gives every permit address its block group and
    # coordinates from the address store, which place houses ATTOM could not geocode

    # A stable ID built from the address keys, so later review files stay reproducible.
    property_key = (clean_text(frame["state"]).str.lower() + "|" + clean_text(frame["county"]).str.lower()
                    + "|" + clean_text(frame["street_address"]).str.lower())
    base_id = property_key.map(
        lambda value: "property_" + hashlib.sha256(value.encode("utf-8")).hexdigest()[:20]
    )
    occurrence = frame.groupby(base_id, sort=False).cumcount()
    frame["permit_id"] = base_id + occurrence.map(lambda value: f"_{value + 1:02d}")

    # Start by normalizing the raw address and ZIP fields so the easy fill rules are
    # consistent across the whole frame.
    frame["street_address_original"] = frame["street_address"].fillna("").astype(str)
    frame["street_address"] = clean_text(frame["street_address_original"])
    frame["zipcode_original"] = clean_text(frame["zipcode"])
    frame["zipcode"] = valid_zip(frame["zipcode_original"])
    frame["zipcode_source"] = "unresolved"
    frame.loc[frame["zipcode"].ne(""), "zipcode_source"] = "existing"

    # First pass: pull a ZIP directly out of the street text when it is clearly embedded.
    embedded = clean_text(frame["street_address"]).str.extract(
        r"\b(\d{5})(?:-\d{4})?\b", expand=False
    ).fillna("")
    fill = frame["zipcode"].eq("") & embedded.ne("") & embedded.ne("00000")
    frame.loc[fill, "zipcode"] = embedded[fill]
    frame.loc[fill, "zipcode_source"] = "address_text"

    # Second pass: if the same street-city-state combo has one unique ZIP, use that.
    frame["address_id"] = address_key(frame["street_address"], frame["locality"], frame["state"])
    known = frame.loc[frame["zipcode"].ne(""), ["address_id", "zipcode"]].drop_duplicates()
    counts = known.groupby("address_id")["zipcode"].nunique()
    unique_ids = counts[counts.eq(1)].index
    known = known[known["address_id"].isin(unique_ids)].drop_duplicates("address_id")
    same_address = frame[["address_id"]].merge(known, on="address_id", how="left")["zipcode"].fillna("")
    fill = frame["zipcode"].eq("") & same_address.ne("")
    frame.loc[fill, "zipcode"] = same_address[fill]
    frame.loc[fill, "zipcode_source"] = "same_address"

    # Third pass: the Census answer for every permit with a street address, so all of them
    # get a block group and coordinates, looked up in the address store by its address key
    prepared = prepare_addresses(frame["street_address"], frame["locality"], frame["state"])
    frame["census_key"] = prepared["key"].where(prepared["street"].ne(""), "")
    # Only the permits' own rows are read from the stores, which hold every ATTOM address
    keys = frame.loc[frame["census_key"].ne(""), ["census_key"]].drop_duplicates()
    stores = store_dir(data) / "*_addresses.parquet"
    cache = duckdb.sql(f"""
        SELECT key, match, match_type, zipcode_census, blockgroup_census, longitude_census, latitude_census
        FROM read_parquet('{stores}') WHERE key IN (SELECT census_key FROM keys) ORDER BY key
    """).df()
    results = cache.rename(columns={"key": "census_key", "match": "zipcode_census_match",
                                    "match_type": "zipcode_census_match_type"})
    frame = frame.merge(results, on="census_key", how="left")
    has_key = frame["census_key"].ne("")
    uncached = has_key & ~frame["census_key"].isin(cache["key"])
    print(f"{uncached.sum():,} of {has_key.sum():,} permit addresses are not in the geocode store"
          + (" -- rerun prepare/geocode_addresses.py" if uncached.any() else ""))
    frame = frame.drop(columns="census_key")
    for column in ["zipcode_census_match", "zipcode_census_match_type"]:
        frame[column] = frame[column].fillna("")
    fill = frame["zipcode"].eq("") & frame["zipcode_census"].fillna("").ne("")
    frame.loc[fill, "zipcode"] = frame.loc[fill, "zipcode_census"]
    frame.loc[fill, "zipcode_source"] = "census"
    frame = frame.drop(columns="zipcode_census")
    # block group and coordinates for every geocoded permit
    frame["censusblockgroupfips_permit"] = frame.pop("blockgroup_census").fillna("")
    frame["longitude_permit"] = frame.pop("longitude_census")
    frame["latitude_permit"] = frame.pop("latitude_census")
    frame["geocode_match_permit"] = frame["zipcode_census_match"]

    # A few states use leading-zero ZIPs. If the state name is embedded with a 4-digit
    # suffix, we pad it back to a 5-digit ZIP.
    zero_prefix_states = {"CT", "MA", "ME", "NH", "NJ", "RI", "VT"}
    padded_zip = pd.Series("", index=frame.index)
    for index in frame.index[frame["zipcode"].eq("") & frame["state"].isin(zero_prefix_states)]:
        match = re.search(
            rf"\b{re.escape(str(frame.at[index, 'state']))}\s+(\d{{4}})\s*$",
            str(frame.at[index, "street_address"]),
            flags=re.IGNORECASE,
        )
        if match and match.group(1) != "0000":
            padded_zip.at[index] = "0" + match.group(1)
    fill = frame["zipcode"].eq("") & padded_zip.ne("")
    frame.loc[fill, "zipcode"] = padded_zip[fill]
    frame.loc[fill, "zipcode_source"] = "address_text_padded"

    print(frame["zipcode_source"].value_counts(dropna=False).to_string())
    print(f"{frame['censusblockgroupfips_permit'].ne('').sum():,} of {len(frame):,} permit addresses with a block group")
    return frame.drop(columns="address_id")


def load_permits(path: Path, state: str, data: Path) -> pd.DataFrame:
    # read the permit elevation file, keep this state's rows and fill their ZIPs and geography
    permits = pd.read_stata(path, convert_categoricals=False)
    permits = permits[permits["state"].fillna("").str.upper().eq(state)].reset_index(drop=True)
    permits = fill_zip_and_geography(permits, data)
    permits.columns = [column.upper() for column in permits.columns]
    return permits


def add_permit_dates(permits: pd.DataFrame) -> None:
    # the permit file gives one ELEV_YEAR per address
    permits["permit_year"] = pd.to_numeric(permits["ELEV_YEAR"], errors="coerce")
    permits["permit_date"] = pd.to_datetime(
        permits["permit_year"].astype("Int64").astype(str) + "-01-01", errors="coerce")


def load_attom(con: duckdb.DuckDBPyConnection, attom_input: str,
               permits: pd.DataFrame, state_fips: str) -> pd.DataFrame:
    # ATTOM has tens of millions of rows and we only care about the oens that show up with permits.
    #ATTOMID or exact address: come back with every assessment year
    #loose house-number + ZIP block: choose the latest assessment year, since the loose rungs only need the address and the id
    keys = permits[["addr_clean", "addr_nosuffix", "addr_compact", "zip_clean", "attomid_key"]].copy()
    keys["house_number"] = keys["addr_clean"].str.extract(r"^(\d+[a-z]?)\s")[0].fillna("")
    con.register("permit_keys", keys.drop_duplicates())
    clean = addr_clean_sql("property_address_full")
    rows = f"""
        SELECT {ATTOM_COLUMNS},
               {clean} AS addr_clean,
               {addr_nosuffix_sql(clean)} AS addr_nosuffix,
               {addr_compact_sql(clean)} AS addr_compact,
               {zip_clean_sql("zip")} AS zip_clean,
               {county_clean_sql("countycode", state_fips)} AS attom_county_fips,
               1 AS attom_record_present
        FROM read_parquet({quote_sql(attom_input)})
        WHERE property_address_full IS NOT NULL AND trim(property_address_full) != ''
    """
    exact_hit = """(cast("ATTOMID" AS varchar) IN (SELECT attomid_key FROM permit_keys WHERE attomid_key != '')
                    OR addr_clean IN (SELECT addr_clean FROM permit_keys)
                    OR addr_nosuffix IN (SELECT addr_nosuffix FROM permit_keys)
                    OR addr_compact IN (SELECT addr_compact FROM permit_keys))"""
    attom = con.execute(f"SELECT * FROM ({rows}) WHERE {exact_hit}").df()
    print(f"ATTOM rows on the id and exact keys: {len(attom):,} ({attom['ATTOMID'].nunique():,} properties)")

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

    attom = attom.drop(columns=["property_address_full", "countycode"])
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
             "attom_has_blockgroup", "ELEV_COST", "val_cost_ratio"]
    ordered = [c for c in front if c in permits.columns]
    rest = [c for c in permits.columns if c not in ordered]
    return permits[ordered + rest].sort_values(["county_fips", "permit_year"]).reset_index(drop=True)


def add_house_characteristics(con: duckdb.DuckDBPyConnection, permits: pd.DataFrame,
                              attom_input: str, raw_attom: str) -> pd.DataFrame:
    # the matched property's building area, lot size, bedrooms, baths, construction year and foundation
    homes = pd.DataFrame({"attomid": clean_id(permits["ATTOMID"])})
    con.register("permit_homes", homes.dropna().drop_duplicates())
    # the ATTOM file is property x tax year: take each characteristic from the latest year that has it
    house = con.execute(f"""
        WITH a AS (
            SELECT cast(attomid AS varchar) AS attomid,
                   arg_max(area_building, year) FILTER (WHERE area_building > 0) AS area_building,
                   arg_max(area_lot_acres, year) FILTER (WHERE area_lot_acres > 0) AS area_lot_acres,
                   arg_max(bedrooms, year) FILTER (WHERE bedrooms > 0) AS bedrooms,
                   arg_max(baths, year) FILTER (WHERE baths > 0) AS baths,
                   max(construction_year) AS construction_year
            FROM read_parquet({quote_sql(attom_input)})
            WHERE cast(attomid AS varchar) IN (SELECT attomid FROM permit_homes)
            GROUP BY 1
        ), f AS (
            -- the earliest code is the closest the assessor record comes to the foundation before the lift
            SELECT cast(ATTOMID AS varchar) AS attomid,
                   arg_min(cast(FOUNDATION AS integer), TAXYEARASSESSED) AS foundation
            FROM read_parquet({quote_sql(raw_attom)})
            WHERE cast(ATTOMID AS varchar) IN (SELECT attomid FROM permit_homes)
              AND try_cast(FOUNDATION AS integer) NOT IN (0, 999) AND TAXYEARASSESSED > 0
            GROUP BY 1
        )
        SELECT a.*, f.foundation FROM a LEFT JOIN f USING (attomid)
    """).df()
    con.unregister("permit_homes")
    return pd.concat([permits, homes.merge(house, on="attomid", how="left").drop(columns="attomid")], axis=1)


def save_permit_homes(folder: Path, path: Path) -> None:
    # every state's matched permits in one Stata file, one row per permit address
    homes = duckdb.sql(f"""
        SELECT {HOME_COLUMNS}
        FROM read_parquet({quote_sql(str(folder / "*_permits_matched.parquet"))}, union_by_name = true)
        ORDER BY state, fips_county, street_address
    """).df()
    text = [c for c in homes.columns if not pd.api.types.is_numeric_dtype(homes[c])]
    for c in text:
        homes[c] = homes[c].astype(object).where(homes[c].notna(), "")
    homes.to_stata(path, write_index=False, version=118, convert_strl=["elev_description"],
                   variable_labels=HOME_LABELS, value_labels={"foundation": FOUNDATION, "funding_type": FUNDING})
    print(f"{len(homes):,} permit addresses, {homes['attomid'].ne('').sum():,} matched to ATTOM, "
          f"{homes['area_building'].notna().sum():,} with building area, saved {path.name}")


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
    # flags, years, classifier counts and the declared project value from clean_permits.do, as numbers
    for column in ["NEW_CONSTRUCTION", "ELEV_COST", "FUNDING_TYPE", "YEAR_ISSUED", "HOME_ADDITION",
                   "REMODEL", "FOUNDATIONS", "DEMOLITION", "LONGITUDE_PERMIT", "LATITUDE_PERMIT"]:
        permits[column] = pd.to_numeric(permits[column], errors="coerce")
    permits["STATUS"] = permits["STATUS"].fillna("").astype(str).str.strip()
    permits.loc[permits["ELEV_COST"] <= 0, "ELEV_COST"] = np.nan
    permits["CENSUSBLOCKGROUPFIPS_PERMIT"] = permits["CENSUSBLOCKGROUPFIPS_PERMIT"].fillna("").astype(str)
    # coordinates only count when the permit's Census geocode was a match
    geo_ok = permits["GEOCODE_MATCH_PERMIT"].fillna("").astype(str).str.strip().eq("Match")
    permits.loc[~geo_ok, ["LONGITUDE_PERMIT", "LATITUDE_PERMIT"]] = np.nan
    permits.loc[~geo_ok, "CENSUSBLOCKGROUPFIPS_PERMIT"] = ""

    # the construction year comes from the matched ATTOM record, so a state without permits has none
    yearbuilt = pd.to_numeric(permits.get("YEARBUILT"), errors="coerce")
    permits["BUILT_AT_PERMIT"] = ((permits["elevation_year"] <= yearbuilt + 1)
                                  & (yearbuilt > 1700)).astype(float)
    permits.loc[permits["elevation_year"].isna() | yearbuilt.isna(), "BUILT_AT_PERMIT"] = np.nan

    # permit description and subtype text carried to the property, earliest event year first
    text = (permits.sort_values("elevation_year", kind="stable").groupby("attomid", as_index=False)
            .agg(elev_description=("ELEV_DESCRIPTION", join_text), permit_subtype=("PERMIT_SUBTYPE", join_text)))

    linked = permits.groupby("attomid", as_index=False).agg(
        elev_year=("elevation_year", "min"),
        permit_n_properties=("PERMIT_ID", "nunique"),
        permit_attom_match_tier=("attom_match_tier", "first"),
        permit_new_construction=("NEW_CONSTRUCTION", "max"),
        permit_built_at_permit=("BUILT_AT_PERMIT", "max"),
        elev_cost=("ELEV_COST", "max"),
        permit_funding_type=("FUNDING_TYPE", "max"),
        permit_year_issued=("YEAR_ISSUED", "min"),
        permit_status=("STATUS", first_nonblank),
        permit_home_addition=("HOME_ADDITION", "max"),  
        permit_remodel=("REMODEL", "max"),              
        permit_foundations=("FOUNDATIONS", "max"),      
        permit_demolition=("DEMOLITION", "max"),        
        permit_blockgroup=("CENSUSBLOCKGROUPFIPS_PERMIT", first_nonblank),
        permit_longitude=("LONGITUDE_PERMIT", "first"),
        permit_latitude=("LATITUDE_PERMIT", "first"),
    )
    linked["permit_blockgroup"] = linked["permit_blockgroup"].fillna("").astype(str)
    linked = linked.merge(text, on="attomid", how="left")  # 11-15: permit text
    linked["elevation"] = 1
    return linked


def backfill_geography(result: pd.DataFrame, nfhl: str, state: str) -> pd.DataFrame:
# Some ATTOM parcels have no coordinates (ATTOM's geocode failed), so no block group and no NFHL zone, and they cannot reach the block-group or zone tiers of the NFIP match. 
# For permit parcels only, fill the coordinates from the permit's Census geocode and, with  --nfhl, redo the flood-zone / community join for those points.
    result["coords_backfilled_permit"] = 0
    lon = pd.to_numeric(result["longitude"], errors="coerce")
    lat = pd.to_numeric(result["latitude"], errors="coerce")
    attom_ok = lon.notna() & lat.notna() & result["geocode_match"].fillna("").astype(str).str.strip().eq("Match")
    need = (result["elevation"].eq(1) & ~attom_ok
            & result["permit_longitude"].notna() & result["permit_latitude"].notna())
    n_elev = int(result["elevation"].eq(1).sum())
    n_nocoord = int((result["elevation"].eq(1) & ~attom_ok).sum())
    print(f"{state}: {n_elev:,} permit-elevated properties; {n_nocoord:,} without ATTOM "
          f"coordinates; {int(need.sum()):,} backfilled from the permit geocode")
    if not need.any():
        return result

    result.loc[need, "longitude"] = result.loc[need, "permit_longitude"].astype(float)
    result.loc[need, "latitude"] = result.loc[need, "permit_latitude"].astype(float)
    result.loc[need, "geocode_match"] = "Match"
    result.loc[need, "coords_backfilled_permit"] = 1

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
                      value_columns: list[str], state: str) -> pd.DataFrame:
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
        WHERE b.rk = 1 AND b.score >= {JW_THRESHOLD} AND (u.runner_up IS NULL OR b.score - u.runner_up >= {JW_MARGIN})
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

    permits_path = Path(args.permits) if args.permits else data / "clean" / "permit_elevations.dta"
    attom_input = args.attom
    out_path = Path(args.out)
    permits_out = Path(args.permits_out)

    con = open_duckdb(args)

    # bring in this state's elevation permits
    permits = load_permits(permits_path, state, data)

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
        permits["attomid_key"] = clean_id(permits["ATTOMID"]).fillna("")
        permits["attomid_key"] = permits["attomid_key"].where(permits["attomid_key"].str.fullmatch(r"\d+"), "")
        permits["ATTOMID_PERMIT"] = permits["attomid_key"]
        permits = permits.drop(columns="ATTOMID")

        # pull the matching ATTOM records and clean their addresses the same way
        attom = load_attom(con, attom_input, permits, state_fips.iloc[0])

        # keys for the two loose rungs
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
        permits = apply_loose_tiers(con, permits, attom, value_columns, state)

        # where the permit had no zip but the matched ATTOM record does, borrow theirs
        attom_zip = permits["attom_zipcode"].fillna("").astype(str).str.extract(r"^(\d{5})", expand=False).fillna("")
        borrowed = permits["zip_clean"].eq("") & attom_zip.ne("") & permits["attom_match_tier"].ne("unmatched")
        permits.loc[borrowed, "zip_clean"] = attom_zip[borrowed]
        permits.loc[borrowed, "ZIPCODE"] = attom_zip[borrowed]
        permits.loc[borrowed, "ZIPCODE_SOURCE"] = "attom"

        # the value columns came back as objects, so make them numbers again
        for column in ["TAXASSESSEDVALUETOTAL", "TAXASSESSEDVALUEIMPROVEMENTS", "PREVIOUSASSESSEDVALUE",
                       "YEARBUILT", "YEARBUILTEFFECTIVE", "attom_assessment_year", "ELEV_COST"]:
            permits[column] = pd.to_numeric(permits[column], errors="coerce")

        # the headline property value, falling back to the prior year where needed
        permits["pre_flood_assessed_value"] = permits["TAXASSESSEDVALUETOTAL"].fillna(permits["PREVIOUSASSESSEDVALUE"])
        permits["prop_value"] = permits["pre_flood_assessed_value"]

        # how the house was worth against what the elevation cost
        usable = ((permits["prop_value"] > 0) & (permits["ELEV_COST"] > 0)).fillna(False)
        permits["val_cost_ratio"] = np.where(usable, permits["prop_value"] / permits["ELEV_COST"], np.nan)
        permits["attom_has_blockgroup"] = (
            permits["censusblockgroupfips"].fillna("").astype(str).str.len() == 12).astype(int)

        # save the matched permits; diagnostics are generated separately in descriptives
        permits = reorder_columns(permits)
        permits = add_house_characteristics(con, permits, attom_input, args.raw_attom)
        permits.to_parquet(permits_out, index=False)
        save_permit_homes(permits_out.parent, data / "build" / "permit_homes.dta")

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
    result["elevation"] = result["elevation"].fillna(0).astype("int8")
    result["permit_n_properties"] = result["permit_n_properties"].fillna(0).astype("int16")
    result["permit_merge_status"] = result["elevation"].map({0: 1, 1: 3}).astype("int8")
    result["permit_blockgroup"] = result["permit_blockgroup"].fillna("").astype(str)

    # 2026-09-06 additions: coordinates, block group and flood zone for Builty-elevated houses that ATTOM could not geocode
    result = backfill_geography(result, args.nfhl, state)

    result.to_parquet(out_path, index=False)
    print(f"{state}: {len(result):,} ATTOM properties, "
          f"{int(result['elevation'].sum()):,} with an elevation permit, saved {out_path.name}")


if __name__ == "__main__":
    main()
