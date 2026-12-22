"""
Authors: Anna Li
Date: 2026-10-20

Description: One Census geocode for every address the pipeline uses, ATTOM properties and
    candidate permits, kept per state in build/census_geocode/{st}_addresses.parquet and keyed on
    the prepared street|city|state. A run sends only the addresses the store lacks, in two passes
    (current geography for block group, ZIP and coordinates; 2010 geography for the block group
    vintage the NFIP file also uses), so a later screen or rerun costs no Census calls.
    build/attom_geocode.py and clean/geocode_permits.py read the store by the same key.
Source: https://geocoding.geo.census.gov/geocoder/geographies/addressbatch

"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import re
import shutil
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pandas as pd


BATCH_URL = "https://geocoding.geo.census.gov/geocoder/geographies/addressbatch"
BENCHMARK = "Public_AR_Current"
VINTAGE_CURRENT = "Current_Current"
VINTAGE_2010 = "Census2010_Current"   # the NFIP file mixes 2010 and 2020 block groups
CHUNK_SIZE = 10_000                    # the Census limit per batch
TIMEOUT = 1_800                        # seconds per batch
WORKERS = 4                            # parallel batch uploads
# Census batch return columns (no header in the response CSV); id is our key
RESULT_COLS = [
    "key", "input_address", "match", "match_type", "matched_address",
    "coordinates", "tigerline_id", "side", "statefp", "countyfp", "tract", "block",
]
STORE_COLS = ["key", "street", "city", "state", "match", "match_type", "zipcode_census",
              "blockgroup_census", "blockgroup_census_2010", "longitude_census", "latitude_census",
              "geocoded_on", "geocoded_2010_on"]
PERMIT_ADDRESS_COLS = ["STREET_ADDRESS", "LOCALITY", "STATE"]


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Geocode every ATTOM and candidate-permit address once.")
    p.add_argument("--data", required=True, help="Project data root.")
    p.add_argument("--states", required=True,
                   help="2-letter abbreviations, space- or comma-separated (master.do's `states`).")
    p.add_argument("--sources", default="attom permits",
                   help="Address sources to cover: attom, permits, or both (default).")
    p.add_argument("--memory", default="24GB", help="DuckDB memory cap for the ATTOM extraction.")
    return p.parse_args()


def quote(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


# --- address preparation: the one definition every reader of the store uses ---

def clean_text(values: pd.Series) -> pd.Series:
    # Normalizes messy address text so the ZIP rules are easier to apply.
    return (values.fillna("").astype(str).str.replace(r"[\r\n]+", " ", regex=True)
            .str.replace(r"\s+", " ", regex=True).str.strip())


def clean_street_for_census(street: object, city: object, state: object) -> str:
    # Strip the extra notes a permit feed sometimes adds to the address line.
    value = re.sub(r"\s+", " ", str(street or "").replace("\r", " ").replace("\n", " ")).strip()
    city_value = re.sub(r"\s+", " ", str(city or "")).strip()
    state_value = re.sub(r"\s+", " ", str(state or "")).strip()

    # Builty appended assessor subdivision metadata after the address; a trailing backslash
    # made the Census endpoint return HTTP 500 for its whole 10,000-row chunk.
    value = re.sub(r"\s+-\s+SUBDIV(?:ISION)?\s*:.*$", "", value, flags=re.IGNORECASE)
    value = re.sub(r"\\+$", "", value)

    # The batch endpoint receives city and state in separate fields. Remove a
    # duplicated trailing city/state from the street field when both are known.
    if city_value and state_value:
        suffix = rf"(?:,?\s+){re.escape(city_value)}(?:,?\s+){re.escape(state_value)}(?:,?\s+0+)?\s*$"
        value = re.sub(suffix, "", value, flags=re.IGNORECASE)

    return re.sub(r"\s+", " ", value).strip(" ,")


def prepare_census_address(street: object, city: object, state: object) -> tuple[str, str, str]:
    # Turn the messy address string into the simple street / city / state fields
    # the Census batch endpoint likes.
    street_value = re.sub(r"\s+", " ", str(street or "")).strip()
    city_value = re.sub(r"\s+", " ", str(city or "")).strip()
    state_value = re.sub(r"\s+", " ", str(state or "")).strip()
    if not city_value and state_value:
        parsed = re.match(
            rf"^(.*?),\s*([^,]+?)\s*,?\s*{re.escape(state_value)}(?:\s*,?\s*0+)?$",
            street_value,
            flags=re.IGNORECASE,
        )
        if parsed:
            street_value, city_value = parsed.group(1).strip(), parsed.group(2).strip()
    return clean_street_for_census(street_value, city_value, state_value), city_value, state_value


def prepare_addresses(street: pd.Series, city: pd.Series, state: pd.Series) -> pd.DataFrame:
    # The address as the geocoder sees it plus its store key, one row per input row (same
    # index). The row-wise rules only ever change a street line that holds a comma, a
    # backslash, a subdivision note or the city name, so every other row takes the vector path.
    s, c, t = clean_text(street), clean_text(city), clean_text(state)
    out = pd.DataFrame({"street": s.str.strip(" ,"), "city": c, "state": t}, index=street.index)
    slow = s.str.contains(r"[,\\]|subdiv", case=False, regex=True).to_numpy()
    slow = slow | pd.Series([bool(cv) and cv.lower() in sv.lower() for sv, cv in zip(s, c)], index=s.index).to_numpy()
    if slow.any():
        rows = [prepare_census_address(a, b, d) for a, b, d in zip(s[slow], c[slow], t[slow])]
        out.loc[slow, ["street", "city", "state"]] = pd.DataFrame(rows, index=out.index[slow],
                                                                  columns=["street", "city", "state"])
    joined = out["street"].str.lower() + "|" + out["city"].str.lower() + "|" + out["state"].str.lower()
    out.insert(0, "key", joined.map(lambda v: hashlib.md5(v.encode("utf-8")).hexdigest()[:16]))
    return out

# --- the store ---

def store_dir(data: Path) -> Path:
    return data / "build" / "census_geocode"


def store_path(data: Path, state: str) -> Path:
    return store_dir(data) / f"{state.lower()}_addresses.parquet"


def empty_store() -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype="float64" if c in ("longitude_census", "latitude_census") else "string")
                         for c in STORE_COLS})


def load_store(path: Path) -> pd.DataFrame:
    return pd.read_parquet(path) if path.exists() else empty_store()


def load_stores(data: Path) -> pd.DataFrame:
    # every state's store at once, for a reader whose file mixes states
    return pd.concat([pd.read_parquet(p) for p in sorted(store_dir(data).glob("*_addresses.parquet"))],
                     ignore_index=True)


def write_store(store: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    store[STORE_COLS].sort_values("key").to_parquet(path, index=False)


# --- address sources ---

def attom_addresses(data: Path, state: str, memory: str) -> pd.DataFrame:
    # Distinct ATTOM addresses with the ATTOMID crosswalk, extracted once from the raw
    # parquet into build/attom_geocode/{st}_addr/ and read from there after that.
    st = state.lower()
    work = data / "build" / "attom_geocode" / f"{st}_addr"
    cached = work / "addresses.parquet"
    if not cached.exists():
        work.mkdir(parents=True, exist_ok=True)
        parquet = data / "raw" / "attom" / f"attom_{st}.parquet"
        df = extract_attom_addresses(parquet, state, memory, work / "duckdb_tmp")
        df[["attomid", "addrid"]].to_parquet(work / "attomid_xwalk.parquet", index=False)
        df.drop_duplicates("addrid").sort_values("addrid")[["addrid", "street", "city", "state", "zip"]] \
            .to_parquet(cached, index=False)
        print(f"{state}: {len(df):,} properties with a street address -> {df['addrid'].nunique():,} distinct; saved {work}")
    addresses = pd.read_parquet(cached, columns=["street", "city", "state"])
    return prepare_addresses(addresses["street"], addresses["city"], addresses["state"])


def permit_addresses(data: Path, state: str) -> pd.DataFrame:
    raw = pd.read_csv(data / "clean" / "permits_raw" / f"{state.lower()}.csv",
                      usecols=PERMIT_ADDRESS_COLS, dtype=str, keep_default_na=False).drop_duplicates()
    return prepare_addresses(raw["STREET_ADDRESS"], raw["LOCALITY"], raw["STATE"])


def extract_attom_addresses(parquet: Path, state: str, memory: str, tmp: Path) -> pd.DataFrame:
    # one row per ATTOMID, one addrid per cleaned address (from prepare/geocode_attom.py)
    import duckdb
    con = duckdb.connect()
    con.execute(f"SET memory_limit={quote(memory)}")
    con.execute(f"SET temp_directory={quote(str(tmp))}")
    df = con.execute(f"""
        WITH per_prop AS (
            -- max() FILTER(non-empty), not any_value(): deterministic across runs
            SELECT
                ATTOMID,
                max(trim(cast(PROPERTYADDRESSHOUSENUMBER        AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSHOUSENUMBER        AS varchar)) != '') AS housenum,
                max(trim(cast(PROPERTYADDRESSSTREETDIRECTION    AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSSTREETDIRECTION    AS varchar)) != '') AS predir,
                max(trim(cast(PROPERTYADDRESSSTREETNAME         AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSSTREETNAME         AS varchar)) != '') AS stname,
                max(trim(cast(PROPERTYADDRESSSTREETSUFFIX       AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSSTREETSUFFIX       AS varchar)) != '') AS suffix,
                max(trim(cast(PROPERTYADDRESSSTREETPOSTDIRECTION AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSSTREETPOSTDIRECTION AS varchar)) != '') AS postdir,
                max(trim(cast(PROPERTYADDRESSFULL               AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSFULL               AS varchar)) != '') AS fulladdr,
                -- exclude junk city values holding the state abbreviation
                max(trim(cast(PROPERTYADDRESSCITY               AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSCITY               AS varchar)) != ''
                            AND upper(trim(cast(PROPERTYADDRESSCITY    AS varchar))) != upper({quote(state)})) AS city,
                max(trim(cast(PROPERTYADDRESSSTATE              AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSSTATE              AS varchar)) != '') AS state,
                max(trim(cast(PROPERTYADDRESSZIP                AS varchar)))
                    FILTER (trim(cast(PROPERTYADDRESSZIP                AS varchar)) != '') AS zip_raw
            FROM read_parquet({quote(str(parquet))})
            GROUP BY ATTOMID
        ),
        built AS (
            SELECT
                cast(ATTOMID AS varchar) AS attomid,
                CASE
                    WHEN housenum IS NOT NULL AND housenum != '' AND stname IS NOT NULL AND stname != ''
                    THEN trim(concat_ws(' ', housenum, predir, stname, suffix, postdir))
                    ELSE coalesce(fulladdr, '')
                END AS street,
                coalesce(city, '')  AS city,
                coalesce(state, '') AS state,
                CASE
                    WHEN zip_raw IS NULL OR trim(zip_raw) = '' THEN ''
                    WHEN lpad(regexp_extract(trim(zip_raw), '^(\\d+)', 1), 5, '0') = '00000' THEN ''
                    ELSE lpad(regexp_extract(trim(zip_raw), '^(\\d+)', 1), 5, '0')
                END AS zip
            FROM per_prop
        )
        SELECT
            attomid, street, city, state, zip,
            substr(md5(concat_ws('|', street, city, state, zip)), 1, 16) AS addrid
        FROM built
        WHERE street != ''
        ORDER BY attomid
    """).df()
    con.close()
    for c in ["street", "city", "state", "zip"]:
        df[c] = df[c].str.replace(r"[\r\n]+", " ", regex=True)
    return df


# --- the Census call ---

def write_chunks(addresses: pd.DataFrame, folder: Path) -> list[Path]:
    # Batch files in the five-column format the endpoint takes: id, street, city, state, zip.
    folder.mkdir(parents=True, exist_ok=True)
    chunks = []
    for start in range(0, len(addresses), CHUNK_SIZE):
        path = folder / f"chunk_{start // CHUNK_SIZE:05d}.csv"
        addresses.iloc[start:start + CHUNK_SIZE][["key", "street", "city", "state"]].assign(zip="").to_csv(
            path, index=False, header=False, quoting=csv.QUOTE_ALL, lineterminator="\n")
        chunks.append(path)
    return chunks


def geocode_chunk(chunk: Path, output: Path, vintage: str) -> str:
    # Send one batch to Census and save the response
    # Imported here: the scripts that only read the address store import this module and need no request library
    import requests
    try:
        with chunk.open("rb") as handle:
            response = requests.post(BATCH_URL, files={"addressFile": (chunk.name, handle, "text/csv")},
                                     data={"benchmark": BENCHMARK, "vintage": vintage}, timeout=TIMEOUT)
        response.raise_for_status()
    except requests.RequestException as e:
        return f"failed: {e}"
    output.write_text(response.text, encoding="utf-8")
    return "ok"


def read_results(result_files: list[Path]) -> pd.DataFrame:
    results = pd.concat([pd.read_csv(f, names=RESULT_COLS, dtype=str, keep_default_na=False) for f in result_files],
                        ignore_index=True)
    results["match"] = results["match"].str.strip()
    results["match_type"] = results["match_type"].str.strip()
    matched = results["match"].eq("Match")
    # block group = state(2) + county(3) + tract(6) + first digit of block, the 12-digit key
    results["blockgroup"] = ""
    results.loc[matched, "blockgroup"] = (
        results.loc[matched, "statefp"].str.strip().str.zfill(2)
        + results.loc[matched, "countyfp"].str.strip().str.zfill(3)
        + results.loc[matched, "tract"].str.strip().str.zfill(6)
        + results.loc[matched, "block"].str.strip().str.zfill(4).str[0]
    )
    return results


def parse_current(result_files: list[Path], sent: pd.DataFrame) -> pd.DataFrame:
    # the current-geography pass fills a whole store row; ZIP comes from the matched address
    results = read_results(result_files)
    matched = results["match"].eq("Match")
    results["zipcode_census"] = ""
    results.loc[matched, "zipcode_census"] = (
        results.loc[matched, "matched_address"]
        .str.extract(r"\b(\d{5})(?:-\d{4})?\s*$", expand=False).fillna("")
    )
    lonlat = results["coordinates"].str.partition(",")
    results["longitude_census"] = pd.to_numeric(lonlat[0], errors="coerce")
    results["latitude_census"] = pd.to_numeric(lonlat[2], errors="coerce")
    results = results.rename(columns={"blockgroup": "blockgroup_census"})
    results["blockgroup_census_2010"] = pd.NA
    results["geocoded_on"] = dt.date.today().isoformat()
    results["geocoded_2010_on"] = pd.NA
    results = results.merge(sent[["key", "street", "city", "state"]], on="key", how="inner")
    return results[STORE_COLS]


def parse_2010(result_files: list[Path]) -> pd.DataFrame:
    # the 2010 pass only adds its block group to rows the current pass wrote
    results = read_results(result_files)
    return pd.DataFrame({"key": results["key"], "blockgroup_census_2010": results["blockgroup"],
                         "geocoded_2010_on": dt.date.today().isoformat()})


def send(addresses: pd.DataFrame, folder: Path, vintage: str) -> tuple[list[Path], list[str]]:
    # chunk, upload in parallel, return the result files and the failures
    chunks = write_chunks(addresses, folder)
    jobs = {chunk: chunk.with_name(chunk.stem + "_out.csv") for chunk in chunks}
    print(f"  sending {len(addresses):,} addresses in {len(chunks)} batch(es), vintage {vintage}", flush=True)
    failures = []
    with ThreadPoolExecutor(max_workers=WORKERS) as executor:
        futures = {executor.submit(geocode_chunk, chunk, output, vintage): chunk for chunk, output in jobs.items()}
        for n, future in enumerate(as_completed(futures), 1):
            status = future.result()
            if status.startswith("failed"):
                failures.append(f"{folder.name}/{futures[future].name}: {status}")
            if n % 25 == 0 or n == len(chunks):
                print(f"  {n}/{len(chunks)} batches done ({len(failures)} failed)", flush=True)
    return [o for o in jobs.values() if o.exists()], failures


def apply_2010(store: pd.DataFrame, rows: pd.DataFrame) -> pd.DataFrame:
    store = store.set_index("key")
    rows = rows.set_index("key")
    store.loc[rows.index, "blockgroup_census_2010"] = rows["blockgroup_census_2010"]
    store.loc[rows.index, "geocoded_2010_on"] = rows["geocoded_2010_on"]
    return store.reset_index()


def main() -> None:
    args = parse_args()
    data = Path(args.data)
    states = [s.strip().upper() for s in args.states.replace(",", " ").split() if s.strip()]
    sources = [s.strip().lower() for s in args.sources.replace(",", " ").split() if s.strip()]
    failures = []

    for state in states:
        print(f"=== {state} ===", flush=True)
        path = store_path(data, state)
        tmp = store_dir(data) / "tmp" / state.lower()
        store = load_store(path)

        # every distinct address this state's sources use, as the geocoder will see it
        frames = []
        if "attom" in sources:
            frames.append(attom_addresses(data, state, args.memory).assign(source="attom"))
        if "permits" in sources:
            frames.append(permit_addresses(data, state).assign(source="permits"))
        addresses = pd.concat(frames, ignore_index=True)
        addresses = addresses.loc[addresses["street"].ne("")]
        keyed = store.set_index("key")
        addresses["in_store"] = addresses["key"].isin(keyed.index)
        addresses["has_2010"] = addresses["key"].map(keyed["geocoded_2010_on"]).notna()
        print(addresses.drop_duplicates(["source", "key"]).groupby("source")
              .agg(addresses=("key", "size"), in_store=("in_store", "sum"), with_2010=("has_2010", "sum"))
              .to_string())
        addresses = addresses.drop_duplicates("key")

        # pass 1, current geography, for addresses the store lacks
        needed = addresses.loc[~addresses["in_store"]].sort_values("key")
        if len(needed):
            done, failed = send(needed, tmp / "current", VINTAGE_CURRENT)
            failures += failed
            if done:
                fresh = parse_current(done, needed)
                store = pd.concat([store, fresh], ignore_index=True)
                print(f"  added {len(fresh):,} addresses; matched {fresh['match'].eq('Match').mean():.1%}")
            write_store(store, path)

        # pass 2, 2010 geography, for addresses in the store without it
        keyed = store.set_index("key")
        needed_2010 = addresses.loc[addresses["key"].map(keyed["geocoded_2010_on"]).isna()
                                    & addresses["key"].isin(keyed.index)].sort_values("key")
        if len(needed_2010):
            done, failed = send(needed_2010, tmp / "2010", VINTAGE_2010)
            failures += failed
            if done:
                rows = parse_2010(done)
                store = apply_2010(store, rows)
                print(f"  2010 block group for {len(rows):,} addresses; matched {rows['blockgroup_census_2010'].ne('').mean():.1%}")
            write_store(store, path)

        shutil.rmtree(tmp, ignore_errors=True)   # absent when nothing was sent
        covered = store.loc[store["key"].isin(addresses["key"])]
        print(f"{state}: store holds {len(store):,} addresses, {len(covered):,} of this run's "
              f"{len(addresses):,} ({covered['match'].eq('Match').mean():.1%} matched): {path}")

    if failures:
        raise RuntimeError(f"Census geocoding incomplete: {len(failures)} batch(es) failed; rerun to send them. "
                           + "; ".join(failures[:5]))


if __name__ == "__main__":
    main()
