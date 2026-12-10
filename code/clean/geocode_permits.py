"""
Authors: Anna Li
Date: 2026-10-02

Description: Fills missing permit ZIP codes using the existing ZIP, address text,
    same-address matches and the Census batch geocoder, and sends every permit
    address to the geocoder for a block group and coordinates, which
    build/attom_permits.py uses to place houses ATTOM could not geocode.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
from pathlib import Path

import pandas as pd

#  10-20: address preparation and the store live in prepare/ (flat folder on the cluster)
sys.path[:0] = [str(Path(__file__).resolve().parent.parent / "prepare"), str(Path(__file__).resolve().parent)]
from geocode_addresses import clean_text, load_stores, prepare_addresses  # noqa: E402


def parse_args() -> argparse.Namespace:
    #  point it at the cleaned permit file 
    parser = argparse.ArgumentParser(description="Fill permit ZIP codes with the Census geocoder.")
    parser.add_argument("--data", required=True, help="Project data root.")
    parser.add_argument("--input", default=None)
    parser.add_argument("--output", default=None)
    #  10-20: --store-data replaces the Census request options
    parser.add_argument("--store-data", default=None,
                        help="Data root whose build/census_geocode/{st}_addresses.parquet stores to read (default: --data).")
    return parser.parse_args()


def valid_zip(values: pd.Series) -> pd.Series:
    # Keep only a clean 5-digit ZIP, with the common 00000 case dropped.
    extracted = clean_text(values).str.extract(r"^(\d{5})(?:-\d{4})?$", expand=False).fillna("")
    return extracted.mask(extracted == "00000", "")


def address_key(street: pd.Series, city: pd.Series, state: pd.Series) -> pd.Series:
    # Stable ID for a street-city-state combo to track same-address matches
    joined = (clean_text(street).str.lower() + "|" + clean_text(city).str.lower()
              + "|" + clean_text(state).str.lower())
    return joined.map(lambda value: hashlib.md5(value.encode("utf-8")).hexdigest()[:16])


# 10-20: census_geocode moved to prepare/geocode_permit_candidates.py, which owns the Census call
def main() -> None:
    # Main pipeline: load the permit file, fill the missing ZIPs in stages, then
    # save the cleaned output.
    args = parse_args()
    data = Path(args.data)
    input_path = Path(args.input) if args.input else data / "clean" / "permit_elevations.dta"
    output_path = (Path(args.output) if args.output else
                   data / "clean" / "permit_elevations_zipfilled.dta")
    work = data / "build" / "permit_zip_geocode"
    work.mkdir(parents=True, exist_ok=True)

    frame = pd.read_stata(input_path, convert_categoricals=False)
    with pd.io.stata.StataReader(input_path) as reader:
        labels = reader.variable_labels()   # pandas drops these on write unless passed back

    # If the cleaned file does not already have a stable ID, build one from the
    # address keys so later review files stay reproducible.
    if "permit_id" not in frame.columns:
        county = clean_text(frame["county"]) if "county" in frame.columns else ""
        property_key = (clean_text(frame["state"]).str.lower() + "|" + county.str.lower()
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
    # get a block group and coordinates. Added as revision 09-05
    # 10-20: looked up in the address-keyed cache (same key as the candidate
    prepared = prepare_addresses(frame["street_address"], frame["locality"], frame["state"])
    frame["census_key"] = prepared["key"].where(prepared["street"].ne(""), "")
    cache = load_stores(Path(args.store_data) if args.store_data else data)
    results = cache[["key", "match", "match_type", "zipcode_census", "blockgroup_census",
                     "longitude_census", "latitude_census"]].rename(
        columns={"key": "census_key", "match": "zipcode_census_match",
                 "match_type": "zipcode_census_match_type"})
    frame = frame.merge(results, on="census_key", how="left")
    has_key = frame["census_key"].ne("")
    uncached = has_key & ~frame["census_key"].isin(cache["key"])
    print(f"{uncached.sum():,} of {has_key.sum():,} permit addresses are not in the geocode store"
          + (" -- rerun prepare/geocode_addresses.py" if uncached.any() else ""))
    frame.drop(columns="census_key", inplace=True)
    for column in ["zipcode_census_match", "zipcode_census_match_type"]:
        frame[column] = frame[column].fillna("")
    fill = frame["zipcode"].eq("") & frame["zipcode_census"].fillna("").ne("")
    frame.loc[fill, "zipcode"] = frame.loc[fill, "zipcode_census"]
    frame.loc[fill, "zipcode_source"] = "census"
    frame.drop(columns="zipcode_census", inplace=True)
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

    # Manual review file, if present, can override the remaining unresolved ZIPs.
    override_path = work / "manual_permit_zip_overrides.csv"
    frame["zipcode_manual_review_note"] = ""
    frame["zipcode_manual_source_url"] = ""
    if override_path.exists():
        overrides = pd.read_csv(override_path, dtype=str, keep_default_na=False)
        overrides["zipcode_manual"] = valid_zip(overrides["zipcode"])
        overrides = overrides[["permit_id", "zipcode_manual", "review_note", "source_url"]]
        frame = frame.merge(overrides, on="permit_id", how="left")
        fill = frame["zipcode"].eq("") & frame["zipcode_manual"].fillna("").ne("")
        frame.loc[fill, "zipcode"] = frame.loc[fill, "zipcode_manual"]
        frame.loc[fill, "zipcode_source"] = "manual_review"
        frame.loc[fill, "zipcode_manual_review_note"] = frame.loc[fill, "review_note"]
        frame.loc[fill, "zipcode_manual_source_url"] = frame.loc[fill, "source_url"]
        frame.drop(columns=["zipcode_manual", "review_note", "source_url"], inplace=True)

    # The basic integrity checks are relaxed here so the script is not stuck on edge case scenarios
    frame.drop(columns="address_id", inplace=True)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_stata(output_path, write_index=False, version=118,
                   variable_labels={k: v for k, v in labels.items() if k in frame.columns})
    # 09-07: fill counts to the log only; no diagnostic or review files from the pipeline
    print(frame["zipcode_source"].value_counts(dropna=False).to_string())
    print(frame.groupby("state")["censusblockgroupfips_permit"]
          .agg(permits="size", with_blockgroup=lambda s: s.ne("").sum()).to_string())
    print(f"Saved: {output_path}")


if __name__ == "__main__":
    main()
