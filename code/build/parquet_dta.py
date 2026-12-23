"""
Authors: Anna Li
Date: 2026-12-22

Stata copy of a parquet file, or of several read as one (a path with *):

    python parquet_dta.py --input fl_nfip_attom_property.parquet --output fl_nfip_attom_property.dta

--exclude leaves columns out, such as long text that Stata would store at full width on every row.
"""

from __future__ import annotations

import argparse
import re

import duckdb
import numpy as np
import pandas as pd
import pyreadstat


def quote_sql(value: str) -> str:
    # escape a path or literal for DuckDB SQL
    return "'" + value.replace("'", "''") + "'"


def quote_ident(value: str) -> str:
    # escape a column name; ATTOM headers contain characters DuckDB needs quoted
    return '"' + value.replace('"', '""') + '"'


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Convert parquet to Stata .dta.")
    p.add_argument("--input", required=True, help="Input parquet path.")
    p.add_argument("--output", required=True, help="Output .dta path.")
    p.add_argument("--exclude", nargs="*", default=[], help="Columns to leave out.")
    return p.parse_args()


def stata_safe_strings(df: pd.DataFrame) -> pd.DataFrame:
    # Stata has no missing-string type, so a null becomes "". Missing text and
    # empty text are therefore indistinguishable downstream; keys that matter
    # are padded upstream in the matching scripts, not here.
    for col in df.select_dtypes(include=["object", "string"]).columns:
        df[col] = df[col].fillna("").astype(str)
    return df


def stata_safe_numerics(df: pd.DataFrame) -> pd.DataFrame:
    """Convert nullable pandas numerics to dtypes supported by DTA writers."""
    # DTA writers reject pandas nullable extension dtypes (Int64, boolean).
    # Demote to float64 when nulls are present so the missing values survive,
    # and to a plain int otherwise so the column stays compact.
    for col in df.columns:
        series = df[col]
        if pd.api.types.is_bool_dtype(series.dtype):
            df[col] = (
                series.astype("float64") if series.isna().any()
                else series.astype(np.int8)
            )
        elif (
            pd.api.types.is_integer_dtype(series.dtype)
            and pd.api.types.is_extension_array_dtype(series.dtype)
        ):
            df[col] = (
                series.astype("float64") if series.isna().any()
                else series.astype("int64")
            )
    return df


def stata_safe_names(columns: list[str]) -> dict[str, str]:
    """Return Stata-safe variable names, preserving as much ATTOM naming as possible."""
    # Stata caps variable names at 32 characters and allows only [A-Za-z0-9_],
    # starting with a letter or underscore. Truncation can collide, so names are
    # de-duplicated with a numeric suffix; `explicit` pins the one ATTOM column
    # whose automatic truncation would otherwise be unreadable.
    out: dict[str, str] = {}
    used: set[str] = set()
    explicit = {
        "attom_assessed_value_improvements": "attom_assessed_improvements",
    }

    for col in columns:
        base = explicit.get(col, re.sub(r"[^A-Za-z0-9_]", "_", col))
        if not re.match(r"[A-Za-z_]", base):
            base = "v_" + base
        base = base[:32]

        name = base
        i = 1
        while name.lower() in used:
            suffix = f"_{i}"
            name = base[: 32 - len(suffix)] + suffix
            i += 1

        used.add(name.lower())
        out[col] = name

    return out


def main() -> None:
    args = parse_args()
    source = f"read_parquet({quote_sql(args.input)})"
    con = duckdb.connect()
    columns = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()]
    select_sql = ", ".join(quote_ident(c) for c in columns if c not in args.exclude)

    print(f"Reading parquet: {args.input}")
    df = con.execute(f"SELECT {select_sql} FROM {source}").df()
    print(f"Loaded {len(df):,} rows and {len(df.columns):,} columns")

    # fix dtypes and names before handing the frame to the DTA writer
    df = stata_safe_numerics(stata_safe_strings(df))
    df = df.rename(columns=stata_safe_names(list(df.columns)))
    pyreadstat.write_dta(df, args.output, version=15)
    print(f"Wrote dta:       {args.output}")


if __name__ == "__main__":
    main()
