"""
Authors: Anna Li and Vendela Norman
Date: 2026-12-22

ATTOM market value in 2023 dollars for every NFIP-matched ATTOM property and
every year from YEAR_MIN to YEAR_MAX, for the merge onto the NFIP panel in
complete.do. value_own is the property's value in that tax year; value carries
the most recent earlier value into years without one, else the earliest later
one, and value_year says which year it came from.

Values <= 0 are missing (ATTOM logs 0 where it holds no value), as are values
below MIN_VALUE (placeholder assessments of a few hundred dollars) and above
MAX_VALUE.
"""

from __future__ import annotations

import argparse
import tempfile
from pathlib import Path

import duckdb
import pandas as pd

YEAR_MIN, YEAR_MAX = 2000, 2026
MIN_VALUE, MAX_VALUE = 1e4, 1e8   # nominal $


def q(value: object) -> str:
    """Quote a value for use as a DuckDB SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data", required=True, help="Data root (from master.do).")
    p.add_argument("--states", required=True,
                   help="2-letter abbreviations, space- or comma-separated (master.do's `states`).")
    return p.parse_args()


def build_state(con: duckdb.DuckDBPyConnection, state: str, source: Path, links: Path, out_dir: Path) -> None:
    """Deflate one state's values and fill every year for the NFIP-matched properties."""
    con.execute("DROP TABLE IF EXISTS long")
    con.execute(f"""
        CREATE TABLE long AS
        WITH source AS (
            SELECT cast(attomid AS varchar) AS attomid,
                   cast(year AS integer) AS year,
                   cast(market_value_total AS double) AS nominal
            FROM read_parquet({q(source)})
        )
        SELECT attomid, year, nominal,
               CASE WHEN nominal >= {MIN_VALUE} AND nominal <= {MAX_VALUE}
                    THEN nominal / c.cpi END AS value
        FROM source
        LEFT JOIN cpi c USING (year)
        WHERE year BETWEEN {YEAR_MIN} AND {YEAR_MAX}
          AND attomid IS NOT NULL
    """)

    # Coverage and value quality, to the log only
    diag = con.execute("""
        SELECT count(*) property_years,
               count(DISTINCT attomid) properties,
               sum((nominal IS NULL)::int) missing,
               sum((nominal = 0)::int) zero,
               sum((nominal < 0)::int) negative,
               sum((nominal > 0 AND nominal < ?)::int) below_min,
               sum((nominal > ?)::int) above_max,
               quantile_cont(value, 0.50) p50_real,
               quantile_cont(value, 0.99) p99_real,
               max(value) max_real
        FROM long
    """, [MIN_VALUE, MAX_VALUE]).df()
    by_year = con.execute("""
        SELECT year, count(*) property_years, sum((value IS NOT NULL)::int) with_value,
               quantile_cont(value, 0.5) p50_real
        FROM long GROUP BY year ORDER BY year
    """).df()

    # Matched properties x every year; carry the most recent value forward, else the earliest back
    con.execute("DROP TABLE IF EXISTS filled")
    con.execute(f"""
        CREATE TABLE filled AS
        WITH obs AS (
            SELECT attomid, year, value FROM long
            WHERE value IS NOT NULL AND attomid IN (SELECT assigned_attomid FROM read_parquet({q(links)}))
        ),
        grid AS (
            SELECT i.attomid, t.year
            FROM (SELECT DISTINCT attomid FROM obs) i
            CROSS JOIN (SELECT unnest(range({YEAR_MIN}, {YEAR_MAX + 1})) AS year) t
        ),
        joined AS (
            SELECT g.attomid, g.year, o.value AS own_value,
                   CASE WHEN o.value IS NOT NULL THEN g.year END AS own_year
            FROM grid g LEFT JOIN obs o USING (attomid, year)
        )
        SELECT attomid, year, own_value AS value_own,
               coalesce(last_value(own_value IGNORE NULLS) OVER back,
                        first_value(own_value IGNORE NULLS) OVER fwd) AS value,
               coalesce(last_value(own_year IGNORE NULLS) OVER back,
                        first_value(own_year IGNORE NULLS) OVER fwd) AS value_year
        FROM joined
        WINDOW back AS (PARTITION BY attomid ORDER BY year ROWS UNBOUNDED PRECEDING),
               fwd  AS (PARTITION BY attomid ORDER BY year ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
    """)
    out_dir.mkdir(parents=True, exist_ok=True)
    parquet_out = out_dir / f"{state.lower()}_attom_value.parquet"
    con.execute(f"COPY (SELECT * FROM filled ORDER BY attomid, year) TO {q(parquet_out)} (FORMAT PARQUET, COMPRESSION ZSTD)")
    n = con.execute("""
        SELECT count(*), count(DISTINCT attomid), sum((value_year = year)::int),
               quantile_cont(abs(year - value_year), 0.5), max(abs(year - value_year))
        FROM filled
    """).fetchone()
    print(f"{state}: {n[1]:,} matched properties x {YEAR_MAX - YEAR_MIN + 1} years = {n[0]:,} rows; "
          f"{n[2]:,} own-year values, carried distance median {n[3]:.0f} max {n[4]}; saved {parquet_out.name}")
    print(diag.to_string(index=False))
    print(by_year.to_string(index=False))


def main() -> None:
    args = parse_args()
    data = Path(args.data)
    states = [s.strip().upper() for s in args.states.replace(",", " ").split() if s.strip()]
    match = data / "build" / "nfip_attom_pipeline_v2"

    con = duckdb.connect()
    con.execute("SET memory_limit='16GB'")
    con.execute(f"SET temp_directory={q(Path(tempfile.gettempdir()) / 'attom_value')}")
    con.execute("SET preserve_insertion_order=false")

    # CPI series, base 2023, from clean_cpi.do
    cpi = pd.read_stata(data / "clean" / "cpi.dta")[["year", "cpi"]]
    cpi["year"] = cpi["year"].astype(int)
    con.register("cpi_frame", cpi)
    con.execute("CREATE TABLE cpi AS SELECT cast(year AS integer) AS year, cast(cpi AS double) AS cpi FROM cpi_frame")

    for state in states:
        st = state.lower()
        build_state(con, state, match / "geocoded" / f"{st}_attom_geocoded.parquet",
                    match / "nfip_attom_property" / f"{st}_nfip_attom_property.parquet", data / "build" / "attom_value")
    con.close()


if __name__ == "__main__":
    main()
