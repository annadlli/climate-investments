"""
Author: Vendela Norman
Date: 2026-12-20

Description: Splits the raw NFIP policies file into per-state extracts.
    Writes one CSV per state into clean/nfip_policies_raw/.

Source: fema.gov/openfema-data-page/nfip-redacted-policies-v3.
"""

import argparse
from pathlib import Path

import duckdb

# Sample states (default scope)
SAMPLE_STATES = "AL CT DE FL GA LA ME MD MA MS NH NJ NY NC PA RI SC TX VT VA"
DROP = ["reportedCity", "mapPanelNumber", "mapPanelSuffix", "femaRegion"]

def main():
    p = argparse.ArgumentParser(description="Extract per-state NFIP policy records.")
    p.add_argument("--data", required=True, help="Data root with raw/ and clean/ (from master.do).")
    p.add_argument("--states", default=SAMPLE_STATES, help="2-letter abbreviations (default: the sample states)")
    args = p.parse_args()

    states = [s.strip().upper() for s in args.states.replace(",", " ").split() if s.strip()]
    data = Path(args.data)
    src = data / "raw" / "NfipPoliciesV3.parquet"
    out_dir = data / "clean" / "nfip_policies_raw"
    out_dir.mkdir(parents=True, exist_ok=True)
    excl = ", ".join(f'"{c}"' for c in DROP)
    inlist = ", ".join(f"'{s}'" for s in states)

    con = duckdb.connect()
    # Indicators are stored as true/false in the parquet file; the cleaning scripts read 1/0
    cols = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{src}')").fetchall()
    flags = ", ".join(f'CAST("{c[0]}" AS TINYINT) AS "{c[0]}"' for c in cols if c[1] == "BOOLEAN")
    print(f"Scanning {src.name} for {len(states)} states ...", flush=True)
    con.execute(f"""
        CREATE TABLE pol AS
        SELECT * EXCLUDE ({excl}) REPLACE ({flags})
        FROM read_parquet('{src}')
        WHERE upper("propertyState") IN ({inlist});
    """)
    for st in states:
        out = out_dir / f"{st.lower()}.csv"
        con.execute(f"""COPY (SELECT * FROM pol WHERE upper("propertyState") = '{st}')
                        TO '{out}' (FORMAT CSV, HEADER);""")
        n = con.execute(f"""SELECT count(*) FROM pol WHERE upper("propertyState") = '{st}'""").fetchone()[0]
        print(f"  {st}: {n:,} rows", flush=True)


if __name__ == "__main__":
    main()
