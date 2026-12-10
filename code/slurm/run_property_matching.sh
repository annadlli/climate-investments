#!/bin/bash
#
# Authors: Anna Li
# Date: 2026-08-25
#
# Runs the four matching steps that link ATTOM elevation permits and ATTOM
# property records onto the NFIP property universe, for one state.
# 10-02: step 3 reads the ATTOM permit file (clean_permits.do) through build/attom_permits.py

set -euo pipefail
export PYTHONUNBUFFERED=1

DATA="/Users/anna/Library/CloudStorage/Dropbox/Flooding/Empirical/Data"
PYTHON="/opt/anaconda3/bin/python"
STATE=""
OUT_ROOT=""
MEMORY="24GB"
THREADS="4"
TMP=""
NFHL_ROOT=""
FORCE=0
FROM=""   # empty = never force; --from N reruns steps N.. even where outputs exist
# 09-15: the loose address rungs are the standard step-3 ladder

usage() {
    cat >&2 <<'USAGE'
Usage: run_property_matching.sh --state ST [options]

  --state ST        Two-letter state code (required; case-insensitive)
  --data DIR        Data root (default: the Dropbox Empirical/Data folder)
  --out-root DIR    Matching output root (default: {data}/build/nfip_attom_pipeline_v2)
  --python PATH     Python interpreter (default: /opt/anaconda3/bin/python)
  --memory SIZE     DuckDB memory cap, e.g. 80GB (default: 24GB)
  --threads N       DuckDB threads (default: 4)
  --tmp DIR         Spill directory (default: {out-root}/tmp/{st})
  --nfhl-root DIR   Folder holding the state-FIPS NFHL subfolders (12/, 22/, ...);
                    default: first of {data}/raw/nfhl/nfhl, {data}/nfhl/nfhl, {data}/nfhl that exists
  --force           Rerun every step even where the output already exists
  --from N          Rerun from step N onward even where outputs exist (1-4);
                    e.g. --from 3 redoes the Builty match and NFIP assignment
                    but keeps the cached geocode and NFHL join
USAGE
    exit 2
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --state)    STATE="$2";    shift 2 ;;
        --data)     DATA="$2";     shift 2 ;;
        --out-root) OUT_ROOT="$2"; shift 2 ;;
        --python)   PYTHON="$2";   shift 2 ;;
        --memory)   MEMORY="$2";   shift 2 ;;
        --threads)  THREADS="$2";  shift 2 ;;
        --tmp)      TMP="$2";      shift 2 ;;
        --nfhl-root) NFHL_ROOT="$2"; shift 2 ;;
        --force)    FORCE=1;       shift 1 ;;
        --from)     FROM="$2";     shift 2 ;;
        -h|--help)  usage ;;
        *) echo "run_property_matching: unknown argument '$1'" >&2; usage ;;
    esac
done

[[ -n "${STATE}" ]] || { echo "run_property_matching: --state is required" >&2; usage; }

# Lower-case for file names, upper-case for the arguments the Python scripts expect
ST="$(echo "${STATE}" | tr '[:upper:]' '[:lower:]')"
STU="$(echo "${STATE}" | tr '[:lower:]' '[:upper:]')"

# Python scripts live in ../build in the repo; on the cluster everything may sit
# flat in one folder, so fall back to this script's own directory (09-07)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -d "${SCRIPT_DIR}/../build" ]]; then
    CODE="$(cd "${SCRIPT_DIR}/../build" && pwd)"
else
    CODE="${SCRIPT_DIR}"
fi
OUT_ROOT="${OUT_ROOT:-${DATA}/build/nfip_attom_pipeline_v2}"
TMP="${TMP:-${OUT_ROOT}/tmp/${ST}}"

# Paths. Inputs first, then the output of each step, so the dependency chain below reads in the same order it runs.
# raw ATTOM: Dropbox keeps it under raw/attom/, the cluster extract writes it to
# {st}/ (prepare/extract_attom.py); take whichever exists (09-07)
RAW_ATTOM="${DATA}/raw/attom/attom_${ST}.parquet"
for candidate in "${DATA}/${ST}/attom_${ST}.parquet" "${DATA}/attom_${ST}.parquet" \
                 "${DATA}/../${ST}/attom_${ST}.parquet"; do
    [[ -s "${RAW_ATTOM}" ]] || { [[ -s "${candidate}" ]] && RAW_ATTOM="${candidate}"; }
done
# attom_nfhl.py globs <root>/<state-fips>/*.gdb, so the root is the folder
# holding the numbered state directories -- one level below raw/nfhl on Dropbox;
# the cluster copy may sit elsewhere, so try the usual spots or take --nfhl-root (09-07)
if [[ -z "${NFHL_ROOT}" ]]; then
    for candidate in "${DATA}/raw/nfhl/nfhl" "${DATA}/nfhl/nfhl" "${DATA}/nfhl" "${DATA}/raw/nfhl"; do
        [[ -d "${candidate}" ]] && { NFHL_ROOT="${candidate}"; break; }
    done
    NFHL_ROOT="${NFHL_ROOT:-${DATA}/raw/nfhl/nfhl}"
fi
GEOCODE_WORK="${DATA}/build/attom_geocode/${ST}_addr"
PERMITS="${DATA}/clean/permit_elevations_zipfilled.dta"
PROPERTIES="${DATA}/clean/nfip_policies_property.dta"

GEOCODED="${OUT_ROOT}/geocoded/${ST}_attom_geocoded.parquet"
BLOCKGROUPS="${OUT_ROOT}/geocoded/${ST}_attom_blockgroups"
NFHL="${OUT_ROOT}/nfhl_matches/${ST}_attom_nfhl.parquet"
PERMITS_OUT="${OUT_ROOT}/attom_permits/${ST}_permits_matched.parquet"
LINKED="${OUT_ROOT}/attom_permits/${ST}_attom_permits.parquet"
FINAL="${OUT_ROOT}/nfip_attom_property/${ST}_nfip_attom_property.parquet"


# Steps are skipped when their output already exists. That is what makes a rerun

step_needed() {
    local label="$1" target="$2"
    local number="${label%%/*}"
    if [[ "${FORCE}" -eq 0 && -s "${target}" && ( -z "${FROM}" || "${number}" -lt "${FROM}" ) ]]; then
        echo "[${label}] skip -- output exists: ${target}"
        return 1
    fi
    return 0
}

require() {
    # Fail before doing any work, naming the file that is missing. A step that
    # starts without its input wastes hours and then writes a partial result.
    local missing=0
    for path in "$@"; do
        [[ -e "${path}" ]] || { echo "run_property_matching: missing input: ${path}" >&2; missing=1; }
    done
    [[ "${missing}" -eq 0 ]] || exit 2
}

# output folders; the Python scripts do not create them (09-07)
mkdir -p "${OUT_ROOT}/geocoded" "${OUT_ROOT}/nfhl_matches" "${OUT_ROOT}/attom_permits" \
         "${OUT_ROOT}/nfip_attom_property" "${TMP}"

echo "=== ${STU}: matching pipeline ==="
echo "    data     ${DATA}"
echo "    output   ${OUT_ROOT}"
echo "    attom    ${RAW_ATTOM}"
echo "    nfhl     ${NFHL_ROOT}"

# -----------------------------------------------------------------------------
# 1. ATTOM geocoded panel.
#
# Fans the cached Census block-group results back onto ATTOM properties.
# -----------------------------------------------------------------------------
if step_needed "1/4" "${GEOCODED}"; then
    require "${RAW_ATTOM}" \
            "${GEOCODE_WORK}/attomid_xwalk.parquet" \
            "${GEOCODE_WORK}/addresses.parquet" \
            "${DATA}/build/census_geocode/${ST}_addresses.parquet"   # 10-20: the address store replaces blockgroups_by_address.parquet
    echo "[1/4] ATTOM geocoded panel"
    "${PYTHON}" "${CODE}/attom_geocode.py" \
        --state "${STU}" --data "${DATA}" --sample 0 \
        --out "${GEOCODED}" --blockgroups-out "${BLOCKGROUPS}" \
        --tmp "${TMP}/geocoded" --memory "${MEMORY}"
fi

# -----------------------------------------------------------------------------
# 2. ATTOM x NFHL spatial join.
#
# Attaches the flood zone and NFIP community each geocoded property sits in.
# All state map vintages are 2018 except Vermont, which is 2016. Comes from Wagner.
# -----------------------------------------------------------------------------
if step_needed "2/4" "${NFHL}"; then
    require "${GEOCODED}" "${NFHL_ROOT}"
    echo "[2/4] ATTOM--NFHL spatial join"
    "${PYTHON}" "${CODE}/attom_nfhl.py" \
        --state "${STU}" --nfhl "${NFHL_ROOT}" \
        --points "${GEOCODED}" --out "${NFHL}"
fi

# -----------------------------------------------------------------------------
# 3. Elevation permits -> ATTOM.
#
# Permits join on their ATTOMID, else are address-matched against the geocoded ATTOM panel from step 1, the
# one ATTOM file everything after step 1 reads. The panel keeps every raw
# property that has an assessment year (geocoded or not: the block-group join is
# a LEFT JOIN), and a permit can only match a record with an assessment year
# anyway, so nothing is lost against the raw file and the 40 GB raw scan is gone
# (09-15; the raw file was the input until then). The matched
# permits are then collapsed to property level and left-joined onto the
# ATTOM--NFHL master, so every property survives.
# -----------------------------------------------------------------------------
if step_needed "3/4" "${LINKED}"; then
    require "${GEOCODED}" "${PERMITS}" "${NFHL}" "${NFHL_ROOT}"
    echo "[3/4] Permit--ATTOM link (ATTOMID, then address), joined onto the ATTOM--NFHL universe"
    "${PYTHON}" "${CODE}/attom_permits.py" \
        --state "${STU}" --data "${DATA}" --permits "${PERMITS}" \
        --attom "${GEOCODED}" --attom-nfhl "${NFHL}" --nfhl "${NFHL_ROOT}" \
        --out "${LINKED}" --permits-out "${PERMITS_OUT}" \
        --tmp "${TMP}/permits" --memory "${MEMORY}" --threads "${THREADS}"
fi

# -----------------------------------------------------------------------------
# 4. Assign ATTOM properties to NFIP properties.
#
# The identification step: one ATTOM property per NFIP property, down a ladder
# of successively looser cells. --use-codes restricts the candidate pool to
# single-family homes. --add-tier-15 appends a final block-group x flood-zone
# tier for properties with no recorded construction year, which every earlier
# tier requires and would otherwise drop.
# -----------------------------------------------------------------------------
if step_needed "4/4" "${FINAL}"; then
    # 11-09: the matcher reads nfip_policy_years.parquet beside the properties file (build_nfip_policy_years.py)
    require "${PROPERTIES}" "$(dirname "${PROPERTIES}")/nfip_policy_years.parquet" "${GEOCODED}" "${LINKED}"
    echo "[4/4] Assign SFR ATTOM candidates to NFIP properties"
    "${PYTHON}" "${CODE}/nfip_attom.py" \
        --state "${STU}" --properties "${PROPERTIES}" --attom "${GEOCODED}" \
        --attom-nfhl-permits "${LINKED}" \
        --use-codes 376,380,382,383,385,386 \
        --add-tier-15 \
        --out "${FINAL}" --tmp "${TMP}/assignment" \
        --memory "${MEMORY}" --threads "${THREADS}"
fi

echo "=== ${STU}: done -> ${FINAL} ==="
