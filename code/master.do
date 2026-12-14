/******************************************************************************
Authors: Anna Li and Vendela Norman
Date: 2026-12-09

Description: Runs the data-construction pipeline for the climate-investments
    project.

******************************************************************************/

version 18
clear all
set more off
set seed 20260903

* -----------------------------------------------------------------------------
* Paths 
* -----------------------------------------------------------------------------

if "`c(username)'" == "anna" {
    local code "/Users/anna/Desktop/climate-investments/code"
    local data "/Users/anna/Library/CloudStorage/Dropbox/Flooding/Empirical/Data"
    local python "/opt/anaconda3/bin/python"
}
else if "`c(username)'" == "vendelanorman" {
    local code "/Users/vendelanorman/Documents/Econ_PhD/Projects/climate-investments/code"
    local data "/Users/vendelanorman/Library/CloudStorage/Dropbox/Flooding/Empirical/Data"
    local python "/usr/local/bin/python3"
}
else {
    local code "/Users/vendelasolvindnorman/Documents/Econ_PhD/Projects/climate-investments/code"
    local data "/Users/vendelasolvindnorman/Library/CloudStorage/Dropbox/Flooding/Empirical/Data"
    local python "/Users/vendelasolvindnorman/anaconda3/bin/python3"
}

* --- Derived (same for everyone) ---
local output "`data'/../output"

* -----------------------------------------------------------------------------
* Locals
* -----------------------------------------------------------------------------

// States: the panel is built for this list
local states "FL LA TX"

// Dewey/ATTOM acquisition inputs. The manifest is private because it contains
// licensed Dewey endpoint URLs. extract_attom requires an existing run id.
local dewey_manifest "`code'/../anna_private/dewey_manifest_wagner_template.csv"
local dewey_run_id ""

* -----------------------------------------------------------------------------
* Section 1: Set switches 
* -----------------------------------------------------------------------------

// i) Prepare
local import_dewey                      = 0 // import Attom and Builty data from Dewey
local extract_nfip_policies             = 0 // extract per-state NFIP policies
local extract_attom_permits             = 0 // extract per-state ATTOM elevation-candidate permits
local extract_attom                     = 0 // extract per-state ATTOM property data
local geocode_addresses                 = 0 // Census geocode of every ATTOM and candidate-permit address into a per-state address store; sends only new addresses

// ii) Clean
local crosswalks                        = 0 // create geographic crosswalks
local clean_cpi                         = 0 // clean CPI deflator data
local clean_hma                         = 0 // clean FEMA HMA elevation grants (all programs)
local clean_permits                     = 0 // screen ATTOM permits to home elevations, one row per address
local keep_gained                       = 0 // 12-09: of the permit addresses the recover switch adds, keeps the 241 read by hand as lifts
local geocode_permits                   = 0 // fill missing permit ZIP codes and block groups from the geocode cache ( 10-20: no Census call)
local clean_permit_coverage             = 0 // ATTOM permit counts by county/ZIP/city x year; coverage flags (needs geocoded ATTOM)
local clean_nfip_policies               = 1 // clean NFIP policies data
local clean_nfip_claims                 = 0 // clean NFIP claims data
local clean_nfip_multiple_loss          = 0 // clean NFIP multiple-loss data

// iii) Build 
local prep_hma                          = 0 // collapse HMA grants across years to ZIP and county
local prep_nfip_policies                = 0 // append NFIP policy data across states; collapse to property level for the ATTOM match
local nfip_policy_years                 = 0 // 12-09: first and last policy year of each NFIP property, read by the ATTOM match
local merge_nfip_hma                    = 0 // merge NFIP policies, claims, multiple-loss data & HMA data
local merge_datasets                    = 0 // runs all of the torch scripts except geocode_addresses.
    // local attom_geocode                  = 0 // merge geocoded Census block group to full ATTOM property records
    // local attom_nfhl                     = 0 // merge Attom w/ NFHL flood zone data
    // local attom_permits                  = 0 // link elevation permits to ATTOM properties
    // local nfip_attom                     = 0 // merge ATTOM with NFIP using the matching tiers
local parquet_dta                       = 0 // convert parquet file to Stata
local attom_value                       = 0 // ATTOM market value for matched properties, every year, 2023 $ (after parquet_dta)
local attom_value_dta                   = 0 // one Stata copy of the value files
local permit_homes                      = 0 // elevation-permit addresses with matched ATTOM property and house characteristics
local impute_elev_cost                  = 0 // clean permit job values and impute missing elevation costs
local complete                          = 0 // compile final analysis dataset 

// iv) Descriptives
local summary_table                     = 0 // create summary statistics table
local histograms                        = 0 // histograms of cumulative claims and elevation project cost
local claims_by_floor_height            = 0 // paid claims by lowest floor minus base flood elevation, every home with a certificate value 
local wordcloud                         = 0 // word cloud of the screened ATTOM elevation permit descriptions 

// v) Analysis
local es_elevation                      = 0 // event study of premium and claims around the elevation permit
local same_flood_claims                 = 0 // claims of permitted homes before and after the permit vs never-elevated homes in the same flood; cost effectiveness
local elevation                         = 0 // estimating causal effect of elevation on claims and premiums

* -----------------------------------------------------------------------------
* Section 2: Run code    
* -----------------------------------------------------------------------------

// i) Prepare
if `import_dewey' == 1 {
    shell `python' "`code'/prepare/import_dewey.py" ///
        --data "`data'" ///
        --manifest "`dewey_manifest'" ///
        --run-id "`dewey_run_id'"
}
if `extract_nfip_policies' == 1 {
    shell `python' "`code'/prepare/extract_nfip_policies.py" --data "`data'" --states "`states'"
}
if `extract_attom_permits' == 1 {
    shell `python' "`code'/prepare/extract_attom_permits.py" --data "`data'" --states "`states'"
}
if `extract_attom' == 1 {
    shell `python' "`code'/prepare/extract_attom.py" ///
        --data "`data'" ///
        --manifest "`dewey_manifest'" ///
        --run-id "`dewey_run_id'"
}
if `geocode_addresses' == 1 { // 10-20: was geocode_attom (archived)
    shell `python' "`code'/prepare/geocode_addresses.py" --data "`data'" --states "`states'"
}

// ii) Clean
if `crosswalks' == 1 {
    do "`code'/clean/crosswalks.do" "`data'"
}
if `clean_cpi' == 1 {
    do "`code'/clean/clean_cpi.do" "`data'"
}
if `clean_hma' == 1 {
    do "`code'/clean/clean_hma.do" "`data'"
}
if `clean_permits' == 1 {
    do "`code'/clean/clean_permits.do" "`data'" "`states'"
}
if `keep_gained' == 1 { // 12-09: runs after clean_permits and before geocode_permits
    do "`code'/clean/keep_gained.do" "`data'"
}
if `geocode_permits' == 1 {
    shell `python' "`code'/clean/geocode_permits.py" --data "`data'"
}
if `clean_permit_coverage' == 1 {
    shell `python' "`code'/clean/clean_permit_coverage.py" --data "`data'" --states "`states'"
}
if `clean_nfip_policies' == 1 {
    do "`code'/clean/clean_nfip_policies.do" "`data'" "`states'"
}
if `clean_nfip_claims' == 1 {
    do "`code'/clean/clean_nfip_claims.do" "`data'" "`states'"
}
if `clean_nfip_multiple_loss' == 1 {
    do "`code'/clean/clean_nfip_multiple_loss.do" "`data'"
}

// iii) Build
if `prep_hma' == 1 {
    do "`code'/build/prep_hma.do" "`data'"
}
if `prep_nfip_policies' == 1 {
    do "`code'/build/prep_nfip_policies.do" "`data'" "`states'"
}
if `nfip_policy_years' == 1 { // 12-09: runs after prep_nfip_policies and before the match
    shell `python' "`code'/build/build_nfip_policy_years.py" --data "`data'"
}
if `merge_nfip_hma' == 1 {
    do "`code'/build/merge_nfip_hma.do" "`data'"
}
if `merge_datasets' == 1 {
    foreach state of local states {
        shell bash "`code'/slurm/run_property_matching.sh" ///
            --state "`state'" ///
            --data "`data'" ///
            --python "`python'" ///
            --memory "8GB" ///
            --threads 4 ///
            --from 3 ///
            --tmp "`code'/../tmp/matching/`state'"
    }
}
if `parquet_dta' == 1 {
    foreach state of local states {
        local st = lower("`state'")
        shell `python' "`code'/build/parquet_dta.py" ///
            --input "`data'/build/nfip_attom_pipeline_v2/nfip_attom_property/`st'_nfip_attom_property.parquet" ///
            --output "`data'/build/nfip_attom_property/`st'_nfip_attom_property.dta"
    }
}
if `attom_value' == 1 {
    shell `python' "`code'/build/attom_value.py" --data "`data'" --states "`states'"
}
if `attom_value_dta' == 1 {
    shell `python' "`code'/build/parquet_dta.py" ///
        --input "`data'/build/attom_value/*_attom_value.parquet" ///
        --output "`data'/build/attom_value/attom_value.dta"
}
if `permit_homes' == 1 {
    shell `python' "`code'/build/permit_homes.py" --data "`data'" --states "`states'"
}
if `impute_elev_cost' == 1 {
    do "`code'/build/impute_elev_cost.do" "`data'"
}
if `complete' == 1 {
    do "`code'/build/complete.do" "`data'" "`states'"
}

// iv) Descriptives
if `summary_table' == 1 {
    do "`code'/descriptives/summary_table.do" "`data'" "`output'"
}
if `histograms' == 1 {
    do "`code'/descriptives/histograms.do" "`data'" "`output'"
}
if `claims_by_floor_height' == 1 { 
    do "`code'/descriptives/claims_by_floor_height.do" "`data'" "`output'"
}
if `wordcloud' == 1 {
    shell `python' "`code'/descriptives/create_attom_elevation_wordcloud.py" ///
        --data "`data'" --output "`output'/figures/attom_elevation_wordcloud.png" --states "`states'"
}

// v) Analysis
if `es_elevation' == 1 { 
    do "`code'/analysis/es_elevation.do" "`data'" "`output'" "TXFL"
}
if `same_flood_claims' == 1 {
    do "`code'/analysis/same_flood_claims.do" "`data'" "`output'"
}
if `elevation' == 1 { 
    do "`code'/analysis/elevation.do" "`data'"
}
