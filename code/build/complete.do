/******************************************************************************
Authors: Vendela Norman, Anna Li
Date: 2026-12-23

Description: Prepares the final analysis dataset.

******************************************************************************/

args data states

* -----------------------------------------------------------------------------
* Section 1: Prepare ATTOM property / permit links
* -----------------------------------------------------------------------------

* Append the state link files
clear
foreach st of local states {
    local stl = strlower("`st'")
    parqit appendin using "`data'/build/nfip_attom_pipeline_v2/nfip_attom_property/`stl'_nfip_attom_property.parquet", ///
        keep(state property_id_state assigned_attomid elevation elev_year ///
             elev_description permit_funding_type permit_year_issued permit_status)
}
recast strL elev_description
isid state property_id_state
tempfile links
save `links'

* -----------------------------------------------------------------------------
* Section 2: Merge datasets
* -----------------------------------------------------------------------------

* Import NFIP-HMA panel
use "`data'/build/nfip_hma_panel.dta", clear

* Merge permit coverage and drop homes with no permit feed coverage
// TODO: Some localities within county don't report. Refine crosswalk.
ren policy_year year
merge m:1 countycode year using "`data'/clean/permit_coverage_county.dta", keep(1 3) ///
    keepusing(year permit_covered_strict) gen(permit_merge)
ren year policy_year
bysort property_id: egen _ever_covered = max(permit_merge == 3)
drop if _ever_covered == 0
drop _ever_covered permit_merge

* Merge ATTOM property / permit links and restrict to homes with full data coverage
merge m:1 state property_id_state using `links', keep(3) nogen

* Merge in ATTOM market values 
rename (assigned_attomid policy_year) (attomid year)
parqit mergein m:1 attomid year using "`data'/build/attom_value/*_attom_value.parquet", keep(1 3) nogen

* Merge in elevation costs
merge m:1 attomid using "`data'/build/elev_cost.dta", keep(1 3) keepusing(elev_cost elev_cost_imputed) nogen
rename (attomid year value) (assigned_attomid policy_year attom_value)

* -----------------------------------------------------------------------------
* Section 3: Create new analysis variables
* -----------------------------------------------------------------------------

* Elevation event: the permit's event year, carried to every policy year of the property
gen elev_attom_ever = !mi(elev_year)
gen elev_attom = policy_year >= elev_year

* Rename 
rename (attom_value elevated lowest_floor_elevation elevation_difference) ///
    (property_value elev_nfip lowest_floor_elev elev_difference)

* -----------------------------------------------------------------------------
* Section 4: Apply sample restrictions
* -----------------------------------------------------------------------------

* Drop years w/ missing data
drop if policy_year > 2025

* Restrict to SFHAs
// Note: This is where the premium subsidies have the most bite
keep if sfha == 1

* Drop properties whose id covers several structures (claim exceeds coverage)
drop if claim_collision == 1 

* Drop extraneous variables
drop countycode assigned_attomid property_id_state claim_collision ///
    elevation permit_funding_type ///
    value_own value_year hma* sfha nfip_flip permit_covered_str 

* -----------------------------------------------------------------------------
* Section 5: Label and save
* -----------------------------------------------------------------------------

* Label
label var elev_nfip                "NFIP elevated-building flag (status, not used for events)"
label var elev_attom               "Elevated per ATTOM permit: 1 from the permit year on"
label var elev_attom_ever          "Elevation permit observed (ATTOM building permit)"
label var elev_year                "Elevation year (permit finaled year, else last status year, else issue year)" // 
label var property_value           "ATTOM market value in nearest tax year (2023 $)"
label var elev_cost                "Elevation cost: declared job value, else imputed (2023 $)"
label var elev_description         "Permit description"

* Format variables in $ values 
format property_value elev_cost premium policy_cost coverage_building ///
claim damage damage_building damage_contents cumulative_claims claim_icc %12.0f

* Save analysis dataset
order state property_id policy_year construction_year property_value post_firm ///     
    primary_residence elev_attom elev_attom_ever elev_year elev_cost elev_cost_imputed elev_nfip ///
    claim damage damage_building damage_contents claim_icc icc cumulative_claims rl srl ///
    risk_rating_2 premium policy_cost ///
    coverage_building coverage_max bfe elev_difference lowest_floor_elev
sort state property_id policy_year
compress
sa "`data'/analysis/analysis.dta", replace

* Save extract that can be used for Claude
checksum "`data'/analysis/analysis.dta"
local share = min(1, 500e6 / r(filelen))
bysort property_id (policy_year): gen _draw = runiform() if _n == 1
bysort property_id (policy_year): replace _draw = _draw[1]
keep if _draw < `share'
drop _draw
compress
sa "`data'/analysis/extracts/500M_subsample.dta", replace
