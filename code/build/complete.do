/******************************************************************************
Authors: Vendela Norman, Anna Li
Date: 2026-12-09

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
    append using "`data'/build/nfip_attom_property/`stl'_nfip_attom_property.dta", ///
        keep(state property_id_state assigned_attomid permit_elevated permit_elevation_year ///
             permit_retrofit permit_project_value permit_funding_type ///
             attom_flood_risk_key permit_completed permit_year_issued permit_status) // 
}
isid state property_id_state
tempfile links
save `links'

* Permit descriptions, one per ATTOM property
// TODO: Move this to more principled location 
use attomid description if !mi(attomid) using "`data'/clean/permit_elevations.dta", clear
bysort attomid (description): keep if _n == _N // 42 ids carry several permits
recast strL description // long text on a 16M-row panel; strL stores it only where filled
tempfile descriptions
save `descriptions'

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
merge m:1 attomid year using "`data'/build/attom_value/attom_value.dta", keep(1 3) nogen
merge m:1 attomid using `descriptions', keep(1 3) nogen
rename (attomid year value description) (assigned_attomid policy_year attom_value elev_description)

* -----------------------------------------------------------------------------
* Section 3: Create new analysis variables
* -----------------------------------------------------------------------------

* Permit flag at the property level: an address whose only permits are elevated new
* construction is not a retrofit
replace permit_elevated = 0 if permit_elevated == 1 & permit_retrofit != 1

* Elevation event: the permit's event year, carried to every policy year of the property
// 10-15 revision: permit_elevation_year is the event year from clean_permits.do (was the issue year)
gen elev_year = permit_elevation_year if permit_elevated == 1
gen elev_attom_ever = !mi(elev_year)
gen elev_attom = policy_year >= elev_year

* Rename 
rename (permit_project_value attom_value elevated lowest_floor_elevation elevation_difference) ///
    (elev_cost property_value elev_nfip lowest_floor_elev elev_difference)

* -----------------------------------------------------------------------------
* Section 4: Apply sample restrictions
* -----------------------------------------------------------------------------

* Drop years w/ missing data
drop if policy_year > 2025

* Restrict to SFHAs
// Note: This is where the premium subsidies have the most bite
replace sfha = (attom_flood_risk_key == "high_risk") if mi(sfha) & !mi(attom_flood_risk_key)
di in red "Dropping `=r(N)' properties with missing SFHA status" // DO WE NEED THIS???
drop attom_flood_risk_key
keep if sfha == 1

* Drop properties whose id covers several structures (claim exceeds coverage)
drop if claim_collision == 1 

* Drop extraneous variables
drop countycode assigned_attomid property_id_state claim_collision ///
    permit_elevated permit_elevation_year permit_retrofit permit_funding_type ///
    value_own value_year permit_completed hma* sfha nfip_flip permit_covered_str 

* -----------------------------------------------------------------------------
* Section 5: Label and save
* -----------------------------------------------------------------------------

* Label
label var elev_nfip                "NFIP elevated-building flag (status, not used for events)"
label var elev_attom               "Elevated per ATTOM permit: 1 from the permit year on"
label var elev_attom_ever          "Elevation permit observed (ATTOM building permit, retrofit)"
label var elev_year                "Elevation year (permit finaled year, else last status year, else issue year)" // 
label var elev_funded              "Grant named in the permit text"
label var property_value           "ATTOM market value in nearest tax year (2023 $)"
label var elev_cost                "Elevation cost: declared job value on the permit (2023 $)"
label var elev_description         "Permit description"
label var permit_covered_strict    "County-year has >= 1 ATTOM permit per 100 properties"
label var nfip_flip                "Year the NFIP elevated flag flips 0 to 1 (kept, not used)"

* Format variables in $ values 
format property_value elev_cost premium policy_cost coverage_building ///
claim cumulative_claims claim_icc hma_spend %12.0f

* Save analysis dataset
order state property_id policy_year construction_year property_value post_firm ///     
    primary_residence elev_attom elev_attom_ever elev_year elev_cost elev_nfip ///
    claim claim_icc icc cumulative_claims rl srl risk_rating_2 premium policy_cost ///
    coverage_building coverage_max bfe elev_difference lowest_floor_elev
sort state property_id policy_year
compress
sa "`data'/analysis/analysis.dta", replace

stop 

* Save extract that can be used for Claude
checksum "`data'/analysis/analysis.dta"
local share = min(1, 500e6 / r(filelen))
bysort property_id (policy_year): gen _draw = runiform() if _n == 1
bysort property_id (policy_year): replace _draw = _draw[1]
keep if _draw < `share'
drop _draw
compress
sa "`data'/analysis/extracts/500M_subsample.dta", replace
