/******************************************************************************
Authors: Vendela Norman, Anna Li
Date: 2026-10-02

Description: Prepares the final analysis dataset.

******************************************************************************/

* 10-02: the elevation event is the ATTOM permit alone. The other elevation variables are kept in dataset.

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
             attom_flood_risk_key permit_completed permit_year_issued permit_status ///
             permit_year_expired permit_status_last /// 10-16 revision
             permit_lift_no_flood permit_ancillary /// 10-18 revision (10-22: subtype_only dropped)
             permit_n_classifiers permit_cl_home_addition permit_cl_remodel permit_cl_foundations permit_cl_demolition) //  ATTOM classifier flags
    // 11-13: permit_lift (lift rule of clean_permits.do) from the same file, where the link file has it
    foreach v in permit_lift permit_description permit_subtype { // 11-15: one variable at a time, so a file without the text keeps permit_lift
    preserve
        capture use state property_id_state `v' using "`data'/build/nfip_attom_property/`stl'_nfip_attom_property.dta", clear
        local has_lift = _rc == 0
        if `has_lift' {
            tempfile lift_`stl'
            save `lift_`stl''
        }
    restore
    if `has_lift' merge 1:1 state property_id_state using `lift_`stl'', keep(1 3 4 5) update nogen
    }
}
capture confirm variable permit_lift // 11-13: missing where the link files predate the flag
if _rc gen byte permit_lift = .
foreach v in permit_description permit_subtype { // 11-15: permit text, blank where the link files predate it
    capture confirm variable `v'
    if _rc gen str1 `v' = ""
}
isid state property_id_state
tempfile links
save `links'

* -----------------------------------------------------------------------------
* Section 2: Merge datasets
* -----------------------------------------------------------------------------

* Import NFIP-HMA panel
use "`data'/build/nfip_hma_panel.dta", clear

* Merge permit coverage
// TODO: Some localities within county don't report. Refine crosswalk. 
ren policy_year year
merge m:1 countycode year using "`data'/clean/permit_coverage_county.dta", keep(1 3) ///
    keepusing(year permit_covered_strict) gen(permit_merge)
ren year policy_year

* Merge ATTOM property / permit links
merge m:1 state property_id_state using `links', keep(1 3) nogen
gen attom_matched = assigned_attomid != ""

* Merge in ATTOM market values 
rename (assigned_attomid policy_year) (attomid year)
merge m:1 attomid year using "`data'/build/attom_value/attom_value.dta", keep(1 3) nogen
rename (attomid year value) (assigned_attomid policy_year attom_value)

* -----------------------------------------------------------------------------
* Section 3: Create new analysis variables
* -----------------------------------------------------------------------------

* Permit flag at the property level: missing where a permit is unobservable (no ATTOM
* match, or the county never had a permit feed in the property's policy years);
* an address whose only permits are elevated new construction is not a retrofit
bysort property_id: egen _ever_covered = max(permit_merge == 3)
replace permit_elevated = . if attom_matched != 1 | _ever_covered == 0
replace permit_elevated = 0 if permit_elevated == 1 & permit_retrofit != 1
drop _ever_covered

* Elevation event: the permit's event year, carried to every policy year of the property
// 10-15 revision: permit_elevation_year is the event year from clean_permits.do (was the issue year)
gen elevation_year = permit_elevation_year if permit_elevated == 1
gen elevation_retrofit = !mi(elevation_year)
gen elevated_attom = policy_year >= elevation_year if !mi(permit_elevated)

* Permit completion flag (no restriction here; the analysis scripts apply the rule)
// 10-15 revision: permit_done = a FINAL or COMPLETE row in the status history, missing without a permit
gen permit_done = permit_completed == 1 if elevation_retrofit
quietly count if elevation_retrofit & permit_done
di "permitted homes with a completed permit: " r(N) " property-years"

// 10-16 revision: permit_dead = no completion and the permit expired, was cancelled, withdrawn, rejected or revoked (status history); missing without a permit
gen permit_dead = permit_done == 0 & (!mi(permit_year_expired) | ///
    inlist(upper(permit_status_last), "EXPIRED", "CANCELED", "CANCELLED", "WITHDRAWN", "REJECTED", "REVOKED")) if elevation_retrofit
quietly count if elevation_retrofit & permit_dead
di "permitted homes with a dead permit: " r(N) " property-years"

// 10-18 revision: the two 10-17 permit flags (clean_permits.do), kept as flags, no restriction; missing without a retrofit permit (10-22: subtype_only dropped)
foreach v in lift_no_flood ancillary {
    replace permit_`v' = . if !elevation_retrofit
    di _n "permitted homes flagged permit_`v' by state (property-years; missing = flag not on the link file):"
    tab state permit_`v' if elevation_retrofit, missing
}
foreach v in n_classifiers cl_home_addition cl_remodel cl_foundations cl_demolition {
    replace permit_`v' = . if !elevation_retrofit
}
// 11-13: the lift-rule flag, kept as a flag, no restriction; missing without a retrofit permit
replace permit_lift = . if !elevation_retrofit
replace permit_description = "" if !elevation_retrofit // 11-15: text only where a retrofit permit is observed
replace permit_subtype = "" if !elevation_retrofit
di _n "permitted homes by permit_lift and state (property-years; missing = flag not on the link file):"
tab state permit_lift if elevation_retrofit, missing
di _n "permitted homes by ATTOM classifier (property-years; missing = no label at the address):"
tab state permit_cl_home_addition if elevation_retrofit, missing
tab state permit_cl_remodel if elevation_retrofit, missing

* Funding named in the permit text
gen elevation_funded = inlist(permit_funding_type, 1, 2, 3, 5) if elevation_retrofit

* Rename 
rename (permit_project_value attom_value) (elevation_cost property_value)

* -----------------------------------------------------------------------------
* Section 4: Apply sample restrictions
* -----------------------------------------------------------------------------

* Drop properties whose id covers several structures 
drop if claim_collision == 1 

* Drop years w/ missing data
drop if policy_year > 2025

* Restrict to SFHAs
// Note: This is where the premium subsidies have the most bite
// 10-15 revision: where the NFIP rated zone is missing, take the NFHL zone of the matched house
quietly count if mi(sfha) & !mi(attom_flood_risk_key)
di "SFHA from the NFHL zone of the matched house (NFIP zone missing): " r(N) " property-years"
replace sfha = (attom_flood_risk_key == "high_risk") if mi(sfha) & !mi(attom_flood_risk_key)
drop attom_flood_risk_key
keep if sfha == 1 

* Keep whole-house elevations
// 12-09: drops every house whose permit does not say the house itself is raised
bysort property_id: egen byte _not_lift = max(elevation_retrofit == 1 & permit_lift == 0)
drop if _not_lift
drop _not_lift

* Restrict to homes with permit coverage
// 12-09: drops homes with no matched ATTOM house or no county permit feed in their policy years
bysort property_id: egen byte _unobs = max(missing(elevated_attom))
drop if _unobs
drop _unobs

* Drop extraneous variables
drop permit_merge countycode assigned_attomid property_id_state claim_collision ///
    permit_elevated permit_elevation_year permit_retrofit permit_funding_type ///
    value_own value_year permit_completed /// 10-15 revision
    permit_year_expired permit_status_last // 10-16 revision

* -----------------------------------------------------------------------------
* Section 5: Label and save
* -----------------------------------------------------------------------------

* Label
label var elevated                 "NFIP elevated-building flag (status, not used for events)"
label var elevated_attom           "Elevated per ATTOM permit: 1 from the permit year on; missing where a permit is unobservable"
label var elevation_retrofit       "Elevation permit observed (ATTOM building permit, retrofit)"
label var elevation_year           "Elevation year (permit finaled year, else last status year, else issue year)" // 
label var elevation_funded         "Grant named in the permit text"
label var attom_matched            "NFIP property has an assigned ATTOM property"
label var property_value           "ATTOM market value in nearest tax year (2023 $)"
label var elevation_cost           "Elevation cost: declared job value on the permit (2023 $)"
label var permit_covered_strict    "County-year has >= 1 ATTOM permit per 100 properties"
label var nfip_flip                "Year the NFIP elevated flag flips 0 to 1 (kept, not used)"
label var nfip_icc                 "Year of an ICC claim payment (kept, not used)"
label var permit_done              "Permit has a FINAL or COMPLETE status row (ATTOM status history); missing without a permit" //
label var permit_status            "Raw last-known status label on the permit record" // 
label var permit_dead              "Permit dead: expired, cancelled, withdrawn, rejected or revoked, never completed" // 10-16 revision
label var permit_year_issued       "Permit issue year (elevation_year is the event year)" // 
label var permit_lift_no_flood     "Permit: lift-the-house phrase, no flood / FEMA / grant wording (10-17 flag)" // 10-18 revision
label var permit_ancillary         "Permit: trade or reconnect permit tied to a raise (10-17 flag)" // 10-18 revision
label var permit_lift              "Permit: text states a lift of the existing house (11-13 lift rule); missing without a permit" // 11-13 revision
label var permit_description       "Permit description text (distinct texts at the address joined by |); blank without a permit" // 11-15 revision
label var permit_subtype           "Permit type - subtype text (joined by |); blank without a permit" // 11-15 revision
label var permit_n_classifiers     "Permit: distinct ATTOM classifiers at the address (missing = none)"
label var permit_cl_home_addition  "Permit: ATTOM classifier HOME ADDITION at the address"
label var permit_cl_remodel        "Permit: ATTOM classifier bathroom, kitchen or multi-room remodel at the address"
label var permit_cl_foundations    "Permit: ATTOM classifier FOUNDATIONS at the address"
label var permit_cl_demolition     "Permit: ATTOM classifier DEMOLITION at the address"

* Save analysis dataset
order state property_id policy_year construction_year property_value post_firm ///
    sfha primary_residence elevated elevated_attom elevation_retrofit elevation_year ///
    elevation_funded elevation_cost nfip_flip nfip_icc risk_rating_2 premium policy_cost ///
    coverage_building claim cumulative_claims claim_icc rl srl 
sort state property_id policy_year
compress
recast strL permit_description permit_subtype // 11-15: text on 0.25% of rows; fixed-width str1039 made the file 22 GB
sa "`data'/analysis/analysis.dta", replace

* Save extract that can be used for Claude
bysort property_id (policy_year): gen _draw = runiform() if _n == 1
bysort property_id (policy_year): replace _draw = _draw[1]
keep if _draw < 0.5
drop _draw
cap mkdir "`data'/analysis/extracts" // 
sa "`data'/analysis/extracts/500M_subsample.dta", replace
