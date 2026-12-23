/******************************************************************************
Authors: Vendela Norman
Date: 2026-12-23

Description: Cleans the declared job values on ATTOM elevation permits and imputes
    missing elevation costs from year, location and building area.

******************************************************************************/

args data

* -----------------------------------------------------------------------------
* Section 1: Clean elevation costs
* -----------------------------------------------------------------------------

* Import elevation permits 
use "`data'/build/permit_homes.dta", clear

* Format variables 
format elev_cost* total_fees %12.0f

* Restrict to true elevations 
keep if elevation == 1 

* Keep relevant variables 
keep attomid state  fips_state fips_county elev_year elevation elev_cost ///
    total_fees area_building foundation remodel home_addition new_construction ///
    elev_description 
    
* Order 
order attomid fips_state elev_year elevation elev_cost total_fees area_building elev_description

* Create foundation type variable
// Note: ATTOM's foundation before the lift
gen _foundation = cond(mi(foundation), "missing", "other")
replace _foundation = "slab" if inlist(foundation, 100, 101, 105)
replace _foundation = "pier" if inrange(foundation, 300, 404) | foundation == 501
replace _foundation = "footing" if inrange(foundation, 200, 202)
label define foundation_type_lbl 1 "slab" 2 "pier" 3 "footing" 4 "other" 5 "missing"
encode _foundation, gen(foundation_type) label(foundation_type_lbl)
drop _foundation

* -----------------------------------------------------------------------------
* Section 2: Impute missing elevation costs
* -----------------------------------------------------------------------------

* Set implausible costs to missing
// Low costs: fees, trade permits or partial jobs, not a whole-house lift
// High costs: remodel or rebuild lumped in with the lift
replace elev_cost = . if !inrange(elev_cost, 20000, 500000)
replace elev_cost = . if elev_cost > 300000 & (remodel == 1 | home_addition == 1)
replace elev_cost= . if new_construction

* Create imputation variables
// i) Log cost
gen ln_cost = ln(elev_cost)
// ii) Location: own county where it has enough observed costs, else rest of state
gen countycode = fips_state + fips_county
bysort countycode: egen _n_cost = count(elev_cost)
gen _location = cond(_n_cost >= 20 & !mi(countycode), countycode, state)
egen location = group(_location)
// iii) State
egen state_id = group(state)
// iv) Building area in bins
// Note: Areas outside 300-10,000 sq ft are assessor errors or not single-family homes
replace area_building = . if !inrange(area_building, 300, 10000)
gen _area = "missing"
replace _area = "under 1,200"   if area_building < 1200
replace _area = "1,200-1,799"   if inrange(area_building, 1200, 1799)
replace _area = "1,800-2,499"   if inrange(area_building, 1800, 2499)
replace _area = "2,500 or more" if area_building >= 2500 & !mi(area_building)
label define area_type_lbl 1 "under 1,200" 2 "1,200-1,799" 3 "1,800-2,499" 4 "2,500 or more" 5 "missing"
encode _area, gen(area_type) label(area_type_lbl)
drop _area

* Estimate log cost on year, location and building area
// TODO: Add foundation type and elevation difference once they exist at the permit home.
/* regress ln_cost i.state_id#c.elev_year i.location ln_area area_missing */
regress ln_cost i.location##c.elev_year i.area_type
regress ln_cost i.location##c.elev_year i.area_type i.foundation_type

* Predict costs
// Note: exp(xb) understates the mean cost, so scale by the mean of exp(residual)
predict _xb, xb
predict _resid, residuals
gen _smear = exp(_resid)
sum _smear, meanonly
gen elev_cost_hat = exp(_xb) * r(mean)

* Fill in missing costs
gen elev_cost_imputed = mi(elev_cost)
replace elev_cost = elev_cost_hat if elev_cost_imputed == 1

* Keep one row per ATTOM property
// Note: A few ATTOM ids carry several addresses. Observed costs are kept over imputed ones.
drop if mi(attomid) // address never matched to an ATTOM property
bysort attomid (elev_cost_imputed elev_cost): keep if _n == 1

* Keep relevant variables
keep attomid state countycode elev_year elev_cost elev_cost_hat elev_cost_imputed area_building

* Format variables 
format elev_cost* %12.0f

* Label variables
label var attomid           "ATTOM property ID"
label var state             "State"
label var countycode        "County FIPS"
label var elev_year         "Elevation year"
label var elev_cost         "Elevation cost: declared job value, else imputed (2023 $)"
label var elev_cost_hat     "Predicted elevation cost (2023 $)"
label var elev_cost_imputed "Elevation cost is imputed"
label var area_building     "ATTOM building area (sq ft)"

* Save
order attomid state countycode elev_year elev_cost elev_cost_hat elev_cost_imputed
sort attomid
compress
sa "`data'/build/elev_cost.dta", replace
