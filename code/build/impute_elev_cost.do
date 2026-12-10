/******************************************************************************
Authors: Vendela Norman
Date: 2026-12-09

Description: Cleans the declared job values on ATTOM elevation permits and imputes
    missing elevation costs from year, location and building area.

******************************************************************************/

args data

* -----------------------------------------------------------------------------
* Section 1: Clean elevation costs
* -----------------------------------------------------------------------------

* Import elevation permits with ATTOM house characteristics
use "`data'/build/permit_homes.dta", clear

* Restrict to retrofits
keep if retrofit == 1

* Rename
ren (project_value year) (elev_cost elev_year)

* Create additional variables
// i) County FIPS
gen countycode = fips_state + fips_county
// ii) Low costs: fees, trade permits or partial jobs, not a whole-house lift
gen elev_cost_low = elev_cost < 10000 if !mi(elev_cost)
// iii) High costs: remodel or rebuild lumped in with the lift
gen elev_cost_high = elev_cost > 500000 if !mi(elev_cost)

* Set implausible costs to missing
// TODO: Settle the thresholds. Check low values against the permit description and
// high values against cl_remodel / cl_home_addition.
replace elev_cost = . if elev_cost_low == 1 | elev_cost_high == 1

* -----------------------------------------------------------------------------
* Section 2: Impute missing elevation costs
* -----------------------------------------------------------------------------

* Create imputation variables
// i) Log cost
gen ln_cost = ln(elev_cost)
// ii) Location: own county where it has enough observed costs, else rest of state
bysort countycode: egen _n_cost = count(elev_cost)
gen _location = cond(_n_cost >= 20 & !mi(countycode), countycode, state)
egen location = group(_location)
// iii) State
egen state_id = group(state)
// iv) Log building area, set to 0 with a flag where ATTOM has no area
// Note: Areas outside 300-10,000 sq ft are assessor errors or not single-family homes
replace area_building = . if !inrange(area_building, 300, 10000)
gen area_missing = mi(area_building)
gen ln_area = cond(area_missing == 1, 0, ln(area_building))

* Estimate log cost on year, location and building area
// TODO: Add foundation type and elevation difference once they exist at the permit home.
regress ln_cost i.state_id#c.elev_year i.location ln_area area_missing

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
keep attomid state countycode elev_year elev_cost elev_cost_hat elev_cost_imputed ///
    elev_cost_low elev_cost_high area_building

* Label variables
label var attomid           "ATTOM property ID"
label var state             "State"
label var countycode        "County FIPS"
label var elev_year         "Elevation year"
label var elev_cost         "Elevation cost: declared job value, else imputed (2023 $)"
label var elev_cost_hat     "Predicted elevation cost (2023 $)"
label var elev_cost_imputed "Elevation cost is imputed"
label var elev_cost_low     "Declared job value below $10k (set to missing)"
label var elev_cost_high    "Declared job value above $500k (set to missing)"
label var area_building     "ATTOM building area (sq ft)"

* Save
order attomid state countycode elev_year elev_cost elev_cost_hat elev_cost_imputed
sort attomid
compress
sa "`data'/build/elev_cost.dta", replace
