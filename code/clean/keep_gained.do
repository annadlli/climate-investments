/******************************************************************************
Authors: Anna Li
Date: 2026-11-15

Description: Of the permit addresses that the recover switch of clean_permits.do adds,
    keeps only those read by hand as lifts of the existing house.
******************************************************************************/

* 11-15: recovered addresses stay only if read by hand as lifts; 12-09: recovered is marked by clean_permits.do
args data
use state county zipcode street_address using "`data'/clean/permit_review/gained_elevations_1115_rev.dta", clear
duplicates drop
gen byte gained = 1
tempfile g
save `g'
use "`data'/clean/permit_elevations.dta", clear
di "rows from clean_permits (recover = 1): " _N
merge m:1 state county zipcode street_address using `g', keep(1 3)
tab _merge
tab state gained if recovered == 1, missing
tab state if gained == 1 & retrofit == 1 & lift == 1
drop if recovered == 1 & gained != 1
di "rows kept: " _N
tab state retrofit
tab state lift if retrofit == 1
drop recovered gained _merge
save "`data'/clean/permit_elevations.dta", replace
