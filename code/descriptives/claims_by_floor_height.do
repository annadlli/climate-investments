/******************************************************************************
Authors: Anna Li and Vendela Norman
Date: 2026-11-21
Description: Paid claims by floor height (lowest floor minus the base flood elevation on the
    NFIP elevation certificate) among all homes with a certificate value: figure and table.

******************************************************************************/

args data output

local blue "23 107 135"

//find typical elevation height, use permit description
use property_id permit_lift permit_description using "`data'/analysis/analysis.dta" if permit_lift == 1, clear
bysort property_id: keep if _n == 1
gen text = lower(permit_description)
replace text = subinstr(text, char(34), " in ", .)
replace text = subinstr(text, char(39), " ft ", .)
replace text = ustrregexra(text, "\b(feet|foot)\b", "ft")
replace text = ustrregexra(text, "\b(inches|inch)\b", "in")
replace text = ustrregexra(text, "\s+", " ")
//pattern: lift word, then house words, then a number that is not a count, a size or a flood level
local verb   "(?<!flood )(?<!floor )\b(?:rais|elevat|lift)(?:e|ed|ing|ion)?\b" //lift
local words  "(?: (?:the|this|an?|our|existing|exstg|entire|current|single|family|home|house|residence|dwelling|structure|property|slab|foundation|of|by|up|approx\.?|approximately|appx\.?|about|another|will|be|to be|is|was|being|going|lifted|raised|elevated|\(|\*+)){0,8}"
local number "(?<![\d.\-/#])(\d{1,2}(?:\.\d{1,2})?)(?![\d/:#])"
local range  "(?: ?- ?(\d{1,2}(?:\.\d)?)(?![\d\-]))?"
local unit   " ?(ft|in)?(?: ?(\d{1,2}) ?(?:in)?\b(?![\d.]))?"
local stop   "(?![a-z0-9]| ?(?:sets?|stor|sty|stry|landing|step|stair|fixture|sq|x ?\d|navd|ngvd|amsl|msl|amp|unit|lot|blk|attached|car|irc|-\d|family|bedroom|existing|bldg|uses|sealed|plus|above (?:the )?(?:a?bfe|bff|base|heag)))"
local lift   "`verb'`words' ?\(?`number'`range'`unit'`stop'"
gen feet   = real(ustrregexs(1)) if ustrregexm(text, "`lift'")
gen feet2  = real(ustrregexs(2)) if ustrregexm(text, "`lift'")
gen unit   = ustrregexs(3)       if ustrregexm(text, "`lift'")
gen inches = real(ustrregexs(4)) if ustrregexm(text, "`lift'")
//lift height in feet, taking median of range, with inches converted
gen lift_height = feet
replace lift_height = (feet + feet2) / 2 if !missing(feet2)
replace lift_height = feet / 12 if unit == "in" & missing(feet2)
replace lift_height = (feet + feet2) / 24 if unit == "in" & !missing(feet2)
replace lift_height = feet + inches / 12 if unit != "in" & missing(feet2) & inches < 12
// assumption: a number above 15 with no unit after raise, elevate or lift word is read as inches
gen found = ustrregexs(0) if ustrregexm(text, "`lift'")
replace lift_height = lift_height / 12 if lift_height > 15 & unit == "" & !ustrregexm(found, "^elevation")
//others are assumed to be not useful/inapplicable
replace lift_height = . if lift_height > 15

summarize lift_height, detail
local lift_ft  = round(r(p50)) //5 ft. mean is also 5.32

//assumptions for saving calculations
local years    = 30
local discount = 0.03

* -----------------------------------------------------------------------------
* Section 1: Sample
* -----------------------------------------------------------------------------

* Every home of the analysis file with a certificate value
use property_id policy_year claim elevation_difference using "`data'/analysis/analysis.dta", clear

* Floor height: the home's first certificate value, in feet; values beyond 30 ft are codes
gen height = elevation_difference if abs(elevation_difference) <= 30
bysort property_id (policy_year): gen first = sum(!missing(height)) == 1 & !missing(height)
gen height_first = height if first
bysort property_id: egen floor_height = max(height_first)
keep if !missing(floor_height)

* One-foot bins, the ends pooled at 4 ft below and 8 ft above the base flood elevation
gen bin = max(-4, min(8, round(floor_height)))
gen any_claim = claim > 0

* -----------------------------------------------------------------------------
* Section 2: Claims by bin
* -----------------------------------------------------------------------------

egen home_tag = tag(property_id)
gen bin_id = bin + 5
matrix T = J(13, 7, .)
matrix colnames T = floor_height claim claim_se any_claim any_claim_se homes house_years
local c = 2
foreach y in claim any_claim {
    regress `y' ibn.bin_id, nocons vce(cluster property_id)
    forvalues i = 1/13 {
        matrix T[`i', 1] = `i' - 5
        matrix T[`i', `c'] = _b[`i'.bin_id]
        matrix T[`i', `c' + 1] = _se[`i'.bin_id]
    }
    local c = `c' + 2
}
forvalues i = 1/13 {
    count if bin_id == `i' & home_tag
    matrix T[`i', 6] = r(N)
    count if bin_id == `i'
    matrix T[`i', 7] = r(N)
}
matrix list T

* -----------------------------------------------------------------------------
* Section 3: Table and figure
* -----------------------------------------------------------------------------

clear
svmat T, names(col)
label variable floor_height "Lowest floor minus base flood elevation (ft); -4 and 8 pool the ends"
label variable claim        "Paid claim per house-year (2023 $)"
label variable claim_se     "Standard error, clustered by home"
label variable any_claim    "Share of house-years with a paid claim"
label variable any_claim_se "Standard error, clustered by home"
label variable homes        "Homes"
label variable house_years  "House-years"

* Yearly saving from a lift: the bin's mean claim minus the mean claim `lift_ft' bins higher, then its present value
gen saving_year = claim - claim[min(_n + `lift_ft', _N)]
gen saving_pv   = saving_year * (1 - (1 + `discount')^-`years') / `discount'
label variable saving_year "Claims saved a year by a `lift_ft' ft lift (2023 $)"
label variable saving_pv   "Present value over `years' years at `=100 * `discount''% (2023 $)"
list floor_height claim saving_year saving_pv, noobs
export excel using "`output'/tables/claims_by_floor_height_all.xlsx", firstrow(variables) replace

gen lo = claim - 1.96 * claim_se
gen hi = claim + 1.96 * claim_se
twoway (rcap lo hi floor_height, lcolor("`blue'")) ///
       (connected claim floor_height, mcolor("`blue'") lcolor("`blue'") msymbol(O)), ///
    ylabel(0(500)2500, nogrid format(%9.0fc)) ///
    xlabel(-4 "≤ -4" -3 "-3" -2 "-2" -1 "-1" 0 "0" 1 "1" 2 "2" 3 "3" 4 "4" 5 "5" 6 "6" 7 "7" 8 "≥ 8", nogrid) ///
    graphregion(color(white)) plotregion(color(white)) legend(off) ///
    xtitle("Lowest floor elevation relative to BFE (ft)") ytitle("Mean claims paid per home per year (2023 \$)") 
graph save   "`output'/figures/claims_by_floor_height_all.gph", replace
graph export "`output'/figures/claims_by_floor_height_all.png", width(2000) replace
