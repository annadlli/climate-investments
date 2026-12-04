/******************************************************************************
Authors: Anna Li
Date: 2026-12-03
Description: event study of elevation permits, nfip premiums, and claims
******************************************************************************/

args data output section 
* setup
local control_share = 0.10 //arbitrary choice
local cohort_first  = 2012
local cohort_last   = 2022
local window        = 5
local ref_period    = 0 //permit year is reference year

local blue "23 107 135"
local opts graphregion(color(white)) plotregion(color(white))
//default is the version used in slides (11-28), which is TXFL
if "`section'" == "" local section TXFL 
foreach spec of local section {
local sfx = cond("`spec'" == "all", "", "_`spec'")
set sortseed 1001 // Stata's launch sort seed, so the control draw is the same whatever ran earlier in the session

set seed 20260917

cap log close es_elevation
log using "`output'/logs/es_elevation`sfx'.log", replace text name(es_elevation) 


* =============================================================================
* 1 sample
* =============================================================================

* load variables used in the analysis
use state property_id policy_year flood_zone premium claim ///
    construction_year post_firm elevation_retrofit ///
    elevation_year elevated_attom censusblockgroupfips /// 
    nfip_icc /// 10-14
    permit_dead /// 10-16
    coverage_building property_value primary_residence rl /// 
    permit_lift /// whole-house flag for the lift and TX sections
    using "`data'/analysis/analysis.dta", clear

* create county, flood zone, and claim indicator
gen countycode = substr(censusblockgroupfips, 1, 5)
gen zone = substr(flood_zone, 1, 1)
gen any_claim = claim > 0
drop censusblockgroupfips flood_zone

// keeps homes with an ATTOM match and a county permit
keep if !missing(elevated_attom)
drop elevated_attom

// 11-28: keep only whole house lifts (revised elevation definition)
if "`spec'" != "all" drop if elevation_retrofit == 1 & permit_lift == 0
if !inlist("`spec'", "all", "lift") keep if strpos("`spec'", state) > 0 
drop permit_lift

//10-14 revision: drop homes with an ICC payment from treated and controls alike
quietly count if !missing(nfip_icc)
di "ICC home-years dropped: " r(N)
drop if !missing(nfip_icc)
drop nfip_icc

//10-16 revision: elevation events from dead permits leave the sample; live and done permits stay
bysort property_id (policy_year): gen _dead_home = _n == 1 & permit_dead == 1
levelsof state, local(dead_states)
foreach st of local dead_states {
    quietly count if permit_dead == 1 & state == "`st'"
    local dead_years = r(N)
    quietly count if _dead_home & state == "`st'"
    di "`st': dead-permit homes dropped: " r(N) " (" `dead_years' " home-years)"
}
drop if permit_dead == 1
drop permit_dead _dead_home

* define treated and never-permitted homes: the ATTOM elevation permit
gen permit = elevation_retrofit

* keep counties with at least one treated home
bysort countycode: egen county_has_permit = max(permit)
keep if county_has_permit

* randomly keep a share of control properties (10% for now)
gen u = runiform()
bysort property_id (policy_year): replace u = u[1]
keep if permit | u < `control_share'
drop u county_has_permit

* create fixed effect and cluster ids
egen cell = group(countycode zone policy_year)
egen county_id = group(countycode)


* =============================================================================
* 2 event study
* =============================================================================

* keep treatment cohorts with enough pre and post years
gen es_sample = !permit | inrange(elevation_year, `cohort_first', `cohort_last')

* define treatment cohort and event time, binned at plus or minus the window
gen cohort = elevation_year if permit & es_sample
gen event = policy_year - cohort
replace event = -`window' if event < -`window'
replace event =  `window' if event > `window' & !missing(event)

* cohort by event-time indicators, omitting the reference period
levelsof cohort, local(cohorts)
local terms
foreach g of local cohorts {
    forvalues j = 0/`=2 * `window'' {
        if `j' - `window' == `ref_period' continue
        gen d`g'_`j' = cohort == `g' & event == `j' - `window'
        local terms `terms' d`g'_`j'
    }
}

* report sample sizes
egen home_tag = tag(property_id)
egen county_tag = tag(countycode)
quietly count if home_tag & permit & es_sample
di "Permitted homes in event study: " r(N)
quietly count if home_tag & !permit
di "Control homes: " r(N)
quietly count if county_tag
di "Counties: " r(N)

//steps:
//1. estimate cohort-specific effects for each outcome
//2. average them at each event time with the cohorts' sample shares as weights
local outcomes premium claim any_claim
//estimates matrix
matrix E = J(`=2 * `window' + 1', `=2 * `: word count `outcomes''', 0)
local col = 1
//summary matrix for the event-study sample
matrix S = J(5, `: word count `outcomes'', .) 
matrix rownames S = mean_pre pretrend_p N n_permit n_control
matrix colnames S = `outcomes'

//regression
foreach y of local outcomes {

    local sample if es_sample
    //when looking at premium as outcome, look at only positive and nonmissing premiums
    if "`y'" == "premium" local sample if es_sample & premium > 0 & !missing(premium) 

    reghdfe `y' `terms' `sample', absorb(property_id cell) vce(cluster county_id)

//loop over event times to get the weighted average of the cohort-specific effects
    forvalues j = 0/`=2 * `window'' {
        if `j' - `window' == `ref_period' continue //skip reference period
        local total = 0
        local expr
        foreach g of local cohorts {
            quietly count if d`g'_`j' & e(sample)
            if r(N) == 0 continue
            local total = `total' + r(N)
            local expr `expr' + `r(N)' * d`g'_`j' 
        }
        //average the cohort-specific effects at this event time, weighted by the cohorts' sample shares
        quietly lincom (`expr') / `total'
        matrix E[`j' + 1, `col']     = r(estimate)
        matrix E[`j' + 1, `col' + 1] = r(se)
        if `j' - `window' < `ref_period' local pre_tests `pre_tests' ((`expr') = 0) //pre-tests for the pre-period coefficients jointly zero
    }

//fill S
    local c = (`col' + 1) / 2
    quietly test `pre_tests' //check if the pre-period coefficients are jointly zero
    matrix S[2, `c'] = r(p)
    local pre_tests
    quietly summarize `y' if e(sample) & permit & event < `ref_period' //pre-period mean for permitted homes
    matrix S[1, `c'] = r(mean)
    matrix S[3, `c'] = e(N)
    gen byte _s = e(sample)
    bysort property_id: egen _in = max(_s)

//balance table: permitted and control homes, and the number of counties and house-years in the event-study sample
    if "`y'" == "claim" {
        preserve
            keep if _s
            egen _ct = tag(countycode)
            quietly count if _ct
            local n_county_es = r(N)
            quietly count
            local n_hy_es = r(N)
            collapse (mean) premium claim any_claim coverage_building property_value construction_year post_firm ///
                primary_residence rl permit, by(property_id)
            collapse (mean) premium claim any_claim coverage_building property_value construction_year post_firm ///
                primary_residence rl (count) houses = property_id, by(permit)
            gen counties = `n_county_es'
            gen house_years = `n_hy_es'
            tempfile balance
            save `balance'
        restore
    }

    quietly count if home_tag & _in & permit
    matrix S[4, `c'] = r(N)
    quietly count if home_tag & _in & !permit
    matrix S[5, `c'] = r(N)
    drop _s _in

    local col = `col' + 2
}

* label and display event-study estimates
local rows
forvalues k = -`window'/`window' {
    local rows `rows' t`k'
}
matrix rownames E = `rows'
matrix colnames E = premium_b premium_se claim_b claim_se any_claim_b any_claim_se
matrix list E
matrix list S

// 11-25: the LaTeX table writer is deleted, the deck does not use it
//write to excel 
preserve
    clear
    svmat E, names(col) 
    gen t = _n - `window' - 1
    order t
    export excel using "`output'/tables/es_elevation`sfx'.xlsx", sheet("event_study") firstrow(variables) replace 
    clear
    svmat S, names(col)
    gen row = ""
    local rn : rownames S
    forvalues i = 1/5 { 
        replace row = "`: word `i' of `rn''" in `i'
    }
    order row
    export excel using "`output'/tables/es_elevation`sfx'.xlsx", sheet("sample", replace) firstrow(variables)
restore

//the balance table
preserve
    use `balance', clear
    export excel using "`output'/tables/es_elevation`sfx'.xlsx", sheet("balance") firstrow(variables) sheetreplace
restore


* =============================================================================
* 3 event-study figures
* =============================================================================

local title_premium   "Effect on premium (2023 \$)"
local title_claim     "Effect on paid claim (2023 \$)"
local title_any_claim "Effect on probability of a paid claim"

foreach y of local outcomes {
    preserve
        clear
        svmat E, names(col)
        gen t  = _n - `window' - 1
        gen lo = `y'_b - 1.96 * `y'_se
        gen hi = `y'_b + 1.96 * `y'_se

        * plot estimates and 95 percent confidence intervals
        twoway (rcap lo hi t, lcolor("`blue'")) (scatter `y'_b t, mcolor("`blue'") msymbol(O)), ///
            yline(0, lcolor(black) lwidth(thin)) ylabel(, nogrid) `opts' legend(off) /// removed gray lines
            xtitle("Years from permit") ytitle("`title_`y''") xlabel(-`window'(1)`window', nogrid)

        graph save   "`output'/figures/es_elevation_`y'`sfx'.gph", replace 
        graph export "`output'/figures/es_elevation_`y'`sfx'.png", width(2000) replace
    restore
}

log close es_elevation
} 
