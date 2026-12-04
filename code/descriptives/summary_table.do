/******************************************************************************
Authors: Anna Li and Vendela Norman
Date: 2026-12-03

Description: Summary statistics table of the analysis dataset, for all, pre-FIRM
    and post-FIRM homes.

******************************************************************************/

args data output

* -----------------------------------------------------------------------------
* Section 1: Property-year statistics
* -----------------------------------------------------------------------------

use property_id policy_year post_firm premium claim cumulative_claims rl srl ///
    elevation_retrofit elevation_cost property_value ///
    using "`data'/analysis/analysis.dta", clear
gen any_claim = claim > 0 & !mi(claim)
gen all = 1
gen pre_firm = post_firm == 0
local groups all pre_firm post_firm
//11-21: added median paid claim in a claim year, repetitive loss shares
mat S = J(13, 3, .)
local j = 1
foreach g of local groups {
    // premium: median over property-years with a positive premium
    qui sum premium if `g' & premium > 0, detail
    mat S[1, `j'] = r(p50)
    // loss ratio: claims paid over premiums collected, both 2023 dollars
    qui sum claim if `g'
    local claims = r(sum)
    qui sum premium if `g'
    mat S[2, `j'] = `claims' / r(sum)
    qui sum any_claim if `g'
    mat S[3, `j'] = r(mean)
    // 11-21: paid claim, median over property-years with a paid claim
    qui sum claim if `g' & any_claim, detail
    mat S[11, `j'] = r(p50)
    local j = `j' + 1
}

* -----------------------------------------------------------------------------
* Section 2: Property-level statistics
* -----------------------------------------------------------------------------

bysort property_id (policy_year): keep if _n == _N
// 11-24: $1k floor on cumulative claims and on cost, as in histograms.do (was > 0)
gen claimant = cumulative_claims >= 1000 & !mi(cumulative_claims)

local j = 1
foreach g of local groups {
    // cumulative claims: medians among claimants, then among repetitive-loss and
    // severe-repetitive-loss claimants
    qui sum cumulative_claims if `g' & claimant, detail
    mat S[4, `j'] = r(p50)
    qui sum cumulative_claims if `g' & claimant & rl == 1, detail
    mat S[5, `j'] = r(p50)
    qui sum cumulative_claims if `g' & claimant & srl == 1, detail
    mat S[6, `j'] = r(p50)
    // ATTOM value: median among matched properties
    qui sum property_value if `g', detail
    mat S[7, `j'] = r(p50)
    // elevations: counts of properties; retrofit cost is the job value declared on the ATTOM permit
    qui count if `g' & elevation_retrofit == 1
    mat S[8, `j'] = r(N)
    // the median is over retrofits with a declared job value, 2,073 of the 3,824
    qui sum elevation_cost if `g' & elevation_cost >= 1000 & !mi(elevation_cost), detail // 11-24: was > 0
    mat S[9, `j'] = r(p50)
    qui count if `g'
    mat S[10, `j'] = r(N)
    // 11-24: shares of properties on the repetitive-loss and severe-repetitive-loss lists
    qui count if `g' & rl == 1
    mat S[12, `j'] = r(N) / S[10, `j']
    qui count if `g' & srl == 1
    mat S[13, `j'] = r(N) / S[10, `j']
    local j = `j' + 1
}

* -----------------------------------------------------------------------------
* Section 3: Output
* -----------------------------------------------------------------------------

// 11-21 and 11-26: three names added at the end, elevated_ex_ante out
mat rownames S = premium_median claims_over_premiums any_claim_share ///
    cum_claims_median_claimants cum_claims_median_rl cum_claims_median_srl ///
    property_value_median elevation_retrofit retrofit_cost_median n_properties ///
    claim_median_claim_years rl_share srl_share
mat colnames S = all pre_firm post_firm
mat list S, format(%12.3f)
putexcel set "`output'/tables/summary_table.xlsx", replace
putexcel A1 = "NFIP-insured single-family properties in SFHAs, FL LA TX, 2009-2025; 2023 dollars; premium, loss ratio and claim share over property-years, the rest over properties"
putexcel A2 = matrix(S), names
