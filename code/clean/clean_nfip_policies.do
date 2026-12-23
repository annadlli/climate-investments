/******************************************************************************
Authors: Vendela Norman
Date: 2026-12-23

Description: Cleans the FEMA NFIP redacted policies data, restricting to 
    single-family residential policies.

Source: fema.gov/openfema-data-page/nfip-redacted-policies-v3

TODO: Clean censustract countycode censusblockgroupfips
******************************************************************************/

args data states

* -----------------------------------------------------------------------------
* Section 1: Initial import and cleaning
* -----------------------------------------------------------------------------

* Loop over states
foreach st of local states {

    * Import data
    local stl = strlower("`st'")
    import delimited using "`data'/clean/nfip_policies_raw/`stl'.csv", ///
        clear varnames(1) stringcols(_all)

    * Restrict to single-family homes
    keep if inlist(occupancytype, "1", "11") // single-family residential
    drop if inlist("1", agriculturestructureindicator, stateownedindicator) // not agricultural structure or state-owned
    keep if inlist("1", buildingdescriptioncode) | mi(buildingdescriptioncode) // main house

    * Drop irrelevant variables 
    assert policycount == "1" 
    drop policycount houseofworshipindicator agriculturestructureindicator stateownedindicator ///
        occupancytype buildingdescriptioncode nonprofit smallbusinessindicatorbuilding ///
        floodproofedindicator nfipcommunityname latitude longitude id lowestadjacentgrade ///
        obstructiontype basementenclosurecrawlspacetype programtypeindicator

    * Rename
    ren (propertystate reportedzipcode elevatedbuildingindicator primaryresidenceindicator ///
        postfirmconstructionindicator ratedfloodzone totalinsurancepremiumofthepolicy ///
        policycost totalbuildinginsurancecoverage totalcontentsinsurancecoverage ///
        elevationdifference lowestfloorelevation basefloodelevation numberoffloorsininsuredbuilding ///
        censusgeoid propertypurchasedate foundationtype) ///
        (state zipcode elevated primary_residence post_firm flood_zone premium ///
        policy_cost coverage_building coverage_contents elevation_difference ///
        lowest_floor_elevation bfe n_floors censusblockgroupfips purchase_date foundation)

    * Create additional variables
    // i) Policy year 
    gen policy_year = real(substr(policyeffectivedate, 1, 4))
    drop policyeffectivedate 
    // ii) Construction year 
    gen construction_year = real(substr(originalconstructiondate, 1, 4))
    // iii) Approximate property id
    egen property_id = group(censusblockgroupfips originalconstructiondate originalnbdate)
    // iv) SFHA (Special Flood Hazard Area )
    gen sfha = inlist(substr(flood_zone, 1, 1), "A", "V") if !mi(flood_zone) 
    // v) Risk Rating 2.0 
    gen risk_rating_2 = ratemethod == "RE"
    // vi) County and census tract (leading digits of the block group)
    gen countycode = substr(censusblockgroupfips, 1, 5)
    gen censustract = substr(censusblockgroupfips, 1, 11)

    * Convert merge variables to date format
    foreach v of varlist originalnbdate originalconstructiondate purchase_date {
        gen _d = date(substr(`v',1,10), "YMD")
        drop `v'
        rename _d `v'
        format `v' %td
    }

    * Destring variables 
    destring elevated primary_residence post_firm premium policy_cost coverage_building ///
        coverage_contents elevation_difference lowest_floor_elevation bfe n_floors foundation, replace

    * Drop if property cannot be identified 
    drop if strlen(censusblockgroupfips) != 12 | mi(originalconstructiondate) | mi(originalnbdate)
    drop if !inrange(construction_year, 1700, 2027)

    * Chain records into homes
    // A record that starts the day another record in its block group x construction date ends is the
    // same home on a restarted policy, and takes the id of the first record in the chain
    gen _end = date(substr(cancellationdateoffloodpolicy, 1, 10), "YMD")
    replace _end = date(substr(policyterminationdate, 1, 10), "YMD") if mi(_end)
    bysort property_id (policy_year n_floors): egen _end_record = max(_end)
    by property_id: gen _floors = n_floors[_N]
    preserve
        keep property_id censusblockgroupfips originalconstructiondate originalnbdate _end_record _floors
        by property_id: keep if _n == 1
        tempfile records
        save `records'
        // i) Records keyed on the day they end, where no other record in the cell ends that day
        keep if _end_record > originalnbdate & !mi(_end_record)
        bysort censusblockgroupfips originalconstructiondate _end_record: keep if _N == 1
        drop originalnbdate
        rename (property_id _end_record _floors) (home_id originalnbdate _floors_previous)
        tempfile ends
        save `ends'
        // ii) Each record takes the id of the record that ended on its start day, unless the floors differ
        use `records', clear
        merge 1:1 censusblockgroupfips originalconstructiondate originalnbdate using `ends', keep(1 3) nogen
        replace home_id = property_id if mi(home_id) | (_floors != _floors_previous & !mi(_floors, _floors_previous))
        keep property_id home_id
        // iii) Follow each chain back to its first record
        tempfile current map
        local changed = 1
        while `changed' {
            save `current', replace
            rename (property_id home_id) (home_id _first)
            save `map', replace
            use `current', clear
            merge m:1 home_id using `map', assert(2 3) keep(3) nogen
            count if _first != home_id
            local changed = r(N)
            replace home_id = _first
            drop _first
        }
        tempfile homes
        save `homes'
    restore
    merge m:1 property_id using `homes', assert(3) nogen
    replace property_id = home_id
    drop home_id _end _end_record _floors

    * Clean variables 
    // i) Elevations must be monotonic within property over time
    bysort property_id (policy_year elevated): replace elevated = max(elevated, elevated[_n-1])
    // ii) Zip codes 
    replace zipcode = substr(trim(zipcode), 1, 5)
    replace zipcode = string(real(zipcode), "%05.0f") if !mi(zipcode) & length(zipcode) < 5
    assert mi(zipcode) | length(zipcode) == 5
    // iii) Premiums must be positive (zeros and negatives are voids and refunds)
    foreach var in premium policy_cost {
        replace `var' = . if `var' <= 0
    }
    // iv) Coverage can't exceed 250k 
    replace coverage_building = 250000 if coverage_building > 250000
    gen coverage_max = coverage_building == 250000 if !mi(coverage_building) // max coverage variable 
    // v) Set missing elevation codes (e.g, 9990, -9999) to missing 
    foreach var in bfe lowest_floor_elevation {
        replace `var' = . if !inrange(`var', -100, 8750) // highest point in TX is 8750 ft
        replace `var' = . if `var' > 350 & state == "FL" // highest point of FL is 345 ft
        replace `var' = . if `var' > 550 & state == "LA" // highest point of LA is 535 ft
    }
    // vi) Replace inconsistent lowest floors (more than 1 ft off difference + BFE)
    gen _gap = abs(elevation_difference - (lowest_floor_elevation - bfe))
    replace lowest_floor_elevation = . if _gap > 1 & !mi(_gap)
    drop _gap
    // vii) Fill a missing difference from the levels
    replace elevation_difference = round(lowest_floor_elevation - bfe) if mi(elevation_difference)
    // viii) Replace implausible differences
    replace elevation_difference = . if abs(elevation_difference) > 30
    // ix) Purchase dates on 1 January are defaults
    replace purchase_date = . if doy(purchase_date) == 1
    // x) Foundation codes of 0 are undefined
    replace foundation = . if foundation == 0

    * Drop property-year duplicates 
    gen _premium = cond(mi(premium), -1, premium)
    bysort property_id policy_year (originalnbdate _premium policy_cost coverage_building coverage_contents ///
        flood_zone zipcode nfipratedcommunitynumber post_firm elevated primary_residence risk_rating_2 ///
        elevation_difference lowest_floor_elevation bfe purchase_date foundation): keep if _n == _N
    drop _premium
    isid property_id policy_year

    * -----------------------------------------------------------------------------
    * Section 2: Additional cleaning 
    * -----------------------------------------------------------------------------

    * Fill missing elevation certificate fields with the home's last earlier value
    // Forward only: a certificate filed after an elevation must not reach back into the years before it
    foreach var in bfe lowest_floor_elevation elevation_difference {
        bysort property_id (policy_year): replace `var' = `var'[_n-1] if mi(`var')
    }

    * Fill missing foundation types with the home's nearest value
    // Note: The code is mostly recorded from 2021 on, so earlier years take the home's first recorded value
    bysort property_id (policy_year): replace foundation = foundation[_n-1] if mi(foundation)
    gsort property_id -policy_year
    by property_id: replace foundation = foundation[_n-1] if mi(foundation)

    * Deflate nominal variables to 2023 dollars
    ren policy_year year
    merge m:1 year using "`data'/clean/cpi.dta", keep(1 3) keepusing(cpi) nogen
    ren year policy_year
    foreach var in premium policy_cost coverage_building coverage_contents {
        replace `var' = `var' / cpi
    }
    drop cpi

    * -----------------------------------------------------------------------------
    * Section 3: Save dataset
    * -----------------------------------------------------------------------------

    * Keep restricted variable set 
    keep property_id state countycode nfipratedcommunitynumber zipcode censustract ///
        censusblockgroupfips construction_year policy_year flood_zone elevated ///
        primary_residence originalnbdate originalconstructiondate sfha post_firm ///
        premium policy_cost coverage_building coverage_contents coverage_max risk_rating_2 ///
        elevation_difference lowest_floor_elevation bfe purchase_date foundation // 

    * Label 
    label var property_id              "Property ID"
    label var state                    "State"
    label var countycode               "County FIPS"
    label var nfipratedcommunitynumber "NFIP rated community number"
    label var zipcode                  "ZIP code"
    label var censustract              "Census tract"
    label var censusblockgroupfips     "Census block group"
    label var originalnbdate           "Original date of flood policy"
    label var originalconstructiondate "Original construction date"
    label var purchase_date            "Property purchase date"
    label var foundation               "Foundation type (NFIP)"
    label define foundation_lbl 1 "slab" 2 "basement" 3 "crawlspace" 4 "elevated on posts, no enclosure" ///
        5 "elevated on posts, enclosure" 6 "elevated on walls, enclosure", replace
    label values foundation foundation_lbl
    label var construction_year        "Construction year"
    label var policy_year              "Policy year"
    label var flood_zone               "NFIP rated flood zone"
    label var sfha                     "In SFHA (rated zone A/V)"
    label var post_firm                "Post-FIRM construction"
    label var elevated                 "Elevated home"
    label var primary_residence        "Primary residence"
    label var premium                  "Total insurance premium (2023 $)"
    label var policy_cost              "Policy cost incl. fees and surcharges (2023 $)"
    label var coverage_building        "Building insurance coverage (2023 $)"
    label var coverage_contents        "Contents insurance coverage (2023 $)"
    label var coverage_max             "Building coverage at the $250k NFIP maximum"
    label var risk_rating_2            "Priced under Risk Rating 2.0"
    label var elevation_difference     "Elevation certificate: lowest floor minus base flood elevation (ft)" // 
    label var lowest_floor_elevation   "Elevation certificate: lowest floor elevation (ft)" // 
    label var bfe                      "Elevation certificate: base flood elevation (ft)" //

    * Save
    order state property_id policy_year construction_year post_firm sfha primary_residence ///
        elevated risk_rating_2 premium policy_cost coverage_building coverage_contents coverage_max foundation
    order originalconstructiondate censusblockgroupfips originalnbdate purchase_date, last
    sort state property_id policy_year
    compress 
    sa "`data'/clean/nfip_policies_state/`stl'.dta", replace

}
