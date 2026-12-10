/******************************************************************************

******************************************************************************/







* -----------------------------------------------------------------------------
* Section 3: Narrow to real elevations (draft)
* -----------------------------------------------------------------------------
// Note: Text screen on the ATTOM permit description, applied on top of the screen in
// clean_permits.do. Move upstream once the rule is settled.

* Prepare permit text
// Drop phrases where an elevation is a level to match, a drawing or a document
gen desc = elevation_description
replace desc = ustrregexra(desc, "\b(slab|pier|frame|wood|brick|raised|modular|mobile|manufactured) (foundation )?(residence|house|home|structure)", "home")
foreach p in ///
    "(match|meet|meets|same|exterior|interior|floor|finish(ed)?|front|rear|side|building) (\w+ ){0,3}el[ae]v(ations?)?\b( (of|as) (the |existing |exist |single |family )*(house|home|residence|sfr|dwelling))?" ///
    "el[ae]vation (certificate|cert\b|verif\w+)[^.;]{0,40}" ///
    "(post|pre).?firm (elevated )?(structure|residence|home|house)( elevation)?" {
    replace desc = ustrregexra(desc, "`p'", " ")
}

local N "(house|home|residence|resident|dwelling|structure|building|sfr|single|double|res\b|property)"
local F "((?!slab\b|garage|floor|porch|deck|roof|pool|spa\b|cage|service|panel|meter|riser|piping|plate)\w+[- ]){0,4}"
local X "(?!,? ?(cert|verif|survey|requirement|not\b|or\b|is\b|of [0-9]|drawing|plan\b|view))"

* Main permit: the job is lifting the house
gen elev_main = 0
foreach p in ///
    "\b(el[ae]vat(e|ing)|rais(e|ing)|lift(ing)?) (up |of |& remodel |and remodel |foundation (&|and) )?`F'`N'" ///
    "\b`N' (el[ae]vation|raising|lifting|raise)`X'" ///
    "\b(residential|structur\w*|grant|flood damage) el[ae]vation`X'" ///
    "\bel[ae]vation (only )?(of|to) (?!match|meet)`F'`N'" ///
    "\bel[ae]v(at(e|ing|ion)|\.)( \w+){0,4} (to|above|at)( meet| be)?( or above)?( the)?( required| new| advisory| current| fema| proper)* ?(a?bfe|base flood|dfe\b|design flood)" ///
    "house raising|home raising|house lifting|structure raising|raising for flood" ///
    "\b(fma|hmgp|srl|icc|road home)\b[^.;]{0,40}el[ae]vati(on|ng)(?! cert)" ///
    "el[ae]vati(on|ng)[^.;]{0,40}\b(fma|hmgp|srl|road home)\b" ///
    "el[ae]vation (project|grant)|mitigat\w+[^.;]{0,30}el[ae]vat" {
    replace elev_main = 1 if ustrregexm(desc, "`p'")
}
replace elev_main = 1 if inlist(ustrtrim(desc), "elevation", "elevate", "work descripton: elevation")

* Ancillary permit: trade work tied to an elevation of the house (cost is not the elevation cost)
gen elev_ancillary = 0
foreach p in ///
    "\b(house|home|residence|dwelling|structure|building|\bit)( was| will be| to be| being| been| has been| shall be| is being)+ (\w+ly )?(el[ae]vated|raised|lifted)\b" ///
    "\b(el[ae]vated|raised|lifted) the (house|home|residence|structure)" ///
    "(after|due to|for|since) (the )?(house|home|residence|structure) (is |was |has been )?(el[ae]vat|rais|lift)\w+" ///
    "(after|due to|for|since) (the )?(el[ae]vati|raising|lifting)\w* (of )?(the )?(house|home|residence|structure)" ///
    "(reconnect|stairs|steps|porch|plumbing|electric\w*|t-?pole|service|sewer|gas)[^.;]{0,40}(for|on|to|of|under) (the |an? )?(newly )?(el[ae]vated|raised) (home|house|residence)" {
    replace elev_ancillary = 1 if ustrregexm(desc, "`p'") & elev_main == 0
}

* Negations: trees, vehicles, records requests; foundation leveling without elevation language
gen elev_not = ustrregexm(desc, "\btrees?\b|vehicle|\bcars?\b|not (to be )?(lifted|raised|elevated)|records custodian|public records|microfilm|\bclam\b") ///
    | (ustrregexm(desc, "house leveling|\bleveling\b|re-?level|level (house|home|foundation)") & !ustrregexm(desc, "el[ae]vat"))
replace elev_main      = 0 if elev_not | elev_attom_ever == 0
replace elev_ancillary = 0 if elev_not | elev_attom_ever == 0
drop desc elev_not

* Strict elevation flags
// Permits with no description (address-matched, no ATTOMID) cannot be screened: elev_unclear
gen elev_strict_ever = elev_main | elev_ancillary
gen elev_strict      = elev_attom * elev_strict_ever
gen elev_unclear     = elev_attom_ever == 1 & mi(elevation_description)

* Strict elevation cost: main permits only, above a floor
// Below $20k the declared value is a trade job or a fee, not a house lift
gen elev_cost_strict = elev_cost if elev_main & elev_cost >= 20000
format elev_cost_strict %12.0f

* Label
label var elev_main        "Permit text: the job is lifting the house"
label var elev_ancillary   "Permit text: trade work tied to an elevation of the house"
label var elev_strict_ever "Elevation permit passes the text screen (main or ancillary)"
label var elev_strict      "Elevated per screened permit: 1 from the permit year on"
label var elev_unclear     "Elevation permit without description (not screened)"
label var elev_cost_strict "Elevation cost, main permits >= $20k (2023 $)"

/* 
* Create treatment variable 
gen treated = 