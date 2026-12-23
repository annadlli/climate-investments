/******************************************************************************
Authors: Vendela Norman and Anna Li
Date: 2026-12-23

Description: Cleans the per-state ATTOM building-permit elevation candidates,
    restricting to true home elevations, and collapses them to one row per address
******************************************************************************/

args data states

* Set switches
local screen = 1 // screen by state for true elevations 
local clean  = 1 // clean and save final dataset
local recover = 1 // 11-13: 1 also keeps the lifts the lift rule finds outside the screen; 12-09: set to 1, Section 2 then keeps those read by hand as lifts

* -----------------------------------------------------------------------------
* Section 1: Screen elevation permits by state
* -----------------------------------------------------------------------------

* Loop over states
if `screen' == 1 {
    foreach st of local states {

        * Import data
        local stl = strlower("`st'")
        import delimited using "`data'/clean/permits_raw/`stl'.csv", ///
            clear varnames(1) stringcols(_all) bindquote(strict) maxquotedrows(unlimited)

        * Split description into permit subtype and work description
        gen permit_subtype = ""
        gen desc = description
        replace permit_subtype = substr(description, 1, strpos(description, char(10)) - 1) ///
            if strpos(description, char(10)) > 0
        replace desc = substr(description, strpos(description, char(10)) + 1, .) ///
            if strpos(description, char(10)) > 0
        replace desc = subinstr(desc, char(10), "; ", .)
        drop description
        rename desc description

        * Replace lowercase 
        replace permit_subtype = lower(permit_subtype)
        replace description = lower(description)

        * Drop obvious non-elevations
        drop if strpos(permit_subtype, "electrical permit") > 0 & strpos(description, "elevator") > 0 
        drop if strpos(description, "buyout") > 0 
        drop if permit_subtype == "sign" 
        drop if strpos(permit_subtype, "tree permit") > 0 | strpos(permit_subtype, "tree pruning") > 0 ///
            | strpos(permit_subtype, "tree trimming") > 0 | strpos(permit_subtype, "tree removal") > 0

        * Restrict to true elevations
        gen subtype = lower(permit_subtype)
        gen desc = lower(description)
        replace desc = subinstr(desc, char(10), " ; ", .)
        replace desc = subinstr(desc, char(13), " ",   .)

        local N "house|home|residence|dwelling|structure|building|sfr|s\.f\.r"

        // i) Act language: lifting the structure itself
        gen act = 0
        foreach p in ///
            "el[ae]vat(e|ed|ing|ion)[^.;]{0,30}(`N')" ///
            "(`N')[^.;]{0,30}(el[ae]vat|\brais(e|ed|ing)\b|\blift)" ///
            "\brais(e|ed|ing)\b[^.;]{0,30}(`N'|slab|foundation|pier|piling)" ///
            "\blift(ed|ing)?\b[^.;]{0,30}(`N')" ///
            "house raising|home raising|house lifting|structure raising|raising for flood" ///
            "jack(ed|ing)? ?up" ///
            "el[ae]vat(e|ed|ing)[^.;]{0,30}(out of|above)[^.;]{0,15}flood" {
            replace act = 1 if ustrregexm(desc, "`p'") | ustrregexm(subtype, "`p'")
        }

        // ii) Compliance language + structural work on an existing dwelling
        gen code = 0
        foreach p in ///
            "elevation certificate" ///
            "increased cost of compliance" ///
            "(above|to|meet|meets|per)[^.;]{0,15}(base flood|bfe)" ///
            "freeboard" {
            replace code = 1 if ustrregexm(desc, "`p'") | ustrregexm(subtype, "`p'")
        }
        gen structural = ustrregexm(desc, ///
            "remodel|renovat|repair|alteration|addition|improvement|foundation|pier|piling|substantial") ///
            | ustrregexm(subtype, "alteration|addition|repair|remodel")

        // iii) Strong retrofit language
        // elevation document or a survey not counted now (ie elevation certificate, boundary survey)
        gen strong = 0
        foreach p in ///
            "el[ae]vat(e|ed|ing|ion) [^.;]{0,10}(existing|the) (`N')" ///
            "(`N') (elevation|raising|lifting)\b(?!,? ?(certificate|cert\b|verification|boundary|survey|requirement|not\b|or\b))" ///
            "\brais(e|ing)\b [^.;]{0,10}(existing|the|a)? ?(`N'|double ?wide|mobile home)" ///
            "\braised\b (existing|the|a) (`N')" ///
            "\bel[ae]vate (`N')\b" ///
            "house raising|home raising|house lifting|jack(ed|ing)? ?up" ///
            "(rais(e|ed|ing)|el[ae]vat(e|ed|ing)) (`N'|foundation)[^.;]{0,15}above[^.;]{0,20}(flood|bfe|base flood)" ///
            "flood[^.;]{0,20}(house|home) elevation" ///
            "home elevation permit|(?<!meet )(?<!meets )(?<!match )elevation of (the )?(house|home|residence|dwelling|structure|existing)" ///
            "elevating (the )?(existing|house|home|residential)" ///
            "\brais(e|ed|ing)\b (`N') (out of|above)" ///
            "el[ae]vat(e|ed|ing) (`N') out of" {
            replace strong = 1 if ustrregexm(desc, "`p'") | ustrregexm(subtype, "`p'")
        }

        gen elevation = act | (code & structural)

        // iv) Negations
        // Elevator work
        replace elevation = 0 if ustrregexm(desc, "elevator") ///
            | ustrregexm(subtype, "elevator|elev renewal|elev cert renewal")
        // Cargo/boat/accessibility lifts (stilt-home installs quote elevation compliance)
        replace elevation = 0 if ustrregexm(desc, "(cargo|boat|chair|wheelchair|platform|vertical) lift")
        // Architectural "elevation": facade, drawing, tract-home plan variant
        replace elevation = 0 if ustrregexm(desc, "elevation ?:? ?(?!of\b|to\b|in\b|at\b|on\b|is\b|be\b|as\b|or\b|an\b|if\b|it\b|up\b|by\b|no\b|so\b|re\b)[a-z]{1,2}(,|;|$|\)| )") ///
            | ustrregexm(desc, "\b(block|lot|unit|plan|model|plex[a-z]*|swatch|farmhouse|craftsman)\b[^.]{0,30}elevation\b") ///
            | ustrregexm(desc, "elevation\b[^.]{0,25}\b(unit|block|lot)\b") ///
            | ustrregexm(desc, "elevation [a-z]{1,2}[0-9]+[a-z]*\b")
        replace elevation = 0 if ustrregexm(desc, "\b(north|south|east|west|front|rear|back|side|left|right)\b[^.;]{0,15}elevation") ///
            | ustrregexm(desc, "elevation (north|south|east|west|front|rear|drawing|plan|view|sheet|detail)") ///
            | ustrregexm(desc, "no change in elevation")
        // Signs, banners, logos
        replace elevation = 0 if ustrregexm(desc, "\bsign\b|banner|logo|channel letter|raceway|illum") ///
            | ustrregexm(subtype, "\bsign\b|banner")
        // Raising a component or the grade, not the structure (incl. "raise area")
        replace elevation = 0 if ustrregexm(desc, ///
            "(\brais(e|ed|ing)|elevat(e|ed|ing)|\blift(ed|ing)?)( \w+){0,2} (roof|ceil\w*|curb|deck|patio|porch|walkway|platform|driveway|grade|yard|area\b|land\b|equipment|ductwork|planter|floor\b|water ?heater|meter\b|panel\b|seating|door|header|lots?\b)") ///
            | ustrregexm(desc, "raised ranch")
        // Equipment installs: kW-rated/branded signature
        replace elevation = 0 if ustrregexm(desc, ///
            "\d+ ?kw\b|--kw|fueled generator|generator (pad|install)|install [^.;]{0,25}generator|portable generator|generac|kohler generator|cummins generator|briggs")
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            "\bgenerator\b|a/?c change ?out|changeout|condenser|mini.?split|heat pump|\bahu\b|hvac (equipment|change|unit)")
        // Timestamped review-comment logs "(3/21/2012 9:10 am skw);"
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            "\(\d{1,2}/\d{1,2}/\d{4} \d{1,2}:\d{2} ?(am|pm)? ?[a-z]{2,4}\)")
        // FIRM / flood-map determination stamps (incl. panel:/dfe:/bfe: signatures)
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            "effective (firm|flood) (panel|map)|firm panel|flood map dated|flood study|\bloma\b|\blomr\b|\bpanel ?: ?\d{4,}|\bdfe ?:|\bbfe ?: ?\d")
        // Text that says no elevation is involved (a determination, not work). Skipped when the permit has strong retrofit language
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            "not a substantial improvement|no elevation certificate|elevation (certificate|verification)( is)? not|(pre|post).?firm structure|in zone x\b")
        //review stamps some offices put on every permit 
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            "elevation (certificate|verification|cert\.?)[^.;]{0,30}not required|no (flood )?elevation (certificate|cert)|boundary survey|\biecc\b|\bno elevation\b|base flood elevation[^.;]{0,20}not established")
        // Tree work ("oak tree ... lifting house"; "trim tree elevating over home"; "raise canopy")
        replace elevation = 0 if ustrregexm(subtype, "\btrees?\b|\bprun|arborist")
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            "\b(oak|laurel|palm|pine|maple|magnolia) tree|tree removal|remov(e|al) [^.;]{0,15}tree|trim [^.;]{0,20}tree|arborist|\bstump\b" ///
            + "|\btrees?\b[^.;]{0,25}(lift|lean|fell|fall|damag)|\bprun(e|ed|ing)\b|raise (the |up )?canopy|(trim|cut)[^.;]{0,15}\b(live )?(oaks?|palms?|pines?|branches)\b")
        // Like-for-like storm repairs (FL convention: stamped repair permits)
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            "size for size|re-?roof|tear off|reshingle")
        // Pool permits
        replace elevation = 0 if ustrregexm(desc, "swimming pool/spa;|^ ?(swimming )?pool\b")
        replace elevation = 0 if strong == 0 & ustrregexm(subtype, "pool|spa\b|generator|drainage|fence|irrigation|sprinkler")
        // Not a single-family home
        replace elevation = 0 if ustrregexm(desc, ///
            "townhouse|town house|townhome|town home|condo|apartment|(?<!family[/ ])duplex|triplex|4.?plex|multi.?family") ///
            | ustrregexm(subtype, "townhouse|condo|apartment|multi.?family")
        // Mobile/manufactured home move-ins
        replace elevation = 0 if strong == 0 & (ustrregexm(desc, "mov(e|ing)[ -]?in\b") ///
            | ustrregexm(subtype, "move[ -]?in"))
        // Foundation repair / releveling; inch-scale scope caps
        // NB: compound quotes -- pattern contains a literal " for inch marks
        replace elevation = 0 if strong == 0 & ustrregexm(desc, ///
            `"re-?level|releveling|reshim|shimming|\bunderpin|remedial|stabiliz|pressed (concrete |steel )?pil|mud ?jack|slab ?jack|foam ?jack|concrete leveling|compaction grout|level(ing)? (the |existing )?(house|home|slab|foundation)|(raise|lift) (and|&) level|(no higher|not to exceed)[^.;]{0,15}\d{1,2} ?("|''|in\.|inch)|install (of )?\d+[^.;]{0,15}(piers?|pin piles)|\d+ (concrete|steel|pressed)[^.;]{0,20}piers?"')
        // Accessory structures via the code path
        replace elevation = 0 if act == 0 & (ustrregexm(desc, ///
            "storage (building|shed)|\bshed\b|detached garage|carport|accessory (structure|building|bldg)|gazebo|pergola|pool house|\bbarn\b") ///
            | ustrregexm(subtype, "accessory|storage"))
        // Stamped-notice boilerplate passing code & structural
        replace elevation = 0 if act == 0 & ustrregexm(desc, ///
            "construction must comply with|smoke detectors, if not existing|-{10,}|\*{6,}")
        // Demolition permits
        replace elevation = 0 if strong == 0 & (ustrregexm(desc, "\bdemo(lition|lish)?\b[^.;]{0,60}(rais|elevat)") ///
            | ustrregexm(subtype, "demolition"))
        // Lift stations; sewer/drain plumbing
        replace elevation = 0 if ustrregexm(desc, "lift station|lift-station")
        replace elevation = 0 if strong == 0 & ustrregexm(desc, "sewer (line|replacement)|drain (line|is)|septic")

        // 11-13: lift = 1 when the text says the existing house is raised (lp_ = wording that states a lift, ln_ = wording that takes it back)
        local LADJ "(an? |the |this |existing |exist\.? |exisitng |already existing |entire |whole |hurricane \w+ |katrina |flood |storm |damaged |historic |single.family |two.family |2.family |one.story |two.story |single.story |1.story |2.story |one |two |2 |split level |\([^)]{1,25}\) |\d |slab |raised |wood \w+ |residential |sf |s/f )*"
        local LFL "(a\.?b\.?f\.?e|b\.?f\.?e|base flood|flood elevation|flood level|flood base|freeboard|flood zone requirement|fema|proper elevation|required elevation|full el[ae]vation)"
        local LE "(\b|(?=flood|coastal))"
        local LH "houses?|hse|homes?|residence|resident|res|dwellings?|structures?|buildings?|bldgs?|sfr|sfd|property|camp|cottage|single|double|duplex|slab house|slab residence"
        gen byte lp_verb_obj = 0
        foreach p in ///
            "\b(el[ae]vat(e|ing)|eevate|elev|rais(e|ing)|lift(ing)?|jack(ed|ing)? ?up)( of)?( [^ .;]{1,20}){0,3} (`LH')`LE'(?! (sewer|pad|height|walls?|frame|drain|line|envelope|department|dept|inspector|official|ht|type|services?|floor|slab to match|roof|in preparation|to the proper flood zone))" ///
            "\brais(e|ing) (&|and) (remodel|renovate|repair) (house|home)" {
            replace lp_verb_obj = 1 if ustrregexm(desc, "`p'")
        }
        gen byte lp_noun_of = 0
        foreach p in ///
            "(?<!exterior )(?<!st\. )(?<!than the )(?<!slab )(?<!floor )(?<!change the )(?<!alter )(?<!garage )\bel[ae]?vation (only )?(of|to) `LADJ'(`LH')`LE'(?! (height|footings?|plans?|changed|from|to match|type|is|at|\d))" ///
            "(?<!proposed )(?<!present )(?<!guest )(?<!exist )(?<!existing )(?<!var )(?<!floor )\b(house|hse|home|structure|structural home|slab house) (el[ae]vation|elevatn|elevati|raising|lifting|raise|lift)`LE'(?! ?(cert|certificate|verif|survey|requirement|req\b|not\b|or\b|letter|change|chang|plan|drawing|[a-e]\b|#|number|study|cont|from|type|went|revision|upgrade|graphic|element|is\b|at\b|of \d|would|was \d|built|down|and floor|must be|proc))" {
            replace lp_noun_of = 1 if ustrregexm(desc, "`p'")
        }
        gen byte lp_to_level = 0
        foreach p in ///
            "\b(el[ae]vat(e|ing)|rais(e|ed|ing))\b[^.;]{0,45}\b(to|above|meet|exceed|beyond)\b[^.;]{0,30}`LFL'" ///
            "\bel[ae]?vation (only )?to `LFL'" ///
            "\bel[ae]vat(e|ion) (only )?to (the )?(required|proper|current) " ///
            "\bel[ae]v\.? improvements? to (the )?proper" ///
            "\bel[ae]vation (existing |an existing )?(house|home|single|residence|dwelling)[^.;]{0,25} (to a?bfe|as per el)" {
            replace lp_to_level = 1 if ustrregexm(desc, "`p'")
        }
        gen byte lp_passive = 0
        foreach p in ///
            "\b(`LH')\b[^.;]{0,25}\b(was|were|been|being|to be|will be|will also be|got|gets|is being) (el[ae]vated|raised|lifted|jacked)\b(?! by storm)" ///
            "\b(el[ae]vated|raised|lifted) the (`LH')\b" ///
            "\bhome foundation be lifted" ///
            "\b(newly|new) raised (house|home)" ///
            "\braised house height" ///
            "\bhouse to be elevation\b" ///
            "\bel[ae]vated structure according to (approved )?(stamped )?plans" {
            replace lp_passive = 1 if ustrregexm(desc, "`p'")
        }
        gen byte lp_ancillary = 0
        foreach p in ///
            "\b(after|once|when|while|until) (the )?(house|home|structure|residence) (is|was|has been|gets|is being) (raised|elevated|lifted)" ///
            "\brecently lifted\b" ///
            "\bel[ae]vation is complete\b" ///
            "\bhouse (was|being) raised\b" ///
            "\bdue to (home |house )?(raising|elevation|lifting)\b" ///
            "\bafter (raising|elevating|lifting)\b" ///
            "\b(t.?pole|temp\w* power|temporary pole) for (home|house) (raise|elevation|lift)" ///
            "\bel[ae]vation permit (res|#|re-|\d)" ///
            "\bel[ae]vation under #" {
            replace lp_ancillary = 1 if ustrregexm(desc, "`p'")
        }
        gen byte lp_grant = 0
        foreach p in ///
            "\b(el[ae]?vation|elevating|raising)[^.;]{0,40}\b(hmgp|hmpg|fma|grant|road home|icc)\b" ///
            "\b(hmgp|hmpg|fma|grant|road home)\b[^.;]{0,40}\b(el[ae]?vation|elevating|raising)(?! cert)" {
            replace lp_grant = 1 if ustrregexm(desc, "`p'")
        }
        gen byte lp_nola_notice = 0
        foreach p in ///
            "elevate an? existing (\S+ ){0,2}(structure|dwelling)" {
            replace lp_nola_notice = 1 if ustrregexm(desc, "`p'")
        }
        gen byte lp_scope_word = 0
        foreach p in ///
            "\b(include|includes|including|inc:?|scope of work to include|to finish|renewal of [^ ]+ house) el[ae]vation(?! cert)" ///
            "\bbuilding el[ae]vation (&|and) renovation" ///
            "\bel[ae]vation (&|and) (re-?construction|framing|renovation)" ///
            "\b(raise|elevate) (residential |the |existing )*foundation\b(?! repair)[^.;]{0,30}(irc|poured columns|above|bfe|flood)" ///
            "\bfor el[ae]vation to be done" ///
            "\bel[ae]vate 4 to meet" ///
            "\brais(e|ing) (&|and) replace foundation" ///
            "\bhouse lifting project\b" ///
            "\bstructural home lifting\b" {
            replace lp_scope_word = 1 if ustrregexm(desc, "`p'")
        }
        gen byte ln_already = 0
        foreach p in ///
            "\b(of|to|on|under|below|beneath|for|in|at|around) `LADJ'(el[ae]vated|raised) (`LH')\b(?![^.;]{0,30}(after|following) (rais|elevat|lift))" ///
            "\b(`LH') (is|are) (already |currently |presently )?(el[ae]vated|raised)\b(?! (to|above) )" ///
            "\b(el[ae]vated|elavted|raised)(/raised)? `LADJ'(`LH')\b(?! (to|above|out|\d))" ///
            "\bel[ae]vated one foot above\b" ///
            "\b(home|house|structure) elevated (-|\d|and fema)" ///
            "\braised on (piles|pilings|piers)" ///
            "has been elevated \d" ///
            "rest of house is elevated" ///
            "\benclos(e|ing|ure) (under|bottom|below|first floor|ground)" {
            replace ln_already = 1 if ustrregexm(desc, "`p'")
        }
        gen byte ln_match = 0
        foreach p in ///
            "\b(match|matching|meet|meets|to)( the)?( exist\w*| present)? (el[ae]vation of|house el[ae]vation|home el[ae]vation|floor el[ae]vation|house floor|house level|house grade)" ///
            "\brais(e|ing|ed)( the| exist\w*| conc\w*\.?| concrete| garage| porch| lanai| patio| sunken)* (slab|floor|pad|concrete|room)\b(?![^.;]{0,25}(bfe|base flood|abfe))" ///
            "\bslab to (meet|match)" ///
            "\b(n|s|e|w|sw|nw|ne|se|north|south|east|west|front|rear|side|bourbon|street) el[ae]vation of" ///
            "\bel[ae]vation of (the )?(house|home|structure) (to )?\d" ///
            "house el[ae]vation is \d" ///
            "reduced? el[ae]vation of" ///
            "\bfloor el[ae]vation of the home" {
            replace ln_match = 1 if ustrregexm(desc, "`p'")
        }
        gen byte ln_level = 0
        foreach p in ///
            "\b(re-?)?level(ing)? (the |a |an |existing |small |slab |house|home|slab|foundation|structure|floor|residence)" ///
            "\b(house|home|foundation|slab|pier|residence) (re-?)?level(ing)?\b" ///
            "\blevel(ing)?/" ///
            "/level" ///
            "\b(raise|raising|lift) (and|&) level" ///
            "\braise level\b" ///
            "as near level" ///
            "\band hold - repair" ///
            "highest existing point" {
            replace ln_level = 1 if ustrregexm(desc, "`p'")
        }
        gen byte ln_newmove = 0
        foreach p in ///
            "(?<!no )(?<!or )(?<!not )(?<!not a )(?<!remodeling or )\bnew construction\b" ///
            "\b(construct(ion)?|build(ing)?)( of)?( a| an)?( new| two story| single story| raised| \d\S*)* (single family|sfr|sfd|home|house|residence|dwelling|duplex|block house|piling house)" ///
            "\bmoving (a |existing )?house\b(?! foundation)" ///
            "(?<!not )\bhouse moving\b" ///
            "\bhouse placed on\b" ///
            "\bmoved onto\b" ///
            "\brebuilding and\b" ///
            "\bto be moved\b" ///
            "\bmodular home\b" ///
            "\bmobile home\b|\bmanufactured\b|\bmh\b" ///
            "\baccessory dwelling\b" ///
            "\bportable building\b" ///
            "\bin preparation to move\b" ///
            "\brelocation w\b" ///
            "\bresidence elevated\. \d" {
            replace ln_newmove = 1 if ustrregexm(desc, "`p'")
        }
        gen byte ln_component = 0
        foreach p in ///
            "\b(rais|el[ae]vat|lift)\w*( \w+){0,2} (services?|switch\w*|sub-?panel|riser|meter|panel|outlets?|equipment|a/?c|air condition\w*|condens\w+|units?|piping|point of attachment|mast|beams?|roof|deck|sprinkler|house pad|pad|steam|grade|hvac|tank)\b" ///
            "\b(equipment|a/?c|condens\w*|outlets?|meter|machinery|mach/e\w*|frame of|garage structure|house pad|tank|dock)\b(?:(?!\b(house|home|structure|residence|dwelling)\b)[^.;]){0,45}\b(el[ae]vated|raised)\b" ///
            "\brais\w* (el[ae]vation|height)\b(?! of (the )?(house|home|structure) (to|by|above))" {
            replace ln_component = 1 if ustrregexm(desc, "`p'")
        }
        gen byte ln_hypo = 0
        foreach p in ///
            "\bconsidering (lifting|raising|elevating)" ///
            "\bmay possibly\b" ///
            "\bplanning on\b" ///
            "raising of house has been removed" ///
            "\bfrom raising to demo" ///
            "currently on el[ae]vation grant" ///
            "\bel[ae]vation for house is met\b" ///
            "\bapplying for (a |the )?grant\b" ///
            "\bstatus of grant\b" ///
            "\bquote for (elevating|raising|lifting)" ///
            "\bpractice permit\b" ///
            "does not have to be elevated" ///
            "elevation was not required" ///
            "possible raising" {
            replace ln_hypo = 1 if ustrregexm(desc, "`p'")
        }
        gen byte ln_other = 0
        foreach p in ///
            "\bshingles\b[^.;]{0,20}lifted" ///
            "clam raising" ///
            "\brais(ing|e|ed) (structure )?\(?(cmu|block)?\)? ?walls" ///
            "\bwalls to be raised" ///
            "\braising (floors|walls)" ///
            "\binstalling lift\b" ///
            "\belevator\b" ///
            "\bboat ?lift\b" ///
            "\b(1|one) story to (2|two) story" ///
            "\badding second floor\b" ///
            "\binto (a )?(2|two) story" ///
            "elevated to the second floor" ///
            "\bbring to flood compliant 2 story" ///
            "\bflooring for elevation" ///
            "\bboat ?house roof\b" ///
            "\belevation of this tree\b" ///
            "\brecords? request" ///
            "\bvariance receipt\b" ///
            "\bby either raising the structure\b" ///
            "\blift (pump )?station\b" ///
            "\blift from\b" ///
            "\bconstruct barn\b" ///
            "\bto avoid elevating\b" ///
            "(?<!porch )\bnot to be elevated\b" ///
            "\bdock\b[^.]{0,80}\blift\b" ///
            "\bmarine\b" ///
            "\bvehicle jacked\b" {
            replace ln_other = 1 if ustrregexm(desc, "`p'")
        }
        // an elevation permit type counts unless the description says leveling, repair, an addition or a move
        gen byte lp_type = ustrregexm(subtype, "house raising|home elevation permit|elevate residence|elevating structure|structure elevation|house elevation|existing house - raise|house raise|raise house|residential elevation|permit - elevation|elevate structure") ///
            & !ustrregexm(desc, "level|foundation repair|^ ?shoring ?(?!.)|addition|boathouse|moving|moved|placed on|practice|power to|landing|second floor|new construction|getting a") & !ustrregexm(subtype, "level")
        // which lift wording outranks which take-back
        replace ln_level = 0 if lp_to_level | lp_grant | lp_nola_notice | lp_type | lp_passive | lp_ancillary
        replace ln_match = 0 if lp_to_level | lp_grant | lp_nola_notice | lp_type | lp_passive | lp_ancillary
        replace ln_already = 0 if lp_to_level | lp_grant | lp_nola_notice | lp_type | lp_ancillary | lp_verb_obj
        replace ln_newmove = 0 if lp_to_level | lp_grant
        replace ln_component = 0 if lp_noun_of | lp_grant | lp_type | lp_ancillary | lp_nola_notice
        gen byte lift = (lp_verb_obj | lp_noun_of | lp_to_level | lp_passive | lp_ancillary | lp_grant | lp_nola_notice | lp_scope_word | lp_type) ///
            & !(ln_already | ln_match | ln_level | ln_newmove | ln_component | ln_hypo | ln_other)
        // lifts the screen above turns away: kept only with the recover switch; signs, trees, foundation piers and the like stay out,
        // and the text must carry a flood or lift cue; multi-unit buildings stay out as above
        gen byte lift_recover = lift == 1 & elevation == 0 ///
            & !ustrregexm(desc, "\bsigns?\b|letter|banner|logo|illuminat|\btrees?\b|canopy|\boaks?\b|prun|\blimbs?\b|stabiliz|pressed piers|foundation repair details|underpin|elevator|\belev (bldg|cert)|generator|\bgener\b|\b(left|right|main|upper|north\w*|south\w*|east\w*|west\w*|front|rear|side|thru|street) el[ae]vation\b|rais\w* (the )?(\w+ )?(roof|ceiling)|lifting the ceiling|possibly|pool|dock|slip|seawall|\bshed\b|carport|driveway|drainage|platform|utilities in flood zone|lifted residence to|\bre-?roof|siding on") ///
            & !ustrregexm(subtype, "sign|tree|elevator|generator|foundation repair|level foundation|drainage|waterfront|marine|code enf") ///
            & (lp_type | lp_grant | lp_nola_notice | lp_to_level | lp_passive | lp_ancillary | ustrregexm(desc, "flood|fema|bfe|abfe|harvey|katrina|isaac|ike\b|grant|pilings?|piers?\b|camp\b|stairs|porch")) ///
            & !ustrregexm(desc, "townhouse|town house|townhome|town home|condo|apartment|(?<!family[/ ])duplex|triplex|4.?plex|multi.?family") & !ustrregexm(subtype, "townhouse|condo|apartment|multi.?family")
        // 11-15: a recovered permit must itself say the house is raised (rec_house)
        gen byte rec_house = ustrregexm(desc, "(el[ae]vat(e|ing|ion of)|\belev\.?|\brais(e|ing)|\blift(ing)?) (the |an? |existing |exst |exist |entire |whole |2 story |two.story |tw0.story |single.family |hurricane \w+ damaged )*(house|hse|home|structure|property|residence|dwelling|single|double|camp|sfh|sfr|living area)\b|\b(house|home) (elevatn|elevation|raising|lift)\b") ///
            | (ustrregexm(desc, "^\W*(work descripton: )?(elevate|elevation and renovation|raise) ") & !ustrregexm(desc, "^\W*(work descripton: )?(elevate|raise) (the )?(\w+ )?(floor|slab|deck|porch|unit|equipment|front|back|rear|side)")) ///
            | lp_grant | lp_type | lp_nola_notice | lp_passive
        replace lift_recover = 0 if !(lp_verb_obj | lp_noun_of | lp_passive | lp_grant | lp_nola_notice | lp_type | (lp_to_level & ustrregexm(desc, "\b(`LH')\b")))
        replace lift_recover = 0 if !rec_house & ( ///
            ustrregexm(desc, "\b(el[ae]v\.?|elevation) cert|\bfinal ec\b|\bec (required|on file|req)|certificate (on file|required)|elevation (on file|required\b|verification)|proposed elevation|final elevations? (required|survey)|due to (the )?elevation|elevation (issue|problem|change|drop|height|benchmark)") ///
            | ustrregexm(desc, "\b(hvac|a/?c\b|air condition\w*|condens\w*|mini.?split|heat pump|water heater|meter|panel|service|disconnects?|transfer switch|equipment|machinery|units?|ductwork|generator|washer|dryer|bathroom)\b") ///
            | ustrregexm(desc, "\b(addition|enclos\w*|garage|gazebo|cabana|shed|barn|guest house|deck|patio|porch|stairs|wall|floor|slab|ramp|sewer|water line|gas)\b") ///
            | ustrregexm(desc, "\b(front|back|rear|side|part|portion|section) of (the )?(home|house)\b") ///
            | ustrregexm(subtype, "mechanical|electrical|plumbing|hvac|\bgas\b|air condition|accessory|revision|re-review|plan change|field investigation|complaint|unsafe|vcc|hdlc|camera|security"))
        replace lift_recover = 0 if !(lp_grant | lp_type) & ( ///
            ustrregexm(desc, "move dirt|import fill|\bfill\b|re-?grad|\bgrade\b[^.;]{0,20}(fill|lot)|\blot\b[^.;]{0,30}(fill|grad|rais)|cargo lift|stilt home|rais(e|ing) (money|funds)|garage sale|car wash|fence|retain\w* wall|rock wall|gravity wall|demoli|already (at|el|rais)|re-?level|shim|pressed pier|steel piers?|foam|polyurethane|set back (onto|on)|same place|\bmove (the |a )?(single family |existing )?(residence|house|home)|church") ///
            | ustrregexm(subtype, "land disturbance|grading|\bfill\b|excavation|fence|special event|garage sale|demoli|stabiliz"))
        // 11-15: out even when a passive phrase reads as a house lift: trade, revision and part-of-house permits
        replace lift_recover = 0 if !lp_type & ( ///
            ustrregexm(subtype, "hvac|mechanical type|air condition|revision|re-review|plan change|vcc|hdlc|camera|security|plumbing trade|plumbing only|mep trade|under slab|window/door") ///
            | ustrregexm(desc, "change out hvac|hvac (c/o|change)|\bunit (to be|must) |lockdown|\b(el[ae]vat\w*|rais\w*|lift\w*) (the )?(front|back|rear|side|part|portion|section) of (the )?(home|house)\b|at (the )?elevation of (the )?existing|after the lift|coming after|raising (the )?(interior )?floor|slab[^.;]{0,30}rais|\b(raise|elevate) (the )?house (front|back|rear|side) porch|adaptive grant|no elevation required|will turn in (the )?final ec|sewer (lines?|drain)[^.;]{0,80}(fail|repair|backfall|hang|hung)|(hang|hung|repair)\w*[^.;]{0,30}sewer"))
        drop rec_house
        quietly count if lift == 1 & elevation == 1
        di "`st': screened permits the lift rule accepts: " r(N)
        quietly count if lift == 0 & elevation == 1
        di "`st': screened permits the lift rule rejects: " r(N)
        quietly count if lift_recover == 1
        di "`st': lifts outside the screen (kept only if recover = 1): " r(N)
        gen byte recovered = `recover' == 1 & lift_recover == 1 & elevation != 1 // 12-09: permits kept only by the recover switch
        replace elevation = 1 if `recover' == 1 & lift_recover == 1
        drop lp_* ln_* lift_recover

        // v) Keep what survives; elevated new construction stays in the file with a flag
        keep if elevation == 1
        gen new_construction = strong == 0 & ( ///
            ustrregexm(subtype, "new single family|new sfr|\bnsfr|new residence|new construction|new townhouse|building.?new|new.{0,10}residential|certificate of occupancy|residential model|(inside|outside)( of)? the floodplain") ///
            | ustrregexm(desc, "new[- ]?(1|2|one|two)[^.;]{0,10}stor(y|ies)|new (single family|sfr|home|house|residence|dwelling|construction)|new [12]/s\b|new s/f\b|(new|modular) [^.;]{0,15}home elevated on|building a (new )?(single family|home|house|residence)|proposed (house|home|residence|dwelling)|model home"))
        gen retrofit = new_construction == 0
        // 10-17: helper flags for lift_no_flood (rescue = house is lifted, flc = flood wording), dropped before the save
        gen rescue = ustrregexm(desc, "(elevat(e|ing)|\brais(e|ing)|\blift(ed|ing)?|jack(ed|ing)? up) (the |an? |existing |entire |whole |this |old |single |family |single-family |one |two |one-story |two-story |1-story |2-story |story |slab |concrete |block |cmu |wood |wooden |frame |masonry |brick |stucco |mobile |manufactured |modular |double |small |historic |s/f |sf )*(house|home|residence|res\b\.?|dwelling|structure|building|sfr|sfd|camp|cabin|cottage|single|double|trailer)\b") | ustrregexm(desc, "(house|home|residence|res\b\.?|dwelling|structure|building|sfr|sfd|camp|cabin|cottage)\b[^.;]{0,25}(was|were|been|being|to be|will be) (elevated|raised|lifted)") | ustrregexm(desc, "elevat(e|ing) (to|above|per|as per) (the )?(abfe|bfe|required|base flood|flood)|elevated (home|house|residence) above flood")
        gen flc = ustrregexm(desc, "flood|fema|\bbfe\b|abfe|base flood|hmgp|\bgrant\b|harvey|\bicc\b|katrina|\bsrl\b")
        // 10-17: three flags on the permits that stay in; carried to permit_elevations.dta
        // lift_no_flood: a lift-the-house phrase with no flood / FEMA / BFE / ABFE / HMGP / grant / Harvey / ICC / Katrina / SRL wording 
        gen lift_no_flood = retrofit == 1 & rescue == 1 & flc == 0
        // ancillary: a trade permit (electrical, mechanical, plumbing, gas) or text that reconnects / resets after a raise
        gen ancillary = retrofit == 1 & (ustrregexm(subtype, "electric|mechanic|plumb|\bgas\b|hvac|air condition|\(sub\)|\bsub[ -]permit") | ustrregexm(desc, "re-?connect|disconnect|\bre-?set\b|condenser|gas (line|meter|test|waf)|t-?pole|temp(orary)? (power|pole|electric|connection)|service (drop|change|mast)|lower(ing)? (the )?(meter|service)|meter pan|(house|home|structure|building) (was|were|has been|is being|being|gets) (raised|lifted|elevated)|being (raised|lifted|elevated)"))
        //10-19: ATTOM classifier columns from extract_attom_permits.py 
        foreach v in n_classifiers cl_residential cl_commercial cl_mobile_home cl_new_construction cl_home_addition cl_foundations cl_demolition cl_remodel {
            capture confirm variable `v'
            if _rc gen `v' = ""
            destring `v', replace force
        }
        capture confirm variable classifiers
        if _rc gen classifiers = ""
        // 10-19: exclusion tag = NEW CONSTRUCTION (incl. BETA), MOBILE HOMES, or COMMERCIAL / COMMERCIAL RENOVATION without RESIDENTIAL on the same permit
        gen cl_tag = cl_new_construction == 1 | cl_mobile_home == 1 | (cl_commercial == 1 & cl_residential != 1)
        // 10-19: lift exception -- a tagged permit stays when its text reads as a lift of an existing home
        local OBJ "house|hse|home|residence|res\b\.?|dwelling|structures?|building|bldg|sfr|sfd|s\.f\.r\.?|cottage|camp|cabin|single family|duplex"
        local LOBJ "house|home|dwelling|structure|residence|sfr|single family"
        gen cl_lift = 0
        foreach p in ///
            "(elevat(e|ing)|\brais(e|ing)|\blift(ed|ing)?|jack(ed|ing)? up)( [^ .;]{1,20}){0,3} (`OBJ')\b(?! (sewer|pad|height|walls?|frame|drain|line|envelope|department|dept|inspector|official|ht\b|type))" ///
            "(house|home|residence|structure|dwelling|sfr) (elevation|lift|lifting|raising)\b(?! ?(cert|certificate|verif|survey|requirement|req\b|not\b|or\b|letter|change|chang|plan|drawing|[a-e]\b|#|number|study|cont|from|type|went|revision|upgrade|graphic|element|\([a-e ]\)|\d))" ///
            "elevation ?(of )?(an? |the |existing |exist\.? |exisitng |single.family |flood.damaged? |residential |2 level |main |this |our |my )*(house|home|residence|structure|dwelling|building|sfr)\b(?! (height|footings?|plans?|changed|from|to match|type))" ///
            "(house|home|residence|dwelling|structure|building|sfr|sfd|cottage)\b[^.;]{0,25}(was|were|been|being|to be|will be|is being|are being|has been|get|gets|getting|can be|could be|may be|must be|shall be|needs? to be|should be|is to be|is|are) (elevated|raised|lifted|jacked)" ///
            "(house|home|dwelling|structure|building|residence)\b (raised|lifted|elevated|jacked)\b(?! (foundation|ranch|floor|slab|home|single|sf\b|dwelling|approx))" ///
            "(for|to|at|after|wire|wiring|of) (the |an |a |existing )?(elevated|raised|lifted) (`LOBJ')\b(?! (foundation|slab|floor))" ///
            "foundation (beneath|under) (the |existing |sf |raised |elevated |lifted |an |a )*(house|home|dwelling|structure|residence|sfr)" ///
            "rais(e|ing) (the |existing |entire |a )?foundation[^.;]{0,40}(hmgp|hmpg|fema|flood|basement|\bbfe\b|grant)" ///
            "(hmgp|h\.? ?m\.? ?g\.? ?p|hmpg|\bfma\b|\bicc\b|road home|ny rising|n\.?y\.?r\.?\b|build it back|\bbib\b|elevation (grant|program|project|mitigation))[^.;]{0,40}(rais|elevat|lift)" ///
            "(rais|elevat|lift)[^.;]{0,40}(hmgp|h\.? ?m\.? ?g\.? ?p|hmpg|\bfma\b|\bicc\b|road home|ny rising|n\.?y\.?r\.?\b|build it back|elevation (grant|program|project))" ///
            "structural house lifting|house raising|home raising|house lifting|structure raising|elevate \+|elevationof|elevate in place|home elevation permit|permit - elevation( |$)(?! ?cert)" {
            replace cl_lift = 1 if ustrregexm(desc, "`p'") | ustrregexm(subtype, "`p'")
        }
        // negatives on the description only (the permit class label is what the classifier reads)
        gen cl_lift_neg = 0
        foreach p in ///
            "\b(build|building|construct|constructing|erect)(ing)? (a |an |the )?new ([^ .;]+ ){0,3}(?<!access )(?<!existing )(?<!under )(?<!beneath )(?<!to )(?<!raise )(?<!elevate )(?<!lift )(house|home|dwelling(?! unit)|residence|sfr|duplex|twinhome)\b|\bconstruct(ing)? ([^ .;]+ ){0,5}(?<!existing )(?<!for )(?<!to )(?<!at )(?<!raise )(?<!raising )(?<!elevate )(twinhome|single family (dwelling|residence|home)|\d story)|new (single.family|house|home|dwelling(?! unit)|residence|residential|sfr|modular|manufactured|mobile|raised|elevated (home|house|residence|dwelling|structure|sfr|single)|2 story|two story|one story|1 story|\d ?bedroom|\d br\b|sf\b|1 family|\d family)|(?<!no )(?<!not )(?<!or )(?<!for )(?<!sandy - )new construction|\bnsfr\b|raze|remove\.? construct|to be raised before|before occupancy|relocate (the )?house onto|(?<!not )house moving|prepare for mov|for (a |the )?move\b|to move\b|move (the )?house onto|replacement (home|dwelling|house)|on footprint|\blots? ?#? ?\d|standard plan|\bmodel[: ]|homes? (standard|type)|housetype|house type|farmhouse|(?<!to )(?<!at )(?<!flood )(?<!base )(?<!above )(?<!required )(?<!from )elevation ?[0-9](?! family)|elevation ?[a-e]\b|elv ?\d|per approved plan|location to be|match(ing|es)? (the )?(house|home|existing|building|new) elevation|sf dwelling elevation|raised.ranch" ///
            "warehouse|restaurant|retail|clubhouse|office building|tenant (improvement|finish|space|layout|build|upfit|fit)|feed box|wharf|school|billboard|fountain|mercantile|industrial|medical|\bstore\b|supermarket|church|museum|hotel|motel|apartment|condo|\bbarn\b|\btent\b|catwalk|opera|stage|shop building|pole structure|pole building|salon|coffee|canopy|parapet|seawall|\bdock\b|cooler|turbin|wall ties|\bvcc\b|air structure|swing|shade structure|\bstage\b|cane's|fitness|factory|\btower\b|^ ?commercial elevation$|^ ?commercial renovations|metal building|un-manned|equipment building|commercial building|maintenance building|vacant building|\bsigns?\b|lettering|fasade|facade" ///
            "building (pad|sewer|walls?|frame|envelope)|rais(e|ing) (the )?(existing )?building\.? height|building height by|roof is being raised|headers? (will be )?raised|raise (the )?(roof|wall|ceiling|header|grade|pad|parapet|vent|riser|plug|outlet|swing|section|mast|service|power pole|pitch|settled|existing service|ne |nw |se |sw |corner)|raise (the )?(2nd|second|1st|first|3rd|third) (story|floor)|equipment[^.;]{0,40}elevated|elevated to (design|flood protection)|modular building|(building|house) pad|on fill|fill (importation|dirt|to raise|material)|service (entrance|mast)|\briser\b|to level\b|original grade|under ?pin|raise & clear|raise sections|adding blocks|elevat(e|ing) (the )?site|elevate new|(remove|demolish) (the )?(existing )?structure|use existing slab|(under|beneath) the raise\b|composite deck|deck attached|raise (the )?height of|site elevation|slab (will|to) be (lifted|raised)|recommended to|roof lifting|face lift|weather ?head|elevated modular|(must|shall|should|required to|req to|will need to|needs? to|has to|have to) (be )?(el[ae]vat|rais)" ///
            "mobile|manufactured|trailer|\bmh\b|double.?wide|single.?wide" ///
            "\bshed\b|detached (residential )?accessory|acc?c?essory (structure|building|bldg|w/)|storage building|garage only" ///
            "helical (pier|tieback)|maximum (practical |achievable )?recovery|settlement" ///
            "\b(n|s|e|w|north|south|east|west|front|rear|side|northern|southern|eastern|western|easterly|westerly|northerly|southerly|exterior|interior|wall) elevation\b|elevation (graphic|upgrade|element|drawing|revision|change|sheet|view)|to the elevation of|on the (\w+ )?elevation|(chang|revis)[^.;]{0,25}elevation|drive.under" {
            replace cl_lift_neg = 1 if ustrregexm(desc, "`p'")
        }
        replace cl_lift = 0 if cl_lift_neg
        gen cl_exclude = cl_tag & !cl_lift
        quietly count if cl_tag & cl_lift
        local n_kept = r(N)
        quietly count if cl_exclude
        di "`st': permits tagged for exclusion by the ATTOM classifiers: " r(N) " (lift exception kept " `n_kept' ")"
        drop cl_tag cl_lift cl_lift_neg
        drop elevation act code strong structural subtype desc
        drop rescue flc 

        * Save
        save "`data'/clean/permit_states/permit_elevations_`stl'.dta", replace
    } 
}

* -----------------------------------------------------------------------------
* Section 2: Append and clean final data
* -----------------------------------------------------------------------------

* Append all states
clear
foreach st of local states {
    local stl = strlower("`st'")
    append using "`data'/clean/permit_states/permit_elevations_`stl'.dta"
}

* Permit issue year (ATTOM carries the issue date on the permit record)
gen year_issued = real(substr(date_issued, 1, 4))
drop date_issued

* Status-history years (first date of each stage in the ATTOM status table)
foreach v in filed finaled expired {
    capture confirm variable date_`v'
    if _rc gen date_`v' = ""
    gen year_`v' = real(substr(date_`v', 1, 4))
    drop date_`v'
}
capture confirm variable status_last
if _rc gen status_last = ""
//year of the last status row, the fallback event year
capture confirm variable status_last_date
if _rc gen status_last_date = ""
gen year_last = real(substr(status_last_date, 1, 4))

foreach v in n_final_rows n_kill_rows n_reinstated_rows {
    capture confirm variable `v'
    if _rc gen `v' = .
    capture confirm string variable `v'
    if !_rc destring `v', replace force // the CSV import reads an all-empty column as string
}

* Destring
destring project_value total_fees, replace

* Clean up variables 
replace zipcode = substr(zipcode, 1, 5) if length(zipcode) > 5
replace zipcode = string(real(zipcode), "%05.0f") if !mi(zipcode) & length(zipcode) < 5

* Flag funding source from permit text (unknown for most)
local cue "grant|fund|award|assist|program|reimburs|financ"
gen fund_fema = ustrregexm(description, "\bfema\b[^.;]{0,40}(`cue')|(`cue')[^.;]{0,40}\bfema\b")
gen fund_hmgp = ustrregexm(description, "\bhmgp\b|hazard mitigation grant")
gen fund_fma  = ustrregexm(description, "\bfma\b|flood mitigation assistance")
gen fund_bbb  = ustrregexm(description, "build(ing)? back better")

* Collapse to address level
// Note: one project can carry several permits (building, electrical, plumbing); the  ATTOMID is the one ATTOM assigned to the permit's address (first non-missing)
gen one = 1
duplicates drop
sort state county street_address year_issued

*/
* 10-17: the three flags are carried to the address level as the max over the address's permits
collapse (firstnm) fips_state fips_county zipcode locality attomid ///
    (firstnm) permit_subtype description status status_last ///
    (min) year_issued year_filed year_finaled year_expired (max) year_last ///
    (max) n_final_rows n_kill_rows n_reinstated_rows ///
    (max) project_value total_fees ///
    (max) fund_fema fund_hmgp fund_fma fund_bbb ///
    (max) retrofit new_construction ///
    (max) lift_no_flood ancillary ///
    (max) lift /// 11-13 revision
    (min) recovered /// 12-09 revision
    (max) n_classifiers cl_residential cl_commercial cl_mobile_home cl_new_construction cl_home_addition cl_foundations cl_demolition cl_remodel cl_exclude /// 
    (sum) n_permits = one, by(state county street_address)

* 10-19: classifier exclusion at the address level 
quietly count if cl_exclude == 1
di "addresses dropped by the ATTOM classifier rule: " r(N) " of " _N
tab state if cl_exclude == 1
drop if cl_exclude == 1
drop cl_exclude

* Of the addresses the recover switch adds, keep those read by hand as lifts
preserve
use state county zipcode street_address using "`data'/clean/permit_review/gained_elevations_1115_rev.dta", clear
duplicates drop
tempfile gained
save `gained'
restore
merge m:1 state county zipcode street_address using `gained', keep(1 3)
drop if recovered == 1 & _merge == 1
drop recovered _merge

* Elevation event year: finaled year, else last status year, else issue year
gen year = year_finaled
replace year = year_last   if mi(year)
replace year = year_issued if mi(year)
quietly count if !mi(year_finaled)
di "event year = finaled year for " r(N) " addresses"
quietly count if mi(year_finaled) & !mi(year_last)
di "event year = last status year for " r(N) " addresses"
quietly count if mi(year_finaled) & mi(year_last)
di "event year = issue year for " r(N) " addresses (no status history)"

* Merge in CPI and deflate nominal variables to 2023 dollars on the issue year (when job value is declared)
rename year year_event
gen year = cond(mi(year_issued), year_event, year_issued) // event year where the issue year is missing
merge m:1 year using "`data'/clean/cpi.dta", keep(1 3) keepusing(cpi) nogen
drop year
rename year_event year
foreach var in project_value total_fees {
    replace `var' = `var' / cpi if !mi(`var') 
}
// a new build's declared value is the house, not an elevation; values under $1k are fees
replace project_value = . if new_construction
replace project_value = . if project_value < 1000

* Encode funding source: later lines win, so a named program beats the generic FEMA cue
gen funding_type = 0
replace funding_type = 1 if fund_fema
replace funding_type = 5 if fund_bbb
replace funding_type = 3 if fund_fma
replace funding_type = 2 if fund_hmgp
label define funding_type_lbl 0 "Unknown" 1 "FEMA" 2 "HMGP" 3 "FMA" 5 "Build Back Better"
label values funding_type funding_type_lbl

* Drop extraneous variables
drop cpi fund_*

* Completion: some permit at the address reached FINAL or COMPLETE in the status history
gen completed = n_final_rows > 0 if !mi(n_final_rows)
replace completed = !mi(year_finaled) if mi(completed)
quietly count if completed & mi(year_finaled)
di "completed with no dated completion row (undated FINAL / COMPLETE): " r(N) " addresses"
drop n_final_rows n_kill_rows n_reinstated_rows

* Label variables
label var year             "Elevation event year: finaled, else last status, else issue year" 
label var year_issued      "Permit issue year" 
label var year_last        "Year of the last status row (status history)" 
label var state            "State"
label var fips_state       "State FIPS"
label var county           "County name"
label var fips_county      "County FIPS"
label var zipcode          "ZIP code"
label var locality         "Site address city"
label var street_address   "Street address (links to ATTOM)"
label var attomid          "ATTOM property ID assigned to the permit (empty if unmatched)"
label var permit_subtype   "Permit type - subtype (line 1 of raw description)"
label var description      "Permit description (screened for elevation)"
label var project_value    "Declared job value (2023 $)"
label var total_fees       "Permit fees (2023 $)"
label var status           "Permit status (snapshot on the permit record)"
label var status_last      "Latest status in the ATTOM status history"
label var year_filed       "Year first filed or applied (status history)"
label var year_finaled     "Year first finaled or completed (status history)"
label var year_expired     "Year expired, cancelled, withdrawn, revoked or rejected, not reinstated (status history)" 
label var completed        "Some permit at the address has a FINAL or COMPLETE row, dated or not (status history)"
label var n_permits        "ATTOM permits at this address"
label var funding_type     "Funding source (from permit text)"
label var retrofit         "Elevation permit on an existing structure (any permit)"
label var new_construction "Elevated new construction (any permit)"

label var lift_no_flood    "Lift-the-house phrase, no flood / FEMA / grant wording (any permit)"
label var ancillary        "Trade or reconnect permit tied to a raise (any permit)"
label var lift             "Text states a lift of the existing house (11-13 lift rule, any permit)" // 11-13 revision
label var n_classifiers       "Distinct ATTOM classifiers (max over the address's permits)"
label var cl_residential      "ATTOM classifier RESIDENTIAL on some permit"
label var cl_commercial       "ATTOM classifier COMMERCIAL or COMMERCIAL RENOVATION on some permit"
label var cl_mobile_home      "ATTOM classifier MOBILE HOMES on some permit"
label var cl_new_construction "ATTOM classifier NEW CONSTRUCTION incl. BETA on some permit"
label var cl_home_addition    "ATTOM classifier HOME ADDITION on some permit"
label var cl_foundations      "ATTOM classifier FOUNDATIONS on some permit"
label var cl_demolition       "ATTOM classifier DEMOLITION on some permit"
label var cl_remodel          "ATTOM classifier bathroom, kitchen or multi-room remodel on some permit"

* Save final dataset
sort state county zipcode street_address year
order state fips_state county fips_county zipcode locality street_address attomid ///
    year year_issued year_last year_filed year_finaled year_expired completed status status_last ///
    funding_type retrofit new_construction
* 10-17: flags after new_construction
order lift_no_flood ancillary, after(new_construction)
order lift, after(ancillary) // 11-13 revision
order n_classifiers cl_residential cl_commercial cl_mobile_home cl_new_construction cl_home_addition cl_foundations cl_demolition cl_remodel, after(ancillary)
compress
save "`data'/clean/permit_elevations.dta", replace
