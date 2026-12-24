# Session log

Dated history of the project, newest session at the top. One entry per work session, by whoever ran it, with an agent or not. Git holds the exact diffs; this log records what the session set out to do, what it decided and found, and what it left open. For where things stand now, read `HANDOFF.md`.

## Routine

- Start of a session: read `HANDOFF.md`, then the top entry here.
- End of a session: add an entry directly below this section, above the last one, headed `## YYYY-MM-DD: title (person; agent)`. Name the person who ran the session (Vendela or Anna) and the agent if one was used.
- An entry covers, in this order and only where there is something to say: Goal, Done, Checks and results, Data files changed (Dropbox), Decisions, Left open.
- Never edit an earlier entry. A correction goes in the new entry and names the date it corrects.
- The entries dated before 2026-12-20 were moved here from the old `code/TODO.md` in blocks by date range, not session by session.

## 2026-12-24: tier 1 limited to small cells; cell sizes; ideas for the link, demolitions and Builty (Vendela; Claude)

### Goal

See whether the three tiers and the sample rules made the cells smaller, stop tier 1 from putting a lift on the wrong home, and write down what Vendela raised for the next steps.

### Done

- `nfip_attom.py`: tier 1 uses the purchase date only in cells of up to 15 ATTOM properties and the first policy start only in cells of up to 5 (the third element of each `DATE_TIERS` entry); the cell is counted over all its ATTOM properties, matched already or not. Tested in scratch; not rerun on Dropbox, so the link files and `analysis.dta` there still have tier 1 in cells of any size.

### Checks and results

- Cell size is the number of ATTOM properties in the cell a home was matched in (`attom_cell_n` in the link file), for the homes in `analysis.dta`; a tier 1 pair counts as a cell of one. New file against the ten-tier file of the afternoon of 12-23 (in `~/climate_investments_backups/before_three_tiers_2026-12-23/`):
  - All homes (1,543,766 against 1,890,684): median 11 against 21, mean 38 against 62, in a cell of one 19% against 6%, of ten or fewer 48% against 35%, above fifty 22% against 30%. Median by state FL 12 (24), LA 9 (12), TX 10 (15).
  - By tier in the new file: tier 1 205,107 homes; tier 2 738,840 homes, median 13, 8% in a cell of one, 20% above fifty; tier 3 599,819 homes, median 21, 6% in a cell of one, 31% above fifty.
  - Lift homes (2,474 against 2,587): median 8 against 13, in a cell of one 24% against 8%, above fifty 10% against 15%. Median by state FL 3 (7), LA 17 (19), TX 8 (16). 434 lift homes are in tier 1; the 1,783 in tier 2 and the 257 in tier 3 both have a median of 12.
  - Outside tier 1, a lift home's cell holds a median of 12 NFIP homes and 2.5 lift houses on average, and lift houses are 19% of the cell's ATTOM properties.
- Read with care: most of the gain is the date tier, whose pairs are counted as cells of one but are the right house about two times in three (purchase date) or two in five (policy start), and the loss of the ZIP and community tiers (medians of 52 to 676 there). Tier 2 is the old tier 1 less the homes the dates took, so its cells are a little smaller (median 13 against 17), not different in kind. Tier 3 has the largest cells and showed no flood before the lift in the claims check of 12-23.

- Tier 1 by cell size, in scratch with the matcher's own tables (pairs as the tier forms them, each date type on the full ATTOM pool; a cell is the block group x flood zone x construction year, sized by its ATTOM properties). Share of one-to-one pairs that are the right house, from a placebo with the dates shifted 20 days (Texas, 0 to 7 days): purchase date 89% in cells of up to 5, 84% in 6-15, 74% in 16-40, 47% above 40; policy start 87%, 71%, 52%, 17%. A 60-day shift gives a few points more (purchase 96 / 89 / 79 / 52% in Texas, 95 / 88 / 76 / 45% in Florida; start 91 / 74 / 54 / 19% and 91 / 77 / 55 / 17%), so the small-cell figures are a range. Cells above 40 hold 53% of Texas purchase pairs and 39% of Florida's. Lifts in purchase pairs by cell size (up to 5 / 6-15 / 16-40 / above 40): Texas 33 / 29 / 26 / 39, Florida 46 / 35 / 24 / 13, Louisiana 4 / 3 / 3 / 2; in start pairs Texas 35 / 38 / 33 / 52, Florida 60 / 48 / 39 / 17.
- A narrower window does not help: Texas purchase pairs are right 58% on the same day, 61% within a day, 64% within three, 63% within seven. Keeping a pair only when no other property in the cell sold within 20 days of the date lifts purchase pairs from 68% to 81% right in Texas and 69% to 80% in Florida (60-day placebo) and drops a third of them; above 40 it still leaves 57 to 67%.
- The NPR buyout file (`raw/archive/fema npr.csv`) carries a street address, which the archived `clean_npr.do` dropped: 41,004 buyouts, 542 in Florida, 762 in Louisiana, 3,706 in Texas, 3,781 of those single family, fiscal years 1992 to 2017 with a median of 2001. It can go through the address match to ATTOM like a permit.

- The edited matcher run into scratch for the three states (homes / lifts, with the Dropbox link in brackets): tier 1 purchase date FL 56,570 / 82 (161,321 / 118), LA 2,052 / 7 (4,413 / 12), TX 25,785 / 62 (104,577 / 127); tier 1 start date 19,243 / 35 (174,664 / 101), 943 / 7 (5,170 / 41), 6,398 / 21 (90,082 / 107); tier 2 1,780,369 / 671, 86,899 / 1,577, 1,066,093 / 939; tier 3 454,924 / 22, 130,963 / 271, 400,741 / 87. Totals 2,311,106 / 810, 220,857 / 1,862, 1,499,017 / 1,109, within 200 homes of before; no home or ATTOM property twice. Lifts in tier 1 go from 506 to 214. Of the homes in both links, 53% in Florida, 58% in Texas and 88% in Louisiana keep their ATTOM property: the homes leaving tier 1 change the ranks in their cells, so the rank pick moves for the others too.
- ATTOM demolitions: the flag comes from ATTOM's own classifier file (`BUILDINGPERMITID`, `CLASSIFIER = 'DEMOLITION'`), not from the text. 552,147 such permits in Florida, 42,469 in Louisiana, 387,284 in Texas, 89 to 92% with an ATTOM id, 85 to 90% with a text, in every period (2021 on: 165,443 / 12,607 / 91,462). The tag is broad: interior and partial demolition, commercial buildings, sheds, pools, plumbing disconnects; 26% of texts carry such a word and under 1% mention a flood, FEMA or a buyout. A rough screen on type, subtype and text for a whole house leaves 132,943 / 19,408 / 92,442 permits on 99,436 / 16,951 / 72,482 properties (52,763 / 7,546 / 46,484 from 2018 on); no sample of it was read.

### Decisions

- Tier 1 only in small cells: purchase date up to 15 ATTOM properties, policy start up to 5 (Vendela: fix the tier 1 match; the cutoffs are Claude's proposal from the table above, about nine pairs in ten right).

Raised by Vendela and left for a later session:

- Cell averages in place of the one-to-one pick inside a cell.
- The buyout data back in, to tell demolitions from lifts (for the ICC homes that leave the panel): the NPR file matched to ATTOM by address, with ATTOM's demolition permits beside it.
- Builty brought in at some point; it could also loosen the permit-feed rule, so fewer places drop.

### Left open

- The rerun of `nfip_attom`, `attom_value` and `complete` on Dropbox with the tier 1 limit.
- The three ideas above; where each stands is in `HANDOFF.md`. No buyouts after 2017 in the NPR file is a problem (Vendela); the demolition permits cover the later years but need a screen for whole houses.
- `impute_elev_cost.do` still has Vendela's uncommitted edits and was not rerun; `build/elev_cost.dta` is from the afternoon of 12-23.

## 2026-12-23, evening: damage, purchase date and foundation from NFIP; three match tiers (Vendela; Claude)

Same day as the entry below, after its rerun. Where the two differ on the match tiers, the sample counts or the open items, this entry holds.

### Goal

Carry the adjuster-recorded damage to `analysis.dta`; test sale dates and foundation type as match keys; redo the match tiers.

### Done

- `clean/clean_nfip_claims.do` (Vendela's, at her request; her `TODO.md` entry, now deleted): keeps `buildingDamageAmount` and `contentsDamageAmount` as `damage_building` and `damage_contents` with their total `damage_cb`, deflated and summed within the property-year like the payments; keeps losses denied as below the deductible (`nonPaymentReasonBuilding` "01" with damage above zero) with their payments set to zero; the record kept for a property-year is a paid one first, and ties among same-day records are broken on coverage, property value, zone, ZIP and state.
- `build/merge_nfip_hma.do` and `build/complete.do` (Vendela's, at her request): `damage` (building plus contents), `damage_building` and `damage_contents` carried and ordered after `claim`.
- `clean/clean_nfip_policies.do` (Vendela's, at her request): `purchase_date` from `propertyPurchaseDate`, with 1 January dates set to missing; `foundation` from `foundationType`, labelled, code 0 set to missing, missing years filled with the home's nearest value forward then backward; the duplicate drop breaks ties on the kept variables and the elevated flag is carried forward on `(policy_year elevated)`, so the file no longer depends on the order of the raw records. `merge_nfip_hma.do` drops the purchase date with the other match keys; `foundation` rides through to `analysis.dta`.
- `build/build_nfip_policy_years.py`: adds each home's first policy start date to `nfip_policy_years.parquet` and writes its purchase dates to `clean/nfip_purchase_dates.parquet`.
- `build/nfip_attom.py`: three tiers. Tier 1 is the cell of tier 2 (block group x flood zone x construction year) with a date: the home takes the ATTOM property sold on, or up to 7 days after, one of its purchase dates, else its first policy start, when the pairing is one to one. Tier 2 is that cell by rank (the old tier 1), tier 3 block group x construction year by rank (the old tier 9). The risk, 5-year, ZIP and community tiers are gone. ATTOM sale dates are the last sale on record in each tax year of the geocoded panel.
- The NFIP chain, the match, the values and `complete.do` run on the Dropbox data from a frozen copy of the code (33 minutes). `impute_elev_cost.do` was not rerun.

### Checks and results

- Claims, scratch against the Dropbox file: 59,103 property-years added (23,303 in FL, LA, TX), all with payment zero; on the 1,424,223 existing rows the payments differ on 2 to 5 rows (records that were exact duplicates before the new columns) and the kept record's coverage, zone or property value on a few hundred to 2,700 rows, all in property-years with several records. The unedited script reproduces the Dropbox file exactly, and the edited one gives the same file twice. In the three states, damage is above zero on 99.4% of paid property-years, median damage over payment 1.09.
- `analysis.dta` with damage and the ten tiers (scratch): `claim` and `cumulative_claims` identical on every common row; 26 homes fewer, from the tie-break moving the claim-above-coverage flag on about 300 property-years; damage $10.2 bn against $9.8 bn paid; 5,430 home-years with damage and no payment; 66 home-years above $1 million, maximum $10.8 million.
- Purchase date: filled on 44% of Texas policy records; 34% of those are 1 January (926,000 say 1999-01-01) and 14% equal the policy start. After cleaning, a date on 29% of homes (1,840,960 dates on 1,825,371 homes).
- Sale dates as a key, prototype within block group x construction year (median 39 / 33 / 11 ATTOM candidates in TX / FL / LA). A placebo shifting dates 400 days is too lenient: homes in a cell are sold and insured in the same weeks, so the background is 60,000 pairs a day for the purchase date and 92,000 for the start date in Texas, against 213,000 and 124,000 on the day itself. With a 20-day shift, one-to-one pairs with the sale 0 to 7 days after the NFIP date, real (placebo), TX: purchase date, cells of up to 5 homes 11,983 (866), 6-15 21,851 (2,642), 16-40 33,503 (7,096), above 40 74,947 (36,746); first policy start 10,608 (1,604), 20,337 (5,590), 34,558 (15,374), 101,702 (80,440). Florida is alike (purchase 19,596 (1,962), 34,301 (5,116), 49,542 (11,982), 79,335 (43,758)). So purchase-date pairs are right about two times in three overall and nine in ten in small cells; start-date pairs about two in five overall. This corrects the estimate given earlier in the day that a sale key would shrink cells of 30 to 2 or 3 homes.
- Foundation as a match key: on Texas same-day purchase pairs, NFIP and ATTOM agree on slab against not for 95.4% (24,355 pairs with both codes), and for 95.7% of placebo pairs. It does not split a cell.
- Foundation for the final dataset, flood-zone homes in the link (FL / LA / TX): own NFIP code 37% / 43% / 43%; with the matched ATTOM property's code 66% / 45% / 92%; with the most common NFIP code in the block group and construction year 95% / 88% / 96%; with the block group's about 100%. Own code against the cell's most common code agrees for 94% / 88% / 91% (own code included in the cell; all-slab would be right for 89% / 75% / 77%). For the lift homes alone the neighbours do worse: 707 Florida lifts lack ATTOM's code, NFIP neighbours fill 413 and are right for 70% where it can be checked; Louisiana has 4,086 without a code, 1,958 fillable, not checkable.
- Policy cleaning: home ids identical to the Dropbox file; about 600 of 6.4 million homes changed their first-year zone, ZIP or community before the tie-breaks were added. Louisiana run twice with the raw rows shuffled two ways gives identical files after them.
- Three tiers, link file (homes / lifts): tier 1 purchase date FL 161,321 / 118, LA 4,413 / 12, TX 104,577 / 127; tier 1 start date 174,664 / 101, 5,170 / 41, 90,082 / 107; tier 2 1,520,226 / 566, 80,304 / 1,536, 903,597 / 782; tier 3 455,075 / 25, 130,973 / 271, 400,766 / 87. Totals 2,311,286 / 810, 220,860 / 1,860, 1,499,022 / 1,103, against 2,728,515 / 867, 280,801 / 1,957, 1,737,427 / 1,172 with ten tiers.
- Builty as a supplement, in scratch: the archived Builty candidates for the three states (485,762 permits) rewritten in the ATTOM candidate layout and run through `clean_permits.do` unchanged, then through `attom_permits.py`. Builty lift addresses FL 625 / LA 1,199 / TX 848, of which 547 / 1,140 / 796 match an ATTOM property; already an ATTOM lift 351 / 640 / 672; new 274 / 559 / 176 (1,009), with an ATTOM property 208 / 506 / 127, with a job value 79 / 0 / 19. The new ones are in Jefferson (223, of which 47 and 38 in 2017 and 2018, the years ATTOM's feed thins), Livingston (139), Pinellas (82), Harris (80), Lee (64), Calcasieu (47) and Fort Bend (40), mostly dated 2015 or later. Where both sources have the lift, the year is the same for 84% and within one year for 96%. Of the new lift properties, 138 / 23 / 63 hold a flood-zone NFIP home in the current link (the ATTOM lifts: 698 / 971 / 851); Louisiana's are few because Jefferson and Livingston are left out for missing construction years. Of 13 new texts read, 10 are clear lifts. Section 2 of the script stops on Builty as is, because some Builty addresses are long strings (`strL`) and many carry the city, state and ZIP; both were handled in scratch.
- ICC payments, read against other sources and the panel. A Wharton Risk Center brief on single-family ICC claims 1997-2014 puts elevation at 62%, demolition at 30%, other at 8% and relocation at 0.2% (https://impact.wharton.upenn.edu/wp-content/uploads/2023/07/The-NFIPs-Increased-Cost-of-Compliance-Program.pdf). In the NFIP panel, FL / LA / TX all zones, 2,863 homes have an ICC payment (1,093 / 945 / 825; median total $27,800 / $38,100 / $37,300); the comparison is the 145,899 homes with building damage of $50,000 or more in a year and no ICC. Of homes with the loss by 2022, 44% of ICC homes are insured two or more years later against 76%. Of ICC homes with a raw foundation code before and after the loss, 340 of 639 are coded elevated; of those coded only after, 33 of 47; the comparison homes are coded elevated 6 to 9% of the time. The code hardly changes within a home (1 ICC home of 299 goes from not elevated to elevated), so it reads as the home's latest foundation on all its records, and the `elevated` flag turns on for only 29 of 386. In `analysis.dta`: 919 ICC homes (482 / 72 / 365), 119 with an elevated foundation code, 59 with a permit lift, 17 with both.
- Claims around the lift, descriptive, lift homes against never-lifted homes of the same county and year, share of home-years with a paid claim minus the county's (8 to 4 years before / 3 years before to the lift year / 1 to 8 years after), in percentage points: new file 3.0 / 6.7 / 0.5; the ten-tier file of the afternoon 2.3 / 6.2 / 0.4; the 22 December file with all screened permits 1.5 / 3.8 / 0.3; the 9 December file 1.7 / 4.2 / 0.4. By tier in the new file: tier 1 5.1 / 16.7 / 0.1 (about 200 homes), tier 2 2.2 / 5.6 / 0.4 (about 1,000), tier 3 4.0 / 2.2 / 1.7 (about 150). Against never-lifted homes of the same block group and year (block group-years with ten or more of them): tier 1 3.5 / 8.8 / 0.3, tier 2 1.0 / 2.3 / 0.4, tier 3 1.5 / 0.3 / 0.0. On the 46 tier 1 homes seen both before and after: 13 claims in 161 home-years before, 46 in 184 around the lift, 1 in 196 after. Damage moves with the payments. No controls beyond the county or block group year, and lifts follow floods, so the fall is partly a return to normal.
- `analysis.dta` on Dropbox: 8,395,778 home-years, 1,543,766 homes (FL 1,160,259, LA 81,041, TX 302,466), 39 variables; lifts 677 / 962 / 835, each with a cost, observed on 1,266; 1,002 with policy years before and after (232 / 389 / 381, from 270 / 421 / 448). The scratch run gave the same numbers to within 40 homes (it ran before the tie-breaks).

### Data files changed (Dropbox)

`clean/nfip_claims_panel.dta`, `nfip_claims_property.dta`, `nfip_policies_state/{fl,la,tx}.dta`, `nfip_policies_panel.dta`, `nfip_policies_property.dta`, `nfip_policy_years.parquet`, new `nfip_purchase_dates.parquet`; `build/nfip_hma_panel.dta`, `build/nfip_attom_pipeline_v2/nfip_attom_property/` and `build/attom_value/` for the three states; `analysis/analysis.dta` and its extract. The files they replaced are in `~/climate_investments_backups/before_three_tiers_2026-12-23/` (17 GB).

### Decisions

- Three match tiers: the date tier first, then block group x zone x year, then block group x year (Vendela). Homes only the ZIP, community or 5-year tiers matched leave the sample (18% of homes, 4 to 5% of lifts).
- No sample restriction on a policy in 2021 or later, or on having a foundation code (Vendela).
- Foundation type is not a match key; it is wanted on every home for a hypothetical elevation cost (Vendela).
- Both NFIP cleaning scripts are made deterministic (Vendela, for the policies; the claims tie-break was added with the damage edit).

### Left open

- The foundation fill beyond the home's own NFIP code, and the hypothetical cost for every home.
- Builty as a supplement to the ATTOM permits: measured (above), not built. Undecided whether to add it and where the Builty rows would join.
- `impute_elev_cost.do` has uncommitted edits of Vendela's (the lift restriction removed, the foundation block moved, `state_id` dropped).
- Damage above $1 million on a single-family home is left in.

## 2026-12-23: complete.do reads parquet; two conversion switches removed (Vendela; Claude)

### Goal

Drop the Stata copies of the link and value files from the pipeline, and with them two switches in `master.do`. Make the city file of `clean_permit_coverage.py` the same on every run.

### Done

- The trimmed Python scripts of 12-22 committed and pushed (their checks are in the entry below).
- `clean/clean_permit_coverage.py`: a city whose permits split evenly between two counties goes to the county with the most ATTOM properties in the city's ZIP codes, then the lower county code. Before, the pick varied from run to run.
- `parqit` (SSC, version 0.8.3) installed into Stata on Vendela's Mac.
- `build/complete.do` (Vendela's, at her request): `parqit appendin` reads the state link parquets and `parqit mergein` the value parquets, in place of `append` and `merge` on their Stata copies. Two lines changed.
- `master.do` (Vendela's, at her request): the `parquet_dta` and `attom_value_dta` switches and their calls removed; the `attom_value` comment no longer says it runs after `parquet_dta`.
- `build/parquet_dta.py` moved to `build/archive/`.
- `build/permit_homes.py` carries the `lift` flag into `permit_homes.dta`.
- `clean/keep_gained.do` merged into Section 2 of `clean/clean_permits.do` (ten lines after the classifier exclusion; the `recovered` variable is dropped there). The script was deleted (it is in git history) and its switch left `master.do`.
- `build/permit_homes.py` also carries the permit columns that come straight from ATTOM: county name, city, status, permit type and subtype, and the residential, commercial, mobile-home and new-construction classifier tags. The columns built from the status history are left out (Vendela).
- `build/permit_homes.py` names the job value `elev_cost` in `permit_homes.dta`, labelled with ATTOM's definition, "Job value estimate provided by the contractor (2023 $)" (Vendela). Upstream files still call it `project_value`. ATTOM's schema file (`raw/ATTOM sample permits/sample/BuildingPermit.json`) defines it as the contractor's estimate before work starts; the permit data holds no actual construction cost, only this and the permit fees.
- `build/permit_homes.py` fills a blank state FIPS code from the state's other permits (Vendela). It was blank on 825 addresses (FL 500, LA 241, TX 84), where ATTOM gives no county code; the county name and county code are still blank on those 825, of which 212 are matched to an ATTOM property and 220 are lifts. `permit_elevations.dta` upstream still has the blanks.
- `build/permit_homes.py` names the lift flag `elevation` in `permit_homes.dta` (Vendela); upstream it is still `lift`. `lift_no_flood` keeps its name.
- `build/permit_homes.py` adds `elev_cost_lift` beside `elev_cost`, for Vendela to compare: the job value on the address's own lift permits (trade permits aside, largest if several, deflated on that permit's issue year), read from the permit-level files in `clean/permit_states/`. `elev_cost` stays the largest value over all the address's screened permits.
- `build/permit_homes.py` adds `foundation`: ATTOM's foundation code in the earliest tax year that has one, read from the raw ATTOM property file for the matched properties (two seconds a state), with ATTOM's catalog descriptions as value labels. The raw files for FL and LA (49 GB) were downloaded to Vendela's Mac for this; `permit_homes.py` now needs `raw/attom/attom_{st}.parquet` on the machine.
- How many elevations to expect: the permits give 6,747 lift addresses (FL 1,162, LA 4,249, TX 1,336), 60% of them in five counties (Orleans 2,132, Harris 743, Jefferson 647, Galveston 312, Terrebonne 237). FEMA's grants in `hma_elevation.dta` count 10,600 elevated properties in the three states since 1993 (FL 552, LA 8,709, TX 1,339). The permit feed covers counties holding 20% of Louisiana's single-family homes in 2005, 26% in 2010, 55% in 2015 and 65% in 2020 (coverage files of October), against 96-98% in Florida and 70-84% in Texas.
- `clean/clean_permits.do` (Vendela's, at her request; tested in scratch, not yet run on the real data or committed): `keep if lift == 1` on the permits before the collapse, so `permit_elevations.dta` holds only addresses with a lift permit and each row is built from the lift permits alone; one encoded `funding_type` (1 fema, 2 bbb, 3 fma, 4 hmgp, missing when the text names no program) in place of the four `fund_*` dummies and the old codes (0 none, 1 FEMA, 2 HMGP, 3 FMA, 5 Build Back Better); the `capture confirm` guards removed; Anna's displays and dated comments removed, one label block, one `order`; the ATTOM classifier columns lose the `cl_` prefix (`cl_new_construction` becomes `new_construction_attom`, since `new_construction` is the text flag); Anna's `lift_no_flood` flag and its two helpers deleted; `permit_id` added to the sort before the collapse.
- `build/attom_permits.py`, `build/nfip_attom.py`, `build/complete_anna.do`, `build/permit_homes.py` follow: `permit_cl_*` becomes `permit_*` in the link files, `permit_lift_no_flood` is gone, `complete_anna.do` reads a funded elevation as a non-missing `permit_funding_type`, `permit_homes.py` labels `funding_type`.
- `build/impute_elev_cost.do` (Vendela's, at her request): the cost bounds sit in the `replace` line, no flag variables; job values outside $20,000 to $500,000 are set to missing, as are values above $300,000 at an address ATTOM tags as a remodel or home addition.
- Later the same day, `clean_permits.do` (Vendela's, at her request) lost more of Anna's columns: `retrofit`, `year_filed`, `year_expired`, `completed`, `status_last`, `n_classifiers`, the recover switch and, from the output, `ancillary`, `year_finaled`, `year_last` and ATTOM's new-construction tag (still read inside the classifier exclusion). The cost is the job value on the address's own lift permits with trade permits set aside; this replaces the bullet above that describes the cost, and `elev_cost_lift` is gone from `permit_homes.dta`. The sort before the collapse includes `permit_id`, so the first permit's text no longer depends on the run.
- One set of names from `clean_permits.do` to the link file: `elevation`, `elev_year`, `elev_cost`, `elev_description` (they were `lift` / `permit_elevated`, `year` / `permit_elevation_year`, `project_value` / `permit_project_value`, `description` / `permit_description`); `permit_lift` is gone. `attom_permits.py`, `nfip_attom.py`, `complete.do` and `impute_elev_cost.do` (Vendela's two, at her request) follow.
- `clean/geocode_permits.py` and `build/permit_homes.py` folded into `build/attom_permits.py` and moved to their stage's `archive/`; their switches left `master.do` (Vendela's, at her request). `attom_permits.py` reads `permit_elevations.dta`, fills the ZIPs and looks up the address store itself, so `permit_elevations_zipfilled.dta` is no longer written; the manual ZIP override hook, for which no file ever existed, went with it. After the match it adds the house characteristics to `{st}_permits_matched.parquet` and writes `build/permit_homes.dta` from every state's matched file.
- `build/nfip_attom.py`: the county tiers and the tier without a construction year are gone (ten tiers left, all with a construction year at block group, ZIP or community); a county where more than half the single-family ATTOM properties lack a construction year leaves the match on both sides (`NO_YEAR_CUTOFF`); only matched homes are written, so the `keep(3)` on the link merge in `complete.do` drops the rest.
- `build/complete.do` (Vendela's, at her request): the permit description comes from the link file; the block that took it from `permit_elevations.dta` is gone.
- `build/impute_elev_cost.do` (Vendela's, at her request): foundation type (slab, pier, footing, other, missing) and building area in four bins plus missing, as encoded variables.
- `build/complete_anna.do` moved to `build/archive/` (Vendela).
- `build/complete.do` (Vendela's, at her request) takes `elev_cost` and `elev_cost_imputed` from `build/elev_cost.dta`, the output of `impute_elev_cost.do`, in place of the raw job value in the link file.
- `slurm/submit_attom_permits.sh` and `slurm/run_property_matching.sh` (at Vendela's request): the geocode step is gone, the matching driver passes `permit_elevations.dta`, and the count table at the end reads columns that still exist. Not run.
- The whole permit chain run on the Dropbox data from a frozen copy of the code: `clean_permits.do` (11 minutes), `attom_permits.py` and `nfip_attom.py` by state, `attom_value.py`, `impute_elev_cost.do`, `complete.do` with `master.do`'s seed (25 minutes in all).

### Checks and results

- Ties in the city file: five cities, each with one permit in each of two counties (Basile, Florien, Gueydan, Springhill in Louisiana; Leonard in Texas). The rule puts them in Evangeline, Sabine, Vermilion, Webster and Fannin, which is where each town is (Basile straddles Acadia and Evangeline). Two runs give identical files; the county and ZIP files and every other row of the city file equal the script before the change.
- `complete.do` reading parquet against the unchanged script, both run in scratch on the Dropbox inputs: `analysis.dta` has identical values, storage types and labels (16,380,277 home-years, 34 variables); the display format differs on `permit_status` and `permit_year_issued`; the extract is identical. 3.4 minutes against 3.8.
- The extract in Dropbox differs from both scratch extracts (2,879,570 against 2,884,649 home-years): the draw depends on the random-number state, and the scratch runner does not set `master.do`'s seed.
- `parqit` leaves one dataset characteristic in `analysis.dta` (`_dta[_parqit_fast_source_nonce]`).
- The merged `clean_permits.do`, run in scratch on the Dropbox inputs (17 minutes): `permit_elevations.dta` identical to the file in Dropbox in values and row order (13,436 addresses, 37 variables).
- Permit flags, FL / LA / TX: retrofit addresses 5,692 / 5,514 / 2,002, of which `lift` = 1 on 1,162 / 4,249 / 1,336. `complete.do` defines the elevation on `retrofit`, not `lift`. In a random draw of 90 addresses with the flag (first 170 characters of the text read), about 7 were not lifts (a sign, a pipe structure, foundation leveling) and 9 could not be judged; of 90 without it, 2 or 3 were lifts.
- Lifts the screen misses: of all 1.28 million candidate permits, those with a raise verb next to house, home, residence, dwelling or structure number 7,454 / 5,608 / 3,905 (FL / LA / TX); 1,759 / 4,067 / 1,668 are kept with `lift`, 1,909 / 875 / 442 kept without it, 3,786 / 666 / 1,795 screened out. Of 105 read without `lift`, 4 to 7 were clear lifts: roughly 5 to 10% of lifts are missed. About 300 Louisiana permits of type "house raising" have a text that says foundation repair or leveling; undecided.
- `geocode_permits.py`: the ZIP fill gives 58 addresses a ZIP, 28 of which then match by address; 160 of 9,385 NFIP permit homes come through a permit geocode.
- Is `project_value` the elevation cost? It is ATTOM's declared job value for the whole permit, the largest over the address's screened permits. Among lift addresses with a value, it comes from a lift permit on 3,933 of 4,222, from a lift permit that is a trade or reconnect on 218, from another permit at the address on 71. Lift permits with no value: 25% / 42% / 62% (FL / LA / TX). Median among lift addresses, 2023 $: 158,407 / 143,208 / 42,533; under 30,000: 17% / 5% / 40%. Benchmark from `clean/hma_elevation.dta`, federal dollars obligated per property by project, median: 187,253 / 180,520 / 215,917 (327 / 369 / 42 projects); FEMA's amount paid per property in Louisiana, median 133,472 (857 records, not deflated). So the value is in FEMA's range in Louisiana, in Florida only outside the Jensen Beach block and the low tail, and not in Texas.
- Are lifts missing before the candidate net? All 107 million raw ATTOM permits in FL, LA and TX scanned (the net reads permit type, subtype and description, not the project name or the contractor). Wording the net lacks ("lift" next to house, shoring, jack up, stilts and pilings, grant names) turns up boat lifts, foundation leveling, house moving and commercial shoring outside the net, and no group of house lifts. One lead: contractors with at least 15 identified lifts and a quarter of their permits lifts (34 firms, 22 in Louisiana) hold, outside the net, 226 permits with a job value of $60,000 or more at 199 addresses (LA 140, FL 29, TX 30), mostly with a blank text; 9 of those addresses are already lifts.
- Builty against ATTOM, from the archived Builty candidate files (`archive/clean/builty_raw/{fl,la,tx}.csv`; the full Builty file is online-only on Vendela's Mac) and a rough house-lift phrase, address by address on county, house number and street name. Builty lift addresses FL 703 / LA 1,287 / TX 594; an ATTOM lift 275 / 654 / 426; kept by the screen without the lift flag 59 / 17 / 39; an ATTOM candidate that the screen drops 157 / 56 / 39; the address has ATTOM permits but none is a candidate 69 / 206 / 39; the address has no ATTOM permit 143 / 354 / 51. The Louisiana gap is Jefferson (278 of Builty's 649 lift addresses not among ATTOM's candidates; ATTOM holds 269 Jefferson permits for 2006-2012 and 22,786 for 2016-2022), Livingston (143 of 153) and Calcasieu (39 of 44). The same phrase finds 1,988 / 3,225 / 1,357 lift addresses in the ATTOM candidates, so ATTOM is the larger source and Builty adds to it.
- Foundation type. NFIP policies, version 3: `foundationType` (1 slab, 2 basement, 3 crawlspace, 4 to 6 elevated on posts, piles or piers or on walls), not read by `clean_nfip_policies.do`; code 0, which FEMA's field list does not define, is on 91% of FL, LA and TX policy-years in 2009, 52% in 2017, 18% in 2021 and none from 2023. ATTOM property records: `FOUNDATION` (slab, pier or post and beam, pile, raised, crawlspace; codes in ATTOM's catalog of elements), filled on 37% of Texas property-years; the geocoded panel does not carry it, and raw ATTOM for FL and LA is online-only on Vendela's Mac. FEMA's grant records carry `foundationtype` too.
- Why so few lifts: the feed, then the text. FEMA's elevation grants put 7,251 properties in a county in the three states (FL 477, LA 5,678, TX 1,096). Taking the four years from each grant's obligation, the share of those properties in county-years with at least 1 ATTOM permit per 100 homes is 80% / 52% / 97%, and 58% / 42% / 86% after multiplying by the share of permits with a text. ATTOM holds 2 to 360 Orleans permits a year in 2005-2011 and 21,160 in 2012; 24 to 74 Jefferson permits a year in 2005-2012, 3,576 in 2013, and 65 and 21 in 2017 and 2018; Jefferson's text share is 6% in 2015, 38% in 2020 and 51% in 2022. FEMA properties against lifts found: Jefferson 2,173 / 647, St. Tammany 739 / 109, Terrebonne 485 / 237, Livingston 465 / 14, Galveston 419 / 312, Harris 375 / 743, Orleans 310 / 2,132. NFIP claims with an increased-cost-of-compliance payment: FL 2,432, LA 12,599, TX 3,089. 10.9 million of the 109 million raw permits carry no county code and so sit outside the county coverage counts.
- Orleans dates: 645 Orleans lifts have an elevation year of 2006 or 2007 from the status history while their issue date in ATTOM is 2012 or 2013; the texts say "historical import", so ATTOM's issue date there is the date the city moved the permit to its new system.
- Which value becomes the cost: `clean_permits.do` takes the largest job value over all of an address's screened permits and `attom_permits.py` the largest over a property's addresses. Of 6,996 lift addresses, 1,558 have more than one permit and 450 have permits in more than one year; 4,167 have a value of $1,000 or more, 448 of them two or more distinct values. The value used equals the first main lift permit's value on 3,867, is larger on 101 (median 2.1 times; a Katrina repair permit of $275,000 next to a lift permit of $35,000 at 6122 Canal Blvd), and comes from a trade permit or a permit without the lift flag on 199. Four addresses in `permit_elevations.dta` are blank and pool 13 unrelated permits.
- ATTOM foundation code, Texas only so far (raw ATTOM for FL and LA is being downloaded to Vendela's Mac, 49 GB): 1,793 of 1,942 matched Texas permit homes have a code in some tax year and 1,263 of 1,314 lifts; in the last tax year before the lift, slab 654, pier or post 181, wood 100, raised 85, concrete 57, none 166, and the code rarely changes after the lift (slab stays slab on 502). Reading the code for the matched properties from the raw file takes 2 seconds.
- Coverage as `complete.do` applies it: it drops a home only if its county has no ATTOM permit at all in any of the home's policy years; `permit_covered_strict` is merged and dropped unused, so `elev_attom` is 0, not missing, in county-years without a feed (this corrects what `CLAUDE.md` says). By ZIP and year, on single-family homes in ZIPs with 50 or more (2000-2025): the share of home-years in ZIP-years with no permit or under 1 per 100 homes is FL 5% / LA 61% / TX 36%; county covered by the strict rule but ZIP under 1 per 100, 2.2% / 3.0% / 16.0%; among ZIP-years at 1 per 100 or more, under half the permits carry a text on 16% / 14% / 21% of home-years. Jefferson Parish in 2019: 2.9 to 7.1 permits per 100 homes in the unincorporated ZIPs, 0.1 to 0.5 in 70065 and 70062 (Kenner) and 70053 (Gretna). In `analysis.dta` (16,380,277 home-years), the share in ZIP-years with 1 or more permits per 100 homes and half of them with a text is FL 87% / LA 51% / TX 63%; homes covered in every policy year 80% / 28% / 55%; of lift homes insured in the lift year, the lift year is covered for 92% / 98% / 73%.
- `elev_cost_lift` against `elev_cost`, on the 6,747 lifts: a value on 3,861 against 4,051; equal on 3,756, lower on 105 (median ratio 1.03, with a tail such as $21,582 against $634,776), and 190 lose their value (it came from a trade permit or a permit without the lift flag). Medians do not move (FL 158,407, LA 142,930 against 143,208, TX 41,921 against 42,533); the 90th percentile falls from 331,256 to 298,640 in Florida and from 208,537 to 188,192 in Texas; values of $300,000 or more go from 182 to 146 and values under $10,000 from 175 to 126.
- Lifts of $300,000 or more (182: FL 96, LA 57, TX 29): 71 have more than one permit at the address, 77 name an addition, remodel, garage, new foundation or second story in the text, and the median living area is 2,436 sq ft against 1,574 for all lifts; many are Florida permits of 2025-2026. Job value per square foot of living area, median: FL 114, LA 83, TX 31.
- The feed is not permanent once it starts: Jefferson has 65 ATTOM permits in 2017 and 21 in 2018 (4,843 in 2016, 5,237 in 2019) while Builty's candidate file holds 285 and 321 Jefferson permits for those years. 7,422 of the 21,160 Orleans permits dated 2012 are historical imports by their text.
- NFIP compliance payments as a check on the permits (homes in `analysis.dta` with a payment: FL 989, LA 783, TX 664): none of the 345 homes in ZIPs with under 1 permit per 100 homes over the claim year and the three after has an elevation permit; 1.3% do at 1 to 3 per 100, 3.7% at 3 to 10 and 2.8% above 10. Of 5,627 homes with an elevation permit, 58 have a compliance payment. The payment also covers demolition and relocation, and the NFIP-to-ATTOM link is a cell match, so a low rate was expected, but not this low.
- Foundation type among lifts (matched to ATTOM / with a code): FL 1,107 / 413, LA 4,075 / 6, TX 1,310 / 1,257. Louisiana's assessors do not report it. Texas lifts: slab 733, pier or post and beam 297, concrete 92, raised 90, pile 37; Florida: continuous footing 161, slab 99, concrete 81, pier or post 44. Median lift-permit cost in Texas: pier or post and beam 35,723 (252 with a cost), slab 55,135 (56), pile 64,358 (33).
- Repeated job values among lifts: in New Orleans, round declared amounts (130,000, 100,000 and 160,000 nominal dollars) on hundreds of permits in 2012-2014; in Jensen Beach, 148 numbered lots at one street address in 2025 with one text and one value.
- Lifts only, the whole chain from `clean_permits.do` to `complete.do` in scratch (40 minutes): `permit_elevations.dta` has 6,790 addresses (FL 1,181, LA 4,270, TX 1,339) against 6,779 addresses with a lift in the file in Dropbox. 18 enter because a non-lift permit at the address no longer triggers the classifier exclusion (two of them blank addresses that pool unrelated permits); 7 leave, real lifts whose lift permit was added by the recover switch and never read by hand, kept before through another permit at the address. The job value now comes from the lift permits: lower on 37 addresses, missing on 19, higher on 3. `analysis.dta` keeps 16,380,277 home-years and 2,925,664 homes; homes with an elevation go from 5,627 to 3,830 (FL 1,987 to 711, LA 2,604 to 2,248, TX 1,036 to 871), with a cost from 3,491 to 2,367, with policy years before and after the lift from 2,544 to 1,874; Florida's median cost rises from 85,811 to 158,407. 105,452 other homes (610,860 home-years) get a different ATTOM property and so a different value, because the matcher pairs permit houses first.
- The edits to `clean_permits.do`, each run in scratch against the version before it: the tidied script gives an identical file (37 variables, same order, state files identical). After the prefix and flag removal the state files are identical apart from the names, and the address file differed on five text columns (description and subtype on about 130 addresses, status on 64, `attomid` on 8) at 165 addresses with several lift permits issued in one year: `collapse (firstnm)` took whichever came first after a sort with ties. With `permit_id` in the sort both versions give the same file under different seeds, and the numeric columns equal those before the tie-break. Downstream, Louisiana: the two match files, the link parquet and `permit_homes.dta` under the new names equal those under the old names apart from the dropped column.
- Cost bounds, on the 3,861 lift-permit values: under $5,000, 73; 5-10, 53; 10-20, 111; 20-30, 174; 30-50, 423; 50-100, 478; 100-200, 2,067; 200-300, 336; 300-400, 74; 400-500, 28; above $500,000, 44. $20,000 to $500,000 keeps 3,580. Addition, garage or remodel words in the text flag 1,177 lifts (989 in Louisiana, where "Renovation (structural)" is the New Orleans permit type) with a lower median cost, so the text is no screen; ATTOM's remodel and home-addition tags flag 381, with 12.9% at $300,000 or more against 2.8% of the rest.
- NFIP `foundationType` for the 5,627 insured homes with a permit (raw version 3 file joined on block group, construction date, start date and policy year): a code in some policy year on 2,478 (FL 1,015, LA 1,029, TX 434), before the lift on 1,750. It describes the matched NFIP record, mostly a neighbour: the first code after the lift is slab on 1,585 of 2,349. Median cost by code: slab 139,582 (924 homes), crawlspace 122,762 (98), elevated on posts or piers without enclosure 86,534 (220), with enclosure 47,021 (98) and 61,464 (56).
- Coverage that starts and never stops: each ZIP starts in its first year with 1 permit per 100 homes and half of them with a text, and every later year counts. Share of single-family home-years, 2000-2025, FL / LA / TX: ZIP never starts 5% / 37% / 26%; before the start 9% / 21% / 16%; after the start and covered 80% / 34% / 51%; after the start but thin 5% / 8% / 8% (too few permits 0.7 / 5.4 / 2.8 points, too few texts 4.7 / 2.9 / 4.8).
- Construction year in Louisiana: 62% of single-family ATTOM properties never carry one (FL 2%, TX 7%); in 56 of 77 parishes over half lack it (Jefferson, Lafayette, Ascension 100%, Caddo 91%, East Baton Rouge 60%; Orleans 29%, St. Tammany 4%). In the link file in Dropbox, 365,201 Louisiana NFIP homes (34%) are matched in the tier without a year, where the median cell holds 301 ATTOM properties against 13 in the block-group tiers with a year, and 1,987 of Louisiana's 4,525 NFIP homes with a permit are in that tier. Nothing drops these geographies today.
- The fold, run in scratch for the three states: `{st}_attom_permits.parquet` and `permit_homes.dta` identical to the three-script version; `{st}_permits_matched.parquet` identical apart from six added house columns and the two always-empty override columns.
- The renames, run in scratch: `permit_elevations.dta` identical (`cf`), the matched permits, the property files, `permit_homes.dta` and the link files (matcher held at the 0.9 cutoff for this) identical apart from the four names and `permit_lift`. `impute_elev_cost.do` runs on the renamed file: 6,511 properties, 3,453 with an observed cost, 3,030 imputed, 28 without a year.
- The matcher rules in scratch, homes in `analysis.dta` (lifts in parentheses): before, FL 1,942,359 (718), LA 519,809 (2,256), TX 463,496 (875); with ten tiers, matched homes only and a 0.9 cutoff, 1,424,286 (713), 128,735 (1,128), 370,337 (873); with the 0.5 cutoff, 1,422,659 (713), 101,384 (1,001), 366,641 (873), 10,262,460 home-years. At 0.9 the homes that leave are: county dropped, LA 253,210 (919 lifts) and TX 243; never matched to ATTOM, FL 226,851, LA 88,877, TX 34,228 (no lifts); county tiers, 282,669 / 26,375 / 56,946 (59 lifts); no-year tier in counties that stay, 7,723 / 22,546 / 1,710 (208 lifts). The 0.5 cutoff leaves out 3 / 55 / 62 counties (East Baton Rouge, Lafourche, Terrebonne and Plaquemines among them).
- Cell sizes after the rules (all matched homes, 0.9 cutoff): median ATTOM properties per cell FL 30, LA 16, TX 36; share of homes in cells above 50, 37% / 21% / 43%. The two community tiers have medians of 277 and 563 (170,650 homes, 17 lifts).
- One text screen instead of three, measured: of 7,994 lift addresses, 6,647 pass the first screen, 240 are recovered and hand-read, 109 recovered and not hand-read, 998 turned away and not recovered (about 85% of 40 read are not lifts); the classifier exclusion removes 99 addresses, nearly all rightly. The three screens stay.
- A feed that never thins once it starts, homes kept / lifts kept: ATTOM alone FL 62% / 82%, LA 13% / 12%, TX 42% / 67%; ATTOM or Builty 72% / 84%, 44% / 32%, 48% / 69%. Louisiana fails on Orleans, whose imported permits carry 2012 as issue date. Parked.
- Homes with a policy in 2021 or later: 42% / 44% / 50% of homes, 1,792 of 3,849 lifts, and of the lifts with policy years on both sides 235 of 271, 628 of 1,155, 287 of 448.
- NFIP `foundationType`: a code on about 90% of homes with a policy in 2021 or later, one code only across years for 99.9% of homes. Against ATTOM's code on 15,101 Texas homes matched one to one: NFIP slab is ATTOM slab for 84%, ATTOM pier is NFIP slab for 59%, agreement on slab against not slab 78% (68% by chance). The fields new in version 3 of the policy file are `foundationType`, `seasonallyOccupied`, `buildingPurpose`, `buildingOverWaterType`, `fullRiskPremium`, `buildingOnFederalLand`, `preFIRMConstructionIndicator`, `asOfDate` and `censusGeoid`; purchase date, floors and replacement cost were in version 2.
- Compliance payments as an elevation signal: 2,447 homes have one; of the 1,938 paid through 2022, 1,003 have no policy year after the next one and 935 stay insured two years or more. Of the 935, 601 already had the NFIP elevated flag before the payment and 25 gain it; the certificate's lowest floor is unchanged on 644 of 656 with a value on both sides. 57 of the 2,447 have a permit lift, a median two years after the payment.
- The run on the Dropbox data gives the scratch numbers: `permit_elevations.dta` 6,790 addresses; counties left out FL 3, LA 55, TX 62; `analysis.dta` 10,262,460 home-years, 35 variables, 1,890,684 homes (FL 1,422,659, LA 101,384, TX 366,641); homes with a lift 2,587 (713 / 1,001 / 873), each with a cost, observed on 1,339 (371 / 695 / 273) and imputed on the rest; 1,139 lifts have policy years before and after. Median cost FL 156,175, LA 136,562, TX 117,786.
- From permits to the analysis file: 6,790 lift addresses, 6,529 matched to an ATTOM property, 3,996 assigned to an NFIP home (any flood zone), 2,587 after `complete.do`'s restrictions. This morning's 5,627 included 1,778 homes whose permits are not lifts; of the 3,849 real ones, about 1,260 leave with the match rules, nearly all in Louisiana parishes without construction years.
- The Texas cost: 512 of 1,339 Texas lift addresses have a job value and 334 are inside the bounds, 250 of them in Galveston (median $42,608; values of $18,000 to $35,000 nominal, 32 addresses at exactly $30,000), where houses are on piers. Harris has 744 lifts and 30 usable values (median $98,655), so 714 Harris costs are predictions from those 30, and they set the Texas median.
- Job values shared by many lift addresses in a county: Orleans $130,000 (388 addresses), $100,000 (156), $30,000 (100); St. Lucie $167,370 (149 numbered lots at one address, 2025); Jefferson $130,000 (68). 1,017 addresses sit on a value that 20 or more addresses in the county share (FL 149, LA 816, TX 52).
- Tiers, in the link file at the 0.5 cutoff (homes / lifts): all ten FL 2,728,515 / 867, LA 280,801 / 1,957, TX 1,737,427 / 1,172; tier 1 alone 1,856,118 / 791, 89,886 / 1,593, 1,098,144 / 1,023. Median ATTOM properties per cell: tier 1, 30; tier 9 (block group and year, no flood zone), 25. A cap of 50 properties per cell keeps 63% / 78% / 57% of homes and 93% / 74% / 78% of lifts.
- Compliance payments and the match cell: of 1,187 homes with a payment in the link file, 15% are in a cell that holds a permit lift (0.7% of other homes); 170 have a lift in the cell dated from one year before to six after the payment, and 38 of them hold it.
- `propertyPurchaseDate` is on 30% / 37% / 38% of NFIP home records (FL / LA / TX), about half of those insured in 2016 or later and 3% to 4% of those that lapsed before; raw ATTOM carries assessor and deed sale dates.
- A ZIP rule for missing construction years against the county rule: it would keep 88,000 Louisiana ATTOM homes the county rule drops (61,000 in East Baton Rouge) and drop 23,000 others; almost none of the ZIPs it keeps are under 10% missing.

### Data files changed (Dropbox)

The permit chain was rerun at the end of the day: `clean/permit_elevations.dta` and `clean/permit_states/permit_elevations_{fl,la,tx}.dta` (lifts only, 6,790 addresses), `build/nfip_attom_pipeline_v2/attom_permits/` and `nfip_attom_property/` for the three states, `build/attom_value/{fl,la,tx}_attom_value.parquet`, `build/permit_homes.dta` (6,790 addresses, 33 variables), `build/elev_cost.dta` (6,511 properties), `analysis/analysis.dta` and `analysis/extracts/500M_subsample.dta`. The files they replaced are in `~/climate_investments_backups/before_lifts_only_2026-12-23/`. Deleted from Dropbox at Vendela's request, as nothing writes or reads them: `clean/permit_elevations_zipfilled.dta`, `build/attom_value/attom_value.dta`, `build/nfip_attom_pipeline_v2/nfip_attom_property/la_nfip_attom_property_noyear.parquet`, and the Stata copies of the link files with their folder (`build/nfip_attom_property/`). Deleted from `~/climate_investments_backups/` at her request: the October permit, link and value backups, the pre-chaining NFIP files and two older copies of `permit_homes.dta`; `before_lifts_only_2026-12-23/` and `analysis_2026-12-09/` stay. Earlier in the day: `build/permit_homes.dta` rebuilt on the current permits with the lift flag (named `elevation`), the ATTOM permit columns, `elev_cost` and `elev_cost_lift` (13,436 addresses, 38 variables; the file of 12-09 held 13,198 from an older permit file and is in `~/climate_investments_backups/permit_homes_2026-12-09/`). The Stata copies of 12-22 (`build/nfip_attom_property/{fl,la,tx}_nfip_attom_property.dta`, `build/attom_value/attom_value.dta`) stay where they are and are no longer rebuilt. The coverage files are October's and were not rerun. On 12-23, later: nine columns of `build/permit_homes.dta` renamed in place to match `permit_homes.py` (`remodel`, `home_addition`, `residential`, `commercial`, `mobile_home`, `new_construction_attom`, `foundations`, `demolition`; `lift_no_flood` dropped; `foundation` added before that, 38 variables); the file before is `~/climate_investments_backups/permit_homes_before_cl_rename.dta`.

### Decisions

- Parquet is the pipeline's format for the link and value files; Stata copies are for looking at only (Vendela).
- Work incrementally: one change at a time, each small enough to review (Vendela).
- Python files with Vendela in the banner can be edited freely; the shell drivers in `slurm/` are left alone for now (Vendela).
- `clean_permits.do` keeps only true lifts; raw ATTOM columns stay in it, Anna's unused text flags go, and the classifier columns carry no prefix (Vendela).
- No holes in the panel from permit coverage: a place counts from the year its feed starts (Vendela); the rule itself is not written yet.
- The elevation cost is the lift permit's own job value; one new-construction flag, the text one; one name each for the elevation, its year, cost and description (Vendela).
- NFIP homes are matched to ATTOM only in cells with a construction year, and not in counties where over half the ATTOM homes lack one; unmatched homes leave the analysis file (Vendela).
- The coverage rule and any harmonization with Builty are parked (Vendela).

### Left open

- Anna's machine needs `ssc install parqit` and `uv sync`.
- `TODO.md`, "Fewer switches": two of the switches it names are gone; the regrouping of the rest is undecided.
- Scratch scripts still name files that are gone: three name `permit_elevations_zipfilled.dta` and `descriptives/scratch/builty_coverage_community.py` reads the Stata copies of the link files.
- `descriptives/claims_by_floor_height.do` and `create_attom_elevation_wordcloud.py` read `permit_lift` and `permit_description` from `analysis.dta`, which has neither.
- Undecided: tier 1 only, or a cap on cell size; purchase year as a first match tier (needs the purchase date kept in `clean_nfip_policies.do` and ATTOM sale years); giving a cell's lift to the home with a compliance payment; NFIP foundation type as a sample restriction or in the cost imputation; the St. Lucie lots and the 109 recovered addresses, unread; leaving the cost missing where a county has too few observed values.

## 2026-12-20 to 2026-12-22: Switch to FEMA's version 3 NFIP files; one pipeline that runs locally (Vendela; Claude)

### Goal

Move the pipeline from the OpenFEMA version 2 policies and claims files, which FEMA has withdrawn, to version 3, and refresh the multiple-loss file. Start adopting the doc setup of the nutrient_demand project: a session log, and a handoff file in place of the to-do file. Make everything after the Torch prepare one pipeline that runs from `master.do` on a laptop.

### Done

- Downloaded `NfipPoliciesV3.parquet` (2.5 GB, 74,778,941 records, policies through 2026-09-30), `NfipClaimsV3.csv` (1.1 GB, 2,731,064 records) and `NfipMultipleLossProperties.csv` (241,056 records, as of 2026-12-09). Record counts equal FEMA's catalogue.
- `prepare/extract_nfip_policies.py` reads the parquet file and writes the true/false indicators as 1/0, so the per-state CSVs look as before.
- `clean/clean_nfip_policies.do`: `censusgeoid` renamed to `censusblockgroupfips` in the main rename; Risk Rating 2.0 is `ratemethod == "RE"`; county and tract are the leading 5 and 11 digits of the block group; records whose block-group code is not 12 digits are dropped (59 in the three states).
- `clean/clean_nfip_claims.do`: reads `NfipClaimsV3.csv`; `censusgeoid` renamed in the main rename.
- `clean/clean_nfip_multiple_loss.do`: no change needed (same 27 fields).
- `build/nfip_attom.py` (Anna's): a permit-link file written before the lift flag and the permit text existed is accepted, with those three columns missing. The matcher only carries them through.
- `pyarrow` installed into the Python that `master.do` uses on Vendela's Mac (`/usr/local/bin/python3`); `build_nfip_policy_years.py` and the matcher need it.
- Matching scripts (Anna's) take the data root and the state and work out their own paths: `build/attom_geocode.py`, `attom_nfhl.py`, `attom_permits.py`, `nfip_attom.py`. Spill files go under the system temp folder. The shell driver in `slurm/` passes every path itself and is unchanged.
- `build/parquet_dta.py`: `--exclude` leaves columns out. With the permit text the Stata link files are 12.5 GB for the three states, without it 5 GB.
- `prepare/geocode_addresses.py`: a line that fails under pandas 3 fixed; `requests` imported only inside the Census call, so the scripts that read the address store do not need it.
- Anna's Python scripts trimmed (12-22, after the rerun): options that neither `master.do` nor the shell drivers pass are removed with the code behind them, their values kept as constants at the top of each script. `build/parquet_dta.py` (`--columns`, `--where`, `--limit`, `--writer`, `--chunk-rows`), `build/attom_permits.py` (`--max-temp`, `--exact-only`, `--jw-threshold`, `--jw-margin`; also the branch for raw ATTOM column names and the guards for permit columns that `clean_permits.do` always writes), `build/nfip_attom.py` (`--use-codes`, `--add-tier-15`; the last tier is in the tier list; the allowance for a permit-link file without the lift flag and permit text is gone again), `build/attom_value.py` (ten options), `clean/geocode_permits.py` (`--input`, `--output`, `--store-data`), `clean/clean_permit_coverage.py` (`--raw`, `--floor`), `build/build_nfip_policy_years.py` (`--out`). `slurm/run_property_matching.sh` no longer passes the two removed `nfip_attom.py` options and is otherwise unchanged.
- `build/attom_value.py` reads the matched ATTOM ids from the link parquet, not its Stata copy, so it no longer has to run after `parquet_dta`.
- `clean/geocode_permits.py` reads only the permits' own rows from the address stores (duckdb), not every ATTOM address: 64 seconds to 2, 14 GB of memory to 1.2. `load_stores()` in `prepare/geocode_addresses.py`, which nothing else called, is deleted.
- Pinned Python environment: `pyproject.toml`, `uv.lock`, `.python-version` at the repo root; `uv sync` builds `.venv` (ignored by git). `geopandas` and `pyogrio` also installed into `/usr/local/bin/python3`.
- `build/complete.do` (Vendela): the three labels for variables that do not exist at that point, `hma_spend` in the format list, `stop` and the SFHA message removed, so it runs through and writes the extract. SFHA is the NFIP rated zone with no fallback to ATTOM's map zone (9 home-years).
- `TODO.md` started: Vendela's own to-do entries, with the rule at its top; listed in `CLAUDE.md` and `CONVENTIONS.md`.
- Docs: this log started. `code/TODO.md` is replaced by `HANDOFF.md` at the repo root (current state and open tasks only, rewritten in place); its dated sections were moved into this log unchanged, as the three entries below. `CLAUDE.md`, `CONVENTIONS.md` and `ANNA_GIT_WORKFLOW.md` moved from `code/` to the repo root (Vendela). The standing rule that everything runs from `master.do` moved from the to-do file into `CONVENTIONS.md` section 7.

### Checks and results

Version 3 against version 2, FL LA TX, record by record (scratch, duckdb):

- No field the scripts use changed its definition. Policy counts are identical for every year through 2020, a few dozen higher per year after, and 2026 goes from 619k to 1.57M. Premium, coverage, zone, the certificate fields, floors and the cancellation and termination dates differ on a fraction of a percent of records.
- Claims: building coverage differs on 508k of 1.33M claims. In version 3 it equals the policy file's coverage in the loss year for 94.8% of claims (77.6% in version 2), and payments above coverage fall from 4,919 to 1,170. Occupancy type is recoded on 188k older claims (11 back to 1; the scripts keep both). The construction date changed on 1.4% of claims.
- Claims whose home (block group, construction date, start date) is in the policy file: 99.2% in version 3, 98.4% in version 2, 95.3% for version 2 claims against version 3 policies. The versions cannot be mixed.
- `censusGeoid` is filled as often as the old block-group field in every loss year, 2005 included (224,902 of 226,259). The 75% seen in the API sample of 12-12 was the sample.
- `originalNBDate` is one year later in version 3 for about 45,000 homes (2010 to 2011), almost all of which renewed between the two downloads; in version 3 it equals their first policy in the file. About 47,000 more homes of the same kind have not renewed yet and still carry the earlier date. With the later date 25,102 more restarted policies chain to a record that ended that day (floors equal 96.3%, replacement cost within 2% for 96.5%). Chain links in the three states: 794,989 in version 2, 816,666 in version 3. Cause of the year-early date not found.
- Test of the edited scripts in scratch, Louisiana: 6,967,960 home-years and 1,087,605 homes (version 2: 6,813,926 and 1,085,174), one row per home-year, county filled on every row. Claims and multiple-loss scripts ran through.

- Rerun on the real data, FL LA TX (all uniqueness checks passed). `clean_nfip_policies` (30 minutes): homes 3,299,156 / 1,087,605 / 1,981,548 (version 2: 3,274,651 / 1,085,174 / 1,971,464); home-years 18,068,113 / 6,967,960 / 10,334,010. Claims panel, three states: 723,013 home-years with a claim (718,602). Multiple loss: 91,916 homes (90,846). `prep_nfip_policies` and `merge_nfip_hma`: panel 35,370,083 home-years (34,583,864), 6,368,309 homes (6,331,289); 293,832 home-years with a claim (286,722), $27.84 bn paid (27.23); repetitive loss on 1.67% of home-years (1.62%).
- Homes flagged as sharing an id with another structure (a year's payout above coverage) rise from 5,308 to 6,673. The flag compares a year's summed payments with the claim record's coverage, and version 3's coverage on old claims is the coverage at the time of the loss, which is lower than the later value version 2 carried.
- `build_nfip_policy_years.py`: 6,368,309 homes, coverage known for 98.8%.
- Matching step 4 run on Vendela's Mac (`run_property_matching.sh --from 4`, 16 GB, 8 threads): LA 14 s, TX 160 s, FL 126 s. Against October's link files (ids from before the chaining), FL / LA / TX: homes 3,299,156 / 1,087,605 / 1,981,548 (3,704,977 / 1,244,072 / 2,161,458); assigned an ATTOM property 91.2% / 71.6% / 94.1% (86.0 / 65.5 / 91.8); permit homes 3,281 / 4,364 / 1,541 (3,294 / 4,366 / 1,540), of them at tier 1 2,870 / 1,893 / 1,263 (2,873 / 1,908 / 1,260); median NFIP homes per tier 1 cell 13 / 7 / 16 (15 / 9 / 19). No ATTOM property assigned twice, no home twice.
- Permit chain rerun in scratch (`clean_permits`, `keep_gained`, `geocode_permits`; 17 minutes for the screen): 13,196 of October's 13,198 FL LA TX addresses reproduced, plus the 240 hand-read lifts (FL 17, LA 203, TX 20) and the lift flag (lift = 1 on 1,162 of 5,692 retrofit addresses in FL, 4,249 of 5,514 in LA, 1,336 of 2,002 in TX). ZIP and block group fill identical to October on all but one address.
- Permit link and assignment on the rerun permits, scratch, FL / LA / TX: ATTOM properties with a permit 4,676 / 5,261 / 1,935 (October 4,662 / 5,071 / 1,915); NFIP homes carrying a permit 3,300 / 4,525 / 1,560 (3,281 / 4,364 / 1,541 on October's link); homes whose assigned ATTOM property changes 844 / 16,108 / 1,180.
- Flood-map overlay run on Vendela's Mac (FL about 20 minutes, LA 4.5, TX about 15): identical to the Torch files row for row in FL and LA; in TX 11 of 15,117,302 properties get a different zone X subtype, and the assignment file is unchanged.
- The proposed `master.do` (the three matching switches calling the scripts directly, Python from `.venv`), run end to end against a scratch data root from the permit screen to the Stata link files (64 minutes): eight of the nine permit-link and assignment files byte-identical to the shell-driver route, the ninth (Texas permit link) differing only in those 11 subtypes; the Stata permit files identical as data.
- `complete.do` on the version 3 panel with the scratch link files (3.5 minutes): 16,380,277 home-years, 2,925,664 homes, 34 variables, unique on `property_id policy_year`; 5,627 homes with a permit (FL 1,987, LA 2,604, TX 1,036), cost on 3,491. Property value missing on 18% of home-years, read from October's `attom_value.dta`.
- Claims, FL LA TX: `buildingDamageAmount` is above zero on 1,003,336 of 1,330,575 claims and on 99.4% of those with a building payment. `drop if claim_cb <= 0` removes 323,307 claims; 47,552 of them record damage, 31,563 denied as below the deductible (in `TODO.md`).
- `master.do` changed on 12-22 (the diff above the test), then the rest of the rerun on the real data, each step compared with its scratch run: `clean_permits` (11 minutes), `keep_gained`, `geocode_permits`, `attom_permits`, `nfip_attom`, `parquet_dta`, `attom_value`, `attom_value_dta` (12 minutes), `complete` (2.5 minutes). The permit, link and value files are identical to the scratch files (byte for byte for the parquet files, as data for the Stata files), and `analysis.dta` is identical to the scratch run (`cf _all`). `analysis.dta`: 16,380,277 home-years, 2,925,664 homes, unique on `property_id policy_year`; 5,627 homes with a permit; property value missing on 18% of home-years (FL 14%, LA 38%, TX 10%), about the same with October's value file (2,994,177 against 2,960,666 home-years), so it follows the unassigned homes, not stale values.
- The trimmed Python scripts, run end to end against a scratch data root with the Dropbox inputs (`geocode_permits`, `build_nfip_policy_years`, `attom_permits`, `nfip_attom`, `attom_value`, `parquet_dta`, the value file's Stata copy, `clean_permit_coverage`; 23 minutes, 12 of them the value file's Stata copy): the 13 parquet files are byte-identical to the files in Dropbox, and the ZIP-filled permit file, the three Stata link files and `attom_value.dta` are identical as data. The coverage files equal those of the untrimmed script on the same inputs, apart from two Louisiana cities (Basile, Florien) whose most common county is a tie and comes out differently from run to run, in the city file only. The coverage files in Dropbox are October's and hold every state; their FL LA TX rows equal today's for county and ZIP, up to rounding in the sixteenth decimal of one share in two county-years.
- Parquet in Stata: Stata 18 has no parquet reader of its own (`import parquet` is StataNow / Stata 19). The SSC package `parqit` reads and writes parquet on Vendela's Mac, tested from a scratch ado folder and not installed: `analysis.dta` written to parquet and read back is identical (`cf _all`), with variable labels, formats and sort order; 0.28 GB against 2.8 GB; loading takes 1.5 s against 1.1 s, saving 15 s. The three value parquets load as one in 1.5 s. The SSC package `pq` has no Apple Silicon build.

### Data files changed (Dropbox)

- 12-22: `clean/permit_elevations.dta` and `permit_elevations_zipfilled.dta` (now FL LA TX only), `clean/permit_states/permit_elevations_{fl,la,tx}.dta`, the six files in `build/nfip_attom_pipeline_v2/attom_permits/`, the three link parquets again, `build/nfip_attom_property/{fl,la,tx}_nfip_attom_property.dta`, `build/attom_value/` (three parquets and `attom_value.dta`), `analysis/analysis.dta`, `analysis/extracts/500M_subsample.dta`. The versions they replaced are in `~/climate_investments_backups/`.
- `clean/nfip_policy_years.parquet` and `build/nfip_attom_pipeline_v2/nfip_attom_property/{fl,la,tx}_nfip_attom_property.parquet`: rebuilt on version 3. October's link parquets are in `~/climate_investments_backups/nfip_attom_link_2026-10-22/`.
- `clean/nfip_policies_raw/{fl,la,tx}.csv`, `clean/nfip_policies_state/{fl,la,tx}.dta`, `clean/nfip_claims_panel.dta`, `clean/nfip_claims_property.dta`, `clean/nfip_multiple_loss.dta`, `clean/nfip_policies_panel.dta`, `clean/nfip_policies_property.dta`, `build/nfip_hma_panel.dta`: rebuilt on version 3.
- `raw/`: `NfipPoliciesV3.parquet`, `NfipClaimsV3.csv` and the refreshed `NfipMultipleLossProperties.csv` added. Moved to `raw/archive/`: `FimaNfipPoliciesV2.csv`, `FimaNfipClaimsV2.csv`, `NfipMultipleLossProperties_2026-06-12.csv`.

### Decisions

- Keep `censusblockgroupfips` as our name for the block group (Vendela); the rename from `censusgeoid` sits in each script's main rename.
- Where the versions differ, take version 3 (Vendela), after the checks above.
- The old version 2 files are archived, not kept in `raw/` (Vendela).
- Session log with the newest session at the top; the to-do file becomes a handoff that keeps only what is current (Vendela).
- The matching is to run locally, from `master.do`, as one pipeline; the prepare steps can stay on Torch. Anna's scripts can be changed freely; Vendela's do-files only after discussion (Vendela).
- SFHA in `complete.do` is the NFIP rated zone, with no fallback to ATTOM's map zone (Vendela).
- A rerun whose steps were tested in scratch goes from step to step without a go-ahead each time, as long as each result checks out (Vendela, 12-22).

### Left open

- Home ids hold only within one download: FEMA rewrites `originalNBDate` on old records, and on about 3% of records it is later than the policy's own effective date.
- `descriptives/scratch/nfip_policies_coverage.py` still points at `raw/FimaNfipPoliciesV2.csv`.
- `analysis.dta` has Vendela's `complete.do` variables only; `es_elevation.do` and `claims_by_floor_height.do` read `permit_lift` and `permit_dead`, which it does not carry.
- `README.md` is out of date; `clean_permit_coverage`, `permit_homes` and `impute_elev_cost` were not run on Vendela's Mac.
- In `TODO.md`: adjuster-recorded damage with the below-deductible claims, fewer switches in `master.do`, a review of the Torch prepare code on a trial subset.

## 2026-12-08 to 2026-12-14: the link, chaining and the to-do list before the version 3 switch (Vendela; Claude)

Moved here unchanged from `code/TODO.md` on 2026-12-20, when that file became `HANDOFF.md`. The boxes are as they stood then; whatever is still open is in `HANDOFF.md`. Dates are inside the items (12-09, 12-10, 12-12, 12-14).

This is the live list. Section 0 below is the change log through 10-16; its open boxes are log
entries, not tasks. On 12-09 the entries about things that no longer exist were deleted: the Builty
permit data (ATTOM permits replaced it on 10-02), the multi-source elevation variable and by-source
event study (removed 10-02), scripts since archived, changes that were reverted, and the September
deck draft. They are in git: `git show 3a7fdb1:code/TODO.md`. The numbers here come from scratch
checks on 12-08 and 12-09 against the Dec 4 `analysis.dta`, and on 12-10 against the Dec 9
`analysis.dta`, with the link files in `build/nfip_attom_property/` (10-22). All of them predate
the chaining of records into homes, so they are on the old ids. The scratch scripts are not in
the repo. Those behind the 12-10 entries are kept in Dropbox,
`output/claude_scratch/code_2026-12-10/` (matched event study and floor-height gradient at the
top level, the key tests in `keys/`). Their intermediate files were temporary and are gone, so
each needs its inputs rebuilt before it runs again.

### Where the build stands (12-14) — read this first

The NFIP side was rebuilt on 12-10 with records chained into homes; everything from the match on
is still on the old ids. Do not run `complete` until the steps below are done in order.

- [ ] Next session starts here (12-14): switch to FEMA's version 3 files before going on with
      the rerun. FEMA has replaced the NFIP policies and claims files we use (entry "NFIP
      policies: FEMA has replaced the file we use" below), and Vendela plans to archive the
      version 2 files and rerun on the new ones. Version 3 changes every `property_id`, so
      matching on Torch first and switching afterwards would mean matching twice. Order:
      1. Download `NfipPoliciesV3`, `NfipClaimsV3` and the refreshed multiple-loss file into
         `raw/`; move the version 2 files to `raw/archive/` (FEMA has removed them, so they
         cannot be downloaded again).
      2. Compare version 3 with version 2 on the shared fields, including how often
         `censusGeoid` is filled in the 2005 claims.
      3. Make the five script changes listed in that entry.
      4. Rerun from `extract_nfip_policies`, one step at a time, then the steps below.
      Nothing is downloaded, moved or changed yet. The four files rebuilt on 12-10 get rebuilt
      again.
- [ ] Finish the rerun. Done on 12-10, in Dropbox: `clean/nfip_policies_state/{fl,la,tx}.dta`,
      `clean/nfip_policies_panel.dta` (34,583,864 home-years), `clean/nfip_policies_property.dta`
      (6,331,289 homes; was 7,110,507 ids) and `build/nfip_hma_panel.dta`. Still to do:
      1. `nfip_policy_years` switch (`build_nfip_policy_years.py`): `clean/nfip_policy_years.parquet`
         is from 11-09 and is read by the matcher next to the property snapshot.
      2. Matching steps 3-4 on Torch, then `parquet_dta`. The link files in
         `build/nfip_attom_property/` (10-22) are keyed on the old `property_id_state`. An id that
         was the first record of its home keeps its number; a later record's id no longer exists,
         so its link is lost in `complete` (about one record in ten is a later record).
      3. `attom_value` and `attom_value_dta` (values hang on the assigned ATTOM id).
      4. `complete`. The `analysis.dta` on disk (12-09) predates the chaining.
- [ ] `build/complete.do` does not run as written (read 12-10, not run). It labels `elev_funded`,
      which nothing creates (line 111); labels `permit_covered_strict` and `nfip_flip` after
      dropping them (lines 115-116; the drop list's `permit_covered_str` abbreviates the first);
      formats `hma_spend` after `drop hma*` (line 120); has a `stop` before the extract; and
      prints a stale `r(N)` in the SFHA message (line 90).
- [ ] Two versions of `complete`. `build/complete.do` is Vendela's (the `elev_*` names, `bfe`);
      `build/complete_anna.do` is Anna's 12-09 version unchanged (lift-rule drop, permit-coverage
      drop, `permit_dead`, classifier flags), kept at the 12-10 merge and not run by `master.do`.
      `es_elevation.do` and `claims_by_floor_height.do` read `permit_lift` and `permit_dead`,
      which only Anna's version carries (and `permit_lift` only once the link files are rebuilt:
      the 10-22 files do not have it). Decide which of her sample rules go into `complete.do`,
      then delete `complete_anna.do`. Anna: your `complete.do` on GitHub was replaced by
      Vendela's on 12-14; yours is `complete_anna.do`.
- [ ] The state files in Dropbox were built with a ceiling of 9,000 ft on `bfe` and
      `lowest_floor_elevation`; `clean_nfip_policies.do` now says 8,750. A handful of Texas rows
      differ (the largest floor elevation in the panel is exactly 9,000). Picked up at the next
      rerun of `clean_nfip_policies`; not worth a rerun on its own.
- Backups of the six pre-chaining files (state files, panel, property snapshot, `nfip_hma_panel`;
  11 GB) are on Vendela's Mac in `~/climate_investments_backups/nfip_pre_chaining_2026-12-10/`,
  outside Dropbox and iCloud. Delete once the rerun is through `complete`.

### The NFIP-to-ATTOM link (build, Vendela)

Why this comes first: a permit house is paired with one NFIP record in its cell by rank
(`assignment_method = deterministic_hash_rank` for 98% of the 3,744 lift homes; 66 sit in true
one-record, one-house cells). Checked against sale dates, the flagged record is the lifted house
about 66% of the time in FL, 31% in TX and 12% in LA.

- [ ] Keys to consider adding inside the three-key cell when the link is rebuilt (12-10 summary;
      test numbers are in the entries below). In order of what they buy:
      1. Policy start against a sale: NFIP `originalNBDate` within a week of ATTOM `SALEDATE` or
         `LASTOWNERSHIPTRANSFERDATE` (28 times likelier on the right house than a wrong one).
         Grade the window: 8 to 15 days is still 10 times, 16 to 30 days 4 times.
      2. Property purchase date against a sale: NFIP `propertyPurchaseDate` within a week
         (ignore 1 January values, which are defaults).
      3. Cancellation against a sale: NFIP `cancellationDateOfFloodPolicy` within 3 days (43
         times; 2% of homes). A record that matches one sale at its start and another at its
         cancellation is the strongest case.
      4. Replacement cost against value: NFIP `buildingReplacementCost` against ATTOM
         `TAXMARKETVALUEIMPROVEMENTS`, compared as ranks within the cell (about 5 points; on
         75% of records).
      5. Floors: NFIP `numberOfFloorsInInsuredBuilding` against ATTOM `STORIESCOUNT` (about 3
         points).
      6. Ground elevation: NFIP `lowestAdjacentGrade` against USGS terrain at a rooftop
         address point (1 to 3 points; 3 to 6 for the third of records that carry it). Needs
         rooftop coordinates, so the most work for the least gain.
      Together these put 25% to 35% of records on the right house in cells of 10 to 22 homes,
      against 5% to 12% by chance; that is an upper bound because the test cells ignore
      construction year. Tested and not worth adding: ZIP, base flood elevation, coverage,
      primary residence against owner-occupied or mailing ZIP, basement or elevated flag
      against foundation, living area. Not yet tried: the FIRM map panel number.
      Read on 12-10: the keys help but do not rescue the link in cells the size of the real
      lift cells, most of the gain is from the date keys, and every test is Texas only. The
      key search stops here; the analysis uses a confident subset instead (Analysis section).
      Terrain for the ground-elevation key came from the USGS 3DEP `getSamples` service in
      batches of 60 points (`keys/get.sh` in the scratch folder above; the single-point
      service is too slow).
- [x] Chain records into homes (done 12-10 in `clean_nfip_policies.do`, block "Chain records into
      homes"). `property_id` was block group x construction date x new-business date, so a home
      whose policy restarts got a new id. Rule: a record that starts on the exact day another
      record in its block group x construction date ends (cancellation date, else termination
      date) is the same home and takes the first record's id, unless two records end that day or
      the number of floors differs. No window: among pairs in a cell there are about 19k for each
      day of gap and 808k at day zero, and pairs 1 to 45 days apart look like chance (floors
      equal 72%, replacement cost within 2% for 12-14%, against 97.6% and 76.6% at day zero), so
      the 45-day window proposed on 12-09 is not used. The link is one-to-one for 99.7% of
      records with an exact construction date and 98.1% with a default one (1 Jan or 1 Jul).
      Records -> homes: FL 3,701,185 -> 3,274,651 (-11.5%), LA 1,243,223 -> 1,085,174 (-12.7%),
      TX 2,160,004 -> 1,971,464 (-8.7%); the 12-09 guess of a quarter of Texas ids was too high.
      75% of the earlier records expired (not cancelled), and a purchase date falls near the
      restart for 17%, so these are mostly restarts, not sales. 437k of the 797k links fall in
      2010-2011 (cause not found). A quarter of links change flood zone; 131k go from high to
      low risk, 83% of them in 20 county-years (Broward 2013-16, Orleans 2015-16, Jefferson
      2017-18, Palm Beach 2016-17), which look like map revisions.
      Effect on the match cell (block group x zone x construction year, the cell of a typical
      home): median FL 19 -> 17, LA 11 -> 9, TX 18 -> 16; cells holding a tier-1 retrofit-permit
      home 11 -> 10, 16 -> 12, 18 -> 16. Not retested: the 12-09 finding that the candidates
      insured in the permit year (median 10 in Texas) do not fall, because records in force in
      the same year are already different homes.
      What it changed downstream: where a home has two records with a policy in the handover
      year (0.2-0.7% of home-years) the newer record's row is kept; `merge_nfip_hma.do` gives
      every year of a home the repetitive-loss flags of any of its records (8,086 of 64,115
      flagged homes had the flag on only some records).
      Left open:
      1. Claims filed in a handover year under the record whose row was dropped do not merge:
         442 claim-years, about $0.04 bn of $27.27 bn. The claims and multiple-loss merges
         still key on the record (block group, construction date, start date).
      2. Records of one home that overlap in time are not chained (e.g. two records starting
         9 Oct 2009 and 9 Oct 2013 in one cell), and 0.4-0.5% of records have a look-alike under
         a different construction date.
      3. The first-policy-year snapshot gives a chained home the zone of its first record. The
         sale-date tier below needs every record's start date: a home now has several, still on
         the panel rows as `originalnbdate`.
- [x] Elevation-certificate fields cleaned in `clean_nfip_policies.do` (12-10; `bfe` is new and
      flows to the panel). Rules, in order: `bfe` and `lowest_floor_elevation` outside -100 to
      8,750 ft, above 350 ft in Florida or above 550 ft in Louisiana are missing (9990 and the
      990-999 family are codes; 338k rows carry 9990); the floor is set to missing where it is
      more than 1 ft off `elevation_difference + bfe` (3.7% FL, 3.5% LA, 7.3% TX of rows with all
      three; the difference is the rated field, so it is the one trusted); a missing difference
      is filled from floor minus BFE, rounded to the foot; differences beyond +/-30 ft are
      missing; then each field is filled forward within the home from its last earlier value
      (never backward, so a certificate filed after a lift does not reach the years before it).
      Not handled: BFE and floor values of exactly 0 (real in Louisiana, mostly blanks in
      Florida and Texas), and Texas BFEs that are depths, not elevations. No flag variables were
      added, by choice.
- [ ] Sale-date tier. Before the rank pairing, pair a house with the record in its cell whose
      start date (or `propertyPurchaseDate`, where filled) falls within about a week of a recorded
      sale of that house. Size of the gain, Texas: a record in the cell starts within a week of a
      sale for 238 of 779 lift houses with a sale date, against 82-97 when the sale dates are
      shifted by 200 or 400 days, so roughly 150 houses get a real hit and a hit is right about
      60% of the time. The currently flagged record is among the hits for only 20. Do this after
      the chaining: restarts create start dates that are not purchases.
- [ ] The link file should carry the candidates, not one pick: for each permit house, the cell's
      records in force in the permit year and how many there are. The analysis can then use the
      probability (lifted houses over insured homes in the cell) instead of a flag that is
      usually on the wrong record.
- [ ] Drop local geographies whose assessor consistently reports no construction year, as in
      much of Louisiana (Vendela, 12-10; to do later, not urgent).
      Homes matched without one (tier 15, block group x zone) are still in the Dec 4
      `analysis.dta`: 1,113 lift homes, median cell 423 records. The cause is ATTOM, not the
      match order: 72% of Louisiana ATTOM properties never carry a construction year in any tax
      year (58% of single-family, use code 385; 2.78M properties in `la_attom_geocoded.parquet`),
      and it goes by parish: Jefferson, Ascension, Calcasieu and Livingston about 100% missing,
      Caddo 90%, East Baton Rouge 67%, Orleans 24%, St. Tammany 22%.
      Apply the rule at the census block group, the unit of the match cell, not the parish
      (Vendela, 12-10). Single-family homes with a block group (1.25M; another 135k have none):
      48% sit in block groups where 90% or more lack a year, 33% where under 10% do, and 20% in
      between (799 of 4,257 block groups). Most parishes are all one or the other, so parish
      and block group agree there; the block group matters in East Baton Rouge (block groups
      run from 16% to 94% missing), Terrebonne (19% to 94%), Lafourche (33% to 62%) and Rapides
      (4% to 48%). Cutoff: maybe 50%, to be decided (Vendela, 12-10). At 50% Louisiana
      loses 2,415 of 4,257 block groups and 56% of single-family ATTOM homes; in the block
      groups kept, 9% of homes lack a year; only 152 block groups (55k homes) sit between 40%
      and 60%, so the exact cutoff moves little. Still to settle: the cutoff, where the rule
      is applied (`nfip_attom.py` or `complete.do`), and how many homes and lift homes are left.
      Check Texas and Florida against the same rule.
- [ ] Elevation costs: decide how ATTOM house characteristics reach the data (12-10). Started:
      `build/permit_homes.py` joins building area, lot, bedrooms, baths and construction year
      onto the screened elevation-permit addresses by ATTOMID (`build/permit_homes.dta`, written
      12-10: 13,198 addresses, 11,696 matched to a property, 9,688 with area; Louisiana has area
      for only 3,238 of 5,082), and `build/impute_elev_cost.do` cleans the declared job values
      and imputes missing costs from year, location and log area (`build/elev_cost.dta`, not yet
      written; scratch run: 11,458 properties, 56% imputed, R2 0.40). Both switches are 0 and
      `complete.do` still takes `elev_cost` from the link file. Open:
      1. Is this the right route for the household data, or should every ATTOM home and every
         permit be carried to the analysis set and filtered to elevations there?
      2. The cost cutoffs ($10k, $500k) and area bounds (300-10,000 sq ft) are placeholders. Try
         a cost-per-square-foot rule, and drop or flag permits with `cl_remodel` /
         `cl_home_addition` (R2 0.47 without them in the earlier test).
      3. Another pass through the elevation screen once Anna has committed her classifier.
      4. Then merge `elev_cost.dta` into `complete.do` on the assigned ATTOMID.
- [ ] NFIP policies: FEMA has replaced the file we use (12-12). `raw/FimaNfipPoliciesV2.csv`
      (downloaded 2026-05-30) is version 2, which is no longer in the OpenFEMA catalogue; the
      current file is NFIP Redacted Policies v3 (87 fields, 74.8M records, policies through
      2026-09, CSV and parquet at fema.gov/about/reports-and-data/openfema/v3/). New fields:
      `foundationType` (slab, basement, crawlspace, three elevated types), `fullRiskPremium`,
      `buildingPurpose`, `seasonallyOccupied`, `buildingOverWaterType`, `asOfDate`; the block
      group is now `censusGeoid`. Checked on 2,000 Louisiana single-family records per year
      pulled from the API (first week of March): for Risk Rating 2.0 policies (2023, 2025, 2026)
      foundation type and full-risk premium are 100% filled, median full-risk premium about
      $1,200 against $600 paid in 2023. Before Risk Rating 2.0 foundation type is code 0
      (not in the dictionary) for 64% in 2015 and 34% in 2020, and the full-risk premium is
      filled for 36% and 66%; one home carries the same full-risk value in 2020 and 2023, so the
      early values look back-filled from the later rating, not contemporaneous (not verified
      beyond that). Still no field for elevated machinery, flood openings or first-floor
      height. Not downloaded. Do it with the next rerun of the policies chain: download v3,
      compare with v2 on the shared fields, then use foundation type in `impute_elev_cost.do`.
      Timing, from the OpenFEMA changelog: v3 of both policies and claims came out in July 2026;
      v2 was frozen as of 2026-06-01 and its endpoints were due for removal on 2026-10-15. Our
      claims file (`raw/FimaNfipClaimsV2.csv`, 2026-04-03) is also v2.
      Claims v3 (checked 12-12 on the field list and Louisiana API samples of 3,000 claims for
      2005, 2016, 2021, 2024): 84 fields against our 73, 2,731,064 records against our 2,719,735
      (ours end with losses in 2026-02, v3 in 2026-11). New: `foundationType` (code 0 for every
      sampled claim before Risk Rating 2.0, real values in 2024), `interiorWaterDepth` and
      `exteriorWaterDepth` (0% filled in 2005, 6% in 2016, 67-92% in 2021, about 80% in 2024),
      `openDate`, `mostRecentPaymentDate`, five recovery amounts (almost never filled),
      `preFirmIndicator`. To check on the full file: `censusGeoid` was filled for 75% of the 2005
      sample against 99% for the block group in our v2 file; the sample is not random, but the
      home id is built on the block group and 2005 is Katrina.
      Multiple loss: no new version. Same 27 fields, 241,056 records against our 240,263
      (2026-06-12); a refresh only.
      What the scripts need for v3 (nothing changed yet):
      1. `censusBlockGroupFips` is now `censusGeoid` in policies and claims (`property_id` in
         `clean_nfip_policies.do`, `clean_nfip_claims.do`); multiple loss keeps `censusBlockGroup`.
      2. Policies no longer carry `censusTract` or `countyCode` (kept at
         `clean_nfip_policies.do:181`, `prep_nfip_policies.do:48`): take the first 11 and 5
         digits of `censusGeoid`. Claims keep `countyCode`.
      3. `rateMethod` is `RE`, not `RatingEngine`: `risk_rating_2`
         (`clean_nfip_policies.do:59`) would be 0 for every policy without an error.
      4. File names: `NfipPoliciesV3`, `NfipClaimsV3` (`extract_nfip_policies.py`,
         `clean_nfip_claims.do:18`). `id` is an integer, `crsClassificationCode` is `crsClassCode`.
      5. `property_id` is an `egen group`, so every id changes: the link files in
         `build/nfip_attom_property/` have to be rebuilt (matching steps 3-4 on Torch) before
         `complete`. Keep the v2 files in `raw/archive/`: FEMA has removed them, so they cannot be
         downloaded again.
- [ ] Ground elevation as a match key (Texas; half of high-risk records carry the surveyed ground
      elevation). Tested 12-09 on 825 known-right pairs with rooftop address points (National
      Address Database via Overture, matched on house number, street and ZIP for 849 of 1,200
      houses; the Census-geocoded points we use were a median 56 m off). Survey against USGS
      terrain: median gap 1.1 ft, within 1 ft for 47% (street points: 2.0 ft, 31%). Picking the
      house in the block group with the closest terrain is right 52% of the time against 39% by
      chance (pairs 60 vs 50, groups of 3-4 46 vs 31, 5 or more 33 vs 18). Added to the other
      keys (floors, value, size, coverage, occupancy, foundation, sale date) on the same 586
      records, the right house is picked 58% of the time against 55% without it. Low priority:
      about three points, and only for records that carry a surveyed ground elevation. Not yet tried: the map panel number (only in the
      full 31 GB raw policy file). Tested and not worth adding: ZIP, base flood elevation, coverage,
      primary residence against owner-occupied, basement against foundation. Number of floors
      and replacement cost do add a little: see the next entry.
- [ ] What the extra keys buy on top of the cell (12-09; Texas one-to-one pairs in high-risk
      zones pooled into test cells, records paired with houses one-to-one as the matcher does).
      Share of records on the right house. Block group x zone x construction within 5 years
      (1,399 records, mostly cells of two): cell alone 48%, + sale date 58%, + ground elevation
      52%, + both 60%. Block group x zone, any construction year (5,609 records, cells of 2 to
      6): 34%, 45%, 37%, 49%; in cells of 4 to 6: 21%, 33%, 26%, 36%. A policy start within a
      week of a sale is right for 558 of 604 candidate pairs, but only 10% of homes have one.
      Real lift cells are larger (10 to 22 homes in Texas), so expect less.
      Building characteristics on the same cells (12-09): NFIP floors against ATTOM stories adds
      3 points (tight 48% -> 52%, loose 34% -> 36%); NFIP replacement cost against ATTOM
      improvement value, compared as ranks within the cell, adds 6 (48% -> 54%, 34% -> 40%);
      basement against foundation adds nothing (Texas has almost no basements). Floors,
      basement, and replacement cost against value and against living area together: 54% and
      41%. With the sale date as well: 62% and 50%; in cells of 4 to 6, 37% against 21% by
      chance. Replacement cost is on 75% of these records and stories on 76% of the houses. The
      single-family filter is already applied on both sides (`clean_nfip_policies.do:28`, the
      `--use-codes` default in `nfip_attom.py`). The ATTOM extract has no AVM field.
      By cell size (12-10; 7,814 records, cells pooled by tract x zone to reach large sizes;
      real block-group cells agree up to 10 homes). Share right in cells of 2 / 3 / 4-6 / 7-10 /
      11-15 / 16-25 homes: chance 50 / 33 / 21 / 12 / 8 / 5; + floors, replacement cost and sale
      date 67 / 52 / 39 / 28 / 20 / 18; + ground elevation as well 68 / 55 / 39 / 30 / 22 / 20
      (it adds 3 to 6 points for the third of records that carry a surveyed ground elevation);
      + every key tested 68 / 54 / 44 / 35 / 28 / 24. These cells ignore construction year (the
      known-right homes never share one), which flatters the building keys: in cells of two,
      homes built within 5 years of each other give 64% where any-year cells give 69%. Unequal
      cells (half the houses uninsured, or half the records without a candidate house) cost
      about 6 points in cells of two and 1 to 4 in larger ones.
      More date keys (12-10): a policy start 8 to 15 days from a sale is 10 times likelier on
      the right house than a wrong one (16 to 30 days: 4 times), and a cancellation within 3
      days of a sale 43 times (2% of homes). With the purchase date these take the sale-date
      row from 13% to 19% in cells of 16 to 25. On the real Texas lift cells, 293 of 779 lift
      houses with a sale have a start, purchase or cancellation within a week of it, against
      96 to 114 with the sale dates shifted 200 or 400 days: about 185 genuine hits (24%). For
      44 houses one record matches a sale at both its start and its cancellation (placebo 4 to
      8). The record currently linked is among the hits for only 34 houses.
- [ ] NFIP-side signs of a lift do not single out the lifted home (checked 12-09 on 499 lift
      cells with two or more insured candidates). An ICC payment near the permit is the only
      informative one: 3.4% of the 177 best-linked lift homes against 0.2% of neighbours, and it
      would move the flag in about 18 cells. The elevated flag turning on (3 cells) and the floor
      height rising 3 ft (2 cells) almost never happen. A paid claim in the three years before
      is no more common for the best-linked lift homes (15%) than for neighbours (19%).
- [ ] Florida's elevation certificate database is the one route found to near-exact links for
      lifted houses. Find out what it covers and how to get it.

### Analysis (Vendela)

- [ ] Decide what the December event study is evidence of. By link quality (insured homes
      sharing the cell in the permit year), the rise in claims before the permit is +$2,060 when
      the flagged home is alone, +$15,540 with 11 or more, and only the 11-or-more group shows
      lower claims afterwards. No group has claims below their level four or more years before
      the permit. That fits a neighbourhood that flooded, not the lifted home's own path.
- [ ] Fixed effects: rerun the event study with block group x zone x year in place of
      county x zone x year (`es_elevation.do:88`) and show both. It needs every never-permitted
      home in the lift block groups, not the 10% control draw. Scratch version on the 3,744 lift
      homes: claims in the three years before the permit are +$4,950 (s.e. 2,350) with county
      and +$2,110 (980) with block group; after the permit they are within $550 of zero in both.
      Slide version (TX and FL, 516 lift homes, all 165k never-permitted homes in their block
      groups), run 12-09 from a scratch copy: the year before the permit is +$6,150 (2,370)
      against +$16,690 in the deck; years 1 to 5 after are -$790 to -$2,650 against -$1,630 to
      -$6,520. Figures: `output/claude_scratch/es_elevation_*_TXFL_blockgroup.png`. The script is
      unchanged. The change: `control_share = 1` (line 9), keep `censusblockgroupfips` (line 45)
      and use it in place of `countycode` at lines 78 and 88.
- [ ] Claims by floor height among never-permitted homes as the main evidence on what a lift is
      worth: dose-response in feet, split by repetitive loss, flood zone and pre-FIRM. First pass:
      going from 3 ft below to 2 ft above base flood elevation lowers claims by $1,227 a year
      (s.e. 299); pre-FIRM homes $2,495 (709).
- [ ] Event study on confident links with matched controls (12-10, scratch; figures in
      `output/claude_scratch/es_matched_*.png`). Confident links: the lift house is the only
      ATTOM house in its three-key cell (145 homes, all its cell's records taken as one home)
      or, in Texas, a record whose start, purchase or cancellation is within a week of the
      house's sale in a cell of 40 records or fewer (100 homes). Only 48 are insured both
      before and after the permit (33 TX, 9 LA, 6 FL). Controls: never-permitted homes in the
      same block group and zone, built within 10 years, same FIRM status, with a paid claim in
      the same year as the lifted home's largest pre-permit claim (or none if it had none);
      each lifted home compared with its own controls year by year. Premium after against
      before: -$691 (SE 271) on a pre-permit mean of $1,952; the same design on all 603
      flagged lifts gives -$18 (31). Paid claims: no usable estimate. Claims fall to near zero
      for lifted homes and controls alike because the 2015-17 Houston floods did not recur,
      so the after-minus-before figure (-$17,700 a year, SE 9,800) is the lifted homes' worse
      pre-permit floods, not an effect. In the years after the permit, lifted homes claim
      $1,270 a year less than their controls (SE 670): 2 claims in 144 home-years against 45
      in 2,181. That is not distinguishable from zero. Standard errors cluster on the lifted
      home's stack (only 7 counties). No ppmlhdfe on this machine.
      Read on 12-10 (Vendela): the premium drop is real and confirms the confident links; the
      event study gives no causal estimate for claims; the flagged lifts are mostly wrong
      homes. Scratch code: `build2.do`, `setA.do`, `prep.do`, `stack.do`, `figs.do`, `post.do`
      in `output/claude_scratch/code_2026-12-10/`.
- [ ] Floor-height gradient within block group x zone x year (12-10, scratch; figure
      `output/claude_scratch/claims_by_floor_height_within_cell.png`). Never-permitted homes
      with a certificate, 8.6 million home-years, controls for construction decade x FIRM,
      coverage decile, primary residence and the NFIP elevated-building flag. Claims saved a
      year by a 5 ft lift, by starting floor height: -3 ft $1,370 (SE 285), -2 ft $1,118,
      -1 ft $758 (185), at BFE $402 (99), +1 ft $232; the raw means give $1,920 from -3 ft.
      Poisson with the same cell effect (cells with a claim only): a 5 ft lift cuts claims
      by 45% to 50% from any start between -3 and +1 ft. Floor height varies by a standard
      deviation of 2.1 ft inside a cell. The first certificate value is noisy, which flattens
      the curve; lifted homes are far riskier than the average certificate home.
      Over 30 years at 3% that is about $27k from -3 ft and $8k from BFE. Home-years with no
      claim are in as zeros; uninsured years are absent. Scratch code: `grad2.do` in
      `output/claude_scratch/code_2026-12-10/`. Open: whether to build this into
      `descriptives/claims_by_floor_height.do` as the main evidence on what a lift is worth.
- [ ] The NFIP `elevated` flag is a foundation type, not a lift: 41% of the 177 best-linked lift
      homes carry it from their first policy year, years before the permit, and their permit
      text is a whole-house lift for about 64 of the 69 with a description. Do not read it as
      "already protected", in the summary table or as a reason to rule a home out of a match.
- [ ] Everything from ATTOM reaches a home through the same link, so treat it as a cell
      attribute, not the home's own: property value, living area, bedrooms, the permit and its
      cost. Checked 12-09: 74% (FL), 59% (LA) and 77% (TX) of the variation in log house value
      is between three-key cells, so the cell mean is a fair measure of value; within a cell the
      assigned value says nothing about the home (elasticity of the home's building coverage to
      it 0.01). Living area is 44% between cells in the Texas test cells. Home-level and safe:
      premium, coverage, claims, floor height, flood zone, construction date, repetitive loss.
- [ ] Scope: stay with elevations; the permits do not support adding other flood mitigation
      (checked 12-12 on all 110 million ATTOM permits in FL, LA and TX, keyword scan plus read
      samples; scratch, not in the repo). The scan is of the raw file, not the elevation
      candidates, and looks for each measure's own words in the permit type, subtype and
      description; only demolitions and raised equipment also had to mention flood or FEMA.
      Its limit: about 20% of permits have no description and the median one is 26 to 38
      characters, so work filed under a generic permit (an air-conditioner replacement set on
      a raised stand) is not seen, and neither is work that needs no permit. Flood vents: 18,337 permits, almost all a condition
      on a shed permit (under 900 retrofits). Raising equipment with flood wording: 370. Flood
      barriers: 1,751. Floodproofing: 891. Flood or FEMA demolitions: 12,632 (about 880
      buyouts, 850 in Texas). The one candidate is seawalls, bulkheads and riprap: 155,291
      permits on about 93,000 properties, 98% in Florida (median job value about $15,000, 45%
      mention a dock; Lee, Broward, Palm Beach, Pinellas, Collier), which is waterfront
      erosion more than flooding. Wind protection is large but another hazard: 1.63 million
      Florida permits on 857,440 properties, mostly shutters and impact windows. FEMA grants
      for comparison (single-family, three states): wind retrofit 16,423, acquisition 10,310,
      elevation 9,975, floodproofing 88.
      NFIP side: Risk Rating 2.0 discounts flood openings and machinery above the first floor
      (Maurstad declaration, Louisiana v. DHS, June 2023: flood openings 30,061 policies in
      FL, 7,843 in LA, 8,407 in TX; machinery 218,559, 46,676 and 57,142), but the discount
      credits a feature the home already has, and no public field records either one, in
      version 3 as well. `obstructionType` is no substitute: it is filled only for elevated
      homes, changes in 0.13% of consecutive home-years (3,775 of 2.9 million) and as often
      in one direction as the other. Actual investments would take FEMA's rating variables
      (not public; a data agreement or FOIA; from 2021 only) or elevation certificates
      (Florida's certificate database, in the link section).
- [ ] ICC homes: `claim` already excludes the ICC payment (it is `claim_icc`), so nothing needs
      subtracting. Keep the 44 ICC homes that also have a lift permit; drop the other ICC homes
      from the controls. The scripts now drop all 1,759.
- [ ] Label the event-study end points "-5 or earlier" and "5 or later"; they are binned
      (`es_elevation.do:101-103`).
- [ ] Giulia's propensity-score match of lifted to unlifted homes waits on the link: matching on
      home characteristics needs the right home.

### Repo and files

- [x] Vendela's uncommitted work was committed on 12-10 (checkpoint `4087ac5`), Anna's 12-09
      build chain merged (`13569fe`), and the chaining session committed and pushed on 12-14.
      `permit_homes.py`, `impute_elev_cost.do` and `analysis/elevation.do` are in the repo.
- [x] `data_revision_guide.md` and `pipeline_file_manifest_2026-10-15.xlsx` (repo root, written
      10-15 on Anna's machine) moved to the root `archive/` on 12-14: both describe the 10-15
      build (7,110,507 structures, no chaining). They are in git history
      (`git show 2100ffb:data_revision_guide.md`); the archive folder is not tracked, so on
      Anna's machine the pull deletes them.
- [ ] `../README.md` is out of date (still `clean_fma`, `prep_fma`, `merge_nfip_fma`; no
      chaining, `keep_gained` or `nfip_policy_years`). Rewrite it from `CLAUDE.md`.
- [ ] Both of us: send LaTeX Workshop build files to a folder outside Dropbox, to stop the
      conflicted copies of the deck.

## 2026-09-15 to 2026-10-16: change log (Anna and Vendela; Claude)

Moved here unchanged from `code/TODO.md` on 2026-12-20, when that file became `HANDOFF.md`. The boxes are as they stood then; whatever is still open is in `HANDOFF.md`. This was its section 0; each item carries its date. The open boxes were log entries, not tasks.

- [ ] Claude change 10-12 (Anna: "align the NFHL zones to what is reported in NFIP"): the matcher's
      zone keys (`nfip_attom.py`: `zone()`, `ZONE_SQL`, `risk()`) now agree code for code on both
      sides: AHB/AOB -> AH/AO, A and A1-A30 -> AE, V and V1-V30 -> VE, B/C -> X, A99/AR high risk.
      Before, NFIP's AHB/AOB (15% of the panel), A99/AR and B/C never reached a flood tier (LA and TX
      link files: AHB/AOB 0 of 20k homes at tiers 1-10, 62-88% unmatched in LA). Python and SQL
      checked equal on every code; not rerun on data. Code table in
      `notes/flood_zone_key_2026-10-12.md`. Step 4 rerun locally the same day for LA, TX, FL
      (`--from 4 --memory 6GB`, 1-15 min per state; the 10-02 link parquets are in
      `build/nfip_attom_pipeline_v2/tmp/links_1002/`). Homes at a flood-zone tier (1,3,5,7,9):
      LA 182k -> 197k, TX 1.39M -> 1.43M, FL 2.16M -> 2.36M; unmatched LA 449k -> 429k, TX 180k ->
      178k, FL 520k -> 519k; among AHB/AOB/A99/B/C/A homes unmatched LA 128k -> 91k, TX 39k -> 35k,
      FL 258k -> 200k. Permit homes unchanged (LA 4,820; TX 1,716 -> 1,709; FL 4,838 -> 4,836).
      Caveat: the cell composition changed, so 38% (LA), 17% (TX) and 38% (FL) of homes matched in
      both runs now carry a different ATTOM id (same tier for 96%, 96%, 89%); the value is a draw from
      the same cell either way. Tail rerun locally after: `parquet_dta` -> `attom_value` (09-22 value
      parquets in `build/attom_value/values_0922/`) -> `attom_value_dta` -> `complete` ->
      `summary_table` -> `histograms` -> `elevations_by_state`. Outcome 10-12 afternoon: `parquet_dta`
      done for the three states (the link .dta files in `build/nfip_attom_property/` are the aligned
      match); `attom_value` done for LA and TX (new `la_` / `tx_attom_value.parquet`), FL failed
      twice (DuckDB out of memory at a 6 GB cap, then "failed to offload" at 10 GB with 6 GB of disk
      left; 3M matched FL properties x 27 years). The 09-22 FL value parquet is in
      `build/attom_value/values_0922/`, not in place, so `attom_value_dta` must not be run until FL is
      rebuilt. `attom_value.dta` (09-22 assignments) and `analysis.dta` (10-02 match) are therefore
      stale against the link files. Remaining, in order, once about 12 GB of disk is free (or on
      Torch): `attom_value` for FL -> `attom_value_dta` (6.7 GB) -> `complete` -> `summary_table` ->
      `histograms` -> `elevations_by_state`. Local disk went from 17 GB to 6 GB during the day
      (hydrated `analysis.dta` 2 GB, rewritten link files 4 GB, new value parquets 0.6 GB).
- [ ] Claude change 10-12 (Anna: the four Dewey endpoints for the ATTOM permit status history):
      the national pull had only the permit table, so the one `status` string per permit was a
      snapshot with no completion date. The private manifest now has a `table` column (permit /
      status) and the four status endpoints; `import_attom_permits.py` combines them into
      `raw/attom_permits/attom_permit_status_{name}.parquet`; `extract_attom_permits.py` joins the
      history onto each candidate by permit id and writes `DATE_FILED`, `DATE_APPROVED`,
      `DATE_ISSUED_STATUS`, `DATE_FINALED`, `DATE_EXPIRED`, `STATUS_LAST`, `STATUS_LAST_DATE`,
      `N_STATUS` (empty, with a note, when no status file exists; the four status tables are 10.8 GB
      in 10,160 monthly files per Dewey's file list on 10-12, so the download is cluster-only); `clean_permits.do` carries
      `year_filed`, `year_finaled`, `year_expired` (earliest across the address's permits),
      `status_last` and `completed` onto `permit_elevations.dta`. Tested end to end on a four-permit
      fixture locally; not run on real data. To do on Torch: copy up the four edited files and the
      manifest, `FROM_STEP=1 sbatch submit_attom_permits.sh` (step 1 skips the two combined permit
      tables and downloads only the status tables; steps 2-5 rerun), check the extract log's
      `with_status_history` share by state (the sample's status table had FINAL/COMPLETE on about a
      third of status rows), then matching steps 3-4 and the `complete` tail. Open: whether
      `completed` becomes a sample rule (the 10-07 snapshot table has LA at 37% still "issued"),
      and whether `year_finaled` rather than the issue year should date the elevation event.
- [ ] Claude change 10-14 (Anna: "check the link files"): the 10-12 outputs were slow to reach this
      machine. At 13:42 Dropbox showed the Oct 2 link parquets in the production folder with the
      pre-alignment keys (AHB/AOB/B/C homes at a flood-zone tier: 0 in every state), no
      `tmp/links_1002/`, no `values_0922/`, the Sep 22 value parquets, LA/TX link .dta from Oct 2 and no
      FL, and no `analysis.dta`. At 17:58 the 10-12 state was syncing in: `tmp/links_1002/` holds the
      Oct 2 parquets, the link .dta for FL LA TX are dated Oct 12, `values_0922/` and the Oct 12
      `la_attom_value.parquet` exist, `analysis.dta` (Oct 2) is back as a dataless placeholder, and the
      aligned production link parquets were still arriving; they landed at 18:1x and were verified:
      AHB/AOB/B/C homes at a flood-zone tier LA 17,695 / TX 43,837 / FL 247,314 (was 0), permit
      homes 4,820 / 1,709 / 4,836, unmatched 429k / 178k / 519k, equal to the 10-12 numbers above.
      No step-4 rerun needed. Cause: Dropbox was launched fresh on this (new, 48 GB) Mac at 13:43
      on 10-14 and the listing lagged the server for hours. Lesson: check the Dropbox process start
      time and sibling files from the same day before trusting a listing, and run the zone-tier
      count on a link parquet before using it. Still not arrived at 18:20: the 10-12
      `tx_attom_value.parquet`; FL was never rebuilt. Next: `attom_value` for all three states in one
      local run (one provenance), then `attom_value_dta` -> `complete` -> `summary_table` ->
      `histograms` -> `elevations_by_state` -> `es_elevation` -> `same_flood_claims`.
- [ ] Claude change 10-14 (Anna: "event studies: not include ICC homes", the payout and the elevation
      arrive together so those homes say nothing about the elevation's effect): `analysis/es_elevation.do`
      and `analysis/same_flood_claims.do` load `nfip_icc` and drop every home with an ICC payment,
      treated and controls alike, right after the ATTOM-matched restriction; the log prints the
      home-years dropped. Not run: `analysis.dta` is not on disk (item above). NFIP flip homes stay.
- [ ] Claude change 10-14 (Anna: "keep actually done elevations"; classification, dropped, remaining,
      original): snapshot-status rule in `descriptives/scratch/permit_status_done.py` (run by hand,
      writes `output/tables/permit_status_done.xlsx`), write-up with the full value lists in
      `notes/permit_status_done_2026-10-14.md`. Done = final / complete / finaled / CO or COC issued /
      inspections completed / passed / closed (plain closed counted as done, 881 addresses, flagged as
      the assumption); live = issued / approved / applied / filed / open / review / pending / stop work;
      dead = expired / cancelled / withdrawn / rejected / revoked / void / inactive. Elevation addresses
      FL 8,543 -> 5,364 kept (3,179 dropped: 2,494 live, 685 dead); LA 6,179 -> 2,228 (3,951: 3,470 /
      481); TX 2,421 -> 1,090 (1,331: 951 / 380); all 17,143 -> 8,682 (50.6%). Retrofits only: 15,290
      -> 7,742. The live bucket is recent (median year FL 2023, LA 2019, TX 2020; 1,688 addresses are
      2025-26 permits), so the rule mostly removes the newest cohorts. Not applied in the pipeline:
      decide whether `complete.do` carries a `permit_done` flag and the analysis scripts restrict on
      it; superseded by `completed` / `year_finaled` once the status history lands.
      Later 10-14 (Anna shared ATTOM's 15 standard status values; table in the note): FINAL /
      COMPLETE = done; EXPIRED / CANCELED / WITHDRAWN / REJECTED / REVOKED = dead; the rest incl.
      SUSPENDED (hold) and REINSTATED = live. `extract_attom_permits.py` fixed to match: SUSPENDED
      out of the `DATE_EXPIRED` kill set, and a later REINSTATED row clears the kill date (unit-tested
      on toy histories; the real status tables are still cluster-only). `clean_permits.do` label
      updated. Snapshot counts unchanged.
      Cluster run 10-14 evening (Anna, `FROM_STEP=1`): the status download went through, the combine
      died in `import_attom_permits.py` with DuckDB "column cannot be referenced before it is
      defined" on BUILDINGPERMITSTATUS, i.e. the national status files do not use that column name
      (the Duval sample did). Fix: the three status columns are detected from the monthly files'
      schema by pattern and printed in the log; output names unchanged. Unit-tested on three naming
      schemes. Resubmit with the same command; the monthly files are still in
      `raw/attom_permits/dewey/status_*/`, so step 1 resumes at the combine.
- [ ] Claude change 10-15 (Anna's decisions): (a) event date = the finaled year when the status
      history has one, else the last year the permit exists for (year of its last status row), else
      the issue year. Built in `clean_permits.do`: `year` is now that event year (address level:
      earliest finaled, else latest last-status, else earliest issue year), `year_issued` and
      `year_last` are new, the CPI deflation keys on the issue year, the log prints how many
      addresses fall in each case. It flows unchanged through attom_permits.py -> nfip_attom.py
      (permit-year ranking) -> `complete.do` (`elevation_year`, label updated). Tested: on the three
      states without a history the output equals the Oct 8 file row for row; with synthetic finaled
      and last-status dates on 600 LA permits the event year follows the rule (203 finaled, 241
      last-status). (b) SFHA = the NFIP rated zone; where that is missing, the NFHL zone of the
      matched ATTOM house: `complete.do` keeps `attom_flood_risk_key` from the links and fills
      `sfha` from it before the SFHA restriction, with a count in the log. It touches at most 148 FL
      / 55 LA / 637 TX homes (the NFIP zone is missing for every policy year of those). Answer to
      "does NFIP have the NFHL zone": no, the policy record carries only the rated zone; the NFHL
      zone sits on the ATTOM side of the link, and in the zone and risk tiers (1-10, 15) the two
      agree by construction (100% of permit homes there); in tiers 11-14 the matched house has no
      NFHL zone for most rows and disagrees where it has one. Not rerun on data: `complete` waits
      on the value build. Still open: plain "closed" as done, and the feed adjustment.
- [ ] Claude change 10-15 (Anna: "run whatever you can without the cluster; draft data section"):
      (a) local tail launched 01:49 from a scratch driver (same calls as master.do, one scratch
      folder per Stata job, stops at the first r(NNN)): `attom_value` FL LA TX done in 100 s on the
      new Mac (the 10-12 LA parquet moved to `build/attom_value/values_1012/`), then
      `attom_value_dta` -> `complete` (with the 10-15 SFHA fallback) -> `summary_table` ->
      `histograms` -> `elevations_by_state` -> `es_elevation` -> `same_flood_claims` (both with
      the ICC drop). Results to be logged here when it finishes. (b) Draft data section in
      `notes/data_section_2026-10-15.tex`, modelled on Wagner (2022) Section III and Gruber and
      Solomon (2026): one paragraph per source (NFIP, HMA, ATTOM permits with the event-date and
      done rules, ATTOM assessor), the cell match and its tiers, the sample and its three
      interpretation caveats, a summary-table skeleton in the BBK layout. Numbers tagged [10-15]
      are from today's links and permit file; [TBU] cells wait on the tail. Zotero was not running
      (connector refused), so the two papers were read from `Dropbox/Flooding/Literature/`.
      Tail results 10-15 04:09 (all steps done; `complete` 10 min, `es_elevation` 10 min on the
      new Mac): links merge on all 34.76M panel rows, value on 28.8M (83%); SFHA fallback 553
      property-years; `analysis.dta` 16.59M rows, 3,291,655 properties (+3 vs 10-02). Summary
      table: premium median $644 (pre-FIRM $888 / post $574), loss ratio 1.07, claim share 1.16%,
      property value median $236k, elevated ex ante 450,240, retrofit events 5,468 (3,524 / 1,944),
      cost median $131.9k. State table: permit events LA 2,041 / TX 1,051 / FL 2,376 (10-02: 2,036 /
      1,048 / 2,360), per 1,000 insured 3.39 / 2.03 / 1.09 unchanged. Event studies with ICC homes
      dropped (13,735 home-years): 2,720 permitted homes (was 2,740), 225,005 controls; premium
      t0..t5 -$6 to +$30 (SE 9-26), pre-trend t-5 -$151 (SE 59); claims -$4.2k to -$5.9k every
      post period against -$1.4k to -$7.8k pre; the ICC drop changes nothing visible. Same flood:
      pre +$32.6k (SE 4.6k), post +$0.7k (SE 2.4k), $31.9k avoided per flood year, flood-year share
      6.0%, NPV $23.7k vs $132.0k median cost, 0.18, payback 69 years (10-02: 0.19 / 67). The
      extract: `complete.do` failed at the 50% extract save because `analysis/extracts/` had
      vanished from Dropbox (r(603), after `analysis.dta` was saved); `cap mkdir` added before the
      save and the extract regenerated by hand (Stata log says saved; the folder was not yet listed
      by Dropbox at 04:15). The reghdfe pre-trend F-tests print "." (80 clusters < 104 parameters),
      a pre-existing limit, not new.
      Extract, later: Dropbox removes `analysis/extracts/` within seconds of its creation (a bare
      `mkdir` + `touch` vanished too), so the folder is excluded on this client, most likely by
      selective sync after the fresh link; Stata's "saved" was followed by the deletion. Fix in
      Dropbox preferences (selective sync, re-include `Data/analysis/extracts`), then rerun the
      extract (`scratchpad/tail/extract/extract.do`, or the last block of `complete.do`).
      Draft data section: [TBU] cells filled from this build (sample 3,291,655 structures, 16.6M
      property-years, matched 75%, covered 92%, observable 74%; table 1 values).
- [ ] Claude change 10-15 (cluster status job done, files in `~/Downloads`, checked): the job ran the
      10-12 cleaner (the 10-15 `clean_permits.do` was not uploaded), so `permit_elevations.dta` has
      `year_filed`, `year_finaled`, `year_expired`, `completed`, `status_last` but not `year_issued` /
      `year_last`, and `year` is still the issue year. Status history reaches 86% (FL) / 96% (LA) /
      95% (TX) of elevation addresses, all states 42,769 of 47,143; finaled 37 / 30 / 22%. Two
      signs the dates are not stage dates: 92% of finaled permits are finaled in their issue year
      (5,126 of 5,573), and 46% have filed = issued = finaled in one year; and for the snapshot
      "complete" addresses the history's last stage is APPLIED for 640, ISSUED for 973, FINAL or
      COMPLETE for 2,321 of 4,859, so completion rows are missing or carry placeholder dates that
      the extract nulls (those rows then drop out of DATE_FINALED and STATUS_LAST). Finaled years
      run to 2072. Diagnostic for the cluster login node: `build/alternates/status_history_check.py`
      (stage x date class over the status tables, completion rows for the candidates with and
      without a valid date, one-date permits). Not moved to Dropbox yet; matching not rerun.
      Diagnostic run (Anna, 10-15): 1900-01-01 is 217.6M of 777M status rows; COMPLETE rows 108.0M
      placeholder vs 96.5M dated, FINAL 27.5M vs 89.8M; the other stages are mostly dated. Among the
      candidates' completion rows 1.42M of 3.63M are undated; FL candidates with a completion row
      365,616, with a dated one 290,479; LA 18,325 / 12,851; TX 100,329 / 74,480. 31% of candidate
      permits have every row on one date (record stamps), 27% have three or more dates, so stage
      dates are real for most but not all. Batch-load dates (2015-05-20 on 376k rows etc.) pass as
      valid. Fix: `extract_attom_permits.py` adds N_FINAL_ROWS, N_KILL_ROWS, N_REINSTATED_ROWS
      (any date); `clean_permits.do` builds `completed` from N_FINAL_ROWS (any date) and keeps
      `year_finaled` as the first dated completion for the event year; tested on toy rows and on
      the LA fixture (synthetic undated completions become completed with no year). Rerun on the
      cluster from step 2 (`FROM_STEP=2`); the pending FROM_STEP=4 job is superseded.
- [ ] Claude change 10-15 (while the cluster runs): (a) `permit_done` on `analysis.dta`:
      `attom_permits.py` carries COMPLETED (max), YEAR_ISSUED (min) and the raw STATUS label onto the
      property master as permit_completed / permit_year_issued / permit_status; `nfip_attom.py` passes
      them to the link file; `complete.do` keeps them and builds `permit_done` (1 = a FINAL or COMPLETE
      status row, dated or not; missing without a permit), no restriction applied. Unit-tested on a
      toy permit table with and without the columns. Takes effect at the next matching steps 3-4.
      (b) Certificate fields (agreed 09-23): `clean_nfip_policies.do` keeps `elevation_difference` and
      `lowest_floor_elevation` (destrung); they flow through the panel to `analysis.dta`. The NFIP
      chain for FL LA TX relaunched locally (clean_nfip_policies -> prep_nfip_policies ->
      merge_nfip_hma, scratch driver); `complete` follows after the cluster's permit files land.
      (c) Data tracking: `pipeline_file_manifest_2026-10-15.xlsx` at the repo root (pipeline files
      with author / last edit / git status / output; key Dropbox data files with date and size; every
      uncommitted path since 09-23 with a suggested action) replaces the Aug 27 manifest;
      `data_revision_guide.md` rewritten around the ATTOM pipeline (paper section vs internal record,
      current counts with provenance, status labels, open decisions, corrections to the July guide).
      NFIP chain done 15:06 (clean 18 min, prep 20 s, merge 80 s): `nfip_hma_panel.dta` 34,759,741
      rows as before, with `elevation_difference` (non-missing FL 47% / LA 34% / TX 16% of
      property-years, median 1 ft) and `lowest_floor_elevation`; `nfip_policies_property.dta`
      7,110,507 rows, every id and construction year identical to the 10-12 link files, so the links
      stay valid and no matching rerun is needed for this change.
- [ ] Claude change 10-15 (Anna: "check and run the whole thing"): the cluster's permit set with
      the status history checked (FL LA TX: completed 50.9 / 38.1 / 46.6% of addresses, of which
      undated completions 1,178 / 496 / 588; event year = finaled for 3,172 / 1,861 / 541, = last
      status year for 4,183 / 4,054 / 1,747, = issue year for the rest; event - issue year is 0 for
      14,591 of 17,143 addresses) and moved to Dropbox `clean/`; full local rerun launched 15:16
      (matching steps 3-4 LA TX FL -> parquet_dta -> attom_value -> attom_value_dta -> complete ->
      summary_table -> histograms -> elevations_by_state -> es_elevation -> same_flood_claims).
      Backups: 10-12 links in `tmp/links_1012/`, Oct 2 step-3 outputs in `tmp/permits_1002/`, the
      10-15 value parquets in `build/attom_value/values_1015a/`.
      LOSS TO NOTE: the Oct 8 permit files were moved into `clean/archive/permits_allstate_2026-10-08/`
      and Dropbox on this client removed that folder within seconds (it also removed
      `analysis/extracts/` yesterday; `analysis/archive`, `build/archive`, `clean/archive` are all
      absent here although they existed on the old laptop). The Oct 8 set is superseded by the new
      file (same screen, more columns) and can be restored from Dropbox web "Deleted files" if
      wanted. Rule from now on: back up into `tmp/` subfolders, never into `archive/` or
      `extracts/`, until the client's selective-sync / ignored-folder settings are checked.
      Run done 15:41 (24 min end to end on the new Mac: matching 9 min, value 1 min, dta 6 min,
      complete 2 min, event study 4 min). Links: permit homes LA 4,814 / TX 1,707 / FL 4,838 (10-12:
      4,820 / 1,709 / 4,836), of which permit_completed 2,061 / 753 / 2,551; unmatched and the zone-tier
      counts unchanged; event year = issue year for 3,708 / 1,451 / 4,235 permit homes, and 973 LA
      permit homes have no issue year at all (blank DATE_ISSUED) but now carry an event year from the
      status history, which is why LA's analysis-sample events rise 2,041 -> 2,516 (TX 1,051 -> 1,050,
      FL 2,376 -> 2,378); per 1,000 insured LA 4.18 (was 3.39). `analysis.dta` 2.84 GB (permit_done,
      permit_status, permit_year_issued, elevation_difference, lowest_floor_elevation added), 3,291,653
      properties; permitted homes with a completed permit 31,250 property-years; SFHA fallback 557.
      Summary table: retrofit events 5,944 (3,917 / 2,027; was 5,468), cost median $132.0k, the rest
      unchanged. Event study: 2,734 permitted homes, 223,476 controls, ICC home-years dropped 13,732;
      premium t0..t5 -$29 to +$45 (SE 12-31), pre-trend t-5 -$172 (SE 78); claims -$5.7k to -$7.3k
      post vs -$3.6k to -$9.8k pre. Same flood: 5,897 permitted homes, pre +$32.4k (SE 4.5k), post
      +$1.4k (SE 2.6k), $30.9k per flood year, flood-year share 5.7%, NPV $21.8k vs $131.8k, 0.17,
      payback 75 years (morning: 0.18 / 69). The 50% extract still fails on the Dropbox folder.
- [ ] Claude change 10-15 (Anna: three classifier endpoints to append; "check that these are not
      already in the dataset"): they are not. The raw permit table has 39 columns and no classifier
      (only the cloud dates DBCREATEDATE / DBUPDATEDATE), the per-state extracts carry none, the
      manifest has permit and status rows only, and no script references one. Wired in like the status
      tables: `import_attom_permits.py` accepts manifest rows with table = classifier, detects the
      id and classifier columns from the files' schema and combines them to
      `raw/attom_permits/attom_permit_classifiers_{name}.parquet` (BUILDINGPERMITID, CLASSIFIER),
      printing the value counts; `extract_attom_permits.py` joins them onto the candidates as
      CLASSIFIERS (labels joined with "; "), N_CLASSIFIERS and CL_RESIDENTIAL / CL_COMMERCIAL /
      CL_MOBILE_HOME / CL_NEW_CONSTRUCTION (incl. BETA) / CL_HOME_ADDITION / CL_FOUNDATIONS /
      CL_DEMOLITION, NULL when the permit has no classifier row, empty when no file exists;
      `clean_permits.do` carries them onto `permit_elevations.dta` (max over the address's permits)
      without touching the screen. Unit-tested (toy classifier rows, two column-naming schemes, the
      LA fixture with synthetic columns, the three-state fixture without them: output unchanged). To
      run: add the three rows to `anna_private/attom_permits_endpoints.csv` with table = classifier,
      upload the manifest, `import_attom_permits.py`, `extract_attom_permits.py`, `clean_permits.do`,
      then `FROM_STEP=1` (step 1 skips the tables already combined), then download `clean/` again.
      Decision after that: whether CL_NEW_CONSTRUCTION replaces the new-construction regex and
      CL_RESIDENTIAL screens the sample.
      Later 10-15 (Anna downloaded the RESIDENTIAL and NEW CONSTRUCTION classifier rows from Dewey to
      the laptop, 64 files, 178M rows for 133M permits nationally, three labels; "use it"): combined
      to `raw/attom_permits/attom_permit_classifiers_dewey_res_newcon.parquet` (0.74 GB, the layout
      the pipeline expects, so step 2 picks it up wherever that file sits).
      `descriptives/scratch/permit_classifiers_attach.py` (run by hand) joined the labels onto the
      three states' screened permits by permit id, collapsed them to the address key and wrote
      `classifiers`, `n_classifiers`, `cl_residential`, `cl_new_construction` onto
      `clean/permit_elevations.dta` and `permit_elevations_zipfilled.dta` (originals in
      `build/nfip_attom_pipeline_v2/tmp/permits_1015_preclassifier/`); comparison in
      `output/tables/permit_classifiers_vs_regex.xlsx`. Coverage: 74% of elevation addresses carry a
      label (FL 64, LA 83, TX 83%); RESIDENTIAL on 12,258. Regex new construction 1,967: 1,684 also
      tagged by ATTOM, 170 tagged residential only (several are true elevations misread as new
      builds), 113 unclassified. ATTOM tags 1,925 regex retrofits as NEW CONSTRUCTION (FL 1,375 of
      7,416, LA 276, TX 274); a hand sample is new single-family dwellings with "raised sealed survey"
      stamps, new docks, carports with raised screen rooms, two genuine elevations in sixteen.
      Screen change in `clean_permits.do`: a permit tagged NEW CONSTRUCTION without strong
      raise-the-house language is new construction (adds to the regex, never removes; the log prints
      the reclassified count per state). Not yet run: the screen needs the status columns (cluster
      permits_raw) and the classifier file together, so upload the 0.74 GB parquet to
      `/scratch/adl9602/tx/data/raw/attom_permits/` plus the cleaner and run `FROM_STEP=2`; then
      matching 3-4 and the tail here. Expected: retrofit addresses fall by up to 1,925 (fewer where
      strong language protects), most of the drop in Florida.
- [ ] Claude change 10-16 (Anna's review pass): (a) every comment block the agent added on 10-14/15 in
      `clean_permits.do`, `complete.do`, `extract_attom_permits.py`, `import_attom_permits.py`,
      `attom_permits.py`, `clean_nfip_policies.do`, `es_elevation.do`, `same_flood_claims.do` and
      `submit_attom_permits.sh` cut to a one- or two-line dated marker in the file's own comment style;
      original text and comments untouched (checked against `git diff`: the lines removed from the
      tracked files are the 10-02 Builty-to-ATTOM switch and the 10-12 zone alignment, not 10-14/15).
      (b) Anna rewrote `extract_attom_permits.py` at 00:51 (shorter banner, no markers, classifier join
      commented out "as placeholder for now"); the rewrite had lost the empty-summary fallback, the
      all-permit count print and the per-state CSV write, so the script built tables and wrote nothing.
      Restored those three pieces on her version with 10-16 markers; tested locally on LA into a scratch
      root (126,297 candidates as on the cluster; CSV carries the status columns, empty without the
      status files). With the classifier join commented out, the CL_* columns never reach the screen,
      so the 10-15 new-construction rule in `clean_permits.do` is dormant (it handles the missing
      columns and changes nothing) until the lines are uncommented. The classifier screen change is
      therefore NOT applied in any build.
- [ ] Claude change 10-16 (Anna: "I don't want anything with classifier yet; will add that in later"):
      every classifier piece taken out of the pipeline. `clean_permits.do`: the NEW CONSTRUCTION
      screen rule and the cl_* collapse lines removed (Anna had already removed the column handling
      and labels); `import_attom_permits.py`: back to manifest tables permit / status only, classifier
      combine branch and prints removed; `submit_attom_permits.sh`: header line removed;
      `extract_attom_permits.py`: Anna's version with the classifier join commented out stands.
      Data: `clean/permit_elevations.dta` and `permit_elevations_zipfilled.dta` put back to the
      pre-classifier versions from `build/nfip_attom_pipeline_v2/tmp/permits_1015_preclassifier/`
      (25 and 37 variables, no cl_* columns). Kept for later, outside the pipeline: the combined
      classifier parquet `raw/attom_permits/attom_permit_classifiers_dewey_res_newcon.parquet`
      (RESIDENTIAL and NEW CONSTRUCTION labels only), the scratch script
      `descriptives/scratch/permit_classifiers_attach.py`, the comparison
      `output/tables/permit_classifiers_vs_regex.xlsx` and the 10-15 TODO entry with its numbers
      (1,925 regex retrofits tagged new construction). The three-state fixture reproduces the
      restored Dropbox file row for row after the removal.
- [ ] Claude change 10-16 (Anna: one deck with every table, one sheet each, figures pasted in):
      `Decks/Deck_Oct 14.xlsx` (written first as Deck_Oct 16.xlsx, then moved over the Oct 14 file at Anna's
      request; no Oct 16 file remains) = the three 10-14 tabs (formulas kept) + Summary table, Elevations by
      state, Same flood, Same flood NPV, Same flood raw means, Status rule (snapshot), Status
      classification, and four figure sheets (event studies, same flood, elevations by state,
      histograms; nine PNGs). All from the 10-15 15:41 build; the classifier comparison is left out.
      Built by hand with openpyxl (no script in the repo).
      Later 10-16 (Anna: Builty vs ATTOM side by side): sheet "Fig Builty vs ATTOM" added to
      `Deck_Oct 14.xlsx`, eight pairs (event studies premium / claims / any claim, same flood,
      elevations by state, the two histograms, claims vs cost). Builty side = the 09-21 slide-folder
      copies (`notes/slides_2026-09-21/figures/`) and the 09-22 permit-source event studies still in
      `output/figures/*_permit.png`; ATTOM side = the 10-15 figures. The Builty histograms and same-flood
      figure are from the 09-21 panel (harmonized elevation, Builty links of 09-19).
- [ ] Claude change 10-14 (Anna: three tables for a new deck): `Decks/Deck_Oct 14.xlsx` (new workbook,
      three tabs; the Oct 2 deck is untouched because its embedded figures do not survive an openpyxl
      round-trip, so drag the tabs across in Excel) from `descriptives/scratch/deck_permit_tables.py`
      (run by hand; needs the raw status scan parquet for the adjusted column, built from
      `raw/attom_permits/attom_permits_all.parquet` by state x county x city). (1) "Builty vs ATTOM
      SFHA": permit homes among NFIP SFHA homes matched to ATTOM, Builty 09-19 links vs ATTOM 10-12
      links: FL 1,378 -> 3,041 (0.08% -> 0.18%), LA 1,094 -> 2,822 (0.37% -> 0.84%), TX 629 -> 1,117
      (0.14% -> 0.25%); retrofit-only columns alongside. (2) "ATTOM permit trace": stage A permit
      address -> ATTOM property by tier (ATTOMID 14,840 of 17,143; exact 300; loose key 101;
      Jaro-Winkler 40; unmatched 1,796; linked 89.5%: FL 85.2 / LA 93.5 / TX 94.9%), stage B NFIP
      homes with a permit by Wagner tier (tier 1 66%, tier 15 19%, mostly LA; block-group tiers 94%).
      (3) "Permit status": total / done / live / dead at four levels (permit addresses, linked to
      ATTOM, NFIP homes with a permit, SFHA) with a "done, feed-adjusted" column that counts a live
      permit as done when its city feed (state x county x city) writes a done label on under 5% of all
      its raw permits (LA: 1,148 of 1,809 feeds, a third of raw permits; FL 0.4%, TX 4.4%). Done share
      on SFHA NFIP permit homes FL 51 -> 55%, LA 37 -> 60%, TX 36 -> 41% after adjustment. Formulas
      checked by a local evaluator (no LibreOffice on this Mac; Excel computes on open).

- Panel is three-state end to end (FL LA TX): `prep_nfip_policies` → `merge_nfip_hma` → `complete`
  rerun 09-15. The 20-state per-state clean files are untouched; widening means rerunning from
  `prep_nfip_policies`, not just `complete` (the state re-filter that used to sit in `complete.do` is gone).
- ATTOM value: `attom_value.py` (was `attom_value_wide.py`) writes one row per NFIP-matched ATTOM
  property per year 2000-2026, `build/attom_value/{st}_attom_value.parquet`, columns `value_own`
  (that tax year), `value` (carried from the nearest tax year, most recent first) and `value_year`;
  `attom_value_dta` converts all states to one `attom_value.dta`. `complete.do` merges `value` as
  `attom_value` (was `attom_value_2023`; the suffix meant 2023 dollars, not the 2023 tax year) in one
  `merge m:1` on ATTOM id x policy year. The 27-column wide file and the year loop are gone.
- Claims (09-15): `property_id` is block group x construction date x NB date, so several structures
  can share one id and their claims sum. `clean_nfip_claims.do` deflates coverage, keeps `n_records`,
  flags `claim_over_coverage` and caps the property-year payout at building + contents coverage;
  `merge_nfip_hma.do` carries the property-level `claim_collision`; `complete.do` drops those
  properties (5,449 of 7.1M). Collided ids also carry one structure's premiums and coverage for
  several; only a finer id would fix that, and the redacted file has none.
- FMA → HMA rename (09-15): `clean_hma.do`, `prep_hma.do`, `merge_nfip_hma.do` and the `hma_elevation` /
  `hma_zip` / `hma_county` files pool every HMA elevation program (HMGP 13,145 properties, FMA 4,269,
  SRL 1,097, PDM/BRIC/LPDM/RFC 336); `programarea` stays on the clean file. Panel carries
  `hma_n_properties`, `hma_spend`, `hma_year_min`, `hma_year_max`. Federal spend per elevated
  property across the 1,937 funded projects: median $130k, total spend over total properties $176k.
  The old `fma_*.dta` files are still on Dropbox; Anna's scratch scripts read the old names.
- [ ] Funding variable (09-15): `elevation_funded` only sees grant language in Builty permit text, and
      the county HMA rate `hma_p` was dropped as uninformative (constant within county, 30-year
      numerator against a 2009+ denominator). Think through one funding measure that combines the
      Builty text cue, an ICC payment (NFIP money for the elevation) and county HMA exposure, and
      say what "self-financed" means against it. Ties to the unfunded-applications item below.
- [x] LA ATTOM valuation (09-15; checked 09-20, `notes/la_valuation_2026-09-20.md`: the market field is
      ten times the assessed field in every large parish, so it is not an assessed-type figure; against
      sale prices it runs 0.85 statewide, 0.69-0.77 in Caddo, Ouachita and Calcasieu, 0.88-0.95 in the
      metro parishes. Keep `market_value_total`; blank the ratio-0.1 rows, mainly St. Helena 22091;
      note the under-valuation in the appendix): the `market_value_total` field is far below market in several
      parishes. 2022 medians: Caddo $39k, Ouachita $32k, Rapides $40k, Calcasieu $61k, each with
      17-29% of properties under $10k nominal, against $123-147k in East Baton Rouge, Jefferson,
      Orleans, St. Tammany. Louisiana assesses residential property at 10% of market, so the field
      may carry an assessed-type figure in those parishes. The $10k floor is not the fix. Check
      `assessed_value_total` x 10 against `market_value_total` by parish and decide which to use
      for LA before any LA value result is shown. Statewide LA real median is $105k vs FL $190k, TX $170k.
- [x] Claude change 09-20 (closed 09-21: appendix paragraph with sources at the end of the note; the
      continued-coverage rule screens 887 of 2,183 ICC homes on the SFHA sample, 41%, against a national
      demolition share of 30% (Kousky and Lingle 2017); no finer screen possible without an address-level
      NFIP link): ICC screen tested for issue #25 (Vendela 09-15), write-up in
      `notes/icc_2026-09-20.md` (repo root; notes stay local, not in Dropbox). 2,618 ICC properties in FL LA TX; 43% leave the panel in
      the ICC year (the continued-coverage rule drops them as possible demolitions or buyouts); among
      the 57% that stay, the NFIP elevated flag flips after the payment for 0.7%, 48% were flagged
      elevated before the flood and 51% never show as elevated. County-level HMA acquisition
      exposure (LA and TX above 80% either way) cannot sharpen the screen. Recommendation: keep ICC
      as source 2 but do not count it as a verified elevation; replace the coverage rule with a
      property-level buyout check when the GOHSEP and RI lists arrive, or via ATTOM transfers to a
      public grantee. Open: whether `elevated` in the policy file is a current-rating field carried
      across years (then NFIP flag flips are re-ratings, not elevations). Checked 09-20: the
      cleaner forces the flag monotone, so drops are invisible; 2,238 of 5.38M multi-year
      properties ever flip, 711 of them in 2010 (panel start) and almost none after 2021 (Risk
      Rating 2.0; flagged share falls 10% -> 6.5%). Check the raw indicator in the per-state clean
      files before source-1 events are used; consider dropping 2010 flips. Raw files checked
      09-20 (addendum 2 of the ICC note): the raw flag is removed twice as often as added (1 to 0:
      FL 3,176, LA 1,601, TX 893; 0 to 1: 752, 855, 621), 60% of removals in 2022-2025, and the
      two directions hit different homes. Keep the monotone cleaning; drop 2010 flips or require
      a claim before the flip.
- [x] Claude change 09-20: FEMA BCA discount rate confirmed at 7% (OMB reinstated the 1992 A-94 rate
      on 2025-04-08; 3.1% applied Nov 2023-Apr 2025); the 0.93 factor in the q6_npv block is 1/1.07,
      source cited in the script. `es_premium_elevation.do` moved to `descriptives/archive/`;
      `es_prices_mitigation.do` and the six-questions banner say what supersedes them. The Builty
      funnel tab is already in `Deck_Sep 8.xlsx` with the 09-15 loose-rung numbers; the 09-19 run
      changes them by at most 2 per state, so nothing to add.
- [ ] Claude change 09-20: unfunded applications (section 3 item below) are partly available without a
      FOIA: OpenFEMA `HmaSubapplications` v2 (FEMA GO, FY2020+ FMA and BRIC, plus HMGP) carries
      status (approved, not selected, withdrawn) and activity, and `HmaSubapplicationsProjectSiteInventories`
      v1 has the property sites. Pulled 09-20 (12,490 subapplications in FL LA TX, all programs):
      elevation subapplications that were denied, not selected, ineligible or withdrawn number
      about 250 in FL, 130 in LA and 25 in TX, against roughly 470, 450 and 90 approved, obligated
      or closed. The file reaches back to the PDM, RFC and SRL years, so pre-2020 is partly
      covered; property-level sites exist only for FEMA GO (FY2020+). Still needs the state lists
      for older property-level detail.
- [ ] Claude change 09-20 (Anna): ICC buyout screens beyond continued coverage, addendum 3 of
      `notes/icc_2026-09-20.md`. ZIP-level funded acquisitions (OpenFEMA mitigated properties, 5,551
      FL LA TX records) within 3 years of the ICC year: 37% of stayers and 37% of leavers. ATTOM
      record after the ICC year on the assigned property: improvements fall to zero for about 4% in
      both groups, nominal transfers 0-3%. Nothing separates leavers from stayers; the coverage rule
      stays, unvalidated, until a property-level buyout list arrives.
      09-21 (Anna: NPR data is local): `~/Downloads/fema npr.csv`, 5,010 FL LA TX address-level buyouts
      (FY 1992-2017), 62% matched to an ATTOM address (`build/npr_buyouts_attom.parquet`); 1,677 NFIP
      panel properties sit on those addresses but keep their policies a median 12 years past the
      buyout year, so the cell-level ATTOM-NFIP link does not deliver the bought-out house; 2 of
      2,618 ICC properties match. Addendum 4 of the ICC note. The NPR file should move from
      Downloads to `raw/` on Dropbox if it is kept.
- [x] Claude change 09-20 (Anna): HMA closed (completed) projects only, optional and outside the
      pipeline (Anna, same day: "put that as optional and not incorporate into pipeline"). The
      pipeline files are untouched: `clean_hma.do`, `prep_hma.do`, `merge_nfip_hma.do` and the panel's
      `hma_*` variables keep every funded project. `descriptives/scratch/hma_closed_projects.do`
      (run by hand) takes project status from the raw OpenFEMA projects file, writes
      `clean/hma_county_closed.dta` (county collapse as in `prep_hma.do`, closed projects only) and
      `output/tables/summary_table_hma_closed.xlsx` (closed vs all-funded county counts and spend on
      the analysis sample: mean 89 vs 177 properties, $16.3M vs $34.3M). `empirical_facts_six_questions.do`
      with the third argument `closed` reads that county file (Q4, Q5; outputs `_closed`);
      `elevations_by_state.do` has the closed column; `hma_cost_timeseries.do` draws `_closed`
      curves; all three merge status from the raw file themselves (import with `bindquote(strict)` and
      the project id recast from strL to str100 before it can be a merge key). Closed projects are 2,656 of LA's
      5,658 HMA properties, 379 of TX's 1,090, 302 of FL's 436; Q4 regression signs unchanged (value
      coefficient -0.54 vs -0.52 on dollars per repetitive-loss home). `elevations_by_state.do` also
      now reads `hma_elevation.dta` instead of the old `fma_elevation.dta`.
- [x] Adopted as the pipeline 09-22 (commit 9b86991); the "optional, not adopted" wording below is
      history. Claude change 09-21 (Anna: "does the block-group FIPS change matter?"): yes, in the ATTOM match.
      The NFIP field carries mixed Census vintages: on the LA raw file, 35% of 2009 policy records use
      codes that exist only in 2010 geography and 4% only in 2020; by 2025 it is 0% and 45%. The
      property snapshot the matcher uses (first policy year) is 2010-only for FL 25%, LA 29%, TX 35% of
      properties (30-42% of those first insured before 2021, 1-2% from 2023 on). `nfip_attom.py` keys
      the block-group tiers 1-4 and 15 on ATTOM's `censusblockgroupfips` (2020 geography) only, so those
      properties cannot hit a block-group tier and fall to ZIP, community or county tiers. Fix: build the
      key on both vintages, ATTOM `censusblockgroupfips2010` is already on the geocoded panel, and take
      the NFIP code against whichever set it belongs to; expect the tier 1-4 share to rise and some
      Builty-permit homes to move. Rerun of steps 3-4 on the cluster. Within-property splits are small:
      6.5% of multi-year units (zip x construction date x NB date) carry two codes in LA, mostly in
      different tracts and spiking in 2010-11 and 2016-17, so they look like re-geocoding or several
      houses per unit rather than the vintage change; county codes are unaffected. Related: issue #5.
      FEMA's documentation (checked 09-21) names no vintage: the v2 dictionary says only that tracts are
      "updated prior to each decennial census" and that "the NFIP relies on our geocoding service to
      assign" them; the FAQ says the fields are derived from a geocode of the address. Also: the v2
      policies and claims files are deprecated and removed on 2026-10-15; the successor NfipPolicies v3
      (refreshed 2026-09-09) carries the block group as `censusGeoid`. Before the next NFIP pull, check
      whether v3 is uniformly 2020 geography (same test against the ATTOM sets); if so the mix goes away
      at the source, but `property_id` changes for every re-geocoded home, so the panel is rebuilt.
      Claude change 09-21, later the same day (Anna): the two-vintage match is OPTIONAL and not
      adopted. The production scripts are back to their committed versions; the modified copies are
      `build/alternates/{nfip_attom,attom_geocode,geocode_attom}_vintage.py`, run by hand with outputs
      under `build/nfip_attom_pipeline_v2/alternates/vintage/`. The cluster job submitted 09-21 (steps
      1-4, FL LA TX) runs the two-vintage version (Anna: "a final alternate comparison, not pipeline
      commit"); its outputs go under `alternates/vintage/` on Dropbox, the production links stay the
      09-19 parquets, and any panel built from it is `analysis_vintage.dta` via a scratch copy of
      `complete.do`. On the cluster the job overwrites the production geocoded panel and links; the
      panel is a superset (one extra column, harmless to the production matcher), the links are
      restorable from Dropbox. What the alternate does: (a) `geocode_attom` runs a second
      Census pass with vintage `Census2010_Current` over the same cached chunks into `results_2010/`
      and writes `blockgroups_by_address_2010.parquet` (`--vintage-2010 none` skips it); the three
      states already have that file from the July/August runs, so no geocoder rerun is needed.
      (b) `build/attom_geocode.py` merges it onto the panel as `censusblockgroupfips2010`.
      (c) `build/nfip_attom.py`: every block-group tier (1-4, 11, 15) runs four passes, NFIP homes
      first insured before `--vintage-switch-year` (2021) against ATTOM's 2010 code, later homes
      against the 2020 code, then each group against the other vintage; `blockgroup_vintage_used`
      on the link file says which hit. Missing 2010 column = old behaviour. Local LA step-4 test
      done: matched 704,064 -> 794,948 of 1,244,072 (57% -> 64%); block-group tiers 1-4 126k -> 167k,
      tier 11 98k -> 147k, tier 15 276k -> 367k; ZIP tiers 5-6 64k -> 24k and tier 12 93k -> 44k.
      Vintage that hit: 2010 for 581k matched homes, 2020 for 99k, none (ZIP/community/county tiers)
      114k. Builty-flagged homes unchanged at 1,369 (Builty houses rank first in every cell), though
      1,331 of them now sit on a different NFIP id, as the cells changed; 520k homes get a different
      ATTOM house, 236k are newly matched, 145k lose theirs. Cluster rerun of steps 1-4 for FL LA TX
      done 09-21 (Anna ran the alternate on the cluster): write-up in `notes/vintage_comparison_2026-09-21.md`,
      files local only under `data/alternates/vintage/` and `output/alternates/vintage/` (not Dropbox).
      Match rate FL 85.8 -> 86.0%, LA 56.6 -> 63.9%, TX 91.6 -> 91.7%; block-group tiers 1-4 FL 1.54M -> 2.08M,
      LA 126k -> 167k, TX 716k -> 1.22M; ZIP tiers fall by the same amount. Value-vs-building-coverage
      correlation rises in every state (Spearman FL 0.12 -> 0.18, LA 0.28 -> 0.30, TX 0.28 -> 0.33).
      Builty-flagged homes FL 1,913 -> 1,907, LA 1,369, TX 941 -> 914. Alternate panel (complete.do on
      `data/alternates/vintage/root`) and descriptives in the same folders: ATTOM-matched 73.5 -> 74.8%,
      premium event study still flat, pre-trend p-values 0.12/0.09/0.01 -> 0.71/0.26/0.25, permit homes on
      the SFHA sample FL 1,327 -> 1,377, TX 612 -> 626, LA 969 -> 770. The LA fall is an artifact: the
      vintage preference pairs permit houses with older NFIP ids in the block group (median 4 vs 6 policy
      years), which more often ended before the parish had a Builty feed, so the flag is set missing as
      unobservable (ever-covered flagged ids 1,224 -> 1,001).
- [x] Adopted as the pipeline 09-22 (commit 9b86991). Claude change 09-21: permit-aware cell ranking. In `nfip_attom.py` (and the alternate) the NFIP side
      of a cell is ranked by a hash; when the ATTOM house is a permit house, rank NFIP ids alive in the
      permit year first. Removes the LA artifact above and would raise permit counts in production too.
      09-22 (Anna: "do that in my alternate pipeline"): built into `build/alternates/nfip_attom_vintage.py`
      only. In a cell with a permit house, NFIP homes insured in the permit year rank first, then homes
      built by the permit year, then the hash; new link column `nfip_alive_at_permit`. Needs
      `--policy-years`, a parquet of (state, property_id_state, policy_year_first, policy_year_last)
      built from `nfip_hma_panel.dta`, kept locally at `data/alternates/vintage/nfip_policy_years.parquet`
      (38 MB; upload to the cluster beside the properties file, `data/clean/`, and the matcher finds it
      without a flag). LA test 09-22: tier counts unchanged; permit homes insured in their permit year
      52% (production) / 29% (two-vintage) / 65% (with ranking); flagged ids ever in a covered
      parish-year 1,224 / 1,001 / 1,351; permit homes on the SFHA sample 969 / 770 / 1,063. Production unchanged.
      Cluster step-4 rerun 09-22 and local alternate panel: permit homes on the SFHA sample FL 1,358 / LA
      1,070 / TX 621 (production 1,327 / 969 / 612), retrofits 5,109 vs 4,993, event-study shape the same
      as production under Anna's revised es_elevation.do (premium -$326 vs -$357 at t+5, flood-year claims
      +$34.8k vs +$46.0k). Final section of `notes/vintage_comparison_2026-09-21.md`.
      Recommendation in `notes/vintage_comparison_2026-09-21.md`: adopt the two-vintage match together with
      this ranking, in one cluster run, before results are final.
- Don't save `master.do` or a running do-file while a batch job launched from it is running: Stata
  reads do-files incrementally and picks up a shifted byte offset (killed a run again 09-15).
- `complete.do` extract: the 10% draw to `analysis/extracts/500M_subsample.dta` is not seeded.
- [x] Claude change 09-10: state sample settled (issue #16, Vendela 09-08): `states` is FL LA TX; NJ dropped for lack of
  Builty coverage. The 09-08 six-state widening (NC NY) is reverted; NC and NY link files on disk
  are the stale Aug 17 versions and are not used.

- [ ] Claude change 09-22 (Anna: "restore it under permit definition", then "a new script that just
      does the same-flood numbers"): the same-flood comparison and cost effectiveness now live in
      `analysis/same_flood_claims.do` (master.do switch `same_flood_claims`), permit-only, writing
      `output/figures/same_flood_claims.{png,gph}` and `output/tables/same_flood_claims.xlsx` (sheets
      same_flood, npv, raw_means). `es_elevation.do` keeps sections 1-4 (pooled and by-source event
      studies) and no longer writes an xlsx. Results 09-22, identical to the 09-21 run: pre +$40.6k
      (SE 9.1k), post -$0.7k (SE 2.1k), $41.3k avoided per flood year; flood-year share 7.1%; $2.9k a
      year; NPV $36.4k at 7% over 30 years against a $146.0k median permit cost (0.25, payback 50 years).
      The deck's premium slide uses the permit panel of the by-source run; the pooled and by-source
      plots are in the appendix.

- [x] Claude change 09-22 (Anna: "see if it replicates last week's results"): scratch
      `descriptives/scratch/es_claims_spec_bridge.do` (run by hand) reproduces the 09-16 six-questions
      claims event study exactly (spec A: pooled TWFE, county x year FE, SE by home, all cohorts, 5%
      controls; t-5 -$23,390 SE 2,184 as in the q6 sheet) and walks to this week's version: B cluster
      by county (same points, SEs x4-5); C county x zone x year FE (no change, within $150); D this
      week's sample (ATTOM-matched, cohorts 2012-2022, counties with a permit, 10% controls; treated at
      t0 1,209 -> 663) halves the level to about -$11k, matching the interaction-weighted permit panel
      within $2k. So last week vs this week is clustering (bars) and the cohort/sample restriction
      (level), not the zone effects or the estimator. Outputs `output/tables/es_claims_spec_bridge.xlsx`,
      `output/figures/es_claims_spec_bridge.{png,gph}`.

## 2026-09-03 to 2026-10-09: settled path, Builty screen, analysis-facing construction, descriptives (Anna and Vendela; Claude)

Moved here unchanged from `code/TODO.md` on 2026-12-20, when that file became `HANDOFF.md`. The boxes are as they stood then; whatever is still open is in `HANDOFF.md`. These were its sections 1 to 4. History before September 2026 is in git: `git show 10dffe3:code/TODO.md`.

### 1. Canonical path — settled 2026-09-03

One route: `merge_nfip_fma.do` (was `compile.do`) → `complete.do` (absorbed `final_data.do`, now in
`build/archive/`). `compile2.do` and the cell-level alternative are gone. Match diagnostics from the
first full run: 86.5% of properties get an ATTOM property (LA 61%, FL/PA/SC ~86%, most others >99%);
31% of assignments are tier 1, 30% are tiers 11–15 (no flood zone), tier 15 alone supplies 19% of
elevated matches. The pairing is arbitrary within a cell, so the analysis is cell-grain in substance.

### 2. Builty screen — validated 2026-09-03, deferred

Read-through of killed candidates in FL/TX/LA (`clean_builty.do`; harness and the 21,606-row
killed-but-likely file were in the session scratchpad, rebuild from `clean/builty_raw/{st}.csv`):
- Recall: LA loses ~100 true elevations (Jefferson Parish "residential elevation / elevate existing
  residential structure" — "residential" not in the N noun list and the act window of 30 chars is too
  short; Lafourche "raised house" filed under a new-construction subtype). TX recall near complete.
- Precision is the bigger problem, in FL: ~2 of 12 random survivors are house elevations; the rest are
  raised slabs/foundations on new construction, utility elevations, boat lifts, elevation-certificate
  submittals.
- The extraction net in `extract_builty.py` is complete (no elevation phrasing outside it; the dropped
  WORK_TYPES/ATTRIBUTES/PROJECTS fields carry nothing). ~1,200 LA permits describe house relocations —
  a separate outcome if ever wanted.
- [x] Retrofit vs elevated-new-construction differentiator -- done 2026-09-06: the new-construction
      kill in `clean_builty.do` is now the `new_construction` flag (FL 633, LA 108, TX 66, NJ 0 new builds
      kept; retrofit counts identical to before). Caveat: FL's raised-slab-on-new-build false positives
      now sit inside `new_construction = 1`, so that bar overstates true elevated new builds until the
      tightening below. `WORK_TYPES` is *not* empty (filled for 76% of survivors) but "New" there means a
      new permit, not a new building (1,521 retrofits carry it), so it cannot define new construction.
      ATTOM year built can: on the Aug links, 78 "retrofit" permits sit on houses built within a year of
      the permit. Layer permit_year <= YEARBUILT + 1 into `builty_new_construction` in `attom_builty.py`.
- [ ] Tighten the screen: N += residential|res|bldg|sfd, act window 30 → 45, "raised house" in strong;
      precision kills for raised slab/foundation on new builds, utilities/meters/condensers, boat lifts,
      EC-only permits; also a street named "Raising Hill Dr" trips the act regex. Hand-label ~300
      survivors and ~300 killed-but-likely in FL for a precision/recall number before and after. Any
      change here forces matching steps 3-4 to rerun. Deferred until the ATTOM permit-data quote is in.

- [ ] Claude change 10-02 (Anna's to-do list: rerun the elevation descriptives with the ATTOM permit
      data, redo the pipeline with ATTOM in Builty's place, check whether Builty and ATTOM find the same
      homes, coverage over time and within the county, deck cleaning). Write-up with every number:
      `notes/attom_permits_pipeline_2026-10-02.md`. Pipeline: the permit stage is generic and reads
      ATTOM permits; old scripts archived, new ones one for one: `prepare/extract_attom_permits.py`,
      `clean/clean_permits.do`, `clean/geocode_permits.py`, `clean/clean_permit_coverage.py`,
      `build/attom_permits.py` (ATTOMID tier first, then the old address ladder); `nfip_attom.py` and
      `run_property_matching.sh` carry `permit_*` names; `master.do` switches renamed. Raw input
      `raw/attom_permits/attom_permits_all.parquet` (8 GB, moved from `~/Downloads`). Screen: the
      Citrus / Harris review stamps survived because "structure elevation certificate" and "dwelling
      elevation boundary survey" hit the strong pattern "<noun> elevation"; it now excludes a following
      certificate / survey word and a stamp kill was added (Harris 2,919 -> 879 addresses, Citrus
      2,161 -> 713). Retrofit addresses FL 7,416, LA 5,647, TX 2,227 (Builty 2,449 / 1,568 / 1,087);
      80-93% carry an ATTOMID. `complete.do`: the elevation event is the permit alone
      (`elevation_retrofit`, `elevation_year`, `elevation_cost` = job value, `elevated_attom` = 1 from
      the permit year on and missing where unobservable); `elevated` is the raw NFIP flag again;
      `nfip_flip` and `nfip_icc` stay on `analysis.dta` unused; `elevation_source` gone;
      `es_elevation.do` section 4 (by source) removed and `same_flood_claims.do` no longer sets flip /
      ICC homes aside (one-line option: drop them from the controls). Same homes? ATTOM finds 56% (FL),
      48% (LA), 77% (TX) of Builty's retrofit homes, also inside county-years where both feeds report;
      permit years agree within a year for 91-99% of the overlap
      (`build/alternates/attom_vs_builty_homes.py`, `output/tables/attom_vs_builty_homes.xlsx`).
      Coverage over time (`descriptives/scratch/permit_coverage_by_year.do`, table + figure): FL
      complete throughout, TX 0.9 of insured SFHA homes from 2009, LA 0.2 (2009) -> 0.8+ from 2013
      with a 2017-18 hole (Jefferson 65 and 21 permits those years, EBR dark 2018-19, Orleans falls
      from 35k to 5k a year from 2022); within a covered county-year the home's own ZIP has a permit for
      99 / 83 / 93% (FL / LA / TX). ATTOM documents sourcing by "local government authorities such as
      counties" and a 10% ATTOMID non-match, nothing on completeness within a jurisdiction (quotes in
      the note). Deck: `Decks/Deck_Oct 2.xlsx` is a copy of `Deck_Sep 20.xlsx` with the first
      Elevations by State, Builty Crosswalk, Alternate pipeline, Harmonized elevation and FMA
      elev.grants tabs moved behind Archive-> and two new tabs (Permit coverage, ATTOM vs Builty);
      the Sep 20 file is untouched. Open: `create_builty_elevation_wordcloud.py` still reads the Builty
      files (appendix word cloud; rerun on `permit_states` if kept); `attom_permits_sample.py` imports
      the net from `extract_attom_permits.py` now; Builty data files stay in `clean/` for comparisons.
      Local run 10-02 (matching steps 3-4 for FL LA TX on the laptop, 8 GB DuckDB cap, LA 20 minutes):
      `attom_permits.py` had to pull the loose house-number + ZIP block as one row per property (the
      full year panel of that block, 1.8M properties in TX and 4.4M in FL, swapped the machine; a
      window function over it ran DuckDB out of memory); Dropbox evicted freshly written files under
      disk pressure (16 GB free) and one `complete.do` attempt died on `attom_value.dta` "not Stata
      format"; hydrate with `cat > /dev/null` or check `ls -lO` for `dataless` before a rerun.
      Permits linked to an ATTOM property FL 7,275 of 8,543 (85%), LA 5,775 of 6,179 (93%), TX 2,297
      of 2,421 (95%), 93-97% of them on the ATTOMID; NFIP properties carrying a retrofit permit FL
      4,020, LA 4,426, TX 1,604 (Builty 09-22: 1,907 / 1,369 / 914); match rates unchanged. Analysis
      sample: permit events FL 2,360, LA 2,036, TX 1,048 (5,444; Builty 1,327 / 969 / 612), per 1,000
      insured homes 1.09 / 3.38 / 2.03, per 1,000 observable homes 1.41 / 6.22 / 2.39; `elevated_attom`
      missing for 23 / 46 / 15% of homes. Summary table: retrofit cost median $132k (was $146k; LA job
      values enter), the rest unchanged. Event study: 2,740 permitted homes, premium flat after
      (-$31 to +$6) with a pre-trend (t-5 -$146, SE 56); claims -$1.6k to -$7.7k every period. Same
      flood: +$33.9k before, +$1.1k after; NPV / cost 0.19, payback 67 years (was 0.25 / 50).
      Figures and tables in `output/`; the old by-source event-study figures are stale on disk.

- [ ] Claude change 10-07: all-states ATTOM permit run on the cluster (jobs 19198544 and 19298475, logs in
      `~/Downloads`): steps 1-5 complete, 51,496 permits / 32,421 addresses / 28,641 retrofit addresses
      across 49 states, TX 2,227 retrofit addresses = the local 10-02 screen. FL and LA are missing: the
      national Dewey endpoints (AA-NM, NV-end) do not carry them. Fix: manifest row `fl_la` points at
      the three-state endpoint with `states = "FL LA"`, and `import_attom_permits.py` applies that
      filter when combining (TX stays out, `nv_end` has it). To run: upload the manifest and the script,
      `FROM_STEP=1 sbatch submit_attom_permits.sh` (step 1 skips the two existing parquets; steps 2-5
      rerun for every state). Then download `clean/permit_elevations*.dta`, `permit_coverage_*.dta`,
      `permit_states/` to Dropbox `clean/` and rerun `elevations_by_state.do`. The `.err` logs of
      19198436 (died at step 1) and 19198544 (stopped after step 3) are not downloaded yet.
      Claude change 10-08: done. Two more fixes on the way: a truncated monthly Dewey file
      ("No magic bytes") -- `import_attom_permits.py` now checks every monthly parquet's footer and
      re-downloads the broken ones; and step 4 could not see Stata in the batch shell -- the submit
      script initialises Lmod, defaults to `stata/19.0`, and the run went through with
      `STATA=/share/apps/stata/19.0/bin/stata-mp FROM_STEP=4`. All-state result: 74,214 permits,
      47,143 addresses, 41,704 retrofit addresses, 41,035 with an ATTOMID; FL 7,416 / LA 5,647 /
      TX 2,227 retrofit addresses, identical to the local 10-02 screen. Downloaded to Dropbox
      `clean/` (`permit_elevations*.dta`, `permit_coverage_county.dta`, `permit_states/` 51 files);
      the Oct 2 three-state versions are in `clean/archive/permits_3state_2026-10-02/`;
      `permit_coverage_zip.dta` and `permit_coverage_locality.dta` are still the three-state files
      (not downloaded). `elevations_by_state.do` (ATTOM permits, NFIP flips, HMA) and the new
      `descriptives/scratch/permit_status_by_state.do` (retrofit addresses by permit status, for the
      deck table) rerun on all states.
      Claude change 10-09: `permit_coverage_zip.dta` and `permit_coverage_locality.dta` downloaded too
      (all states). New `descriptives/scratch/permit_coverage_subcounty.do` ->
      `output/tables/permit_coverage_subcounty.xlsx`: within covered county-years the share of a
      county's cities that report is FL 0.88 / LA 0.94 / TX 0.76 (permit-weighted); county-years with
      90%+ of cities reporting FL 45% / LA 74% / TX 16%; city feeds that start late or stop early carry
      under 1% of permits. Strict county coverage of SF homes: NJ 93%, FL 98%, TX 88%, LA 57% (only the
      20 states with an ATTOM property panel have the denominator). Open decisions: NJ back in the
      sample; TX strict tier at ZIP-year rather than county-year. The Dewey endpoints deliver only the
      BuildingPermit table: no BuildingPermitStatus (dated status history), Classifiers or Delete
      tables, which the ATTOM sample has; check the Dewey project for them, else request.

- [ ] Claude change 10-09 (later): all-state exhibits. `elevations_by_state.do` now also writes
      `output/figures/elevations_by_state_all.png` (51 states: ATTOM retrofit addresses, of which in an
      SFHA, HMGP, FMA; NFIP flips left out since the NFIP panel is three-state).
      `descriptives/scratch/permit_homes_sfha_rest.py` queries FEMA's live NFHL map service for every
      retrofit address (38,095 with coordinates, 0 failures, ~20 min): 14,115 in an SFHA (37%), 716
      with no map; by state in `output/tables/permit_homes_sfha_all.csv`, per address in
      `permit_homes_sfha_rest_points.csv`. Current NFHL, so FL 3,237 / LA 2,996 / TX 1,161 against the
      pipeline's 2018-map join 3,020 / 2,442 / 1,020 (the three-state figure keeps the latter).
      `descriptives/scratch/elevated_attom_all_states.do`: retrofit addresses by state and per 1,000
      ATTOM single-family homes for the 20 states with a property panel
      (`output/tables/elevated_attom_all_states.xlsx`); LA 3.7, FL 1.2, DE 0.8, NY 0.8, TX 0.3.

### 3. Analysis-facing construction

- [x] NFIP in two grains — done 2026-09-03: `prep_nfip_policies.do` writes the property × policy-year
      panel (50.4M policy-years, property-year duplicates dropped in the cleaner) and a first-policy-year
      snapshot per property for the matcher. property_id (cross-state) and property_id_state are both kept.
- [x] NFIP premiums — done in `clean_nfip_policies.do`: premiums ≤ 0 set to missing, premium /
      policy_cost / coverage_building deflated to 2023 $ at policy-year level. Still open: policy years
      running to 2027 (date parsing) — check `policy_year` range.
- [x] Re-do HMA cleaning to keep all elevation programs (HMGP, BRIC, FMA, …) with a program flag;
      restrict to FMA downstream -- done 09-08 (`clean_fma.do` keeps every program, `programarea` is
      the flag; `prep_fma.do` restricts to FMA/SRL for the ZIP and county files). 09-10: the county
      file also carries `hmgp_n_properties`, merged onto the panel for the HMA probability below.
- [ ] Claude change 09-10: LA construction year (issue #26): 59% of LA single-family ATTOM properties (783k of 1.33M)
      have no year built (TX 4.5%, FL 0.3%); NFIP properties all have one. The ladder already uses
      the year where both sides have it and falls to tier 15 (block group x zone, no year) only for
      leftovers: LA lands 276k of 704k matches and 1,081 of 1,218 Builty retrofits in tier 15.
      Proposal: move the no-year block-group x zone tier ahead of tiers 11-14 (the no-flood-zone
      tiers), so a same-block-group, same-zone match beats a county x year match where the ATTOM
      year is missing. Changes matches in every state; decide before the next full rerun.
      Claude change 09-13: `build/alternates/nfip_attom_la_noyear.py` runs the parish check and the
      reordered ladder for LA only, to a separate file, and compares it with the baseline. Test
      script, run by hand (see its docstring); not in `master.do` unless it becomes part of the
      final product. Result: the reorder does not help. Jefferson
      Parish (263k NFIP properties, 758 of 1,300 Builty retrofits) has no ATTOM year built at all,
      so nothing there can be displaced; the reorder moves 85k of 1.24M assignments and puts one more
      retrofit on the panel (1,218 -> 1,219). Leave the ladder as is. The LA problem is ATTOM's
      year coverage, not the match order; write-up in `notes/la_year_built_2026-09-13.md`.
- [ ] Claude change 09-14: Builty → ATTOM address match, two looser rungs tested in
      `build/alternates/attom_builty_fuzzy.py` (test script, run by hand; review listings in
      `tmp/fuzzy/`). Rung 7, house number + first street word + ZIP, unique in the ZIP: LA 85.4 →
      92.8%, FL 73.4 → 83.8% (Aug 17 permit file), TX 90.9 → 94.5%. Rung 8, Jaro-Winkler on the
      street string blocked on house number + ZIP: at most one point more. Two wrong-street pairs
      in 433 ("1001 ave e" → "avenue k"): when the first street word is a generic (ave, st, hwy,
      highway, county, la, fm) the key should take the next word too. Built into
      `attom_builty.py` as `--loose-tiers` (off by default), with that fix and a direction check;
      `run_property_matching.sh --loose` / `LOOSE=1 sbatch ...` write `_loose` copies of the step
      3-4 files, and `master.do`'s `matching_loose` switch carries the `_loose` suffix through
      `parquet_dta`, `attom_value_dta` and `complete.do` (writes `analysis_loose.dta`), so the
      production files are never overwritten. Cluster run 09-14, all three states: permits matched
      FL 75 → 86%, LA 85 → 92%, TX 90 → 95%; retrofit houses on the NFIP panel 3,361 → 3,679.
      Claude change 09-15: **adopted as production** (Anna). The loose rungs are the default in
      `attom_builty.py` (`--exact-only` runs the old ladder); the `--loose` / `LOOSE=1` options,
      the `matching_loose` switch and the `_loose` suffix are retired; the `_loose` link, value
      and panel files were renamed over the production names. The exact-tier link parquets still
      exist on the cluster if ever needed. Every recovered house carries `loose_key` or
      `jaro_winkler` in `builty_attom_match_tier` (diagnostics file), so exact-only results are
      one filter away.
- [ ] Keep unfunded/denied/withdrawn applications with a `funded` flag instead of dropping them,
      so self-financed elevations can be measured (Builty elevation with no grant match). Flag
      local recovery programs (e.g. NYC Build It Back, `funding_type == 5` in `clean_builty.do`)
      before calling an elevation self-financed.
- [ ] Tighten the Builty coverage threshold (currently any permit in the county-year). Options, in
      order of effort: (a) DONE 2026-09-07, floor still to choose: `clean_builty_coverage_rate.py` adds
      `attom_n_sf`, `builty_per_100`, `builty_covered_strict` (default floor 1 per 100) to
      `clean/builty_coverage_county.dta`, carried onto the panel by `complete.do` without restricting
      yet. Observed medians 2010-24: FL 17, TX 8, NJ 6, LA 4 per 100; a floor of 1 keeps 1,856 of
      2,407 county-years. (b) add the ZIP-year index
      (`clean/builty_coverage_zip.dta`) as a strict tier: county covered and the property's own ZIP
      shows permits that year (conservative, since a third of permits lack a ZIP); (c) municipal
      matching -- Builty `LOCALITY` to the NFIP rated community number via FEMA's Community Status
      Book, so coverage is flagged at the grain the feeds exist (needs name matching; locality names
      are noisy in FL and VA). `nfipratedcommunitynumber` is dropped in `merge_nfip_fma.do`; keep it
      if (c) goes ahead.
      Claude change 09-16: (c) first pass in `build/alternates/builty_coverage_jurisdiction.py`
      (test script, run by hand, Vendela 09-15). Builty LOCALITY -> NFIP community number
      within state by three rules: municipal name (X, CITY/TOWN/VILLAGE OF), county or parish
      name, else the locality's modal county's community. Permit shares matched by the
      municipal rule: FL 85%, TX 98%, LA 58% (41% of LA permits fall to the parish rule,
      Metairie-type places); unmatched < 0.1%. The NFIP community list comes from the raw
      per-state policy files (state, cid, name, county), no FEMA download. Stage 2 compares
      elevation events per 1,000 insured homes under county vs community coverage
      (`output/tables/builty_coverage_crosswalk_compare.xlsx`, events counted in observed
      policy years). County -> community coverage: FL homes 2.17M -> 2.06M, events per 1,000
      0.64 -> 0.59; LA 602k -> 309k, 2.62 -> 3.06 (Builty-only 0.95 -> 1.58); TX 517k -> 182k,
      1.57 -> 1.50 (Builty-only 0.38 -> 0.58). The stricter grain raises the permit rate by
      half in LA and TX and leaves the all-source rate near 0.1-0.3 percent, because NFIP-flag
      and ICC events are spread across every community. If adopted: keep
      `nfipratedcommunitynumber` in `merge_nfip_hma.do` and move the crosswalk into
      `clean_builty_coverage.py`; the weak rule is 3 (mailing city in unincorporated county).
- [ ] Claude change 09-23 (Vendela: "does prevalence improve if complete.do restricts to covered
      counties or localities from the first reporting year on?"): checked read-only, nothing in the
      pipeline changed; scripts in `descriptives/scratch/builty_coverage_community.py` and
      `descriptives/scratch/nfip_elevation_validation.py`.
      (a) Feeds persist: of FL LA TX counties that ever report, 71-77% have no gap year, 87-92%
      still report in 2024+, and only Taylor TX (to 2019), Sumter FL (to 2022) and Hernando FL (to
      1999) stop early. The first loose year is a trickle (strict floor comes 2-7 years later on
      median), so "from the first year on" should open at the first year with 50+ permits or the
      strict floor, not the first row.
      (b) Coverage barely moves prevalence. Three-state SFHA, Builty events per 1,000 properties
      (% of properties): none 0.55 (0.09); county from first 50+ year 0.64 (0.11); community from
      first substantive year 0.65 (0.11); ZIP 0.73 (0.13); community and ZIP and ATTOM matched 0.99
      (0.17); same and 2013+ 1.18 (0.20). All 1,802 events already sit in covered county-years, so
      rules only shrink the denominator; FL (2.1M of 2.9M covered homes, covered since the 1990s)
      stays at 0.33 per 1,000 under every rule. 46% of covered matched homes are in communities
      with zero events; Jefferson Parish 382, Tampa 187, Houston 186, Bellaire 140, EBR 89.
      (c) Crosswalk: name harmonization does not fix LA (59% by name, same as the 09-16 pass),
      because Builty LOCALITY is the mailing city and Baton Rouge, Metairie, Houma, Marrero are
      unincorporated places whose community is the parish. A name-free ZIP-weighted attribution
      (permit -> community by the NFIP policy shares of its ZIP; no-ZIP permits by their locality's
      ZIP mix) assigns 100% of LA and 96% of FL/TX permits and beats the name route where they
      disagree (Orlando, Fort Myers, Pensacola permits are mostly unincorporated county). If a
      community grain is adopted, build it this way in `clean_builty_coverage.py` and keep
      `nfipratedcommunitynumber` in `merge_nfip_hma.do`; county from first 50+ year is within 3%
      of it and needs nothing new.
      (d) Sample rule decision (analysis script, not complete.do): ATTOM matched, community (or
      county) covered from first substantive year, ZIP coverage as robustness. To raise prevalence
      the lever is the state, not the crosswalk: LA reaches 0.71% of properties (4.5 per 1,000,
      661 events); FL never exceeds 0.12%. VA link file (09-01 screen): 215 SFHA events, 1.8 per
      1,000, 97% matched, 44 counties, ZIP missing 46%; NC 63 events, 0.36 per 1,000. VA is worth
      adding, NC is not. Alternative unit: community-year elevation counts.
      (e) NFIP flag validation, raw elevation certificate fields (`elevationDifference`,
      `lowestFloorElevation`, dropped by `clean_nfip_policies.do`), within property post(1..3)
      minus pre(-3..-1): NFIP flip median 0 ft, 9% rise 3 ft or more, 62% unchanged, and the field
      goes from 72% to 36% missing at the flip, so the flip is a certificate entering the rating,
      mostly for an already-elevated house (LA the partial exception, 29% rise 3+ ft). Year- and
      state-matched premium change: flip -0.22 log, ICC -0.32, Builty -0.05; ATTOM value rises
      after none of them. Builty-permitted homes: NFIP flag flat at 22% before and after, elevation
      fields unchanged in 99%, claim rate falls from 18% in the permit year to 2-3% after, so NFIP
      does not re-rate after a retrofit rather than the permit hitting the wrong house.
      Agreed 09-23: keep `elevationdifference` and `lowestfloorelevation` in `clean_nfip_policies.do`
      (rerun from there) so the check runs in Stata, and define a certificate-validated NFIP or ICC
      elevation (flag flip or ICC payment with a rise of 3 ft or more in the same window) as a
      candidate fourth source; treat the plain flip as a rating event, not an elevation.
- [x] Deflate ATTOM property values -- done 2026-09-06 (wide file), replaced 09-15 by the long
      `attom_value.py` build described in section 0. Cleaning unchanged: zeros, values below $10,000
      nominal and above $100M set to missing, CPI base 2023. Checked 09-15: no negatives, real medians
      FL $135k (2002) to $284k (2023). Still open: what the 23% (LA) of property-years logged as exactly
      zero mean, and the LA parish-level valuation issue in section 0.

### 4. Descriptives — empirical facts (Claude change 09-15)

- [x] Claude change 09-17: `analysis/es_elevation.do` (Vendela's slide note: a defensible event study
      in the analysis folder). Switch `es_elevation` in `master.do`, off by default. Writes
      `output/figures/es_elevation_{premium,claims,any_claim,same_flood}.{gph,png}`,
      `output/tables/es_elevation.xlsx` (no log since 12-08). Design: interaction-weighted (Sun and
      Abraham) built in `reghdfe`, since `eventstudyinteract` and `coefplot` are not installed;
      cohort-specific event-time coefficients averaged with cohort shares, weights treated as fixed
      in the SE. Treated = Builty permit homes, permit years 2012-2022 (the 2025 cohort, the largest,
      has no post period). Controls = homes with no elevation from any source, ATTOM-matched, in
      counties with a permitted home, 10% seeded draw. Effects: home, county x zone (A/V) x year.
      SE clustered by county (62). Reference t = -1, endpoints binned at 5.
      Results: 1,541 permitted homes (663 insured in the permit year), 206,338 control homes,
      1.05M home-years. Premium flat: t0..t4 between +$5 and +$17, SE $23-47; the t+5 bin is -$118
      (SE $56). Two-way FE pre-trend tests: premium p = 0.19, claims 0.39, any claim 0.10. Claims
      relative to the flood year t-1 are -$8k to -$18k in every other period, pre and post alike.
      Same flood (all permit homes): excess claim +$41.5k before the permit (SE $9.2k), -$0.4k after
      (SE $2.0k); any claim +0.19 before, +0.11 after; 784 and 528 home-years.
      Open: no code markers in this script per CONVENTIONS section 9; it supersedes the Q6 block of
      the six-questions scratch script and `es_premium_elevation.do`, which can be archived once the
      deck points at the new figures. `es_prices_mitigation.do` still calls `eventstudyinteract` and
      old variable names, so it does not run on this machine.
- [x] Claude change 09-18: `descriptives/scratch/hma_cost_timeseries.do` (Anna: deck motivation figure).
      Cumulative total project cost of funded HMGP and FMA (incl. SRL, RFC) grants by obligation year
      in 2024 dollars, from the raw OpenFEMA HMA Projects file with the `clean_hma.do` status screen;
      one figure for all projects, one for home-elevation projects (types 202.1 and 202.2). 2026 is
      dropped as a partial year. Scratch, run by hand, not in `master.do`.
      Claude change 09-20: the 09-18 import lacked `bindquote(strict)` (which `clean_hma.do` uses), so
      quoted fields shifted columns and the 09-18 totals (HMGP $38.0bn / FMA $2.3bn; elevation $0.70bn /
      $0.97bn) were wrong. Corrected, through 2025 in 2024 dollars: all projects HMGP $48.3bn, FMA $2.7bn;
      elevation projects HMGP $2.52bn, FMA $1.25bn (consistent with 13,145 HMGP and 4,269 FMA elevated
      properties at roughly $190k and $290k each). Closed projects only (`_closed` figures): all HMGP
      $28.2bn, FMA $1.76bn; elevation HMGP $1.95bn, FMA $0.71bn. Redraw the deck figure from the new PNGs.
- [x] Claude change 09-22 (Anna): archived the scripts the 09-22 deck no longer uses:
      `analysis/es_prices_mitigation.do` -> `analysis/archive/` (switch and call removed from
      `master.do`); `descriptives/scratch/{empirical_facts_six_questions, empirical_facts_candidates,
      es_premium_change_elevations}.do` -> `descriptives/scratch/archive/`. Their figures
      (`q1_*` to `q6_*`, `fact11_*`, `es_premium_change_*`) stay in `output/figures` until the
      folder is next cleaned. `analysis/es_elevation.do` carries the event studies and the
      same-flood comparison; the NPV sheet `q6_npv` lived in the six-questions workbook, so the
      cost-effectiveness numbers now come from `es_elevation.do`.
- [x] Claude change 09-22 (Anna): `descriptives/scratch/{hma_cost_timeseries, nfip_claims_timeseries}.do`
      -> `descriptives/scratch/archive/` (no motivation figure in the 09-22 deck).
      `nfip_policies_coverage.py` stays: it supplies the Setting slide's policy count and coverage.
- [x] Claude change 09-22 (Anna): `descriptives/scratch/{builty_coverage_table, empirical_facts_figures,
      empirical_facts_from_workbook}.do` -> `descriptives/scratch/archive/` (the Builty Coverage frame and
      the `figure_1`-`figure_5` set are not in the 09-22 deck). `create_builty_elevation_wordcloud.py`
      stays for the appendix word cloud.
