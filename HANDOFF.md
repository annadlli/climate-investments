# Handoff

Where the project stands and what is open. Rewritten in place: replace what is stale, do not append, and keep no dated history here. History, with the numbers behind each item, is in [SESSION_LOG.md](SESSION_LOG.md); the rules are in [CONVENTIONS.md](CONVENTIONS.md); the pipeline map is in [CLAUDE.md](CLAUDE.md).

## Brief (updated 2026-12-23)

### State of the build

The whole pipeline after the Torch prepare has been rerun on FEMA's version 3 NFIP files, on Vendela's Mac, through `analysis.dta`, the permit chain again on 2026-12-23 with lifts only, and the NFIP chain, the match and `complete.do` once more that evening with damage, the purchase date, the foundation code and three match tiers. Nothing is waiting to be rerun.

| Step | State (FL LA TX) |
|---|---|
| Raw files | Version 3 policies (parquet) and claims, refreshed multiple loss, in `raw/`. Version 2 in `raw/archive/`. |
| NFIP side (`extract_nfip_policies` to `merge_nfip_hma`, `nfip_policy_years`) | 6,368,309 homes, 35,370,083 home-years, 2009 to September 2026. The policy files carry `purchase_date` (on about 30% of homes; 1 January defaults are missing) and `foundation`, NFIP's code (on about 40% of homes, 60% of home-years after the fill within the home). The claims panel carries adjuster-recorded damage beside each payment and keeps losses denied as below the deductible with a payment of zero (1,483,326 property-years nationally, 59,103 of them unpaid). `clean_nfip_policies.do` and `clean_nfip_claims.do` give the same file whatever order the raw records arrive in. |
| Permits (`clean_permits`) | 6,790 addresses whose permit text states a lift of the existing house (FL 1,181, LA 4,270, TX 1,339), the 240 hand-read lifts among them; `elevation`, `elev_year`, `elev_cost` (the lift permit's own job value), `elev_description`. `permit_elevations.dta` holds these three states only; the other states' October files are still in `permit_states/`. |
| Link (`attom_permits`, `nfip_attom`) | 6,529 permit addresses matched to an ATTOM property; `permit_homes.dta` carries them with house characteristics. Three match tiers: (1) block group x flood zone x construction year with a sale 0 to 7 days after the home's purchase date, else after its first policy start, one to one; (2) the same cell by rank; (3) block group x construction year by rank. Counties where over half the ATTOM homes lack a construction year are left out (FL 3, LA 55, TX 62); the link file holds matched homes only: FL 2,311,286, LA 220,860, TX 1,499,022 (70%, 20% and 76% of NFIP homes). Tier 1 holds 335,985 / 9,583 / 194,659 of them. Homes carrying a lift: 810 / 1,860 / 1,103, of which 219 / 53 / 234 in tier 1. |
| Values (`attom_value`) | Rebuilt for the ATTOM properties in the new link. |
| `impute_elev_cost`, `complete` | `elev_cost.dta`: 6,511 ATTOM properties with a lift, cost observed on 3,453 and imputed on 3,030 (not rerun in the evening; Vendela's edits to `impute_elev_cost.do` since are uncommitted). `analysis.dta`: 8,395,778 home-years, 1,543,766 homes (FL 1,160,259, LA 81,041, TX 302,466), 2009-2025, 39 variables; 2,474 homes with a lift (677 / 962 / 835), each with a cost (observed on 1,266), 1,002 with policy years before and after. `damage`, `damage_building`, `damage_contents` follow `claim`; `foundation` is the home's own NFIP code (49% of home-years). Property value is missing on 0.1% of home-years. |
| Not rerun | `clean_permit_coverage` (its inputs did not change), the descriptives and analysis scripts. The flood-map files in Dropbox are Torch's. |

- Everything after the Torch prepare runs on a laptop from `master.do`, in about an hour and a half. The line between the two is `attom_geocode`, which reads raw ATTOM; its output, the geocoded panel, is what every later step reads, except that `attom_permits` takes the foundation type of the permit homes from the raw ATTOM files, which are now on Vendela's Mac (`raw/attom/attom_{fl,la,tx}.parquet`) and have to be on any machine that runs it. The flood-map overlay (`attom_nfhl`), permit link (`attom_permits`) and NFIP assignment (`nfip_attom`) each have a switch and call their script with the data root and the state. The shell driver in `slurm/` is the Torch wrapper only.
- Python: `uv sync` at the repo root builds `.venv` from `pyproject.toml` and `uv.lock`, and `master.do` runs that Python on every machine. Anna's machine and Vendela's other one need `uv sync` once. Dropbox inputs must be available offline: an online-only parquet file reads as corrupt.
- Stata reads parquet with the `parqit` package from SSC: `ssc install parqit` once per machine (installed on Vendela's Mac; Anna's machine needs it). `complete.do` reads the link and value parquets with it, so the pipeline no longer writes Stata copies of them. The Stata copies of 12-22 were deleted from Dropbox on 12-23. `build/parquet_dta.py` is in `build/archive/`.
- The flood-map overlay rerun on a laptop gives 11 of 15.1 million Texas properties a different zone X subtype from the Torch file; nothing downstream changes.
- The three NFIP files have to be on the same version: version 2 claims find their home in version 3 policies less often (95%) than either version within itself (98-99%).
- Every `property_id` changes with a new download, so nothing keyed on an old id (the link files, scratch results) carries over.
- `complete_anna.do` (Anna's version: lift-rule drop, permit-coverage drop, `permit_dead`, classifier flags) is in `build/archive/` and does not run on the new link files. `claims_by_floor_height.do` and `create_attom_elevation_wordcloud.py` read `permit_lift` and `permit_description`, which `analysis.dta` does not carry.
- Backups on Vendela's Mac, outside Dropbox and iCloud, in `~/climate_investments_backups/` (25 GB): every file the two 12-23 reruns replaced (`before_lifts_only_2026-12-23/`, `before_three_tiers_2026-12-23/`) and the December `analysis.dta` with its extract (`analysis_2026-12-09/`), the file the December event study ran on. The October and pre-chaining backups were deleted on 12-23.

### What to know about the data

- The home id (`property_id`) is block group x construction date x policy start date, with restarted policies chained: a record that starts the day another record in its block group x construction date ends takes the first record's id, unless the floors differ. About one record in ten is a later record of a home.
- FEMA rewrites the policy start date on old records between releases, and on about 3% of records it is later than the policy's own effective date. Home ids hold within one download only.
- Claims and multiple-loss status merge on the record's own three keys, not the chained id. Where a home has two records with a policy in one year, the newer record's row is kept and a claim filed under the other does not merge (a few hundred claim-years).
- Certificate fields (`bfe`, `lowest_floor_elevation`, `elevation_difference`): placeholder codes and values above each state's highest point are missing; a floor more than 1 ft off difference + BFE is missing; differences beyond 30 ft are missing; each field is filled forward within the home, never backward. Not handled: values of exactly 0, and Texas BFEs that are depths.
- The NFIP `elevated` flag is a foundation type, not a lift: 41% of the best-linked lift homes carry it from their first policy year. Do not read it as "already protected".
- Everything from ATTOM (value, living area, the permit and its cost) reaches a home through the cell link, so it is an attribute of the cell, not of the home. Home-level and safe: premium, coverage, claims, floor height, flood zone, construction date, repetitive loss.
- `claim` is building plus contents and excludes the ICC payment, which is `claim_icc`. `damage` is the adjuster-recorded loss, building plus contents, before the deductible and not capped at coverage; a home-year can have damage and no payment (a loss below the deductible), so count claims on `claim > 0`, not on damage or the presence of a claims row. A few dozen home-years carry damage above $1 million (maximum $10.8 million); they are left as they are.
- `foundation` is NFIP's code for the home (slab, basement, crawlspace, three elevated types), mostly recorded from 2021 on and filled within the home forward and backward, so a home lifted before its first code shows the later foundation in its earlier years. It lines up with ATTOM's foundation groups only as slab against raised.
- A match in tier 1 is a likely house, not a sure one: against a placebo with dates shifted 20 days, one-to-one purchase-date pairs are the right house about two times in three and start-date pairs about two in five (more in small cells, less in cells above 40 homes). Tiers 2 and 3 pair at random inside the cell.
- An ICC payment is a lift about three times in five (Wharton brief on 1997-2014 claims: 62% elevation, 30% demolition). In the panel over half of ICC homes are gone two years after the loss; of those that stay, a bit over half carry an elevated foundation code, against 6 to 9% of other badly damaged homes. `analysis.dta` has 919 ICC homes, 119 with an elevated code and 59 with a permit lift.
- The lift homes' claims fall to their neighbours' level after the lift in tiers 1 and 2. The flood before the lift shows most clearly in tier 1 (claim share 8.8 points above the home's block group in the three years to the lift, 2.3 in tier 2) and not at all in tier 3, which reads as tier 3 lifts often sitting on the wrong home.
- Scope is home elevations. The permits do not support adding other flood mitigation (vents, raised equipment, barriers, floodproofing are each a few hundred to a few thousand permits), and NFIP has no public field for them.

## Open tasks

### The NFIP-to-ATTOM link (build, Vendela)

A permit house is paired with one NFIP record in its cell by rank, and checked against sale dates the flagged record is the lifted house about 66% of the time in Florida, 31% in Texas and 12% in Louisiana. The tests behind the items below were run on ids from before the chaining.

- [ ] More keys inside the cell. The purchase date and the first policy start are in (tier 1). Measured earlier and not built: cancellation within 3 days of a sale; replacement cost against ATTOM improvement value as ranks within the cell; floors against stories; surveyed ground elevation against terrain. ATTOM's prior sale date and ownership-transfer date (raw file only) would add sale dates to tier 1. Foundation type does not split a cell: NFIP and ATTOM agree on slab against not for 95% of same-day pairs and 96% of placebo pairs in the same cell.
- [ ] The link file should carry the candidates, not one pick: for each permit house, the cell's records in force in the permit year and how many there are, so the analysis can use a probability.
- [ ] The match still puts a lift on one of the cell's homes outside tier 1: the median cell holds 23 to 36 ATTOM properties in tier 2 (Louisiana 9). Undecided: a cap on cell size, and giving a cell's lift to the home with a compliance payment (170 such homes on the earlier link, 38 held the lift). The county cutoff for missing construction years is 0.5 (`NO_YEAR_CUTOFF` in `nfip_attom.py`), the date window 7 days (`DATE_WINDOW`).
- [ ] Florida's elevation certificate database is the one route found to near-exact links for lifted houses. Find out what it covers and how to get it.
- [ ] Chaining leftovers: records of one home that overlap in time are not chained, and a small share of records have a look-alike under a different construction date.

### Elevation costs (build, Vendela)

- [ ] Elevation cost: `impute_elev_cost.do` feeds `complete.do`. Open: Texas costs are mostly imputed (Harris has 744 lifts and 30 usable values); whether to leave the cost missing where a county has too few observed values; job values shared by hundreds of addresses (Orleans grant amounts, 149 numbered lots at one St. Lucie address, unread); whether every ATTOM home should carry house characteristics.
- [ ] A hypothetical elevation cost for every home in `analysis.dta` (Vendela). It needs a foundation on every home: the home's own NFIP code covers 37-43% of flood-zone homes, with the matched ATTOM property's code 66% / 45% / 92% (FL / LA / TX), with the most common NFIP code in the block group and construction year 95% / 88% / 96%, and with the block group's about 100%. The fill beyond the home's own code is not written; the two sources line up as slab against raised, so `foundation_type` in `impute_elev_cost.do` (slab, pier, footing, other) would need footing folded in.
- [ ] Builty as a supplement to the ATTOM permits (Vendela, raised 12-23). Measured in scratch with the same screen: Builty adds 1,009 lift addresses ATTOM lacks (FL 274, LA 559, TX 176), 841 on an ATTOM property, about 220 on a property that holds a flood-zone NFIP home today (FL 138, LA 23, TX 63); few carry a job value (98, none in Louisiana). Not built: the Builty candidates would need a step that puts them in the ATTOM candidate layout and strips the city, state and ZIP from the address.
- [ ] Permit coverage that starts and does not stop: measured on 12-23, parked.

### Analysis (Vendela)

- [ ] Decide what the December event study is evidence of. The rise in claims before the permit grows with the number of insured homes sharing the cell, which fits a neighbourhood that flooded, not the lifted home's own path.
- [ ] Rerun the event study with block group x zone x year effects in place of county x zone x year and show both. It needs every never-permitted home in the lift block groups, not the 10% control draw.
- [ ] Claims by floor height among never-permitted homes as the main evidence on what a lift is worth: dose-response in feet, split by repetitive loss, flood zone and pre-FIRM, within block group x zone x year.
- [ ] Event study on confident links with matched controls: only 48 homes are insured both before and after the permit, the premium falls, and paid claims give no usable estimate. Revisit after the link is rebuilt.
- [ ] ICC homes: keep the 44 that also have a lift permit and drop the other ICC homes from the controls. The scripts now drop all of them.
- [ ] Label the event-study end points "-5 or earlier" and "5 or later"; they are binned.
- [ ] Giulia's propensity-score match of lifted to unlifted homes waits on the link.

### Repo and docs

- [ ] `README.md` is out of date (old script names; no chaining, `keep_gained` or `nfip_policy_years`). Rewrite it from `CLAUDE.md`.
- [ ] `descriptives/scratch/nfip_policies_coverage.py` still reads `raw/FimaNfipPoliciesV2.csv`, which is now in `raw/archive/`.
- [ ] Both of us: send LaTeX Workshop build files to a folder outside Dropbox, to stop the conflicted copies of the deck.
- [ ] Anna: `complete.do` on GitHub is Vendela's version; yours is in `build/archive/` and reads link columns that no longer exist. The cluster drivers no longer call `geocode_permits.py` (folded into `attom_permits.py`); the edit is untested on Torch.
