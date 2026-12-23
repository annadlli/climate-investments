# Handoff

Where the project stands and what is open. Rewritten in place: replace what is stale, do not append, and keep no dated history here. History, with the numbers behind each item, is in [SESSION_LOG.md](SESSION_LOG.md); the rules are in [CONVENTIONS.md](CONVENTIONS.md); the pipeline map is in [CLAUDE.md](CLAUDE.md).

## Brief (updated 2026-12-23)

### State of the build

The whole pipeline after the Torch prepare has been rerun on FEMA's version 3 NFIP files, on Vendela's Mac, through `analysis.dta`, and the permit chain again on 2026-12-23 with lifts only and the tighter match. Nothing is waiting to be rerun.

| Step | State (FL LA TX) |
|---|---|
| Raw files | Version 3 policies (parquet) and claims, refreshed multiple loss, in `raw/`. Version 2 in `raw/archive/`. |
| NFIP side (`extract_nfip_policies` to `merge_nfip_hma`, `nfip_policy_years`) | 6,368,309 homes, 35,370,083 home-years, 2009 to September 2026. |
| Permits (`clean_permits`) | 6,790 addresses whose permit text states a lift of the existing house (FL 1,181, LA 4,270, TX 1,339), the 240 hand-read lifts among them; `elevation`, `elev_year`, `elev_cost` (the lift permit's own job value), `elev_description`. `permit_elevations.dta` holds these three states only; the other states' October files are still in `permit_states/`. |
| Link (`attom_permits`, `nfip_attom`) | 6,529 permit addresses matched to an ATTOM property; `permit_homes.dta` carries them with house characteristics. Ten match tiers, all with a construction year; counties where over half the ATTOM homes lack one are left out (FL 3, LA 55, TX 62); the link file holds matched homes only: FL 82.7%, LA 25.8%, TX 87.7% of NFIP homes. Homes carrying a lift: 867 / 1,957 / 1,172. |
| Values (`attom_value`) | Rebuilt for the ATTOM properties in the new link. |
| `impute_elev_cost`, `complete` | `elev_cost.dta`: 6,511 ATTOM properties with a lift, cost observed on 3,453 and imputed on 3,030. `analysis.dta`: 10,262,460 home-years, 1,890,684 homes (FL 1,422,659, LA 101,384, TX 366,641), 2009-2025, 35 variables; 2,587 homes with a lift (713 / 1,001 / 873), each with a cost (observed on 1,339), 1,139 with policy years before and after. Property value is missing on 0.1% of home-years. |
| Not rerun | `clean_permit_coverage` (its inputs did not change), the descriptives and analysis scripts. The flood-map files in Dropbox are Torch's. |

- Everything after the Torch prepare runs on a laptop from `master.do`, in about an hour and a half. The line between the two is `attom_geocode`, which reads raw ATTOM; its output, the geocoded panel, is what every later step reads, except that `attom_permits` takes the foundation type of the permit homes from the raw ATTOM files, which are now on Vendela's Mac (`raw/attom/attom_{fl,la,tx}.parquet`) and have to be on any machine that runs it. The flood-map overlay (`attom_nfhl`), permit link (`attom_permits`) and NFIP assignment (`nfip_attom`) each have a switch and call their script with the data root and the state. The shell driver in `slurm/` is the Torch wrapper only.
- Python: `uv sync` at the repo root builds `.venv` from `pyproject.toml` and `uv.lock`, and `master.do` runs that Python on every machine. Anna's machine and Vendela's other one need `uv sync` once. Dropbox inputs must be available offline: an online-only parquet file reads as corrupt.
- Stata reads parquet with the `parqit` package from SSC: `ssc install parqit` once per machine (installed on Vendela's Mac; Anna's machine needs it). `complete.do` reads the link and value parquets with it, so the pipeline no longer writes Stata copies of them. The copies of the link files from 12-22 are still in Dropbox (`build/nfip_attom_property/`), are not rebuilt and are stale since the 12-23 rerun; nothing reads them. `build/parquet_dta.py` is in `build/archive/`.
- The flood-map overlay rerun on a laptop gives 11 of 15.1 million Texas properties a different zone X subtype from the Torch file; nothing downstream changes.
- The three NFIP files have to be on the same version: version 2 claims find their home in version 3 policies less often (95%) than either version within itself (98-99%).
- Every `property_id` changes with a new download, so nothing keyed on an old id (the link files, scratch results) carries over.
- `complete_anna.do` (Anna's version: lift-rule drop, permit-coverage drop, `permit_dead`, classifier flags) is in `build/archive/` and does not run on the new link files. `claims_by_floor_height.do` and `create_attom_elevation_wordcloud.py` read `permit_lift` and `permit_description`, which `analysis.dta` does not carry.
- Backups on Vendela's Mac, outside Dropbox and iCloud, in `~/climate_investments_backups/` (8 GB): every file the 12-23 rerun replaced (`before_lifts_only_2026-12-23/`) and the December `analysis.dta` with its extract (`analysis_2026-12-09/`), the file the December event study ran on. The October and pre-chaining backups were deleted on 12-23.

### What to know about the data

- The home id (`property_id`) is block group x construction date x policy start date, with restarted policies chained: a record that starts the day another record in its block group x construction date ends takes the first record's id, unless the floors differ. About one record in ten is a later record of a home.
- FEMA rewrites the policy start date on old records between releases, and on about 3% of records it is later than the policy's own effective date. Home ids hold within one download only.
- Claims and multiple-loss status merge on the record's own three keys, not the chained id. Where a home has two records with a policy in one year, the newer record's row is kept and a claim filed under the other does not merge (a few hundred claim-years).
- Certificate fields (`bfe`, `lowest_floor_elevation`, `elevation_difference`): placeholder codes and values above each state's highest point are missing; a floor more than 1 ft off difference + BFE is missing; differences beyond 30 ft are missing; each field is filled forward within the home, never backward. Not handled: values of exactly 0, and Texas BFEs that are depths.
- The NFIP `elevated` flag is a foundation type, not a lift: 41% of the best-linked lift homes carry it from their first policy year. Do not read it as "already protected".
- Everything from ATTOM (value, living area, the permit and its cost) reaches a home through the cell link, so it is an attribute of the cell, not of the home. Home-level and safe: premium, coverage, claims, floor height, flood zone, construction date, repetitive loss.
- `claim` is building plus contents and excludes the ICC payment, which is `claim_icc`.
- Scope is home elevations. The permits do not support adding other flood mitigation (vents, raised equipment, barriers, floodproofing are each a few hundred to a few thousand permits), and NFIP has no public field for them.

## Open tasks

### The NFIP-to-ATTOM link (build, Vendela)

A permit house is paired with one NFIP record in its cell by rank, and checked against sale dates the flagged record is the lifted house about 66% of the time in Florida, 31% in Texas and 12% in Louisiana. The tests behind the items below were run on ids from before the chaining.

- [ ] Add keys inside the three-key cell when the link is rebuilt, in order of what they buy: policy start within a week of an ATTOM sale or ownership transfer; NFIP purchase date within a week of a sale; cancellation within 3 days of a sale; replacement cost against ATTOM improvement value as ranks within the cell; floors against stories; surveyed ground elevation against terrain at a rooftop point (least gain, most work). Together they put 25-35% of records on the right house in cells of 10 to 22 homes, against 5-12% by chance. Not yet tried: the FIRM map panel number (in the raw file; the extract drops it).
- [ ] Sale-date tier before the rank pairing. A chained home has several start dates (on the panel rows as `originalnbdate`); use all of them, and remember that a restart is not a purchase.
- [ ] The link file should carry the candidates, not one pick: for each permit house, the cell's records in force in the permit year and how many there are, so the analysis can use a probability.
- [ ] The match still puts a lift on one of the cell's homes: the median cell holds 30 ATTOM properties (tier 1 alone: 30). Undecided: tier 1 only, a cap on cell size, a purchase-year tier first (the NFIP purchase date is on a third of home records; raw ATTOM has sale dates), and giving a cell's lift to the home with a compliance payment (170 such homes, 38 hold the lift today). The county cutoff for missing construction years is 0.5 (`NO_YEAR_CUTOFF` in `nfip_attom.py`) and can be revisited.
- [ ] Florida's elevation certificate database is the one route found to near-exact links for lifted houses. Find out what it covers and how to get it.
- [ ] Chaining leftovers: records of one home that overlap in time are not chained, and a small share of records have a look-alike under a different construction date.

### Elevation costs (build, Vendela)

- [ ] Elevation cost: `impute_elev_cost.do` feeds `complete.do`. Open: Texas costs are mostly imputed (Harris has 744 lifts and 30 usable values); whether to leave the cost missing where a county has too few observed values; job values shared by hundreds of addresses (Orleans grant amounts, 149 numbered lots at one St. Lucie address, unread); NFIP `foundationType` (on about 90% of homes with a policy in 2021 or later, not kept by `clean_nfip_policies.do`) as a sample restriction or in the imputation; whether every ATTOM home should carry house characteristics.
- [ ] Permit coverage that starts and does not stop, and the roughly 860 Builty lift addresses ATTOM lacks: measured on 12-23, parked.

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
