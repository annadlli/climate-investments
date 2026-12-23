# Handoff

Where the project stands and what is open. Rewritten in place: replace what is stale, do not append, and keep no dated history here. History, with the numbers behind each item, is in [SESSION_LOG.md](SESSION_LOG.md); the rules are in [CONVENTIONS.md](CONVENTIONS.md); the pipeline map is in [CLAUDE.md](CLAUDE.md).

## Brief (updated 2026-12-23)

### State of the build

The whole pipeline after the Torch prepare has been rerun on FEMA's version 3 NFIP files, on Vendela's Mac, through `analysis.dta`. Nothing is waiting to be rerun.

| Step | State (FL LA TX) |
|---|---|
| Raw files | Version 3 policies (parquet) and claims, refreshed multiple loss, in `raw/`. Version 2 in `raw/archive/`. |
| NFIP side (`extract_nfip_policies` to `merge_nfip_hma`, `nfip_policy_years`) | 6,368,309 homes, 35,370,083 home-years, 2009 to September 2026. |
| Permits (`clean_permits`, `keep_gained`, `geocode_permits`) | 13,436 addresses (FL 5,816, LA 5,594, TX 2,026), with the lift flag and the 240 hand-read lifts. `permit_elevations.dta` and its ZIP-filled copy hold these three states only; the other states' October files are still in `permit_states/`. |
| Link (`attom_permits`, `nfip_attom`) | Homes assigned an ATTOM property: FL 91.2%, LA 71.6%, TX 94.1%. Homes carrying a permit: 3,300 / 4,525 / 1,560. |
| Values (`attom_value`) | Rebuilt for the ATTOM properties in the new link. |
| `complete` | `analysis.dta`: 16,380,277 home-years, 2,925,664 homes, 2009-2025, 34 variables; 5,627 homes with a permit (FL 1,987, LA 2,604, TX 1,036), cost on 3,491. Property value is missing on 18% of home-years (FL 14%, LA 38%, TX 10%), in line with the share of homes without an assigned ATTOM property. |
| Not rerun | `clean_permit_coverage` (its inputs did not change), `permit_homes` and `impute_elev_cost` (switches off), the descriptives and analysis scripts. The flood-map files in Dropbox are Torch's. |

- Everything after the Torch prepare runs on a laptop from `master.do`, in about an hour and a half. The line between the two is `attom_geocode`, the only step after the extracts that reads raw ATTOM (FL 42 GB, TX 44 GB, online-only on Vendela's Mac); its output, the geocoded panel, is what every later step reads. The flood-map overlay (`attom_nfhl`), permit link (`attom_permits`) and NFIP assignment (`nfip_attom`) each have a switch and call their script with the data root and the state. The shell driver in `slurm/` is the Torch wrapper only.
- Python: `uv sync` at the repo root builds `.venv` from `pyproject.toml` and `uv.lock`, and `master.do` runs that Python on every machine. Anna's machine and Vendela's other one need `uv sync` once. Dropbox inputs must be available offline: an online-only parquet file reads as corrupt.
- Stata reads parquet with the `parqit` package from SSC: `ssc install parqit` once per machine (installed on Vendela's Mac; Anna's machine needs it). `complete.do` reads the link and value parquets with it, so the pipeline no longer writes Stata copies of them. The copies from 12-22 are still in Dropbox (`build/nfip_attom_property/`, `build/attom_value/attom_value.dta`), are not rebuilt, and go stale at the next rerun of the link; `complete_anna.do` still reads them. `build/parquet_dta.py` is in `build/archive/`.
- The flood-map overlay rerun on a laptop gives 11 of 15.1 million Texas properties a different zone X subtype from the Torch file; nothing downstream changes.
- The three NFIP files have to be on the same version: version 2 claims find their home in version 3 policies less often (95%) than either version within itself (98-99%).
- Every `property_id` changes with a new download, so nothing keyed on an old id (the link files, scratch results) carries over.
- Two versions of `complete`: `build/complete.do` is Vendela's (the `elev_*` names, `bfe`); `build/complete_anna.do` is Anna's version unchanged (lift-rule drop, permit-coverage drop, `permit_dead`, classifier flags), not run by `master.do`. `es_elevation.do` and `claims_by_floor_height.do` read `permit_lift` and `permit_dead`, which only Anna's version carries. Decide which of her sample rules go into `complete.do`, then delete `complete_anna.do`.
- Backups on Vendela's Mac, outside Dropbox and iCloud, in `~/climate_investments_backups/` (about 30 GB): the NFIP files from before the chaining (`nfip_pre_chaining_2026-12-10/`), and October's permit files (`permits_2026-10-23/`), permit link (`attom_permits_2026-10-22/`), NFIP link (`nfip_attom_link_2026-10-22/`), values (`attom_value_2026-10-15/`) and the December `analysis.dta` with its extract (`analysis_2026-12-09/`). Delete once the new build has been used for a while.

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
- [ ] Drop block groups whose assessor reports no construction year (much of Louisiana; 72% of Louisiana ATTOM properties never carry one). Rule at the block group, cutoff around 50%, to be decided, as is where it is applied (`nfip_attom.py` or `complete.do`). Check Texas and Florida against the same rule. Not urgent.
- [ ] Florida's elevation certificate database is the one route found to near-exact links for lifted houses. Find out what it covers and how to get it.
- [ ] Chaining leftovers: records of one home that overlap in time are not chained, and a small share of records have a look-alike under a different construction date.

### Elevation costs (build, Vendela)

- [ ] Decide how ATTOM house characteristics reach the data. Started: `build/permit_homes.py` (characteristics onto the elevation-permit addresses) and `build/impute_elev_cost.do` (cleans declared job values, imputes missing costs from year, location and log area); both switches are 0 and `complete.do` still takes `elev_cost` from the link file. Open: whether every ATTOM home and permit should instead be carried to the analysis set; the cost cutoffs and area bounds, which are placeholders; another pass through the elevation screen once Anna has committed her classifier; then the merge into `complete.do`. Version 3 adds `foundationType`, filled for Risk Rating 2.0 policies, which the imputation could use.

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
- [ ] Anna: `complete.do` on GitHub is Vendela's version; yours is `build/complete_anna.do`.
