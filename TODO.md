# To-do

Vendela's to-do entries. An item is recorded only when Vendela raises it. An agent can help write an entry, but never adds, rewords or removes one unasked. An item is deleted once it is done or dropped, with what was done recorded in `SESSION_LOG.md`. Where the build stands, and the open tasks that come out of the work itself, are in `HANDOFF.md`.

## Adjuster-recorded damage per policy-year

To compare flood losses across homes (for example newer against older construction), measure damage as the dollar amount the NFIP adjuster records on each claim, per policy-year of exposure, not the payment.

Context:

- The raw claims file has it: `buildingDamageAmount` and `contentsDamageAmount`, the actual cash value of the damage. Unlike the payment, it is before the deductible and not capped at coverage.
- `clean/clean_nfip_claims.do` reads `buildingdamageamount` and then drops it, and never reads `contentsdamageamount`. To build the measure: keep both, deflate them like the payments, and carry them through `merge_nfip_hma.do` onto the policy panel, which gives the exposure years.
- How well it is filled (version 3, FL LA TX, 1,330,575 claims): building damage is above zero on 1,003,336 claims and contents damage on 597,116. Of the claims with a building payment, 99.4% have a damage amount, in every loss year except 2019 (82%) and 2026 (84%). Damage is at or above the payment on 87% of paid claims (median ratio 1.07; $50.2 bn against $46.5 bn) and above building coverage on 122,344.
- In the same edit, keep the claims denied as below the deductible. The script drops every claim with nothing paid (`drop if claim_cb <= 0`), which is right for a payment measure but loses real small losses for a damage measure. Of the 323,307 claims it drops, 275,755 record no damage either; 47,552 record damage (median $915, $0.37 bn in all), and 31,563 of those carry FEMA's reason "denied, less than deductible" (`nonPaymentReasonBuilding == "01"`). The rest are mostly "other", "not actual flood" and "no demonstrable damage", and stay out.
- What changes downstream: a row in the claims panel then means a paid claim or a below-deductible loss, with payment 0 on the latter, so anything that counts claims by the presence of a row (for example home-years with a claim) has to condition on a payment above zero.

## Fewer switches in `master.do`

One switch per dataset, not one per script. There is no reason for a file-format conversion such as `parquet_dta` to have its own switch.

Context:

- Switches that are a sub-step of another and never run on their own: `keep_gained` and `geocode_permits` (after `clean_permits`), `nfip_policy_years` (after `prep_nfip_policies`), `parquet_dta` (after `nfip_attom`), `attom_value_dta` (after `attom_value`).
- A grouping that would follow the datasets: permits (`clean_permits`, `keep_gained`, `geocode_permits`); NFIP panel (`prep_nfip_policies`, `nfip_policy_years`); the NFIP-to-ATTOM link (`attom_permits`, `nfip_attom`, `parquet_dta`); ATTOM values (`attom_value`, `attom_value_dta`).

## Go through the Torch prepare code on a trial subset

I do not know what Anna's prepare scripts do or whether their choices make sense. Run them on a small subset, read what each one decides, and debug.

Context:

- The scripts (about 1,300 lines): `prepare/import_dewey.py` and `import_attom_permits.py` (downloads), `extract_attom.py` and `extract_attom_permits.py` (national files split by state), `geocode_addresses.py` (Census geocode into the address store), `build/attom_geocode.py` (raw ATTOM collapsed to the property x tax year panel everything later reads). `extract_nfip_policies.py` is mine and runs locally.
- Choices already visible in `attom_geocode.py`: several assessor rows per property-year are collapsed by taking the maximum of each field separately, so a row can mix values from different records; a construction year outside 1700-2027 is set to missing; sale price and date come from the assessor fields because the deed fields are empty in our extract; the previous assessed value is rebuilt from the last observed year; 25 of the raw file's 279 columns are kept.
- A trial state is available: Louisiana's raw ATTOM is 7 GB (online-only on my Mac, small enough to download) and Texas's 44 GB is already on disk. `attom_geocode.py` has a `--sample` option for pilot runs.
- Not checked so far: `attom_geocode.py` has not been run on my Mac, so its output has not been compared with the Torch file. The flood-map step, which was compared, reproduces Torch.
