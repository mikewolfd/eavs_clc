# Dream #6: Legal-Gated Voter-Roll Sentinel Panel & NC Linkage Oracle (`scripts/dreams/voter_panel/`)

Offline governance, validation, and linkage tooling for Dream #6 (strictly outside the 8-dependency
`eavs_clc` wheel).

## Contents

1. [`state_voter_file_legal_matrix.yaml`](state_voter_file_legal_matrix.yaml):
   - 50-state + DC legal eligibility, fee, ERIC status, privacy-tier, and derived-data licensing
     gate grounded in `homefield_state_voter_file_costs.parquet`,
     `eavs/assets/eric_membership_timeline.csv`, and statutory review.
   - Separates MIT-licensed code from derived aggregate data licensing (`CC0-1.0` vs.
     `CC-BY-NC-4.0`).
   - Explicitly drops `OK` (`26 O.S. 7-103.2` resident-only) and `DE` (`15 Del. C. 305` / `1305`
     FOIA-exempt) to `partner_kit_only`.
   - Enforces the Utah `MN2` privacy-tier guardrail: `voters_removed_at_risk` covers protected
     domestic-violence / Safe at Home voters and must NEVER map onto NVRA Section 8 removal causes
     and must ALWAYS be excluded/suppressed from public aggregates.
2. [`nc_two_snapshot_oracle.py`](nc_two_snapshot_oracle.py):
   - Ephemeral 2-snapshot North Carolina S3 linkage & BISG/`BIRDiE` race-disparity benchmark.
   - Streams a bounded 5-county stratified sample across two NC S3 snapshots inside a `chmod 700`
     staging directory (never unpacking multiple statewide archives concurrently; enforces
     `>= 25 GiB` free-disk headroom), holds out `ncid` as ground truth, benchmarks:
     - Exact `(state_abbr, voter_hmac)` linkage,
     - Naive unadjusted Jaro-Winkler fuzzy linkage,
     - TF-adjusted Jaro-Winkler + forename-cluster + compound-surname fuzzy linkage
       (`Lam et al. 2026`, calibrated to `FMR <= 1.0%`), and
     - Blind Census-surname BISG vs. `BIRDiE`-style EM removal-rate disparity calibration against
       true NC self-reported race removals.
   - Zero-overwrites and shreds every temporary raw NC file inside a `finally:` block before exit,
     writing only zero-PII aggregate oracle metrics to JSON.

## Usage

```bash
cd scripts/dreams
PYTHONPATH=../.. uv run python voter_panel/nc_two_snapshot_oracle.py \
  --county-vap-parquet /path/to/alarm_census2020_county_election_vap.parquet \
  --output /path/to/w1_d6_nc_linkage_oracle.json
```

## Quantitative `KILL` Gates

- **Fuzzy Linkage Deployment:** `KILL` if Hispanic or Black absolute missed-match rate exceeds
  White missed-match rate by `> 3.0 pp` OR overall False Match Rate (`FMR`) exceeds `1.0%`.
- **`BIRDiE` Disparity Publishing:** `KILL` for race-free states if blind validation MAE on NC
  self-reported race removal rates exceeds `1.5 pp`.
