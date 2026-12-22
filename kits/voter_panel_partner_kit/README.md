# Standalone Zero-PII Voter-Panel Partner Kit (`kits/voter_panel_partner_kit/`)

Offline-first DuckDB export kit enabling partner organizations holding licensed or in-state
restricted voter files (e.g., L2, Catalist, TargetSmart, Oklahoma EDW, Delaware voter lists) to
produce standardized, zero-PII county voter-roll churn aggregates inside their own firewall.

## Architectural & Privacy Guarantees

- **Zero `eavs_clc` Imports & Zero Network Calls:** `export_partner_churn.py` depends strictly on
  Python stdlib, `duckdb`, and `pyarrow` (`pyproject.toml` is isolated from `eavs_clc`'s 8-package
  wheel and default `pytest` collection). Remote URIs (`http://`, `https://`, `s3://`, etc.) are
  explicitly rejected.
- **Vendored Hardened PII Guard:** Normalizes camelCase, acronyms, and dotted column names before
  enforcing global and `voter_aggregate` PII blocklists prior to every Parquet write.
- **Utah MN2 & Protected-Voter Guardrail:** Automatically filters out confidential, Safe at Home,
  and `voters_removed_at_risk` records before aggregation without emitting exact small counts of
  protected voters.
- **Leak-Proof `k >= 11` Primary + Complementary Suppression:** Outputs independent 1D/2D aggregate
  tables (`county_status_transitions.parquet`, `county_age_transitions.parquet`,
  `county_party_transitions.parquet`, and optional `county_race_transitions.parquet` strictly for
  certified self-reported race) using a fixed-point complementary suppression engine guaranteeing:
  1. Every non-zero cell with `1 <= count < 11` is suppressed (`voter_count = NULL`,
     `voter_churn_rate = NULL`, `is_suppressed = true`).
  2. Exact `0` counts remain cleanly distinct (`voter_count = 0`, `is_suppressed = false`).
  3. Within every published marginal (`county_t0_total` and Table 1 `(county, status_transition)`),
     every non-empty suppressed set has `>= 2` cells and slack `sum(S) - (|S| - 1) >= 11`, so
     neither marginal subtraction nor cross-table differencing can recover or tightly bound `< 11`
     suppressed counts.
- **ODCS v3.2.0 & Receipts:** Embeds ODCS v3.2.0 (`urn:ddk:odcs:arrow-declaration:3`) metadata in
  Parquet Arrow footers, emits sibling `.odcs.json` contracts and `.parquet.sha256.json` receipts,
  and tags `data_license` (`CC-BY-NC-4.0` default vs. `CC0-1.0`) separately from the MIT code
  license.

## Quickstart (Inside Partner Firewall)

```bash
cd kits/voter_panel_partner_kit
uv run python export_partner_churn.py \
  --snapshot-t0 /secure/rolls/state_2024_11.parquet \
  --snapshot-t1 /secure/rolls/state_2026_11.parquet \
  --output-dir /secure/out/partner_churn \
  --state-abbr OK \
  --t0-date 2024-11-05 \
  --t1-date 2026-11-03 \
  --preset l2 \
  --data-license CC-BY-NC-4.0
```

### Custom Column-Mapping YAML Example

```yaml
# custom_mapping.yaml (parsed with pure Python stdlib; no pyyaml needed)
columns:
  voter_id: STATE_VOTER_ID
  county_fips: COUNTY_CODE
  status: REG_STATUS
  status_reason: REMOVAL_REASON
  dob: BIRTH_DATE
  party: PARTY_AFFILIATION
  race: null
  confidential_ind: PROTECTED_FLAG
county_fips_prefix: "40"
self_reported_race_certified: false
status_map:
  ACT: ACTIVE
  INA: INACTIVE
  CAN: REMOVED
```

## Voteshield/reggie State Schema Presets & Optional Splink Probabilistic Linkage

- **Built-in State Presets (`state_schema_presets.py`, pure stdlib):** Includes 16 state
  presets aligned with `Voteshield/reggie` (`reggie_fl`, `reggie_nc`, `reggie_oh`, `reggie_pa`,
  `reggie_mi`, `reggie_wi`, `reggie_ga`, `reggie_tx`, `reggie_co`, `reggie_nv`, `reggie_az`,
  `reggie_wa`, `reggie_ny`, `reggie_ok`, `reggie_de`, `reggie_ca`) plus `--reggie-config` to
  load any local `reggie/configs/data/<state>.yaml` file directly without hand-mapping headers.
- **Optional Probabilistic Linkage (`--linkage-engine splink` / `fellegi_sunter_duckdb`):**
  Default `--linkage-engine exact` performs deterministic voter-ID matching. When voter IDs
  rotate across snapshots, `--linkage-engine splink` runs optional `splink>=4.0` DuckDB
  Fellegi-Sunter linkage inside the partner VPC (or `--linkage-engine fellegi_sunter_duckdb` /
  `--splink-allow-duckdb-fallback` for zero-dependency DuckDB SQL Fellegi-Sunter matching),
  immediately dropping all name/DOB/ZIP staging tables before `k >= 11` aggregation.

## Isolated Test Suite

Run strictly inside this kit's own `uv` environment (never from root `eavs_clc` pytest):

```bash
cd kits/voter_panel_partner_kit
uv run pytest -v
```
