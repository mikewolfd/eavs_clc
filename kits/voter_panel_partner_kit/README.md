# Standalone Zero-PII Voter-Panel Partner Kit (`kits/voter_panel_partner_kit/`)

Standalone, offline-first DuckDB export kit scaffold (owned by Wave 1 Dream #6, `W1-D6`) enabling
partner organizations with licensed voter files (e.g., L2, Catalist, TargetSmart, or in-state
restricted extracts) to produce standardized, zero-PII aggregate voter-roll churn metrics inside
their own firewall.

## Architectural Boundary

- Completely self-contained sub-project with its own `pyproject.toml` (strictly `duckdb`,
  `pyarrow`, and Python stdlib) and its own isolated `tests/` directory (excluded from root
  `eavs_clc` wheel packaging and default `pytest` collection via `testpaths = ["tests"]`).
- Zero imports from `eavs_clc` and zero outbound network calls during partner execution.
- Vendors an inline PII column guard, a minimal ODCS v3.2.0
  (`urn:ddk:odcs:arrow-declaration:3`) metadata emitter, and `.sha256.json` receipt generation.
- Emits independent 1D/2D aggregate tables with within-stratum `k >= 11` primary and
  complementary cell suppression so suppressed counts cannot be recovered by differencing against
  county totals.
- Derived aggregate outputs consumed downstream by pure 8-dependency loaders in
  `companions/state_admin/` carry explicit non-commercial data-license metadata where upstream
  state statutes restrict commercial reuse.
