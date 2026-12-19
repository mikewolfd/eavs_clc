# Polling-Place Wait-Time Telemetry Poller (`workers/wait_time_poller/`)

Standalone Cloudflare Worker scaffold (owned by Wave 1 Dream #5, `W1-D5`) for capturing live
county polling-place wait times and operational status feeds before jurisdictions clear them after
Election Night.

## Architectural Boundary

- Deployed and tested completely outside the Python `eavs_clc` wheel (TypeScript + `wrangler.jsonc`
  + Vitest). Zero Node/Worker dependencies enter `pyproject.toml`.
- Polling runs on a 5-minute Cron Trigger gated by a 1-row D1 active-election-window check so
  off-cycle invocations exit in milliseconds.
- Writes one immutable gzipped NDJSON bundle per 5-minute tick to R2
  (`raw/{election_id}/{YYYY}/{MM}/{DD}/{HH}_{MM}.ndjson.gz`) to avoid read-modify-write
  amplification, with D1 tracking feed health and backoff state.
- Enforces strict edge-side positive column allowlist projection (`site_id`, `facility_name`,
  `lat`, `lon`, `wait_minutes`, `wait_category`, `people_in_line`, `site_status`,
  `source_edit_utc`, `polled_utc`), dropping staff/editor/POC fields (`Editor`, `Creator`,
  `last_edited_user`, `pocname`, `pocemail`, `pocphone`) before storage.
- Uses Cloudflare Workers Free tier strictly for a `<= 10`-feed staging canary and Workers Paid
  only during active Early Voting and Election Day polling windows.
- Offline compaction produces receipt-backed ODCS v3.2.0 Parquet ingested by pure 8-dependency
  loaders under `companions/shocks_polls/`.
