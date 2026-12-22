# Polling-Place Wait-Time Telemetry Poller (`workers/wait_time_poller/`)

Standalone Cloudflare Worker (owned by Wave 1 Dream #5, `W1-D5`) for capturing live county
polling-place wait times and operational status feeds before jurisdictions clear them after
Election Night.

## Architectural Boundary

- Deployed and tested completely outside the Python `eavs_clc` wheel (TypeScript + `wrangler.jsonc`
  + Vitest with `@cloudflare/vitest-plugin`). Zero Node/Worker dependencies enter `pyproject.toml`.
- Polling runs on a 5-minute Cron Trigger (`*/5 * * * *`) gated by a 1-row D1 `election_calendar`
  active-window check so off-cycle invocations exit in milliseconds without outbound fetches.
- Writes one immutable gzipped NDJSON bundle per 5-minute tick to R2
  (`raw/{election_id}/{YYYY}/{MM}/{DD}/{HH}_{MM}.ndjson.gz`) using conditional write-once checks
  to avoid read-modify-write amplification, while D1 `feed_health` tracks failures and exponential
  backoff.
- Enforces strict edge-side positive column allowlist projection (`site_id`, `facility_name`,
  `county_fips_2022`, `state_abbr`, `lat`, `lon`, `wait_minutes`, `wait_category`,
  `wait_measurement_type`, `people_in_line`, `site_status`, `source_edit_utc`, `polled_utc`),
  dropping staff/editor/POC fields (`Editor`, `Creator`, `last_edited_user`, `pocname`, `pocemail`,
  `pocphone`, `CONTACT`, `EMAIL`, `PHONE`, `LASTEDITOR`) before storage.
- Manual `POST /canary` fails closed (`503`) whenever the Wrangler secret `MANUAL_CANARY_TOKEN` is
  unset, and requires a constant-time verified Bearer token (`401` on mismatch) when provisioned.
- Supports both ArcGIS FeatureServer JSON (`adapter: "arcgis_feature_layer"`) and Tenex ElectionLink
  Mapbox/Google Maps HTML dashboards (`adapter: "tenex_mapbox_html"`, tagged
  `coded_interval_right_censored` and `poll_schedule: "disabled_off_cycle"`) sharing the same
  4 MiB streaming cap, `deadlineMs` slow-loris abort, PII stripping, and immutable R2 writer.
- Uses Cloudflare Workers Free tier strictly for the `<= 10`-feed staging canary (`feeds.json`
  indices 0-9, governed by `max_free_tier_feeds`) and Workers Paid (`$5/mo`) during active Early
  Voting and Election Day windows scaling across all feeds registered in `feeds.json` (see
  `feeds.json` or `GET /health` for live counts) and future county additions.
- Offline compaction produces receipt-backed ODCS v3.2.0 Parquet ingested by pure 8-dependency
  loaders in `companions/shocks_polls/wait_times_ingest.py`.

## Local Development & Verification

```bash
cd workers/wait_time_poller
npm install
npm run types      # regenerate worker-configuration.d.ts via wrangler types
npm run typecheck  # tsc --noEmit
npm test           # Vitest inside real Workers runtime (@cloudflare/vitest-plugin)
```
