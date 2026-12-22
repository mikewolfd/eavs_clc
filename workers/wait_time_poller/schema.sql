-- D1 schema for eavs-wait-time-poller.
-- Stores ONLY operational calendar windows, per-feed health/backoff telemetry,
-- and immutable R2 tick manifests. Zero staff/editor/POC or voter PII.

CREATE TABLE IF NOT EXISTS election_calendar (
  election_id TEXT PRIMARY KEY,
  is_active INTEGER NOT NULL DEFAULT 0 CHECK (is_active IN (0, 1)),
  window_start_utc TEXT NOT NULL,
  window_end_utc TEXT NOT NULL,
  notes TEXT,
  updated_utc TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_election_calendar_active_window
  ON election_calendar (is_active, window_start_utc, window_end_utc);

CREATE TABLE IF NOT EXISTS feed_health (
  feed_id TEXT PRIMARY KEY,
  county_fips_2022 TEXT NOT NULL,
  state_abbr TEXT NOT NULL,
  last_attempt_utc TEXT NOT NULL,
  last_success_utc TEXT,
  last_http_status INTEGER,
  last_row_count INTEGER NOT NULL DEFAULT 0,
  consecutive_failures INTEGER NOT NULL DEFAULT 0,
  backoff_until_utc TEXT,
  last_error TEXT
);

CREATE TABLE IF NOT EXISTS poll_ticks (
  r2_key TEXT PRIMARY KEY,
  election_id TEXT NOT NULL,
  polled_utc TEXT NOT NULL,
  feeds_attempted INTEGER NOT NULL,
  feeds_succeeded INTEGER NOT NULL,
  feeds_failed INTEGER NOT NULL,
  total_records INTEGER NOT NULL,
  gzip_bytes INTEGER NOT NULL,
  trigger_mode TEXT NOT NULL
);
