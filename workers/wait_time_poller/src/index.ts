import rawRegistry from "../feeds.json";
import {
  type ArcGisFeature,
  type FeedConfig,
  type FeedRegistry,
  type TenexDashboardKind,
  type TenexUrlContext,
  type WaitTimeRecord,
  assertSafeOutFields,
  buildTickR2Key,
  gzipUtf8,
  inferTenexDashboardKind,
  isEmptyShellRecord,
  normalizeFeature,
  parseTenexDashboardHtml,
  resolveElectionDateFromWindow,
  resolveFeedUrl,
  serializeAllowlistedNdjson,
} from "./normalize";

const FEED_REGISTRY: FeedRegistry = rawRegistry as FeedRegistry;
const USER_AGENT = "eavs-clc-wait-time-poller/0.1 (+https://github.com/civictechdc/eavs_clc)";
const MAX_CONCURRENCY_CAP = 10;
const DEFAULT_TIMEOUT_MS = 5000;
const DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024;
const MAX_ARCGIS_PAGES = 5;
const PAGE_SIZE = 1000;

export type TriggerMode = "cron" | "manual_canary";

export const VALID_POLL_TIER_MODES = ["free_staging_canary", "paid_election_window"] as const;
export type PollTierMode = (typeof VALID_POLL_TIER_MODES)[number];

export function resolvePollTierMode(rawTierMode: string | undefined): PollTierMode {
  const effective =
    rawTierMode === undefined || rawTierMode === ""
      ? FEED_REGISTRY.tier_mode_default
      : rawTierMode;
  if (effective === "free_staging_canary" || effective === "paid_election_window") {
    return effective;
  }
  throw new Error(
    `Invalid POLL_TIER_MODE: ${JSON.stringify(effective)}. ` +
      `Expected one of: ${VALID_POLL_TIER_MODES.join(", ")}.`,
  );
}

export interface FeedPollOutcome {
  feed_id: string;
  county_fips_2022: string;
  state_abbr: string;
  ok: boolean;
  http_status: number | null;
  row_count: number;
  empty_shell_dropped: number;
  latency_ms: number;
  error: string | null;
  records: WaitTimeRecord[];
}

export interface PollTickResult {
  status: "completed" | "skipped_off_cycle" | "skipped_existing";
  trigger_mode: TriggerMode;
  election_id: string | null;
  polled_utc: string;
  r2_key: string | null;
  feeds_attempted: number;
  feeds_succeeded: number;
  feeds_failed: number;
  total_records: number;
  gzip_bytes: number;
  outcomes: Array<Omit<FeedPollOutcome, "records">>;
}

export interface PollTickOptions {
  triggerMode: TriggerMode;
  now?: Date;
  electionIdOverride?: string;
  feedsOverride?: readonly FeedConfig[];
  fetchFn?: typeof fetch;
  timeoutMsOverride?: number;
  concurrencyOverride?: number;
  maxResponseBytesOverride?: number;
  ignoreBackoff?: boolean;
  includeDisabledOffCycle?: boolean;
  tenexElectionDateOverride?: string;
  tenexDashboardKindOverride?: TenexDashboardKind;
}

interface ActiveWindowRow {
  election_id: string;
  window_start_utc: string;
  window_end_utc: string;
}

interface FeedHealthRow {
  feed_id: string;
  consecutive_failures: number;
  backoff_until_utc: string | null;
}

interface ArcGisQueryResponse {
  features?: ArcGisFeature[];
  exceededTransferLimit?: boolean;
  error?: { code?: number; message?: string };
}

interface BoundedJsonResult<T> {
  data: T;
  bytesRead: number;
}

interface BoundedTextResult {
  text: string;
  bytesRead: number;
}

function parsePositiveInt(
  raw: string | undefined,
  fallback: number,
  minVal: number,
  maxVal: number,
): number {
  if (!raw) {
    return fallback;
  }
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed < minVal) {
    return fallback;
  }
  return Math.min(parsed, maxVal);
}

export async function timingSafeEqualStrings(provided: string, expected: string): Promise<boolean> {
  const encoder = new TextEncoder();
  const [providedHash, expectedHash] = await Promise.all([
    crypto.subtle.digest("SHA-256", encoder.encode(provided)),
    crypto.subtle.digest("SHA-256", encoder.encode(expected)),
  ]);
  return crypto.subtle.timingSafeEqual(providedHash, expectedHash);
}

export async function readTextBounded(
  response: Response,
  maxRemainingBytes: number,
  deadlineMs?: number,
): Promise<BoundedTextResult> {
  if (!response.body) {
    throw new Error("Upstream response had an empty body stream.");
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  try {
    while (true) {
      let readResult: ReadableStreamReadResult<Uint8Array>;
      if (deadlineMs !== undefined) {
        const remainingMs = deadlineMs - Date.now();
        if (remainingMs <= 0) {
          await reader.cancel("Feed deadline exceeded").catch(() => {});
          throw new DOMException(
            "Feed-level timeout deadline exceeded during body read",
            "TimeoutError",
          );
        }
        let timerId: ReturnType<typeof setTimeout> | undefined;
        let timedOut = false;
        const readPromise = reader.read();
        const timeoutPromise = new Promise<never>((_resolve, reject) => {
          timerId = setTimeout(() => {
            timedOut = true;
            reject(
              new DOMException(
                "Feed-level timeout deadline exceeded during body read",
                "TimeoutError",
              ),
            );
          }, remainingMs);
        });
        try {
          readResult = await Promise.race([readPromise, timeoutPromise]);
        } catch (err) {
          if (timedOut) {
            readPromise.catch(() => {});
            await reader.cancel("Feed deadline exceeded").catch(() => {});
          }
          throw err;
        } finally {
          if (timerId !== undefined) {
            clearTimeout(timerId);
          }
        }
      } else {
        readResult = await reader.read();
      }

      const { done, value } = readResult;
      if (done) {
        break;
      }
      if (!value) {
        continue;
      }
      totalBytes += value.byteLength;
      if (totalBytes > maxRemainingBytes) {
        await reader.cancel("Response exceeded bounded byte limit").catch(() => {});
        throw new Error(
          `Upstream payload exceeded maxResponseBytes (${maxRemainingBytes} bytes remaining).`,
        );
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }

  const combined = new Uint8Array(totalBytes);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  const text = new TextDecoder("utf-8").decode(combined);
  return {
    text,
    bytesRead: totalBytes,
  };
}

export async function readJsonBounded<T>(
  response: Response,
  maxRemainingBytes: number,
  deadlineMs?: number,
): Promise<BoundedJsonResult<T>> {
  const { text, bytesRead } = await readTextBounded(response, maxRemainingBytes, deadlineMs);
  return {
    data: JSON.parse(text) as T,
    bytesRead,
  };
}

export async function runWithConcurrencyLimit<TItem, TResult>(
  items: readonly TItem[],
  concurrency: number,
  worker: (item: TItem) => Promise<TResult>,
): Promise<TResult[]> {
  const limit = Math.max(1, Math.min(concurrency, items.length || 1));
  const results: TResult[] = new Array(items.length);
  let nextIndex = 0;

  async function consume(): Promise<void> {
    while (true) {
      const current = nextIndex;
      if (current >= items.length) {
        return;
      }
      nextIndex += 1;
      results[current] = await worker(items[current]!);
    }
  }

  const workers: Promise<void>[] = [];
  for (let i = 0; i < limit; i++) {
    workers.push(consume());
  }
  await Promise.all(workers);
  return results;
}

export async function pollSingleFeed(
  feed: FeedConfig,
  polledUtc: string,
  timeoutMs: number,
  maxResponseBytes: number,
  fetchFn: typeof fetch,
  tenexUrlContext?: TenexUrlContext,
): Promise<FeedPollOutcome> {
  const startedAt = Date.now();
  const deadlineMs = startedAt + timeoutMs;
  let lastStatus: number | null = null;
  let cumulativeBytes = 0;

  try {
    assertSafeOutFields(feed.feed_id, feed.out_fields);
    if (feed.adapter === "tenex_mapbox_html") {
      const remainingMs = deadlineMs - Date.now();
      if (remainingMs <= 0) {
        throw new DOMException("Feed-level timeout deadline exceeded", "TimeoutError");
      }
      const targetUrl = resolveFeedUrl(feed, tenexUrlContext);
      const response = await fetchFn(targetUrl, {
        method: "GET",
        headers: {
          "User-Agent": USER_AGENT,
          Accept: "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
        },
        signal: AbortSignal.timeout(remainingMs),
      });
      lastStatus = response.status;
      if (!response.ok) {
        await response.body?.cancel().catch(() => {});
        throw new Error(`HTTP ${response.status} from ${feed.feed_id}`);
      }
      const { text: htmlText } = await readTextBounded(response, maxResponseBytes, deadlineMs);
      const parsed = parseTenexDashboardHtml(htmlText, feed, polledUtc);
      const records: WaitTimeRecord[] = [];
      let emptyShellDropped = 0;
      for (const rec of parsed) {
        if (isEmptyShellRecord(rec)) {
          emptyShellDropped += 1;
          continue;
        }
        records.push(rec);
      }
      return {
        feed_id: feed.feed_id,
        county_fips_2022: feed.county_fips_2022,
        state_abbr: feed.state_abbr,
        ok: true,
        http_status: lastStatus,
        row_count: records.length,
        empty_shell_dropped: emptyShellDropped,
        latency_ms: Date.now() - startedAt,
        error: null,
        records,
      };
    }

    const baseQueryUrl = feed.layer_url.replace(/\/+$/, "").endsWith("/query")
      ? feed.layer_url.replace(/\/+$/, "")
      : `${feed.layer_url.replace(/\/+$/, "")}/query`;

    const allFeatures: ArcGisFeature[] = [];
    let resultOffset = 0;

    for (let page = 0; page < MAX_ARCGIS_PAGES; page++) {
      const remainingMs = deadlineMs - Date.now();
      if (remainingMs <= 0) {
        throw new DOMException("Feed-level timeout deadline exceeded across pages", "TimeoutError");
      }
      const remainingBytes = maxResponseBytes - cumulativeBytes;
      if (remainingBytes <= 0) {
        throw new Error(`Cumulative feed payload exceeded maxResponseBytes (${maxResponseBytes} bytes).`);
      }

      const url = new URL(baseQueryUrl);
      url.searchParams.set("where", feed.where || "1=1");
      url.searchParams.set("outFields", feed.out_fields.join(","));
      url.searchParams.set("outSR", "4326");
      url.searchParams.set("f", "json");
      url.searchParams.set("resultRecordCount", String(PAGE_SIZE));
      url.searchParams.set("resultOffset", String(resultOffset));

      const response = await fetchFn(url.toString(), {
        method: "GET",
        headers: {
          "User-Agent": USER_AGENT,
          Accept: "application/json",
        },
        signal: AbortSignal.timeout(remainingMs),
      });
      lastStatus = response.status;

      if (!response.ok) {
        await response.body?.cancel().catch(() => {});
        throw new Error(`HTTP ${response.status} from ${feed.feed_id}`);
      }

      const { data: payload, bytesRead } = await readJsonBounded<ArcGisQueryResponse>(
        response,
        remainingBytes,
        deadlineMs,
      );
      cumulativeBytes += bytesRead;

      if (payload.error) {
        throw new Error(
          `ArcGIS error (${payload.error.code ?? "unknown"}): ${payload.error.message ?? "unknown"}`,
        );
      }

      const batch = Array.isArray(payload.features) ? payload.features : [];
      allFeatures.push(...batch);
      if (!batch.length || payload.exceededTransferLimit !== true) {
        break;
      }
      resultOffset += batch.length;
    }

    const normalized = allFeatures.map((feat, idx) => normalizeFeature(feat, feed, polledUtc, idx));
    const records: WaitTimeRecord[] = [];
    let emptyShellDropped = 0;
    for (const rec of normalized) {
      if (isEmptyShellRecord(rec)) {
        emptyShellDropped += 1;
        continue;
      }
      records.push(rec);
    }

    return {
      feed_id: feed.feed_id,
      county_fips_2022: feed.county_fips_2022,
      state_abbr: feed.state_abbr,
      ok: true,
      http_status: lastStatus,
      row_count: records.length,
      empty_shell_dropped: emptyShellDropped,
      latency_ms: Date.now() - startedAt,
      error: null,
      records,
    };
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    console.error(
      JSON.stringify({
        event: "feed_poll_error",
        feed_id: feed.feed_id,
        county_fips_2022: feed.county_fips_2022,
        http_status: lastStatus,
        error: message,
      }),
    );
    return {
      feed_id: feed.feed_id,
      county_fips_2022: feed.county_fips_2022,
      state_abbr: feed.state_abbr,
      ok: false,
      http_status: lastStatus,
      row_count: 0,
      empty_shell_dropped: 0,
      latency_ms: Date.now() - startedAt,
      error: message.slice(0, 300),
      records: [],
    };
  }
}

async function checkActiveElectionWindow(
  db: D1Database,
  nowIso: string,
): Promise<ActiveWindowRow | null> {
  const row = await db
    .prepare(
      "SELECT election_id, window_start_utc, window_end_utc FROM election_calendar " +
        "WHERE is_active = 1 AND window_start_utc <= ?1 AND window_end_utc >= ?1 " +
        "ORDER BY window_start_utc DESC LIMIT 1",
    )
    .bind(nowIso)
    .first<ActiveWindowRow>();
  return row ?? null;
}

async function loadFeedHealthMap(db: D1Database): Promise<Map<string, FeedHealthRow>> {
  const res = await db
    .prepare("SELECT feed_id, consecutive_failures, backoff_until_utc FROM feed_health")
    .all<FeedHealthRow>();
  const map = new Map<string, FeedHealthRow>();
  for (const row of res.results) {
    map.set(row.feed_id, row);
  }
  return map;
}

function computeBackoffUntilUtc(now: Date, consecutiveFailures: number): string {
  // Exponential backoff: 5m, 10m, 20m, 40m, capped at 60m.
  const exponent = Math.max(0, Math.min(consecutiveFailures - 1, 4));
  const backoffMinutes = Math.min(60, 5 * 2 ** exponent);
  return new Date(now.getTime() + backoffMinutes * 60 * 1000).toISOString();
}

async function persistFeedHealth(
  db: D1Database,
  outcomes: readonly FeedPollOutcome[],
  now: Date,
): Promise<void> {
  if (outcomes.length === 0) {
    return;
  }
  const nowIso = now.toISOString();
  const b5m = computeBackoffUntilUtc(now, 1);
  const b10m = computeBackoffUntilUtc(now, 2);
  const b20m = computeBackoffUntilUtc(now, 3);
  const b40m = computeBackoffUntilUtc(now, 4);
  const b60m = computeBackoffUntilUtc(now, 5);
  const statements = outcomes.map((out) => {
    if (out.ok) {
      return db
        .prepare(
          "INSERT INTO feed_health (" +
            "feed_id, county_fips_2022, state_abbr, last_attempt_utc, last_success_utc, " +
            "last_http_status, last_row_count, consecutive_failures, backoff_until_utc, last_error" +
            ") VALUES (?1, ?2, ?3, ?4, ?4, ?5, ?6, 0, NULL, NULL) " +
            "ON CONFLICT(feed_id) DO UPDATE SET " +
            "last_attempt_utc = excluded.last_attempt_utc, " +
            "last_success_utc = excluded.last_success_utc, " +
            "last_http_status = excluded.last_http_status, " +
            "last_row_count = excluded.last_row_count, " +
            "consecutive_failures = 0, " +
            "backoff_until_utc = NULL, " +
            "last_error = NULL",
        )
        .bind(
          out.feed_id,
          out.county_fips_2022,
          out.state_abbr,
          nowIso,
          out.http_status,
          out.row_count,
        );
    }
    return db
      .prepare(
        "INSERT INTO feed_health (" +
          "feed_id, county_fips_2022, state_abbr, last_attempt_utc, last_success_utc, " +
          "last_http_status, last_row_count, consecutive_failures, backoff_until_utc, last_error" +
          ") VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, 1, ?8, ?7) " +
          "ON CONFLICT(feed_id) DO UPDATE SET " +
          "last_attempt_utc = excluded.last_attempt_utc, " +
          "last_http_status = excluded.last_http_status, " +
          "last_row_count = excluded.last_row_count, " +
          "consecutive_failures = feed_health.consecutive_failures + 1, " +
          "backoff_until_utc = CASE " +
          "WHEN feed_health.consecutive_failures + 1 <= 1 THEN ?8 " +
          "WHEN feed_health.consecutive_failures + 1 = 2 THEN ?9 " +
          "WHEN feed_health.consecutive_failures + 1 = 3 THEN ?10 " +
          "WHEN feed_health.consecutive_failures + 1 = 4 THEN ?11 " +
          "ELSE ?12 END, " +
          "last_error = excluded.last_error",
      )
      .bind(
        out.feed_id,
        out.county_fips_2022,
        out.state_abbr,
        nowIso,
        out.http_status,
        out.row_count,
        out.error,
        b5m,
        b10m,
        b20m,
        b40m,
        b60m,
      );
  });
  await db.batch(statements);
}

function parseNonNegativeIntMeta(raw: string | undefined, fallback: number): number {
  if (raw === undefined || !/^\d+$/.test(raw)) {
    return fallback;
  }
  const parsed = Number.parseInt(raw, 10);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : fallback;
}

async function reconcilePollTickFromR2Object(
  db: D1Database,
  r2Key: string,
  obj: R2Object,
  fallback: {
    electionId: string;
    polledUtc: string;
    triggerMode: TriggerMode;
  },
): Promise<boolean> {
  const meta = obj.customMetadata ?? {};
  const triggerMode: TriggerMode =
    meta.trigger_mode === "cron" || meta.trigger_mode === "manual_canary"
      ? meta.trigger_mode
      : fallback.triggerMode;
  const result = await db
    .prepare(
      "INSERT OR IGNORE INTO poll_ticks (" +
        "r2_key, election_id, polled_utc, feeds_attempted, feeds_succeeded, " +
        "feeds_failed, total_records, gzip_bytes, trigger_mode" +
        ") VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
    )
    .bind(
      r2Key,
      meta.election_id || fallback.electionId,
      meta.polled_utc || fallback.polledUtc,
      parseNonNegativeIntMeta(meta.feeds_attempted, 0),
      parseNonNegativeIntMeta(meta.feeds_succeeded, 0),
      parseNonNegativeIntMeta(meta.feeds_failed, 0),
      parseNonNegativeIntMeta(meta.record_count, 0),
      obj.size,
      triggerMode,
    )
    .run();
  return (result.meta?.changes ?? 0) > 0;
}

function safePathname(rawUrl: string): string {
  try {
    return new URL(rawUrl).pathname;
  } catch {
    return "<invalid-url>";
  }
}

export async function runPollTick(env: Env, options: PollTickOptions): Promise<PollTickResult> {
  const now = options.now ?? new Date();
  const polledUtc = now.toISOString();
  const fetchFn = options.fetchFn ?? fetch;
  const tierMode = resolvePollTierMode(env.POLL_TIER_MODE);

  const activeWindow = await checkActiveElectionWindow(env.WAIT_TIMES_DB, polledUtc);
  let electionId: string | null = options.electionIdOverride ?? null;
  if (options.triggerMode === "cron") {
    if (!activeWindow) {
      console.log(
        JSON.stringify({
          event: "poll_tick_skipped_off_cycle",
          polled_utc: polledUtc,
          trigger_mode: options.triggerMode,
        }),
      );
      return {
        status: "skipped_off_cycle",
        trigger_mode: options.triggerMode,
        election_id: null,
        polled_utc: polledUtc,
        r2_key: null,
        feeds_attempted: 0,
        feeds_succeeded: 0,
        feeds_failed: 0,
        total_records: 0,
        gzip_bytes: 0,
        outcomes: [],
      };
    }
    electionId = activeWindow.election_id;
  } else {
    electionId = electionId || activeWindow?.election_id || env.DEFAULT_ELECTION_ID || "staging_canary";
  }

  const resolvedElectionDate =
    options.tenexElectionDateOverride ??
    resolveElectionDateFromWindow(activeWindow?.election_id ?? electionId, activeWindow?.window_end_utc ?? null);
  const resolvedDashboardKind: TenexDashboardKind =
    options.tenexDashboardKindOverride ?? inferTenexDashboardKind(polledUtc, resolvedElectionDate);
  const tenexUrlContext: TenexUrlContext = {
    electionDate: resolvedElectionDate,
    dashboardKind: resolvedDashboardKind,
  };

  const r2Key = buildTickR2Key(electionId, now);
  const existingObj = await env.WAIT_TIMES_BUCKET.head(r2Key);
  if (existingObj !== null) {
    const reconciled = await reconcilePollTickFromR2Object(env.WAIT_TIMES_DB, r2Key, existingObj, {
      electionId,
      polledUtc,
      triggerMode: options.triggerMode,
    });
    console.log(
      JSON.stringify({
        event: "poll_tick_skipped_existing_r2_key",
        election_id: electionId,
        r2_key: r2Key,
        polled_utc: polledUtc,
        poll_tick_reconciled: reconciled,
      }),
    );
    return {
      status: "skipped_existing",
      trigger_mode: options.triggerMode,
      election_id: electionId,
      polled_utc: polledUtc,
      r2_key: r2Key,
      feeds_attempted: 0,
      feeds_succeeded: 0,
      feeds_failed: 0,
      total_records: 0,
      gzip_bytes: existingObj.size,
      outcomes: [],
    };
  }

  const candidateFeeds = options.feedsOverride ?? FEED_REGISTRY.feeds;
  const scopedFeeds =
    tierMode === "free_staging_canary"
      ? candidateFeeds.slice(0, FEED_REGISTRY.max_free_tier_feeds)
      : candidateFeeds;

  // Enforce poll_schedule === "disabled_off_cycle": skip off-cycle feeds unless an active D1
  // election_calendar window is open or an explicit manual override is requested.
  const isActiveElectionWindow = activeWindow !== null;
  const scheduleEligibleFeeds =
    isActiveElectionWindow || options.includeDisabledOffCycle === true
      ? scopedFeeds
      : scopedFeeds.filter((feed) => feed.poll_schedule !== "disabled_off_cycle");

  const priorHealth = await loadFeedHealthMap(env.WAIT_TIMES_DB);
  const activeFeeds = options.ignoreBackoff
    ? scheduleEligibleFeeds
    : scheduleEligibleFeeds.filter((feed) => {
        const health = priorHealth.get(feed.feed_id);
        if (!health?.backoff_until_utc) {
          return true;
        }
        return health.backoff_until_utc <= polledUtc;
      });

  const concurrency =
    options.concurrencyOverride ??
    parsePositiveInt(env.POLL_CONCURRENCY, MAX_CONCURRENCY_CAP, 1, MAX_CONCURRENCY_CAP);
  const timeoutMs =
    options.timeoutMsOverride ??
    parsePositiveInt(env.FEED_TIMEOUT_MS, DEFAULT_TIMEOUT_MS, 50, 30000);
  const maxResponseBytes =
    options.maxResponseBytesOverride ??
    parsePositiveInt(
      env.MAX_FEED_RESPONSE_BYTES,
      DEFAULT_MAX_RESPONSE_BYTES,
      1024,
      16 * 1024 * 1024,
    );

  const outcomes = await runWithConcurrencyLimit(
    activeFeeds,
    Math.min(concurrency, MAX_CONCURRENCY_CAP),
    (feed) => pollSingleFeed(feed, polledUtc, timeoutMs, maxResponseBytes, fetchFn, tenexUrlContext),
  );

  const allRecords: WaitTimeRecord[] = [];
  let feedsSucceeded = 0;
  let feedsFailed = 0;
  for (const out of outcomes) {
    if (out.ok) {
      feedsSucceeded += 1;
      allRecords.push(...out.records);
    } else {
      feedsFailed += 1;
    }
  }

  const ndjson = serializeAllowlistedNdjson(allRecords);
  const gzipped = await gzipUtf8(ndjson);

  // Immutable per-tick write: guard against race overwrite via conditional etagDoesNotMatch.
  const putResult = await env.WAIT_TIMES_BUCKET.put(r2Key, gzipped, {
    onlyIf: { etagDoesNotMatch: "*" },
    httpMetadata: {
      contentType: "application/x-ndjson",
      contentEncoding: "gzip",
    },
    customMetadata: {
      election_id: electionId,
      polled_utc: polledUtc,
      record_count: String(allRecords.length),
      feeds_attempted: String(outcomes.length),
      feeds_succeeded: String(feedsSucceeded),
      feeds_failed: String(feedsFailed),
      trigger_mode: options.triggerMode,
      pii_allowlist_version: "2",
    },
  });

  if (putResult === null) {
    const winningObj = await env.WAIT_TIMES_BUCKET.head(r2Key);
    const reconciled =
      winningObj !== null
        ? await reconcilePollTickFromR2Object(env.WAIT_TIMES_DB, r2Key, winningObj, {
            electionId,
            polledUtc,
            triggerMode: options.triggerMode,
          })
        : false;
    console.log(
      JSON.stringify({
        event: "poll_tick_r2_conditional_skip",
        election_id: electionId,
        r2_key: r2Key,
        polled_utc: polledUtc,
        poll_tick_reconciled: reconciled,
      }),
    );
    return {
      status: "skipped_existing",
      trigger_mode: options.triggerMode,
      election_id: electionId,
      polled_utc: polledUtc,
      r2_key: r2Key,
      feeds_attempted: outcomes.length,
      feeds_succeeded: feedsSucceeded,
      feeds_failed: feedsFailed,
      total_records: allRecords.length,
      gzip_bytes: winningObj?.size ?? gzipped.byteLength,
      outcomes: outcomes.map(({ records: _drop, ...summary }) => summary),
    };
  }

  await persistFeedHealth(env.WAIT_TIMES_DB, outcomes, now);
  await env.WAIT_TIMES_DB.prepare(
    "INSERT OR IGNORE INTO poll_ticks (" +
      "r2_key, election_id, polled_utc, feeds_attempted, feeds_succeeded, " +
      "feeds_failed, total_records, gzip_bytes, trigger_mode" +
      ") VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
  )
    .bind(
      r2Key,
      electionId,
      polledUtc,
      outcomes.length,
      feedsSucceeded,
      feedsFailed,
      allRecords.length,
      gzipped.byteLength,
      options.triggerMode,
    )
    .run();

  console.log(
    JSON.stringify({
      event: "poll_tick_completed",
      election_id: electionId,
      r2_key: r2Key,
      polled_utc: polledUtc,
      feeds_attempted: outcomes.length,
      feeds_succeeded: feedsSucceeded,
      feeds_failed: feedsFailed,
      total_records: allRecords.length,
      gzip_bytes: gzipped.byteLength,
    }),
  );

  return {
    status: "completed",
    trigger_mode: options.triggerMode,
    election_id: electionId,
    polled_utc: polledUtc,
    r2_key: r2Key,
    feeds_attempted: outcomes.length,
    feeds_succeeded: feedsSucceeded,
    feeds_failed: feedsFailed,
    total_records: allRecords.length,
    gzip_bytes: gzipped.byteLength,
    outcomes: outcomes.map(({ records: _drop, ...summary }) => summary),
  };
}

export interface CanaryAuthEnv extends Env {
  readonly MANUAL_CANARY_TOKEN?: string;
}

function getConfiguredCanarySecret(env: CanaryAuthEnv): string | null {
  const secret = env.MANUAL_CANARY_TOKEN;
  return typeof secret === "string" && secret.trim().length > 0 ? secret.trim() : null;
}

export async function handleFetchRequest(
  request: Request,
  env: CanaryAuthEnv,
  _ctx: ExecutionContext,
  options?: Pick<PollTickOptions, "fetchFn" | "feedsOverride" | "now">,
): Promise<Response> {
  try {
    const url = new URL(request.url);
    if (request.method === "GET" && url.pathname === "/health") {
      const nowIso = (options?.now ?? new Date()).toISOString();
      const activeWindow = await checkActiveElectionWindow(env.WAIT_TIMES_DB, nowIso);
      const tenexFeedCount = FEED_REGISTRY.feeds.filter(
        (f) => f.adapter === "tenex_mapbox_html",
      ).length;
      return Response.json({
        status: "ok",
        tier_mode: env.POLL_TIER_MODE,
        feed_count: FEED_REGISTRY.feeds.length,
        arcgis_feed_count: FEED_REGISTRY.feeds.length - tenexFeedCount,
        tenex_feed_count: tenexFeedCount,
        active_election_id: activeWindow?.election_id ?? null,
        checked_utc: nowIso,
      });
    }

    if (request.method === "POST" && url.pathname === "/canary") {
      // Fail closed whenever MANUAL_CANARY_TOKEN secret is not provisioned.
      const configuredSecret = getConfiguredCanarySecret(env);
      if (configuredSecret === null) {
        return Response.json(
          { error: "Manual canary endpoint disabled: MANUAL_CANARY_TOKEN secret not configured" },
          { status: 503 },
        );
      }
      const authHeader = request.headers.get("Authorization") ?? "";
      const token = authHeader.startsWith("Bearer ") ? authHeader.slice(7).trim() : "";
      const authorized = token.length > 0 && (await timingSafeEqualStrings(token, configuredSecret));
      if (!authorized) {
        return Response.json({ error: "Unauthorized" }, { status: 401 });
      }
      const electionIdParam = url.searchParams.get("election_id") ?? undefined;
      const result = await runPollTick(env, {
        triggerMode: "manual_canary",
        electionIdOverride: electionIdParam,
        ignoreBackoff: true,
        now: options?.now,
        fetchFn: options?.fetchFn,
        feedsOverride: options?.feedsOverride,
      });
      return Response.json(result, { status: result.status === "skipped_existing" ? 409 : 200 });
    }

    return Response.json({ error: "Not found" }, { status: 404 });
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.error(
      JSON.stringify({
        event: "http_handler_error",
        path: safePathname(request.url),
        error: message,
      }),
    );
    return Response.json({ error: "Internal server error" }, { status: 500 });
  }
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    return handleFetchRequest(request, env, ctx);
  },

  async scheduled(controller: ScheduledController, env: Env, _ctx: ExecutionContext): Promise<void> {
    try {
      await runPollTick(env, {
        triggerMode: "cron",
        now: new Date(controller.scheduledTime),
      });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      console.error(
        JSON.stringify({
          event: "scheduled_handler_error",
          cron: controller.cron,
          error: message,
        }),
      );
      throw error;
    }
  },
} satisfies ExportedHandler<Env>;
