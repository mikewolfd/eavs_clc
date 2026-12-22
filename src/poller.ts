import { createHash, timingSafeEqual } from "node:crypto";
import { loadJsonFile } from "./csv-data.js";
import { type FeedHealthRow, type InMemoryWaitTimesStore, mockStore } from "./mock-storage.js";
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
} from "./normalize.js";

export const FEED_REGISTRY: FeedRegistry = loadJsonFile<FeedRegistry>("feeds.json");

const USER_AGENT = "eavs-clc-wait-time-poller/0.1 (+https://github.com/civictechdc/eavs_clc)";
const MAX_CONCURRENCY_CAP = 10;
const DEFAULT_TIMEOUT_MS = 5000;
const DEFAULT_MAX_RESPONSE_BYTES = 4 * 1024 * 1024;
const MAX_ARCGIS_PAGES = 5;
const PAGE_SIZE = 1000;

export type TriggerMode = "cron" | "manual_canary";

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
  store?: InMemoryWaitTimesStore;
}

interface ArcGisQueryResponse {
  features?: ArcGisFeature[];
  exceededTransferLimit?: boolean;
  error?: { code?: number; message?: string };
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

export function timingSafeEqualStrings(provided: string, expected: string): boolean {
  const providedHash = createHash("sha256").update(provided, "utf-8").digest();
  const expectedHash = createHash("sha256").update(expected, "utf-8").digest();
  return timingSafeEqual(providedHash, expectedHash);
}

async function readTextBounded(
  response: Response,
  maxRemainingBytes: number,
  deadlineMs?: number,
): Promise<{ text: string; bytesRead: number }> {
  if (!response.body) {
    throw new Error("Upstream response had an empty body stream.");
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let totalBytes = 0;

  try {
    while (true) {
      let readResult: Awaited<ReturnType<typeof reader.read>>;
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

  const combined = Buffer.concat(chunks, totalBytes);
  return {
    text: combined.toString("utf-8"),
    bytesRead: totalBytes,
  };
}

async function readJsonBounded<T>(
  response: Response,
  maxRemainingBytes: number,
  deadlineMs?: number,
): Promise<{ data: T; bytesRead: number }> {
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

function computeBackoffUntilUtc(now: Date, consecutiveFailures: number): string {
  const exponent = Math.max(0, Math.min(consecutiveFailures - 1, 4));
  const backoffMinutes = Math.min(60, 5 * 2 ** exponent);
  return new Date(now.getTime() + backoffMinutes * 60 * 1000).toISOString();
}

function persistFeedHealth(
  store: InMemoryWaitTimesStore,
  outcomes: readonly FeedPollOutcome[],
  now: Date,
): void {
  const nowIso = now.toISOString();
  for (const out of outcomes) {
    const prior: FeedHealthRow | undefined = store.feedHealth.get(out.feed_id);
    const nextFailures = out.ok ? 0 : (prior?.consecutive_failures ?? 0) + 1;
    const backoffUntil = out.ok ? null : computeBackoffUntilUtc(now, nextFailures);
    store.upsertFeedHealth({
      feed_id: out.feed_id,
      county_fips_2022: out.county_fips_2022,
      state_abbr: out.state_abbr,
      last_attempt_utc: nowIso,
      last_success_utc: out.ok ? nowIso : null,
      last_http_status: out.http_status,
      last_row_count: out.row_count,
      consecutive_failures: nextFailures,
      backoff_until_utc: backoffUntil,
      last_error: out.error,
    });
  }
}

export async function runPollTick(options: PollTickOptions): Promise<PollTickResult> {
  const store = options.store ?? mockStore;
  const now = options.now ?? new Date();
  const polledUtc = now.toISOString();
  const fetchFn = options.fetchFn ?? fetch;

  const activeWindow = store.getActiveWindow(polledUtc);
  let electionId: string | null = options.electionIdOverride ?? null;
  if (options.triggerMode === "cron") {
    if (!activeWindow) {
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
    electionId =
      electionId ||
      activeWindow?.election_id ||
      process.env.DEFAULT_ELECTION_ID ||
      "staging_canary";
  }

  const resolvedElectionDate =
    options.tenexElectionDateOverride ??
    resolveElectionDateFromWindow(
      activeWindow?.election_id ?? electionId,
      activeWindow?.window_end_utc ?? null,
    );
  const resolvedDashboardKind: TenexDashboardKind =
    options.tenexDashboardKindOverride ?? inferTenexDashboardKind(polledUtc, resolvedElectionDate);
  const tenexUrlContext: TenexUrlContext = {
    electionDate: resolvedElectionDate,
    dashboardKind: resolvedDashboardKind,
  };

  const r2Key = buildTickR2Key(electionId, now);
  const existingObj = store.headObject(r2Key);
  if (existingObj !== null) {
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

  const tierMode = process.env.POLL_TIER_MODE || FEED_REGISTRY.tier_mode_default;
  const candidateFeeds = options.feedsOverride ?? FEED_REGISTRY.feeds;
  const scopedFeeds =
    tierMode === "free_staging_canary"
      ? candidateFeeds.slice(0, FEED_REGISTRY.max_free_tier_feeds)
      : candidateFeeds;

  const isActiveElectionWindow = activeWindow !== null;
  const scheduleEligibleFeeds =
    isActiveElectionWindow || options.includeDisabledOffCycle === true
      ? scopedFeeds
      : scopedFeeds.filter((feed) => feed.poll_schedule !== "disabled_off_cycle");

  const activeFeeds = options.ignoreBackoff
    ? scheduleEligibleFeeds
    : scheduleEligibleFeeds.filter((feed) => {
        const health = store.feedHealth.get(feed.feed_id);
        if (!health?.backoff_until_utc) {
          return true;
        }
        return health.backoff_until_utc <= polledUtc;
      });

  const concurrency =
    options.concurrencyOverride ??
    parsePositiveInt(process.env.POLL_CONCURRENCY, MAX_CONCURRENCY_CAP, 1, MAX_CONCURRENCY_CAP);
  const timeoutMs =
    options.timeoutMsOverride ??
    parsePositiveInt(process.env.FEED_TIMEOUT_MS, DEFAULT_TIMEOUT_MS, 50, 30000);
  const maxResponseBytes =
    options.maxResponseBytesOverride ??
    parsePositiveInt(
      process.env.MAX_FEED_RESPONSE_BYTES,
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

  const putResult = store.putObjectIfAbsent(r2Key, gzipped, {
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
      gzip_bytes: gzipped.byteLength,
      outcomes: outcomes.map(({ records: _drop, ...summary }) => summary),
    };
  }

  persistFeedHealth(store, outcomes, now);
  store.insertPollTick({
    r2_key: r2Key,
    election_id: electionId,
    polled_utc: polledUtc,
    feeds_attempted: outcomes.length,
    feeds_succeeded: feedsSucceeded,
    feeds_failed: feedsFailed,
    total_records: allRecords.length,
    gzip_bytes: gzipped.byteLength,
    trigger_mode: options.triggerMode,
  });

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
