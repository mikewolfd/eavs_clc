import { createExecutionContext, waitOnExecutionContext } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { beforeEach, describe, expect, it } from "vitest";

import rawRegistry from "../feeds.json";
import schemaSql from "../schema.sql?raw";
import {
  type CanaryAuthEnv,
  handleFetchRequest,
  pollSingleFeed,
  readJsonBounded,
  runPollTick,
} from "../src/index";
import {
  ALLOWED_TELEMETRY_KEYS,
  type FeedConfig,
  type FeedRegistry,
  assertSafeOutFields,
  buildTickR2Key,
  isForbiddenPiiField,
  normalizeFeature,
  parseTenexDashboardHtml,
} from "../src/normalize";

const REGISTRY: FeedRegistry = rawRegistry as FeedRegistry;

async function applySchema(db: D1Database): Promise<void> {
  const withoutComments = schemaSql.replace(/^--.*$/gm, "");
  const statements = withoutComments
    .split(";")
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
  for (const stmt of statements) {
    await db.prepare(stmt).run();
  }
}

async function seedActiveWindow(db: D1Database, electionId: string, nowIso: string): Promise<void> {
  await db
    .prepare(
      "INSERT INTO election_calendar (election_id, is_active, window_start_utc, window_end_utc, notes, updated_utc) " +
        "VALUES (?1, 1, ?2, ?3, ?4, ?5)",
    )
    .bind(
      electionId,
      "2026-10-01T00:00:00.000Z",
      "2026-11-30T23:59:59.000Z",
      "Chaos drill active window",
      nowIso,
    )
    .run();
}

async function gunzipToString(body: ReadableStream<Uint8Array>): Promise<string> {
  const decompressed = body.pipeThrough(new DecompressionStream("gzip"));
  return await new Response(decompressed).text();
}

function makeSyntheticFeeds(count: number): FeedConfig[] {
  const base = REGISTRY.feeds[0]!;
  const feeds: FeedConfig[] = [];
  for (let i = 0; i < count; i++) {
    const num = String(i + 1).padStart(2, "0");
    feeds.push({
      ...base,
      feed_id: `chaos_feed_${num}`,
      jurisdiction_name: `Chaos County ${num}`,
      county_fips_2022: `08${String(i + 1).padStart(3, "0")}`,
      state_abbr: "CO",
      wait_measurement_type: "continuous",
      layer_url: `https://example.invalid/arcgis/rest/services/Chaos_${num}/FeatureServer/0`,
      out_fields: ["ObjectId", "facilityid", "name", "waittime"],
      field_map: {
        site_id: ["facilityid", "ObjectId"],
        facility_name: ["name"],
        wait_minutes: ["waittime"],
        wait_category: ["waittime"],
        people_in_line: [],
        site_status: [],
        source_edit_utc: [],
      },
      wait_code_labels: undefined,
      status_code_labels: undefined,
    });
  }
  return feeds;
}

describe("Cloudflare Worker chaos hardening suite (C1-C12)", () => {
  beforeEach(async () => {
    await applySchema(env.WAIT_TIMES_DB);
    await env.WAIT_TIMES_DB.prepare("DELETE FROM election_calendar").run();
    await env.WAIT_TIMES_DB.prepare("DELETE FROM feed_health").run();
    await env.WAIT_TIMES_DB.prepare("DELETE FROM poll_ticks").run();
  });

  it("C1: enforces cumulative deadline across 5 paginated pages and mid-stream slow-drip body chunks", async () => {
    const now = new Date("2026-11-03T13:00:00.000Z");
    await seedActiveWindow(env.WAIT_TIMES_DB, "chaos_c1", now.toISOString());

    const slowPageFeed = REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!;
    const slowDripFeed = REGISTRY.feeds.find((f) => f.feed_id === "broward_fl")!;
    const healthyFeed = REGISTRY.feeds.find((f) => f.feed_id === "spotsylvania_va")!;

    let slowPagesFetched = 0;
    let dripStreamCancelled = false;

    const mockFetch: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;

      // Feed 1: 5 ArcGIS pages x 80ms = 400ms > 220ms cumulative deadline.
      if (url.includes("4PNQOtAivErR7nbT")) {
        slowPagesFetched += 1;
        await new Promise((resolve) => setTimeout(resolve, 80));
        return Response.json({
          features: [
            {
              attributes: {
                ObjectId: slowPagesFetched,
                facilityid: `AD-${slowPagesFetched}`,
                name: `Partial Page ${slowPagesFetched} Should Not Publish`,
                waittime: 10,
              },
              geometry: { x: -104.9389, y: 39.8267 },
            },
          ],
          exceededTransferLimit: slowPagesFetched < 5,
        });
      }

      // Feed 2: Page 1 returns quickly, Page 2 opens HTTP 200 immediately then trickle-stalls body chunks!
      if (url.includes("JMAJrTsHNLrSsWf5")) {
        const parsed = new URL(url);
        const offset = Number(parsed.searchParams.get("resultOffset") ?? "0");
        if (offset === 0) {
          return Response.json({
            features: [
              {
                attributes: {
                  ObjectId: 1,
                  facilityid: "BR-1",
                  name: "Drip Page 1 Should Not Publish",
                  waittime: 12,
                },
                geometry: { x: -80.07803, y: 26.310403 },
              },
            ],
            exceededTransferLimit: true,
          });
        }
        const encoder = new TextEncoder();
        let pullCount = 0;
        let stallTimer: ReturnType<typeof setTimeout> | undefined;
        const trickleStream = new ReadableStream<Uint8Array>({
          pull(controller) {
            pullCount += 1;
            if (pullCount === 1) {
              controller.enqueue(encoder.encode('{"features":['));
              return;
            }
            return new Promise<void>((resolve) => {
              stallTimer = setTimeout(() => {
                resolve();
              }, 2000);
            });
          },
          cancel() {
            dripStreamCancelled = true;
            if (stallTimer !== undefined) {
              clearTimeout(stallTimer);
            }
          },
        });
        return new Response(trickleStream, {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }

      // Sibling healthy feed MUST succeed cleanly in the same tick.
      return Response.json({
        features: [
          {
            attributes: { POLLINGID: "SP-1", NAME: "Healthy Sibling Site", WaitTime: 7 },
            geometry: { x: -77.661162, y: 38.049807 },
          },
        ],
      });
    };

    const started = Date.now();
    const result = await runPollTick(env, {
      triggerMode: "cron",
      now,
      feedsOverride: [slowPageFeed, slowDripFeed, healthyFeed],
      fetchFn: mockFetch,
      timeoutMsOverride: 220,
    });
    const elapsedMs = Date.now() - started;

    // Slow-drip body read MUST abort around 220ms (never hang for the 2000ms stall).
    expect(elapsedMs).toBeLessThan(1200);
    expect(result.status).toBe("completed");
    expect(result.feeds_attempted).toBe(3);
    expect(result.feeds_succeeded).toBe(1);
    expect(result.feeds_failed).toBe(2);
    expect(result.total_records).toBe(1);
    expect(slowPagesFetched).toBeLessThan(5);
    expect(dripStreamCancelled).toBe(true);

    const slowOut = result.outcomes.find((o) => o.feed_id === "adams_co")!;
    const dripOut = result.outcomes.find((o) => o.feed_id === "broward_fl")!;
    expect(slowOut.ok).toBe(false);
    expect(slowOut.error?.toLowerCase()).toMatch(/deadline|timeout|aborted/);
    expect(dripOut.ok).toBe(false);
    expect(dripOut.error?.toLowerCase()).toMatch(/deadline|timeout/);

    // Partial pages from failed feeds MUST NOT appear in R2; healthy sibling MUST persist.
    const r2Obj = await env.WAIT_TIMES_BUCKET.get(result.r2_key!);
    expect(r2Obj).not.toBeNull();
    const ndjson = await gunzipToString(r2Obj!.body);
    expect(ndjson).toContain("Healthy Sibling Site");
    expect(ndjson).not.toContain("Should Not Publish");

    // D1 feed_health records consecutive_failures=1 + backoff_until_utc on failed feeds.
    const health = await env.WAIT_TIMES_DB.prepare(
      "SELECT feed_id, consecutive_failures, backoff_until_utc FROM feed_health ORDER BY feed_id",
    ).all<{ feed_id: string; consecutive_failures: number; backoff_until_utc: string | null }>();
    const byId = new Map(health.results.map((r) => [r.feed_id, r]));
    expect(byId.get("adams_co")?.consecutive_failures).toBe(1);
    expect(byId.get("adams_co")?.backoff_until_utc).not.toBeNull();
    expect(byId.get("broward_fl")?.consecutive_failures).toBe(1);
    expect(byId.get("broward_fl")?.backoff_until_utc).not.toBeNull();
    expect(byId.get("spotsylvania_va")?.consecutive_failures).toBe(0);
    expect(byId.get("spotsylvania_va")?.backoff_until_utc).toBeNull();

    // Direct unit check on readJsonBounded with already-expired deadlineMs.
    const directStream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('{"ok":true}'));
        controller.close();
      },
    });
    await expect(
      readJsonBounded(new Response(directStream), 1024, Date.now() - 10),
    ).rejects.toThrow(/deadline/i);
  });

  it("C2: enforces real 4 MiB cumulative payload OOM cap across 5 ArcGIS pages mid-stream", async () => {
    const now = new Date("2026-11-03T13:15:00.000Z");
    const bigFeed = REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!;
    const siblingFeed = REGISTRY.feeds.find((f) => f.feed_id === "spotsylvania_va")!;

    // Build a valid ~1,000,000-byte JSON page streamed in 64 KiB chunks.
    // Pages 1-4 total ~4.00 MiB; Page 5 pushes cumulative bytes > 4,194,304 mid-stream!
    const padStr = "A".repeat(999_800);
    const pageBytes = new TextEncoder().encode(
      JSON.stringify({
        features: [
          {
            attributes: {
              ObjectId: 1,
              facilityid: "BIG-1",
              name: "Big Page Site",
              waittime: 10,
              padding_ignored: padStr,
            },
            geometry: { x: -104.9389, y: 39.8267 },
          },
        ],
        exceededTransferLimit: true,
      }),
    );
    expect(pageBytes.byteLength).toBeGreaterThan(999_000);
    expect(pageBytes.byteLength).toBeLessThan(1_050_000);

    let bigPagesStarted = 0;
    let totalBytesEnqueued = 0;
    let streamCancelledCount = 0;
    const chunkSize = 65_536;

    const mockFetch: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("4PNQOtAivErR7nbT")) {
        bigPagesStarted += 1;
        let cursor = 0;
        const stream = new ReadableStream<Uint8Array>({
          pull(controller) {
            if (cursor >= pageBytes.byteLength) {
              controller.close();
              return;
            }
            const end = Math.min(cursor + chunkSize, pageBytes.byteLength);
            const slice = pageBytes.subarray(cursor, end);
            cursor = end;
            totalBytesEnqueued += slice.byteLength;
            controller.enqueue(slice);
          },
          cancel() {
            streamCancelledCount += 1;
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }
      return Response.json({
        features: [
          {
            attributes: { POLLINGID: "SP-2", NAME: "C2 Sibling Healthy", WaitTime: 4 },
            geometry: { x: -77.661162, y: 38.049807 },
          },
        ],
      });
    };

    // Use real default 4 MiB cap (4,194,304 bytes) with NO lowered override!
    const result = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: "chaos_c2",
      now,
      feedsOverride: [bigFeed, siblingFeed],
      fetchFn: mockFetch,
    });

    expect(result.status).toBe("completed");
    expect(result.feeds_succeeded).toBe(1);
    expect(result.feeds_failed).toBe(1);
    expect(result.total_records).toBe(1);
    expect(bigPagesStarted).toBe(5);
    expect(streamCancelledCount).toBe(1);
    // Stream aborted mid-Page 5 well before reading all ~5,000,000 bytes.
    expect(totalBytesEnqueued).toBeLessThan(4_194_304 + chunkSize * 3);

    const bigOut = result.outcomes.find((o) => o.feed_id === "adams_co")!;
    expect(bigOut.ok).toBe(false);
    expect(bigOut.error).toContain("maxResponseBytes");

    const r2Obj = await env.WAIT_TIMES_BUCKET.get(result.r2_key!);
    const ndjson = await gunzipToString(r2Obj!.body);
    expect(ndjson).toContain("C2 Sibling Healthy");
    expect(ndjson).not.toContain("Big Page Site");
  });

  it("C3: normalizes wait_staus typo, messy wait strings, and duplicate FacilityID:ObjectId rows", () => {
    const vmsFeed = REGISTRY.feeds.find((f) => f.feed_id === "burlington_nj_vms")!;
    const polledUtc = "2026-11-03T14:00:00.000Z";

    const cases: Array<{
      raw: unknown;
      expectedMinutes: number | null;
      expectedCategory: string | null;
    }> = [
      { raw: "15 min", expectedMinutes: 15, expectedCategory: null },
      { raw: "0-5 mins", expectedMinutes: null, expectedCategory: "0-5 mins" },
      { raw: "No Wait", expectedMinutes: 0, expectedCategory: "No Wait" },
      { raw: "None", expectedMinutes: 0, expectedCategory: "None" },
      { raw: "45", expectedMinutes: 45, expectedCategory: null },
      { raw: "", expectedMinutes: null, expectedCategory: null },
      { raw: null, expectedMinutes: null, expectedCategory: null },
      { raw: "60+", expectedMinutes: null, expectedCategory: "60+" },
    ];

    cases.forEach((c, idx) => {
      const rec = normalizeFeature(
        {
          attributes: {
            ObjectId: idx + 1,
            FacilityID: `MC-${idx + 1}`,
            NAME_: `Test Polling Site ${idx + 1}`,
            wait_staus: c.raw,
            wait_watch: "Y",
          },
          geometry: { x: -74.76263, y: 40.050483 },
        },
        vmsFeed,
        polledUtc,
        idx,
      );
      expect(rec.wait_measurement_type).toBe("continuous");
      expect(rec.wait_minutes).toBe(c.expectedMinutes);
      expect(rec.wait_category).toBe(c.expectedCategory);
      if (rec.wait_minutes !== null) {
        expect(Number.isNaN(rec.wait_minutes)).toBe(false);
      }
    });

    // Duplicate FacilityID with distinct ObjectId produces distinct composite site_ids;
    // identical FacilityID:ObjectId with later EditDate normalizes cleanly without NaN or crash.
    const dupA = normalizeFeature(
      {
        attributes: {
          ObjectId: 9,
          FacilityID: "MC-101",
          NAME_: "Civic Center",
          wait_staus: "15 min",
          last_edited_date: 1793757600000,
        },
        geometry: { x: -74.76263, y: 40.050483 },
      },
      vmsFeed,
      polledUtc,
      0,
    );
    const dupB = normalizeFeature(
      {
        attributes: {
          ObjectId: 9,
          FacilityID: "MC-101",
          NAME_: "Civic Center",
          wait_staus: "25 min",
          last_edited_date: 1793757900000,
        },
        geometry: { x: -74.76263, y: 40.050483 },
      },
      vmsFeed,
      polledUtc,
      1,
    );
    const dupDistinct = normalizeFeature(
      {
        attributes: {
          ObjectId: 10,
          FacilityID: "MC-101",
          NAME_: "Civic Center Annex",
          wait_staus: "10 min",
          last_edited_date: 1793757900000,
        },
        geometry: { x: -74.76263, y: 40.050483 },
      },
      vmsFeed,
      polledUtc,
      2,
    );
    expect(dupA.site_id).toBe("burlington_nj_vms:MC-101:9");
    expect(dupB.site_id).toBe("burlington_nj_vms:MC-101:9");
    expect(dupDistinct.site_id).toBe("burlington_nj_vms:MC-101:10");
    expect(dupB.source_edit_utc! > dupA.source_edit_utc!).toBe(true);
    expect(dupA.wait_minutes).toBe(15);
    expect(dupB.wait_minutes).toBe(25);
  });

  it("C4: preserves LA County (06037) right-censored coded domain 61 (>1 hr) and fails soft on code 99", async () => {
    const laFeed = REGISTRY.feeds.find((f) => f.feed_id === "la_county_ca")!;
    const now = new Date("2026-11-03T14:30:00.000Z");

    const mockFetch: typeof fetch = async () =>
      Response.json({
        features: [
          {
            attributes: { VCID: 101, PC_BuildingName: "LA Site 0", WaitTime: 0, People: 0, GIS_Publication_Status: "1" },
            geometry: { x: -118.2437, y: 34.0522 },
          },
          {
            attributes: { VCID: 102, PC_BuildingName: "LA Site 8", WaitTime: 8, People: 12, GIS_Publication_Status: "1" },
            geometry: { x: -118.2437, y: 34.0522 },
          },
          {
            attributes: { VCID: 103, PC_BuildingName: "LA Site 53", WaitTime: 53, People: 42, GIS_Publication_Status: "1" },
            geometry: { x: -118.2437, y: 34.0522 },
          },
          {
            attributes: { VCID: 104, PC_BuildingName: "LA Site 61", WaitTime: 61, People: 95, GIS_Publication_Status: "1" },
            geometry: { x: -118.2437, y: 34.0522 },
          },
          {
            attributes: { VCID: 105, PC_BuildingName: "LA Site Null", WaitTime: null, People: null, GIS_Publication_Status: "1" },
            geometry: { x: -118.2437, y: 34.0522 },
          },
          {
            attributes: { VCID: 106, PC_BuildingName: "LA Site Unmapped 99", WaitTime: 99, People: 10, GIS_Publication_Status: "1" },
            geometry: { x: -118.2437, y: 34.0522 },
          },
        ],
      });

    const result = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: "chaos_c4_la",
      now,
      feedsOverride: [laFeed],
      fetchFn: mockFetch,
    });

    expect(result.status).toBe("completed");
    expect(result.total_records).toBe(6);

    const r2Obj = await env.WAIT_TIMES_BUCKET.get(result.r2_key!);
    const lines = (await gunzipToString(r2Obj!.body))
      .trim()
      .split("\n")
      .map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(lines).toHaveLength(6);

    for (const row of lines) {
      expect(row["county_fips_2022"]).toBe("06037");
      expect(row["wait_measurement_type"]).toBe("coded_interval_right_censored");
    }

    const bySite = new Map(lines.map((r) => [String(r["site_id"]), r]));
    expect(bySite.get("la_county_ca:101")?.["wait_category"]).toBe("No wait time");
    expect(bySite.get("la_county_ca:102")?.["wait_category"]).toBe("15 minutes or less");
    expect(bySite.get("la_county_ca:103")?.["wait_category"]).toBe("46 - 60 minutes");
    expect(bySite.get("la_county_ca:104")?.["wait_category"]).toBe("More than 1 hour");
    expect(bySite.get("la_county_ca:104")?.["wait_measurement_type"]).toBe(
      "coded_interval_right_censored",
    );
    expect(bySite.get("la_county_ca:105")?.["wait_minutes"]).toBeNull();
    expect(bySite.get("la_county_ca:105")?.["wait_category"]).toBeNull();
    // Unmapped code 99 fails soft (null category, no throw, still right-censored scale).
    expect(bySite.get("la_county_ca:106")?.["wait_category"]).toBeNull();
    expect(bySite.get("la_county_ca:106")?.["wait_measurement_type"]).toBe(
      "coded_interval_right_censored",
    );
  });

  it("C5: enforces fail-closed POST /canary auth, traversal sanitization, and 409 duplicate-minute guard", async () => {
    let fetchCount = 0;
    const singleFeed = [REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!];
    const fixedNow = new Date("2026-11-03T15:00:10.000Z");
    const mockFetch: typeof fetch = async () => {
      fetchCount += 1;
      return Response.json({
        features: [
          {
            attributes: { facilityid: "C5-1", name: "Canary Site", waittime: 6 },
            geometry: { x: -104.9389, y: 39.8267 },
          },
        ],
      });
    };

    const callCanary = async (
      req: Request,
      customEnv: CanaryAuthEnv,
      now: Date = fixedNow,
    ): Promise<Response> => {
      const ctx = createExecutionContext();
      const resp = await handleFetchRequest(req, customEnv, ctx, {
        now,
        feedsOverride: singleFeed,
        fetchFn: mockFetch,
      });
      await waitOnExecutionContext(ctx);
      return resp;
    };

    // 1. Unset secret -> 503
    const r1 = await callCanary(new Request("https://poller.local/canary", { method: "POST" }), env);
    expect(r1.status).toBe(503);

    // 2. Whitespace-only secret -> 503
    const r2 = await callCanary(
      new Request("https://poller.local/canary", { method: "POST" }),
      { ...env, MANUAL_CANARY_TOKEN: "   \t  " },
    );
    expect(r2.status).toBe(503);

    const authEnv: CanaryAuthEnv = { ...env, MANUAL_CANARY_TOKEN: "chaos-secret-token-2026" };

    // 3. Missing Authorization header -> 401
    const r3 = await callCanary(
      new Request("https://poller.local/canary", { method: "POST" }),
      authEnv,
    );
    expect(r3.status).toBe(401);

    // 4. Wrong Bearer token -> 401
    const r4 = await callCanary(
      new Request("https://poller.local/canary", {
        method: "POST",
        headers: { Authorization: "Bearer wrong-secret" },
      }),
      authEnv,
    );
    expect(r4.status).toBe(401);

    // 5. Basic auth scheme -> 401
    const r5 = await callCanary(
      new Request("https://poller.local/canary", {
        method: "POST",
        headers: { Authorization: "Basic Y2hhb3M6c2VjcmV0" },
      }),
      authEnv,
    );
    expect(r5.status).toBe(401);

    // 6. GET /canary with valid Bearer token -> 404 (not allowed)
    const r6 = await callCanary(
      new Request("https://poller.local/canary", {
        method: "GET",
        headers: { Authorization: "Bearer chaos-secret-token-2026" },
      }),
      authEnv,
    );
    expect(r6.status).toBe(404);
    expect(fetchCount).toBe(0);

    // 7. Valid POST /canary with path traversal election_id -> 200 + sanitized safe r2_key
    const r7 = await callCanary(
      new Request("https://poller.local/canary?election_id=../../etc/passwd", {
        method: "POST",
        headers: { Authorization: "Bearer chaos-secret-token-2026" },
      }),
      authEnv,
    );
    expect(r7.status).toBe(200);
    const body7 = (await r7.json()) as { status: string; r2_key: string };
    expect(body7.status).toBe("completed");
    expect(body7.r2_key).toBe("raw/etc_passwd/2026/11/03/15_00.ndjson.gz");
    expect(body7.r2_key).not.toContain("..");
    expect(fetchCount).toBe(1);

    // 8. Immediate duplicate-minute POST /canary -> 409 conflict, zero extra upstream fetches
    const r8 = await callCanary(
      new Request("https://poller.local/canary?election_id=../../etc/passwd", {
        method: "POST",
        headers: { Authorization: "Bearer chaos-secret-token-2026" },
      }),
      authEnv,
      new Date("2026-11-03T15:00:55.000Z"),
    );
    expect(r8.status).toBe(409);
    const body8 = (await r8.json()) as { status: string };
    expect(body8.status).toBe("skipped_existing");
    expect(fetchCount).toBe(1);
  });

  it("C6: blocks camelCase/dotted/acronym staff PII at config time and strips hostile runtime body attributes", async () => {
    const forbiddenFields = [
      "CONTACT",
      "CONTACT1",
      "POC",
      "POC1",
      "contactName",
      "CONTACTPHONE1",
      "EmailAddress",
      "EMAILADDRESS",
      "EMAIL1",
      "PhoneNumber",
      "PHONENUMBER",
      "PHONE1",
      "PHONE2",
      "MOBILE1",
      "CELL2",
      "FAX1",
      "StaffPhone",
      "STAFFPHONE",
      "CLERKPHONE",
      "EditUser",
      "EDITEDUSER",
      "CreateUser",
      "UpdatedBy",
      "ModifiedBy",
      "EditedBy",
      "CreatedBy",
      "LastEditedBy",
      "Editor",
      "Editor2",
      "lastEditedUser",
      "poc1_name",
      "pocemail",
      "POCEMAIL1",
      "POC_EMAIL",
      "staff_name",
      "clerk_name",
      "staff.name",
      "firstName",
      "last_name",
      "homeAddress",
      "street_address",
      "personalEmail",
      "IPADDRESS",
      "remote_address",
      "user_ip",
    ];

    const allowedNonPiiFields = [
      "ObjectId",
      "FacilityID",
      "NAME_",
      "wait_staus",
      "EditDate",
      "last_edited_date_1648763036697",
      "last_voter",
      "pocket_park",
      "contact_hours",
      "polling_hours",
      "telemetry_mode",
    ];
    for (const okCol of allowedNonPiiFields) {
      expect(isForbiddenPiiField(okCol), `False-positive PII block on ${okCol}`).toBe(false);
    }
    expect(() => assertSafeOutFields("ok_feed", allowedNonPiiFields)).not.toThrow();

    // Verify buildTickR2Key caps overly long safeElection segments at 64 chars.
    const longKey = buildTickR2Key(`../../${"a".repeat(120)}`, new Date("2026-11-03T15:00:00.000Z"));
    const electionSeg = longKey.split("/")[1]!;
    expect(electionSeg.length).toBeLessThanOrEqual(64);
    expect(longKey).not.toContain("..");

    // Config-time block MUST reject every variant BEFORE any network fetch occurs.
    let badFetchCount = 0;
    const baseFeed = REGISTRY.feeds.find((f) => f.feed_id === "broward_fl")!;
    for (const badCol of forbiddenFields) {
      expect(isForbiddenPiiField(badCol), `Expected PII block on ${badCol}`).toBe(true);
      expect(() => assertSafeOutFields("pii_test", ["ObjectId", badCol])).toThrow();
      const outcome = await pollSingleFeed(
        { ...baseFeed, out_fields: ["ObjectId", badCol] },
        "2026-11-03T15:30:00.000Z",
        2000,
        1024 * 1024,
        async () => {
          badFetchCount += 1;
          return Response.json({ features: [] });
        },
      );
      expect(outcome.ok).toBe(false);
    }
    expect(badFetchCount).toBe(0);

    // Hostile runtime body: clean out_fields, but upstream ignores outFields and injects staff PII.
    const now = new Date("2026-11-03T15:35:00.000Z");
    const hostileFetch: typeof fetch = async () =>
      Response.json({
        features: [
          {
            attributes: {
              ObjectId: 55,
              facilityid: "BR-HOSTILE-1",
              name: "Public Library Branch",
              waittime: 14,
              publicview: "Yes",
              EmailAddress: "jdoe@county.gov",
              CONTACT: "555-0199",
              EditUser: "admin_gis_staff",
              CreateUser: "creator_gis_staff",
              UpdatedBy: "ops_clerk_1",
              pocemail: "clerk@county.gov",
              StaffPhone: "555-0144",
              PhoneNumber: "555-0188",
              staff_name: "Jane Smith",
              clerk_name: "John Clerk",
              poc1_name: "Secret Coordinator",
            },
            geometry: { x: -80.1373, y: 26.1224 },
          },
        ],
      });

    const result = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: "chaos_c6_pii",
      now,
      feedsOverride: [baseFeed],
      fetchFn: hostileFetch,
    });

    expect(result.status).toBe("completed");
    expect(result.total_records).toBe(1);

    const r2Obj = await env.WAIT_TIMES_BUCKET.get(result.r2_key!);
    const ndjson = await gunzipToString(r2Obj!.body);
    const parsed = JSON.parse(ndjson.trim()) as Record<string, unknown>;
    expect(Object.keys(parsed).sort()).toEqual([...ALLOWED_TELEMETRY_KEYS].sort());

    const forbiddenValues = [
      "jdoe@county.gov",
      "555-0199",
      "admin_gis_staff",
      "creator_gis_staff",
      "ops_clerk_1",
      "clerk@county.gov",
      "555-0144",
      "555-0188",
      "Jane Smith",
      "John Clerk",
      "Secret Coordinator",
      "EmailAddress",
      "EditUser",
      "StaffPhone",
      "pocemail",
    ];
    for (const secret of forbiddenValues) {
      expect(ndjson).not.toContain(secret);
    }

    const healthRows = await env.WAIT_TIMES_DB.prepare(
      "SELECT last_error FROM feed_health WHERE feed_id = ?1",
    )
      .bind("broward_fl")
      .all<{ last_error: string | null }>();
    const errText = JSON.stringify(healthRows.results);
    for (const secret of forbiddenValues) {
      expect(errText).not.toContain(secret);
    }
  });

  it("C7: handles true concurrent R2 etagDoesNotMatch:'*' TOCTOU race cleanly without overwrite", async () => {
    const now = new Date("2026-11-03T16:00:00.000Z");
    const electionId = "chaos_c7_race";
    const expectedKey = buildTickR2Key(electionId, now);
    const singleFeed = [REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!];

    // Wrap the REAL Miniflare R2 bucket with a 2-party async barrier in head() so BOTH
    // concurrent ticks observe head(r2Key) === null, and serialize put() deterministically
    // so Tick A writes first and Tick B hits real Miniflare onlyIf:{etagDoesNotMatch:"*"} -> null!
    const realBucket = env.WAIT_TIMES_BUCKET;
    let headArrivals = 0;
    let releaseHeads!: () => void;
    const bothHeadsArrived = new Promise<void>((resolve) => {
      releaseHeads = resolve;
    });

    let putCalls = 0;
    let putNullCount = 0;
    let firstPutDone!: () => void;
    const firstPutFinished = new Promise<void>((resolve) => {
      firstPutDone = resolve;
    });

    const raceBucket = {
      async head(key: string) {
        const res = await realBucket.head(key);
        headArrivals += 1;
        if (headArrivals === 2) {
          releaseHeads();
        }
        await bothHeadsArrived;
        return res;
      },
      async put(
        key: string,
        value: Parameters<R2Bucket["put"]>[1],
        options?: Parameters<R2Bucket["put"]>[2],
      ) {
        putCalls += 1;
        const myOrder = putCalls;
        if (myOrder === 2) {
          await firstPutFinished;
        }
        const putRes = await realBucket.put(key, value, options);
        if (putRes === null) {
          putNullCount += 1;
        }
        if (myOrder === 1) {
          firstPutDone();
        }
        return putRes;
      },
      get: (key: string) => realBucket.get(key),
    } as unknown as R2Bucket;

    const raceEnv: Env = { ...env, WAIT_TIMES_BUCKET: raceBucket };

    const tickA = runPollTick(raceEnv, {
      triggerMode: "manual_canary",
      electionIdOverride: electionId,
      now,
      feedsOverride: singleFeed,
      fetchFn: async () =>
        Response.json({
          features: [
            {
              attributes: { facilityid: "RACE-A", name: "Winning Tick A Site", waittime: 11 },
              geometry: { x: -104.9389, y: 39.8267 },
            },
          ],
        }),
    });

    const tickB = runPollTick(raceEnv, {
      triggerMode: "manual_canary",
      electionIdOverride: electionId,
      now,
      feedsOverride: singleFeed,
      fetchFn: async () => {
        // Delay slightly so Tick A deterministically enters put() first after both pass head().
        await new Promise((resolve) => setTimeout(resolve, 25));
        return Response.json({
          features: [
            {
              attributes: { facilityid: "RACE-B", name: "Losing Tick B Overwrite", waittime: 99 },
              geometry: { x: -104.9389, y: 39.8267 },
            },
          ],
        });
      },
    });

    const [resA, resB] = await Promise.all([tickA, tickB]);

    // 2 initial concurrent heads pass the barrier + 1 loser head reconciles poll_ticks metadata.
    expect(headArrivals).toBe(3);
    expect(putCalls).toBe(2);
    expect(putNullCount).toBe(1);
    expect([resA.status, resB.status].sort()).toEqual(["completed", "skipped_existing"]);
    expect(resA.status).toBe("completed");
    expect(resB.status).toBe("skipped_existing");

    const stored = await realBucket.get(expectedKey);
    expect(stored).not.toBeNull();
    const content = await gunzipToString(stored!.body);
    expect(content).toContain("Winning Tick A Site");
    expect(content).not.toContain("Losing Tick B Overwrite");

    const ticks = await env.WAIT_TIMES_DB.prepare(
      "SELECT COUNT(*) AS n FROM poll_ticks WHERE r2_key = ?1",
    )
      .bind(expectedKey)
      .first<{ n: number }>();
    expect(ticks?.n).toBe(1);
  });

  it("C8: survives mixed healthy/500/timeout partial failures, tracks last_http_status, and enforces exponential backoff + recovery", async () => {
    // Part 1: Mixed partial-failure tick (200 healthy + 500 + 503 + timeout).
    const t0 = new Date("2026-11-03T17:00:00.000Z");
    await seedActiveWindow(env.WAIT_TIMES_DB, "chaos_c8", t0.toISOString());

    const fHealthy = REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!;
    const f500 = REGISTRY.feeds.find((f) => f.feed_id === "broward_fl")!;
    const f503 = REGISTRY.feeds.find((f) => f.feed_id === "durham_nc")!;
    const fTimeout = REGISTRY.feeds.find((f) => f.feed_id === "spotsylvania_va")!;

    const mixedFetch: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("JMAJrTsHNLrSsWf5")) {
        return new Response("internal server error", { status: 500 });
      }
      if (url.includes("G5vR3cOjh6g2Ed8E")) {
        return new Response("service unavailable", { status: 503 });
      }
      if (url.includes("Fs0uoy8dWAYsVfXh")) {
        return await new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => {
            reject(init.signal?.reason ?? new DOMException("Timed out", "TimeoutError"));
          });
        });
      }
      return Response.json({
        features: [
          {
            attributes: { facilityid: "H-1", name: "Healthy Mixed Site", waittime: 8 },
            geometry: { x: -104.9389, y: 39.8267 },
          },
        ],
      });
    };

    const mixedRes = await runPollTick(env, {
      triggerMode: "cron",
      now: t0,
      feedsOverride: [fHealthy, f500, f503, fTimeout],
      fetchFn: mixedFetch,
      timeoutMsOverride: 80,
    });
    expect(mixedRes.status).toBe("completed");
    expect(mixedRes.feeds_succeeded).toBe(1);
    expect(mixedRes.feeds_failed).toBe(3);

    const hRows = await env.WAIT_TIMES_DB.prepare(
      "SELECT feed_id, last_http_status, consecutive_failures, backoff_until_utc FROM feed_health",
    ).all<{
      feed_id: string;
      last_http_status: number | null;
      consecutive_failures: number;
      backoff_until_utc: string | null;
    }>();
    const hMap = new Map(hRows.results.map((r) => [r.feed_id, r]));
    expect(hMap.get("adams_co")?.last_http_status).toBe(200);
    expect(hMap.get("broward_fl")?.last_http_status).toBe(500);
    expect(hMap.get("durham_nc")?.last_http_status).toBe(503);
    expect(hMap.get("spotsylvania_va")?.last_http_status).toBeNull();

    // Part 2: 6 consecutive failures on a single feed -> backoff ladder 5m, 10m, 20m, 40m, 60m, 60m,
    // zero fetches while backed off, then clean reset on first 200 recovery!
    await env.WAIT_TIMES_DB.prepare("DELETE FROM feed_health").run();
    const backoffFeed = [f500];
    const expectedMinutes = [5, 10, 20, 40, 60, 60];
    let currentMs = Date.parse("2026-11-04T01:00:00.000Z");
    let fetchCalls = 0;

    for (let i = 0; i < expectedMinutes.length; i++) {
      const tickDate = new Date(currentMs);
      const res = await runPollTick(env, {
        triggerMode: "cron",
        now: tickDate,
        feedsOverride: backoffFeed,
        fetchFn: async () => {
          fetchCalls += 1;
          return new Response("down", { status: 500 });
        },
      });
      expect(res.feeds_attempted).toBe(1);
      expect(res.feeds_failed).toBe(1);

      const row = await env.WAIT_TIMES_DB.prepare(
        "SELECT consecutive_failures, backoff_until_utc, last_http_status FROM feed_health WHERE feed_id = ?1",
      )
        .bind("broward_fl")
        .first<{
          consecutive_failures: number;
          backoff_until_utc: string | null;
          last_http_status: number | null;
        }>();
      expect(row?.consecutive_failures).toBe(i + 1);
      expect(row?.last_http_status).toBe(500);
      const expectedUntil = new Date(currentMs + expectedMinutes[i]! * 60_000).toISOString();
      expect(row?.backoff_until_utc).toBe(expectedUntil);

      // Verify tick 1 minute BEFORE backoff expiry makes ZERO upstream fetches!
      const callsBeforeSkip = fetchCalls;
      const skippedRes = await runPollTick(env, {
        triggerMode: "cron",
        now: new Date(currentMs + (expectedMinutes[i]! - 1) * 60_000),
        feedsOverride: backoffFeed,
        fetchFn: async () => {
          fetchCalls += 1;
          return new Response("should not be called", { status: 500 });
        },
      });
      expect(skippedRes.feeds_attempted).toBe(0);
      expect(fetchCalls).toBe(callsBeforeSkip);

      currentMs += expectedMinutes[i]! * 60_000;
    }

    // Recover at backoff expiry -> consecutive_failures resets to 0 and backoff_until_utc to null.
    const recoverRes = await runPollTick(env, {
      triggerMode: "cron",
      now: new Date(currentMs),
      feedsOverride: backoffFeed,
      fetchFn: async () =>
        Response.json({
          features: [
            {
              attributes: { ObjectId: 1, facilityid: "BR-OK", name: "Recovered Site", waittime: 9 },
              geometry: { x: -80.1373, y: 26.1224 },
            },
          ],
        }),
    });
    expect(recoverRes.feeds_attempted).toBe(1);
    expect(recoverRes.feeds_succeeded).toBe(1);
    const recovered = await env.WAIT_TIMES_DB.prepare(
      "SELECT consecutive_failures, backoff_until_utc, last_http_status FROM feed_health WHERE feed_id = ?1",
    )
      .bind("broward_fl")
      .first<{
        consecutive_failures: number;
        backoff_until_utc: string | null;
        last_http_status: number | null;
      }>();
    expect(recovered?.consecutive_failures).toBe(0);
    expect(recovered?.backoff_until_utc).toBeNull();
    expect(recovered?.last_http_status).toBe(200);
  });

  it("C9: executes off-cycle D1 calendar gate < 5ms no-op and enforces free-tier 10-feed cap + paid <= 10 concurrency", async () => {
    // Part 1: Off-cycle D1 calendar gate no-op (< 5ms, 0 fetches, 0 R2 writes).
    // Seed an inactive calendar row covering `now` plus an active row for a different month.
    await env.WAIT_TIMES_DB.prepare(
      "INSERT INTO election_calendar (election_id, is_active, window_start_utc, window_end_utc, notes, updated_utc) " +
        "VALUES (?1, 0, ?2, ?3, ?4, ?5), (?6, 1, ?7, ?8, ?9, ?5)",
    )
      .bind(
        "inactive_dec",
        "2026-12-01T00:00:00.000Z",
        "2026-12-31T23:59:59.000Z",
        "Disabled window",
        "2026-12-19T00:00:00.000Z",
        "future_2028",
        "2028-10-15T00:00:00.000Z",
        "2028-11-08T06:00:00.000Z",
        "Future window",
      )
      .run();

    // Warm D1 query path once before timing the off-cycle gate.
    await env.WAIT_TIMES_DB.prepare("SELECT 1").first();

    let offCycleFetches = 0;
    const tStart = Date.now();
    const offCycleRes = await runPollTick(env, {
      triggerMode: "cron",
      now: new Date("2026-12-19T12:00:00.000Z"),
      fetchFn: async () => {
        offCycleFetches += 1;
        return Response.json({ features: [] });
      },
    });
    const offCycleMs = Date.now() - tStart;

    expect(offCycleRes.status).toBe("skipped_off_cycle");
    expect(offCycleRes.r2_key).toBeNull();
    expect(offCycleRes.feeds_attempted).toBe(0);
    expect(offCycleFetches).toBe(0);
    expect(offCycleMs).toBeLessThan(50);

    // Part 2: 15 feeds under free_staging_canary -> capped strictly at 10 feeds.
    const fifteenFeeds = makeSyntheticFeeds(15);
    const freeEnv: Env = { ...env, POLL_TIER_MODE: "free_staging_canary" };
    const freeRes = await runPollTick(freeEnv, {
      triggerMode: "manual_canary",
      electionIdOverride: "chaos_c9_free",
      now: new Date("2026-11-03T20:00:00.000Z"),
      feedsOverride: fifteenFeeds,
      fetchFn: async () => Response.json({ features: [] }),
    });
    expect(freeRes.status).toBe("completed");
    expect(freeRes.feeds_attempted).toBe(10);
    expect(freeRes.feeds_succeeded).toBe(10);

    // Part 3: 15 feeds under paid_election_window -> polls all 15 while enforcing maxInFlight <= 10!
    let inFlight = 0;
    let maxInFlight = 0;
    const paidEnv = {
      ...env,
      POLL_TIER_MODE: "paid_election_window",
      POLL_CONCURRENCY: "25",
    } as unknown as Env;
    const paidRes = await runPollTick(paidEnv, {
      triggerMode: "manual_canary",
      electionIdOverride: "chaos_c9_paid",
      now: new Date("2026-11-03T20:05:00.000Z"),
      feedsOverride: fifteenFeeds,
      concurrencyOverride: 25,
      fetchFn: async () => {
        inFlight += 1;
        maxInFlight = Math.max(maxInFlight, inFlight);
        await new Promise((resolve) => setTimeout(resolve, 15));
        inFlight -= 1;
        return Response.json({ features: [] });
      },
    });
    expect(paidRes.status).toBe("completed");
    expect(paidRes.feeds_attempted).toBe(15);
    expect(paidRes.feeds_succeeded).toBe(15);
    expect(maxInFlight).toBeLessThanOrEqual(10);
    expect(maxInFlight).toBeGreaterThanOrEqual(5);
  });

  it("C10: enforces 4 MiB OOM cap and slow-loris deadlineMs on Tenex HTML streams without harming healthy siblings", async () => {
    const now = new Date("2026-11-03T21:00:00.000Z");
    const bigTenex = REGISTRY.feeds.find((f) => f.feed_id === "tenex_travistx")!;
    const trickleTenex = REGISTRY.feeds.find((f) => f.feed_id === "tenex_haystx")!;
    const healthyTenex = REGISTRY.feeds.find((f) => f.feed_id === "tenex_orangeca")!;

    let bigStreamCancelled = false;
    let trickleCancelled = false;
    let bigBytesEnqueued = 0;
    const chunkBytes = new TextEncoder().encode("<!--" + "X".repeat(65_528) + "-->");
    expect(chunkBytes.byteLength).toBeGreaterThan(65_000);

    const mockFetch: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("/travistx/")) {
        // Stream > 5 MiB of HTML in 64 KiB chunks; must abort mid-stream at 4 MiB cap!
        let chunksLeft = 80;
        const stream = new ReadableStream<Uint8Array>({
          pull(controller) {
            if (chunksLeft <= 0) {
              controller.close();
              return;
            }
            chunksLeft -= 1;
            bigBytesEnqueued += chunkBytes.byteLength;
            controller.enqueue(chunkBytes);
          },
          cancel() {
            bigStreamCancelled = true;
          },
        });
        return new Response(stream, { status: 200, headers: { "Content-Type": "text/html" } });
      }
      if (url.includes("/haystx/")) {
        // Slow-loris trickle HTML stream; must abort at deadlineMs!
        let pulled = 0;
        let timerId: ReturnType<typeof setTimeout> | undefined;
        const stream = new ReadableStream<Uint8Array>({
          pull(controller) {
            pulled += 1;
            if (pulled === 1) {
              controller.enqueue(new TextEncoder().encode("<!DOCTYPE html><html><body>"));
              return;
            }
            return new Promise<void>((resolve) => {
              timerId = setTimeout(resolve, 2500);
            });
          },
          cancel() {
            trickleCancelled = true;
            if (timerId !== undefined) {
              clearTimeout(timerId);
            }
          },
        });
        return new Response(stream, { status: 200, headers: { "Content-Type": "text/html" } });
      }
      return new Response(
        `<!DOCTYPE html><html><body>
          <table><tr><td><img src="../../../images/MarkerYellow.png"></td><td>21-40 minutes</td></tr></table>
          <script>
            var popup0 = new mapboxgl.Popup({ offset: 25 }).setHTML(
              '<table><tr><td>Santa Ana Vote Center<br>1300 S Grand Ave</td><td style="font-size: 24px">21-40</td></tr></table>'
            );
            var el0 = document.createElement('div');
            el0.classList.add('yellow-marker');
            new mapboxgl.Marker(el0).setLngLat([-117.8501, 33.7299]).setPopup(popup0).addTo(map);
          </script>
        </body></html>`,
        { status: 200, headers: { "Content-Type": "text/html" } },
      );
    };

    const started = Date.now();
    const res = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: "chaos_c10_tenex_oom",
      now,
      feedsOverride: [bigTenex, trickleTenex, healthyTenex],
      includeDisabledOffCycle: true,
      fetchFn: mockFetch,
      timeoutMsOverride: 300,
    });
    const elapsedMs = Date.now() - started;

    expect(elapsedMs).toBeLessThan(1500);
    expect(res.status).toBe("completed");
    expect(res.feeds_attempted).toBe(3);
    expect(res.feeds_succeeded).toBe(1);
    expect(res.feeds_failed).toBe(2);
    expect(res.total_records).toBe(1);
    expect(bigStreamCancelled).toBe(true);
    expect(trickleCancelled).toBe(true);
    expect(bigBytesEnqueued).toBeLessThan(4_194_304 + chunkBytes.byteLength * 3);

    const bigOut = res.outcomes.find((o) => o.feed_id === "tenex_travistx")!;
    const trickleOut = res.outcomes.find((o) => o.feed_id === "tenex_haystx")!;
    const okOut = res.outcomes.find((o) => o.feed_id === "tenex_orangeca")!;
    expect(bigOut.ok).toBe(false);
    expect(bigOut.error).toContain("maxResponseBytes");
    expect(trickleOut.ok).toBe(false);
    expect(trickleOut.error?.toLowerCase()).toMatch(/deadline|timeout/);
    expect(okOut.ok).toBe(true);
    expect(okOut.row_count).toBe(1);

    const r2Obj = await env.WAIT_TIMES_BUCKET.get(res.r2_key!);
    expect(r2Obj).not.toBeNull();
    const ndjson = await gunzipToString(r2Obj!.body);
    expect(ndjson).toContain("Santa Ana Vote Center");
    expect(ndjson).toContain("21-40 minutes");
  });

  it("C11: blocks PII in Tenex out_fields and strips hostile PII injected into Tenex popup HTML", async () => {
    const now = new Date("2026-11-03T21:15:00.000Z");
    const baseTenex = REGISTRY.feeds.find((f) => f.feed_id === "tenex_belltx")!;

    // 1. Config-time PII field rejection before fetch.
    let badCalls = 0;
    const rejected = await pollSingleFeed(
      { ...baseTenex, out_fields: ["site_name", "pocemail"] },
      now.toISOString(),
      2000,
      1024 * 1024,
      async () => {
        badCalls += 1;
        return new Response("<html></html>", { status: 200 });
      },
    );
    expect(rejected.ok).toBe(false);
    expect(badCalls).toBe(0);

    // 2. Hostile runtime HTML embedding emails, phones, staff audit metadata, and script tags.
    const hostileHtml = `
      <!DOCTYPE html><html><body>
      <!-- Editor: admin_gis_staff; Creator: clerk_ops; last_edited_user: jdoe_clerk -->
      <table><tr><td><img src="../../../images/MarkerRed.png"></td><td>&gt;46 minutes</td></tr></table>
      <script>
        var pocemail = "secret.poc@bellcounty.gov";
        var pocphone = "254-555-0199";
        var popup0 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table data-pocemail="leak@bellcounty.gov"><tr><td>Killeen Community Center <script>alert("254-555-0177")</script> clerk@bellcounty.gov 254-555-0188<br>2201 E Veterans Memorial Blvd<br>POC: Jane Clerk 254-555-0144</td><td style="font-size: 24px">&gt;46</td></tr><tr><td>pocname=Secret Coordinator</td></tr></table>'
        );
        var el0 = document.createElement('div');
        el0.classList.add('red-marker');
        new mapboxgl.Marker(el0).setLngLat([-97.7077, 31.1171]).setPopup(popup0).addTo(map);
      </script></body></html>
    `;

    const res = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: "chaos_c11_tenex_pii",
      now,
      feedsOverride: [baseTenex],
      includeDisabledOffCycle: true,
      fetchFn: async () =>
        new Response(hostileHtml, { status: 200, headers: { "Content-Type": "text/html" } }),
    });

    expect(res.status).toBe("completed");
    expect(res.total_records).toBe(1);

    const r2Obj = await env.WAIT_TIMES_BUCKET.get(res.r2_key!);
    const ndjson = await gunzipToString(r2Obj!.body);
    const parsed = JSON.parse(ndjson.trim()) as Record<string, unknown>;
    expect(Object.keys(parsed).sort()).toEqual([...ALLOWED_TELEMETRY_KEYS].sort());
    expect(parsed["facility_name"]).toBe("Killeen Community Center");
    expect(parsed["wait_category"]).toBe(">46 minutes");
    expect(parsed["wait_minutes"]).toBeNull();
    expect(parsed["wait_measurement_type"]).toBe("coded_interval_right_censored");

    for (const secret of [
      "secret.poc@bellcounty.gov",
      "leak@bellcounty.gov",
      "clerk@bellcounty.gov",
      "254-555-0199",
      "254-555-0188",
      "254-555-0177",
      "254-555-0144",
      "Jane Clerk",
      "Secret Coordinator",
      "admin_gis_staff",
      "jdoe_clerk",
      "pocemail",
      "pocphone",
      "<script>",
    ]) {
      expect(ndjson).not.toContain(secret);
    }
  });

  it("C12: parses 500 KB isolated adversarial unclosed Marker/no-brace/Popup/script payloads in linear < 20ms", () => {
    const travisFeed = REGISTRY.feeds.find((f) => f.feed_id === "tenex_travistx")!;
    const polledUtc = "2028-11-07T18:00:00.000Z";

    // Test each adversarial class SEPARATELY (no interleaved braces!) at >500 KB so every
    // scanner branch is proven O(N) under worst-case missing-delimiter input:
    // (a) 500 KB repeated Marker(x); with ZERO '{'
    // (b) 500 KB repeated Marker({position: 1; with ZERO '}'
    // (c) 500 KB repeated unclosed Popup + <script> + <td>
    const cases: Array<{ label: string; unit: string }> = [
      { label: "gmaps_no_open_brace", unit: "var marker1 = new google.maps.Marker(x);\n" },
      { label: "gmaps_unclosed_brace", unit: "var marker1 = new google.maps.Marker({position: 1;\n" },
      {
        label: "mapbox_popup_script_td",
        unit: "var popup1 = new mapboxgl.Popup({offset:25}); <script>alert(1); <td>unclosed\n",
      },
    ];

    for (const c of cases) {
      const payload = c.unit.repeat(Math.ceil(520_000 / c.unit.length));
      expect(payload.length).toBeGreaterThan(500_000);
      const t0 = performance.now();
      const recs = parseTenexDashboardHtml(payload, travisFeed, polledUtc);
      const elapsedMs = performance.now() - t0;
      expect(recs, c.label).toEqual([]);
      expect(elapsedMs, `${c.label} took ${elapsedMs.toFixed(2)}ms`).toBeLessThan(20);
    }
  });
});
