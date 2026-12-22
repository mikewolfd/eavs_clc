import { createExecutionContext, waitOnExecutionContext } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { beforeEach, describe, expect, it, vi } from "vitest";

import rawRegistry from "../feeds.json";
import schemaSql from "../schema.sql?raw";
import {
  type CanaryAuthEnv,
  handleFetchRequest,
  resolvePollTierMode,
  runPollTick,
  timingSafeEqualStrings,
} from "../src/index";
import {
  ALLOWED_TELEMETRY_KEYS,
  type FeedConfig,
  type FeedRegistry,
  assertSafeOutFields,
  buildTickR2Key,
  isEmptyShellRecord,
  isForbiddenPiiField,
  normalizeFeature,
  parseTenexDashboardHtml,
  resolveFeedUrl,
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

async function gunzipToString(body: ReadableStream<Uint8Array>): Promise<string> {
  const decompressed = body.pipeThrough(new DecompressionStream("gzip"));
  return await new Response(decompressed).text();
}

describe("feeds.json declarative 34-feed registry (10 ArcGIS + 24 Tenex ElectionLink)", () => {
  it("contains all 10 original ArcGIS feeds + 24 Tenex feeds with safe allowlisted out_fields and measurement types", () => {
    expect(REGISTRY.feeds).toHaveLength(34);
    expect(REGISTRY.max_free_tier_feeds).toBe(10);

    const ids = new Set(REGISTRY.feeds.map((f) => f.feed_id));
    expect(ids.size).toBe(34);
    const arcgisFeeds = REGISTRY.feeds.filter((f) => f.adapter !== "tenex_mapbox_html");
    const tenexFeeds = REGISTRY.feeds.filter((f) => f.adapter === "tenex_mapbox_html");
    expect(arcgisFeeds).toHaveLength(10);
    expect(tenexFeeds).toHaveLength(24);
    for (const requiredId of [
      "la_county_ca",
      "broward_fl",
      "miami_dade_fl",
      "durham_nc",
      "adams_co",
      "st_charles_mo",
      "charleston_sc",
      "spotsylvania_va",
      "franklin_ia",
      "burlington_nj_vms",
      "tenex_travistx",
      "tenex_williamsontx",
      "tenex_haystx",
      "tenex_belltx",
      "tenex_montgomerytx",
      "tenex_ellistx",
      "tenex_mclennantx",
      "tenex_hockleytx",
      "tenex_madisontx",
      "tenex_orangeca",
      "tenex_santaclaraca",
      "tenex_sanmateoca",
      "tenex_santabarbaraca",
      "tenex_kernca",
      "tenex_sanluisobispoca",
      "tenex_yoloca",
      "tenex_imperialca",
      "tenex_sanbenitoca",
      "tenex_manatee",
      "tenex_yavapai",
      "tenex_franklinoh",
      "tenex_burlingtonnj",
      "tenex_lakeil",
      "tenex_alleganyny",
    ]) {
      expect(ids.has(requiredId)).toBe(true);
    }

    for (const feed of REGISTRY.feeds) {
      expect(feed.county_fips_2022).toMatch(/^\d{5}$/);
      expect(feed.state_abbr).toMatch(/^[A-Z]{2}$/);
      expect(["continuous", "coded_interval_right_censored"]).toContain(feed.wait_measurement_type);
      expect(feed.layer_url.startsWith("https://")).toBe(true);
      expect(() => assertSafeOutFields(feed.feed_id, feed.out_fields)).not.toThrow();
      for (const field of feed.out_fields) {
        expect(isForbiddenPiiField(field)).toBe(false);
      }
    }
    for (const tf of tenexFeeds) {
      expect(tf.wait_measurement_type).toBe("coded_interval_right_censored");
      expect(tf.poll_schedule).toBe("disabled_off_cycle");
      expect(tf.layer_url).toContain("updates.electionlink.net/widgets/");
      expect(tf.layer_url).toContain("{election_date}/{dashboard_file}");
      expect(tf.default_election_date).toMatch(/^20\d{2}-\d{2}-\d{2}$/);
      const resolvedEd = resolveFeedUrl(tf, {
        electionDate: "2028-11-07",
        dashboardKind: "election_day",
      });
      const resolvedEv = resolveFeedUrl(tf, {
        electionDate: "2028-11-07",
        dashboardKind: "early_voting",
      });
      expect(resolvedEd).toContain("/2028-11-07/Election%20Day%20Voting%20Dashboard.html");
      expect(resolvedEv).toContain("/2028-11-07/Early%20Voting%20Dashboard.html");
    }

    const laFeed = REGISTRY.feeds.find((f) => f.feed_id === "la_county_ca")!;
    expect(laFeed.out_fields).not.toContain("*");
    expect(laFeed.out_fields.length).toBeLessThanOrEqual(10);
    expect(laFeed.wait_measurement_type).toBe("coded_interval_right_censored");

    const adamsFeed = REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!;
    expect(adamsFeed.out_fields).toContain("people_in_line");
    expect(adamsFeed.field_map.people_in_line).toContain("people_in_line");
    expect(adamsFeed.wait_measurement_type).toBe("continuous");

    const vmsFeed = REGISTRY.feeds.find((f) => f.feed_id === "burlington_nj_vms")!;
    expect(vmsFeed.out_fields).toContain("wait_staus");
    expect(vmsFeed.field_map.wait_minutes).toContain("wait_staus");
    expect(vmsFeed.field_map.wait_category).toContain("wait_staus");
    expect(vmsFeed.field_map.site_id_composite).toEqual(["FacilityID", "ObjectId"]);
  });

  it("rejects forbidden PII/audit columns in assertSafeOutFields", () => {
    for (const badField of [
      "*",
      "Editor",
      "Creator",
      "last_edited_user",
      "last_edited_user_1648763036697",
      "pocname",
      "pocemail",
      "pocphone",
      "POCEmail",
      "CONTACT",
      "PHONE",
      "EMAIL",
      "LASTEDITOR",
    ]) {
      expect(() => assertSafeOutFields("bad_feed", ["ObjectId", badField])).toThrow();
    }
  });
});

describe("positive allowlist normalization, composite site_id, and measurement typing", () => {
  it("drops injected Editor/Creator/pocemail/pocphone fields strictly at the edge", () => {
    const browardFeed = REGISTRY.feeds.find((f) => f.feed_id === "broward_fl")!;
    const rec = normalizeFeature(
      {
        attributes: {
          ObjectId: 10,
          facilityid: "PP-A001",
          name: "Community Presbyterian Church",
          waittime: 20,
          publicview: "Yes",
          last_edited_date_1648763036697: 1793757644976,
          Editor: "staff.editor@county.gov",
          Creator: "admin_gis",
          last_edited_user: "jdoe_clerk",
          pocname: "Jane Clerk",
          pocemail: "jane.clerk@county.gov",
          pocphone: "555-0199",
          CONTACT: "John Staff",
          PHONE: "555-0100",
          EMAIL: "staff@county.gov",
          extra_unlisted_field: "should_never_pass",
        },
        geometry: { x: -80.07803, y: 26.310403 },
      },
      browardFeed,
      "2026-11-03T15:00:00.000Z",
      0,
    );

    expect(Object.keys(rec).sort()).toEqual([...ALLOWED_TELEMETRY_KEYS].sort());
    expect(rec.site_id).toBe("broward_fl:PP-A001");
    expect(rec.facility_name).toBe("Community Presbyterian Church");
    expect(rec.county_fips_2022).toBe("12011");
    expect(rec.state_abbr).toBe("FL");
    expect(rec.wait_minutes).toBe(20);
    expect(rec.wait_measurement_type).toBe("continuous");
    expect(rec.site_status).toBe("Yes");
    expect(rec.source_edit_utc).toBe(new Date(1793757644976).toISOString());

    const serialized = JSON.stringify(rec);
    for (const forbidden of [
      "staff.editor",
      "admin_gis",
      "jdoe_clerk",
      "Jane Clerk",
      "jane.clerk",
      "555-0199",
      "should_never_pass",
      "pocemail",
      "pocphone",
      "Editor",
    ]) {
      expect(serialized).not.toContain(forbidden);
    }
  });

  it("maps Burlington NJ VMS wait_staus and preserves duplicate FacilityIDs via composite ObjectId", () => {
    const vmsFeed = REGISTRY.feeds.find((f) => f.feed_id === "burlington_nj_vms")!;
    const recA = normalizeFeature(
      {
        attributes: {
          ObjectId: 10,
          FacilityID: "17-32",
          NAME_: "Jacksonville Comm Center",
          wait_staus: "15 min",
          wait_watch: "Y",
          POCname: "Secret POC",
          POCEmail: "secret@nj.gov",
          POCphone: "609-555-0100",
        },
        geometry: { x: -74.76263, y: 40.050483 },
      },
      vmsFeed,
      "2026-11-03T15:05:00.000Z",
      0,
    );
    const recB = normalizeFeature(
      {
        attributes: {
          ObjectId: 11,
          FacilityID: "17-32",
          NAME_: "Jacksonville Comm Center",
          wait_staus: "Moderate (15-30 min)",
          wait_watch: "Y",
        },
        geometry: { x: -74.76263, y: 40.050483 },
      },
      vmsFeed,
      "2026-11-03T15:05:00.000Z",
      1,
    );
    expect(recA.site_id).toBe("burlington_nj_vms:17-32:10");
    expect(recB.site_id).toBe("burlington_nj_vms:17-32:11");
    expect(recA.site_id).not.toBe(recB.site_id);
    expect(recA.wait_minutes).toBe(15);
    expect(recA.wait_category).toBeNull();
    expect(recB.wait_minutes).toBeNull();
    expect(recB.wait_category).toBe("Moderate (15-30 min)");
  });

  it("maps LA County right-censored coded WaitTime domain, Adams CO people_in_line, and flags empty shells", () => {
    const laFeed = REGISTRY.feeds.find((f) => f.feed_id === "la_county_ca")!;
    const laRec = normalizeFeature(
      {
        attributes: {
          VCID: 35443,
          PC_BuildingName: "Bonita Center for the Arts",
          WaitTime: 61,
          People: 50,
          GIS_Publication_Status: "1",
          EditDate: 1793757644976,
          Editor: "rrcc_admin",
        },
        geometry: { x: -117.82546, y: 34.098087 },
      },
      laFeed,
      "2026-11-03T15:00:00.000Z",
      0,
    );
    expect(laRec.wait_minutes).toBe(61);
    expect(laRec.wait_category).toBe("More than 1 hour");
    expect(laRec.wait_measurement_type).toBe("coded_interval_right_censored");
    expect(laRec.people_in_line).toBe(50);
    expect(laRec.site_status).toBe("Active");

    const browardFeed = REGISTRY.feeds.find((f) => f.feed_id === "broward_fl")!;
    const shellRec = normalizeFeature(
      {
        attributes: {
          ObjectId: 421,
          facilityid: null,
          name: null,
          waittime: null,
          last_edited_date: 1791556968935,
        },
        geometry: null,
      },
      browardFeed,
      "2026-11-03T15:00:00.000Z",
      0,
    );
    expect(isEmptyShellRecord(shellRec)).toBe(true);
    expect(isEmptyShellRecord(laRec)).toBe(false);
  });
});

describe("Workers runtime D1 gate, fail-closed auth, timeout isolation, and immutable R2 writes", () => {
  beforeEach(async () => {
    await applySchema(env.WAIT_TIMES_DB);
    await env.WAIT_TIMES_DB.prepare("DELETE FROM election_calendar").run();
    await env.WAIT_TIMES_DB.prepare("DELETE FROM feed_health").run();
    await env.WAIT_TIMES_DB.prepare("DELETE FROM poll_ticks").run();
  });

  it("exits early off-cycle without fetching feeds or writing to R2", async () => {
    let fetchCount = 0;
    const mockFetch: typeof fetch = async () => {
      fetchCount += 1;
      return Response.json({ features: [] });
    };

    const result = await runPollTick(env, {
      triggerMode: "cron",
      now: new Date("2026-12-19T12:00:00.000Z"),
      fetchFn: mockFetch,
    });

    expect(result.status).toBe("skipped_off_cycle");
    expect(result.r2_key).toBeNull();
    expect(fetchCount).toBe(0);
  });

  it("isolates AbortSignal.timeout and HTTP 500 failures, preserves last_http_status, and drops empty shells", async () => {
    const now = new Date("2026-11-03T14:05:00.000Z");
    await env.WAIT_TIMES_DB.prepare(
      "INSERT INTO election_calendar (election_id, is_active, window_start_utc, window_end_utc, notes, updated_utc) " +
        "VALUES (?1, 1, ?2, ?3, ?4, ?5)",
    )
      .bind(
        "2026_general",
        "2026-10-19T00:00:00.000Z",
        "2026-11-04T06:00:00.000Z",
        "Active test window",
        now.toISOString(),
      )
      .run();

    const testFeeds: FeedConfig[] = [
      REGISTRY.feeds.find((f) => f.feed_id === "la_county_ca")!,
      REGISTRY.feeds.find((f) => f.feed_id === "broward_fl")!,
      REGISTRY.feeds.find((f) => f.feed_id === "burlington_nj_vms")!,
    ];

    const mockFetch: typeof fetch = async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("RmCCgQtiZLDCtblq")) {
        return await new Promise<Response>((_resolve, reject) => {
          const signal = init?.signal;
          if (signal?.aborted) {
            reject(signal.reason ?? new DOMException("Timed out", "TimeoutError"));
            return;
          }
          signal?.addEventListener("abort", () => {
            reject(signal.reason ?? new DOMException("Timed out", "TimeoutError"));
          });
        });
      }
      if (url.includes("JMAJrTsHNLrSsWf5")) {
        return new Response("upstream failure", { status: 500 });
      }
      return Response.json({
        features: [
          {
            attributes: {
              ObjectId: 1,
              FacilityID: "34-2",
              NAME_: "Jacksonville Comm Center",
              wait_staus: "25",
              wait_watch: "Y",
              POCname: "Leak Name",
              POCEmail: "leak@example.gov",
              POCphone: "609-555-9999",
              last_edited_user: "gis_staff_user",
            },
            geometry: { x: -74.76263, y: 40.050483 },
          },
          {
            // Empty shell row must be dropped cleanly.
            attributes: {
              ObjectId: 421,
              FacilityID: null,
              NAME_: null,
              wait_staus: null,
            },
            geometry: null,
          },
        ],
      });
    };

    const result = await runPollTick(env, {
      triggerMode: "cron",
      now,
      feedsOverride: testFeeds,
      fetchFn: mockFetch,
      timeoutMsOverride: 80,
    });

    expect(result.status).toBe("completed");
    expect(result.r2_key).toBe("raw/2026_general/2026/11/03/14_05.ndjson.gz");
    expect(result.feeds_attempted).toBe(3);
    expect(result.feeds_succeeded).toBe(1);
    expect(result.feeds_failed).toBe(2);
    expect(result.total_records).toBe(1);

    const vmsOutcome = result.outcomes.find((o) => o.feed_id === "burlington_nj_vms")!;
    expect(vmsOutcome.empty_shell_dropped).toBe(1);

    const r2Obj = await env.WAIT_TIMES_BUCKET.get(result.r2_key!);
    expect(r2Obj).not.toBeNull();
    const ndjsonText = await gunzipToString(r2Obj!.body);
    const parsedLines = ndjsonText
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(parsedLines).toHaveLength(1);
    expect(Object.keys(parsedLines[0]!).sort()).toEqual([...ALLOWED_TELEMETRY_KEYS].sort());
    expect(parsedLines[0]!["wait_minutes"]).toBe(25);
    expect(parsedLines[0]!["wait_measurement_type"]).toBe("continuous");
    expect(ndjsonText).not.toContain("Leak Name");
    expect(ndjsonText).not.toContain("leak@example.gov");
    expect(ndjsonText).not.toContain("gis_staff_user");

    // Verify D1 feed_health preserves last_http_status=500 on HTTP 500 failure (m1).
    const healthRows = await env.WAIT_TIMES_DB.prepare(
      "SELECT feed_id, last_http_status, consecutive_failures, backoff_until_utc, last_row_count FROM feed_health ORDER BY feed_id",
    ).all<{
      feed_id: string;
      last_http_status: number | null;
      consecutive_failures: number;
      backoff_until_utc: string | null;
      last_row_count: number;
    }>();
    const byId = new Map(healthRows.results.map((r) => [r.feed_id, r]));
    expect(byId.get("la_county_ca")?.consecutive_failures).toBe(1);
    expect(byId.get("la_county_ca")?.last_http_status).toBeNull();
    expect(byId.get("la_county_ca")?.backoff_until_utc).not.toBeNull();
    expect(byId.get("broward_fl")?.consecutive_failures).toBe(1);
    expect(byId.get("broward_fl")?.last_http_status).toBe(500);
    expect(byId.get("burlington_nj_vms")?.consecutive_failures).toBe(0);
    expect(byId.get("burlington_nj_vms")?.last_http_status).toBe(200);
    expect(byId.get("burlington_nj_vms")?.backoff_until_utc).toBeNull();
    expect(byId.get("burlington_nj_vms")?.last_row_count).toBe(1);
  });

  it("keeps immutable per-tick R2 keys write-once and never overwrites existing bundles", async () => {
    const tick1Time = new Date("2026-11-03T16:10:05.000Z");
    const tick2Time = new Date("2026-11-03T16:10:42.000Z");
    const expectedKey = buildTickR2Key("staging_canary", tick1Time);
    expect(expectedKey).toBe("raw/staging_canary/2026/11/03/16_10.ndjson.gz");
    expect(buildTickR2Key("staging_canary", tick2Time)).toBe(expectedKey);

    const singleFeed = [REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!];

    const firstFetch: typeof fetch = async () =>
      Response.json({
        features: [
          {
            attributes: { facilityid: "1", name: "Original Site", waittime: 10, people_in_line: 3 },
            geometry: { x: -104.9389, y: 39.8267 },
          },
        ],
      });
    const first = await runPollTick(env, {
      triggerMode: "manual_canary",
      now: tick1Time,
      feedsOverride: singleFeed,
      fetchFn: firstFetch,
    });
    expect(first.status).toBe("completed");

    const secondFetch: typeof fetch = async () =>
      Response.json({
        features: [
          {
            attributes: { facilityid: "1", name: "OVERWRITE ATTEMPT", waittime: 99, people_in_line: 99 },
            geometry: { x: -104.9389, y: 39.8267 },
          },
        ],
      });
    const second = await runPollTick(env, {
      triggerMode: "manual_canary",
      now: tick2Time,
      feedsOverride: singleFeed,
      fetchFn: secondFetch,
    });
    expect(second.status).toBe("skipped_existing");

    const stored = await env.WAIT_TIMES_BUCKET.get(expectedKey);
    expect(stored).not.toBeNull();
    const content = await gunzipToString(stored!.body);
    expect(content).toContain("Original Site");
    expect(content).not.toContain("OVERWRITE ATTEMPT");
  });

  it("enforces cumulative response byte budget across ArcGIS pagination pages without crashing siblings", async () => {
    const now = new Date("2026-11-03T17:20:00.000Z");
    const twoFeeds = [
      REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!,
      REGISTRY.feeds.find((f) => f.feed_id === "spotsylvania_va")!,
    ];

    const mockFetch: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("4PNQOtAivErR7nbT")) {
        // Two 700-byte paginated pages exceed cumulative 1024-byte budget even though each page < 1024.
        const filler = "x".repeat(620);
        return new Response(
          JSON.stringify({
            features: [{ attributes: { facilityid: "1", name: filler } }],
            exceededTransferLimit: true,
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return Response.json({
        features: [
          {
            attributes: { POLLINGID: "101", NAME: "PARTLOW RURITAN", WaitTime: 5 },
            geometry: { x: -77.661162, y: 38.049807 },
          },
        ],
      });
    };

    const result = await runPollTick(env, {
      triggerMode: "manual_canary",
      now,
      feedsOverride: twoFeeds,
      fetchFn: mockFetch,
      maxResponseBytesOverride: 1024,
    });

    expect(result.status).toBe("completed");
    expect(result.feeds_succeeded).toBe(1);
    expect(result.feeds_failed).toBe(1);
    expect(result.total_records).toBe(1);
  });

  it("enforces bounded outbound concurrency <= 10 parallel requests", async () => {
    const now = new Date("2026-11-03T18:00:00.000Z");
    let inFlight = 0;
    let peakInFlight = 0;

    const mockFetch: typeof fetch = async () => {
      inFlight += 1;
      peakInFlight = Math.max(peakInFlight, inFlight);
      await new Promise((resolve) => setTimeout(resolve, 15));
      inFlight -= 1;
      return Response.json({ features: [] });
    };

    const result = await runPollTick(env, {
      triggerMode: "manual_canary",
      now,
      feedsOverride: REGISTRY.feeds,
      fetchFn: mockFetch,
      concurrencyOverride: 4,
    });

    expect(result.status).toBe("completed");
    expect(result.feeds_attempted).toBe(10);
    expect(result.feeds_succeeded).toBe(10);
    expect(peakInFlight).toBeLessThanOrEqual(4);
    expect(peakInFlight).toBeGreaterThanOrEqual(2);
  });

  it("fails closed on POST /canary when MANUAL_CANARY_TOKEN is unset or mismatched and succeeds with valid token", async () => {
    const { default: worker } = await import("../src/index");
    const ctxUnset = createExecutionContext();
    const unsetResp = await worker.fetch(
      new Request("https://poller.local/canary", { method: "POST" }),
      env,
      ctxUnset,
    );
    await waitOnExecutionContext(ctxUnset);
    expect(unsetResp.status).toBe(503);

    const authEnv: CanaryAuthEnv = { ...env, MANUAL_CANARY_TOKEN: "test-canary-secret-token" };
    const ctxBad = createExecutionContext();
    const badResp = await handleFetchRequest(
      new Request("https://poller.local/canary", {
        method: "POST",
        headers: { Authorization: "Bearer wrong-token" },
      }),
      authEnv,
      ctxBad,
    );
    await waitOnExecutionContext(ctxBad);
    expect(badResp.status).toBe(401);

    const ctxOk = createExecutionContext();
    const okResp = await handleFetchRequest(
      new Request("https://poller.local/canary?election_id=auth_test", {
        method: "POST",
        headers: { Authorization: "Bearer test-canary-secret-token" },
      }),
      authEnv,
      ctxOk,
      {
        now: new Date("2026-11-03T19:00:00.000Z"),
        feedsOverride: [REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!],
        fetchFn: async () =>
          Response.json({
            features: [
              {
                attributes: { facilityid: "1", name: "Authorized Site", waittime: 5 },
                geometry: { x: -104.9389, y: 39.8267 },
              },
            ],
          }),
      },
    );
    await waitOnExecutionContext(ctxOk);
    expect(okResp.status).toBe(200);
    const body = (await okResp.json()) as { status: string; total_records: number };
    expect(body.status).toBe("completed");
    expect(body.total_records).toBe(1);
  });

  it("compares manual canary secrets in constant time and serves GET /health + 404", async () => {
    expect(await timingSafeEqualStrings("secret-canary-token", "secret-canary-token")).toBe(true);
    expect(await timingSafeEqualStrings("secret-canary-token", "wrong")).toBe(false);
    expect(await timingSafeEqualStrings("secret-canary-token", "secret-canary-tokeX")).toBe(false);

    const { default: worker } = await import("../src/index");
    const ctx = createExecutionContext();
    const healthResp = await worker.fetch(new Request("https://poller.local/health"), env, ctx);
    await waitOnExecutionContext(ctx);
    expect(healthResp.status).toBe(200);
    const body = (await healthResp.json()) as {
      status: string;
      feed_count: number;
      arcgis_feed_count: number;
      tenex_feed_count: number;
      tier_mode: string;
      active_election_id: string | null;
    };
    expect(body.status).toBe("ok");
    expect(body.feed_count).toBe(34);
    expect(body.arcgis_feed_count).toBe(10);
    expect(body.tenex_feed_count).toBe(24);
    expect(body.tier_mode).toBe("free_staging_canary");
    expect(body.active_election_id).toBeNull();

    const ctx2 = createExecutionContext();
    const notFoundResp = await worker.fetch(new Request("https://poller.local/unknown"), env, ctx2);
    await waitOnExecutionContext(ctx2);
    expect(notFoundResp.status).toBe(404);
  });

  it("fails closed on invalid POLL_TIER_MODE values instead of bypassing the 10-feed cap", async () => {
    expect(resolvePollTierMode(undefined)).toBe("free_staging_canary");
    expect(resolvePollTierMode("")).toBe("free_staging_canary");
    expect(resolvePollTierMode("free_staging_canary")).toBe("free_staging_canary");
    expect(resolvePollTierMode("paid_election_window")).toBe("paid_election_window");

    for (const badMode of [
      "paid_election_windows",
      "FREE_STAGING_CANARY",
      "free_staging_canary ",
      "   ",
      "all",
    ]) {
      expect(() => resolvePollTierMode(badMode)).toThrow(/Invalid POLL_TIER_MODE/);
      const badEnv = { ...env, POLL_TIER_MODE: badMode } as unknown as Env;
      let fetched = 0;
      await expect(
        runPollTick(badEnv, {
          triggerMode: "manual_canary",
          electionIdOverride: "bad_tier_mode_test",
          now: new Date("2026-11-03T19:30:00.000Z"),
          feedsOverride: REGISTRY.feeds,
          fetchFn: async () => {
            fetched += 1;
            return Response.json({ features: [] });
          },
        }),
      ).rejects.toThrow(/Invalid POLL_TIER_MODE/);
      expect(fetched).toBe(0);
    }

    // Off-cycle cron must also reject a misconfigured POLL_TIER_MODE loudly.
    const badCronEnv = { ...env, POLL_TIER_MODE: "typo_mode" } as unknown as Env;
    await expect(
      runPollTick(badCronEnv, {
        triggerMode: "cron",
        now: new Date("2026-12-19T12:00:00.000Z"),
      }),
    ).rejects.toThrow(/Invalid POLL_TIER_MODE/);
  });

  it("increments consecutive_failures and backoff_until_utc atomically across concurrent failures", async () => {
    const now = new Date("2026-11-03T19:35:00.000Z");
    const targetFeed = [REGISTRY.feeds.find((f) => f.feed_id === "broward_fl")!];

    let arrived = 0;
    let release!: () => void;
    const bothLoadedHealth = new Promise<void>((resolve) => {
      release = resolve;
    });

    const failingFetch: typeof fetch = async () => {
      arrived += 1;
      if (arrived === 2) {
        release();
      }
      await bothLoadedHealth;
      return new Response("upstream down", { status: 503 });
    };

    // Distinct election IDs write distinct R2 keys so BOTH invocations finish loadFeedHealthMap
    // before either writes feed_health, reproducing the former read-modify-write lost update.
    const [resA, resB] = await Promise.all([
      runPollTick(env, {
        triggerMode: "manual_canary",
        electionIdOverride: "atomic_fail_a",
        now,
        feedsOverride: targetFeed,
        ignoreBackoff: true,
        fetchFn: failingFetch,
      }),
      runPollTick(env, {
        triggerMode: "manual_canary",
        electionIdOverride: "atomic_fail_b",
        now,
        feedsOverride: targetFeed,
        ignoreBackoff: true,
        fetchFn: failingFetch,
      }),
    ]);
    expect(resA.feeds_failed).toBe(1);
    expect(resB.feeds_failed).toBe(1);

    const row = await env.WAIT_TIMES_DB.prepare(
      "SELECT consecutive_failures, backoff_until_utc, last_http_status FROM feed_health WHERE feed_id = ?1",
    )
      .bind("broward_fl")
      .first<{
        consecutive_failures: number;
        backoff_until_utc: string | null;
        last_http_status: number | null;
      }>();
    expect(row?.consecutive_failures).toBe(2);
    expect(row?.last_http_status).toBe(503);
    expect(row?.backoff_until_utc).toBe(new Date(now.getTime() + 10 * 60_000).toISOString());
  });

  it("reconciles missing poll_ticks rows from R2 metadata on both existingObj and conditional-put skip paths", async () => {
    const tick1Time = new Date("2026-11-03T19:40:05.000Z");
    const tick2Time = new Date("2026-11-03T19:40:30.000Z");
    const electionId = "reconcile_r2_ok_d1_fail";
    const expectedKey = buildTickR2Key(electionId, tick1Time);
    const singleFeed = [REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!];

    // 1. Simulate R2 put succeeding followed immediately by D1 INSERT INTO poll_ticks failing.
    const realDb = env.WAIT_TIMES_DB;
    const flakyDb = {
      prepare(sql: string) {
        if (sql.includes("INTO poll_ticks")) {
          return {
            bind() {
              return {
                async run() {
                  throw new Error("Simulated transient D1 outage on poll_ticks insert");
                },
              };
            },
          };
        }
        return realDb.prepare(sql);
      },
      batch: (stmts: D1PreparedStatement[]) => realDb.batch(stmts),
    } as unknown as D1Database;

    const flakyEnv: Env = { ...env, WAIT_TIMES_DB: flakyDb };
    await expect(
      runPollTick(flakyEnv, {
        triggerMode: "manual_canary",
        electionIdOverride: electionId,
        now: tick1Time,
        feedsOverride: singleFeed,
        fetchFn: async () =>
          Response.json({
            features: [
              {
                attributes: { facilityid: "R-1", name: "Reconciled Site", waittime: 12 },
                geometry: { x: -104.9389, y: 39.8267 },
              },
            ],
          }),
      }),
    ).rejects.toThrow(/Simulated transient D1 outage/);

    const r2Obj = await env.WAIT_TIMES_BUCKET.head(expectedKey);
    expect(r2Obj).not.toBeNull();
    const beforeCount = await realDb
      .prepare("SELECT COUNT(*) AS n FROM poll_ticks WHERE r2_key = ?1")
      .bind(expectedKey)
      .first<{ n: number }>();
    expect(beforeCount?.n).toBe(0);

    // 2. Subsequent retry sees existingObj !== null and heals the missing poll_ticks row from R2 metadata.
    const retryRes = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: electionId,
      now: tick2Time,
      feedsOverride: singleFeed,
      fetchFn: async () => {
        throw new Error("Should not fetch when R2 object already exists");
      },
    });
    expect(retryRes.status).toBe("skipped_existing");
    expect(retryRes.gzip_bytes).toBe(r2Obj!.size);

    const healed = await realDb
      .prepare(
        "SELECT r2_key, election_id, polled_utc, feeds_attempted, feeds_succeeded, feeds_failed, " +
          "total_records, gzip_bytes, trigger_mode FROM poll_ticks WHERE r2_key = ?1",
      )
      .bind(expectedKey)
      .first<{
        r2_key: string;
        election_id: string;
        polled_utc: string;
        feeds_attempted: number;
        feeds_succeeded: number;
        feeds_failed: number;
        total_records: number;
        gzip_bytes: number;
        trigger_mode: string;
      }>();
    expect(healed).toEqual({
      r2_key: expectedKey,
      election_id: electionId,
      polled_utc: tick1Time.toISOString(),
      feeds_attempted: 1,
      feeds_succeeded: 1,
      feeds_failed: 0,
      total_records: 1,
      gzip_bytes: r2Obj!.size,
      trigger_mode: "manual_canary",
    });

    // 3. Repeat on conditional-put loser path (putResult === null) after clearing poll_ticks row.
    await realDb.prepare("DELETE FROM poll_ticks WHERE r2_key = ?1").bind(expectedKey).run();
    const realBucket = env.WAIT_TIMES_BUCKET;
    let headCalls = 0;
    const raceLoserBucket = {
      async head(key: string) {
        headCalls += 1;
        // First head returns null to simulate race; second head returns the winner's R2Object.
        return headCalls === 1 ? null : await realBucket.head(key);
      },
      async put() {
        return null;
      },
    } as unknown as R2Bucket;

    const loserRes = await runPollTick(
      { ...env, WAIT_TIMES_BUCKET: raceLoserBucket },
      {
        triggerMode: "manual_canary",
        electionIdOverride: electionId,
        now: tick2Time,
        feedsOverride: singleFeed,
        ignoreBackoff: true,
        fetchFn: async () => Response.json({ features: [] }),
      },
    );
    expect(loserRes.status).toBe("skipped_existing");
    expect(headCalls).toBe(2);

    const healedFromRace = await realDb
      .prepare("SELECT polled_utc, total_records, gzip_bytes FROM poll_ticks WHERE r2_key = ?1")
      .bind(expectedKey)
      .first<{ polled_utc: string; total_records: number; gzip_bytes: number }>();
    expect(healedFromRace).toEqual({
      polled_utc: tick1Time.toISOString(),
      total_records: 1,
      gzip_bytes: r2Obj!.size,
    });
  });

  it("handles malformed request.url in handleFetchRequest catch block without throwing", async () => {
    const errSpy = vi.spyOn(console, "error").mockImplementation(() => {});
    try {
      const ctx = createExecutionContext();
      const resp = await handleFetchRequest(
        { url: "http://[::1", method: "GET" } as unknown as Request,
        env,
        ctx,
      );
      await waitOnExecutionContext(ctx);
      expect(resp.status).toBe(500);
      expect(await resp.json()).toEqual({ error: "Internal server error" });
      expect(errSpy).toHaveBeenCalledTimes(1);
      const payload = JSON.parse(String(errSpy.mock.calls[0]?.[0])) as {
        event: string;
        path: string;
      };
      expect(payload.event).toBe("http_handler_error");
      expect(payload.path).toBe("<invalid-url>");
    } finally {
      errSpy.mockRestore();
    }
  });
});

describe("Tenex ElectionLink Mapbox HTML adapter", () => {
  it("parses green/yellow/red/blue Mapbox markers, custom county legends, and legacy Google Maps markers", () => {
    const travisFeed = REGISTRY.feeds.find((f) => f.feed_id === "tenex_travistx")!;
    const polledUtc = "2026-11-03T18:15:00.000Z";
    const mockMapboxHtml = `
      <!DOCTYPE html><html><body>
      <table><tr>
        <td><img src="../../../images/MarkerGreen.png"></td><td>0-20 minutes</td>
        <td><img src="../../../images/MarkerYellow.png"></td><td>21-50 minutes</td>
        <td><img src="../../../images/MarkerRed.png"></td><td> &gt;51 minutes</td>
        <td><img src="../../../images/MarkerBlue.png"></td><td> No data available today</td>
      </tr></table>
      <script>
        var popup0 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table style="font-size: 14px"><tr><td>Affinity at Wells Branch<br>14508 Owen Tech Blvd<br>AUSTIN, 78728</td><td style="font-size: 24px; text-align: center;">0-20</td></tr></table>'
        );
        var el0 = document.createElement('div');
        el0.classList.add('green-marker');
        new mapboxgl.Marker(el0).setLngLat([-97.671612, 30.436092]).setPopup(popup0).addTo(map);

        var popup1 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table style="font-size: 14px"><tr><td>St. John\\'s Community Center<br>7500 Blessing Ave</td><td style="font-size: 24px; text-align: center;">21-50</td></tr></table>'
        );
        var el1 = document.createElement('div');
        el1.classList.add('yellow-marker');
        new mapboxgl.Marker(el1).setLngLat([-97.7011, 30.3322]).setPopup(popup1).addTo(map);

        var popup2 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table style="font-size: 14px"><tr><td>UT Flawn Academic Center<br>2304 Whitis Ave</td><td style="font-size: 24px; text-align: center;">&gt;51</td></tr></table>'
        );
        var el2 = document.createElement('div');
        el2.classList.add('red-marker');
        new mapboxgl.Marker(el2).setLngLat([-97.7405, 30.2862]).setPopup(popup2).addTo(map);

        var popup3 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table style="font-size: 14px"><tr><td>Manor ISD Admin Building<br>10335 US-290</td><td style="font-size: 24px; text-align: center;">NA</td></tr></table>'
        );
        var el3 = document.createElement('div');
        el3.classList.add('blue-marker');
        new mapboxgl.Marker(el3).setLngLat([-97.5567, 30.3408]).setPopup(popup3).addTo(map);
      </script></body></html>
    `;

    const recs = parseTenexDashboardHtml(mockMapboxHtml, travisFeed, polledUtc);
    expect(recs).toHaveLength(4);
    for (const r of recs) {
      expect(Object.keys(r).sort()).toEqual([...ALLOWED_TELEMETRY_KEYS].sort());
      expect(r.county_fips_2022).toBe("48453");
      expect(r.state_abbr).toBe("TX");
      expect(r.wait_measurement_type).toBe("coded_interval_right_censored");
      expect(r.wait_minutes).toBeNull();
      expect(r.polled_utc).toBe(polledUtc);
    }

    expect(recs[0]!.facility_name).toBe("Affinity at Wells Branch");
    expect(recs[0]!.wait_category).toBe("0-20 minutes");
    expect(recs[0]!.site_status).toBe("Active");
    expect(recs[0]!.lon).toBeCloseTo(-97.671612, 5);
    expect(recs[0]!.lat).toBeCloseTo(30.436092, 5);

    expect(recs[1]!.facility_name).toBe("St. John's Community Center");
    expect(recs[1]!.wait_category).toBe("21-50 minutes");
    expect(recs[1]!.site_status).toBe("Active");

    expect(recs[2]!.facility_name).toBe("UT Flawn Academic Center");
    expect(recs[2]!.wait_category).toBe(">51 minutes");
    expect(recs[2]!.site_status).toBe("Active");

    expect(recs[3]!.facility_name).toBe("Manor ISD Admin Building");
    expect(recs[3]!.wait_category).toBeNull();
    expect(recs[3]!.site_status).toBe("No data available");

    // Verify county-specific custom legend (Orange County CA 0-10 / 10-20 / >20) is respected.
    const ocFeed = REGISTRY.feeds.find((f) => f.feed_id === "tenex_orangeca")!;
    const ocHtml = `
      <table><tr>
        <td><img src="../../../images/MarkerGreen.png"></td><td>0-10 minutes</td>
        <td><img src="../../../images/MarkerRed.png"></td><td> &gt;20 minutes</td>
      </tr></table>
      <script>
        var popup0 = new mapboxgl.Popup({ offset: 25 }).setHTML('<table><tr><td>Irvine Civic Center<br>1 Civic Center Plaza</td><td style="font-size: 24px">0-10</td></tr></table>');
        var el0 = document.createElement('div'); el0.classList.add('green-marker');
        new mapboxgl.Marker(el0).setLngLat([-117.8259, 33.6846]).setPopup(popup0).addTo(map);
      </script>
    `;
    const ocRecs = parseTenexDashboardHtml(ocHtml, ocFeed, polledUtc);
    expect(ocRecs).toHaveLength(1);
    expect(ocRecs[0]!.county_fips_2022).toBe("06059");
    expect(ocRecs[0]!.wait_category).toBe("0-10 minutes");

    // Verify legacy Google Maps Tenex marker fallback.
    const gmapsHtml = `
      <table><tr><td><img src="../../../images/MarkerRed.png"></td><td> &gt;45 minutes</td></tr></table>
      <script>
        var marker0 = new google.maps.Marker({
          position: new google.maps.LatLng(32.707467, -97.252728),
          map: map,
          icon: '../../../images/MarkerRed.png',
          Title: 'A. M. Pate Elementary School'
        });
        infowindow.setContent('<table><tr><td>A. M. Pate Elementary School<br>3800 Anglin Dr</td><td style="font-size: 24px">&gt;45</td></tr></table>');
      </script>
    `;
    const gRecs = parseTenexDashboardHtml(gmapsHtml, travisFeed, polledUtc);
    expect(gRecs).toHaveLength(1);
    expect(gRecs[0]!.facility_name).toBe("A. M. Pate Elementary School");
    expect(gRecs[0]!.wait_category).toBe(">45 minutes");
    expect(gRecs[0]!.lat).toBeCloseTo(32.707467, 5);
    expect(gRecs[0]!.lon).toBeCloseTo(-97.252728, 5);
  });

  it("handles blanked post-election Tenex HTML shell cleanly with ok=true and 0 rows in workerd", async () => {
    await applySchema(env.WAIT_TIMES_DB);
    const travisFeed = REGISTRY.feeds.find((f) => f.feed_id === "tenex_travistx")!;
    const blankShellHtml = `
      <!DOCTYPE html><html><head><title>Election Day Voting Dashboard.html</title></head>
      <body><table><tr>
        <td><img src="../../../images/MarkerGreen.png"></td><td>0-20 minutes</td>
        <td><img src="../../../images/MarkerBlue.png"></td><td>No data available today</td>
      </tr></table><div id="map"></div></body></html>
    `;
    const result = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: "tenex_blank_shell",
      now: new Date("2026-11-10T12:00:00.000Z"),
      feedsOverride: [travisFeed],
      includeDisabledOffCycle: true,
      fetchFn: async () =>
        new Response(blankShellHtml, { status: 200, headers: { "Content-Type": "text/html" } }),
    });
    expect(result.status).toBe("completed");
    expect(result.feeds_attempted).toBe(1);
    expect(result.feeds_succeeded).toBe(1);
    expect(result.feeds_failed).toBe(0);
    expect(result.total_records).toBe(0);
    expect(result.outcomes[0]!.ok).toBe(true);
    expect(result.outcomes[0]!.row_count).toBe(0);
  });

  it("enforces poll_schedule=disabled_off_cycle off-cycle and resolves 2028 Early Voting vs Election Day URLs from D1", async () => {
    await applySchema(env.WAIT_TIMES_DB);
    await env.WAIT_TIMES_DB.prepare("DELETE FROM election_calendar").run();
    await env.WAIT_TIMES_DB.prepare("DELETE FROM feed_health").run();
    await env.WAIT_TIMES_DB.prepare("DELETE FROM poll_ticks").run();

    const travisFeed = REGISTRY.feeds.find((f) => f.feed_id === "tenex_travistx")!;
    const fetchedUrls: string[] = [];
    const mockFetch: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      fetchedUrls.push(url);
      return new Response("<html><body><div id='map'></div></body></html>", {
        status: 200,
        headers: { "Content-Type": "text/html" },
      });
    };

    // 1. Off-cycle manual_canary WITHOUT includeDisabledOffCycle: disabled_off_cycle feed MUST be skipped!
    const offCycleRes = await runPollTick(env, {
      triggerMode: "manual_canary",
      electionIdOverride: "tenex_offcycle_skip",
      now: new Date("2027-06-15T15:00:00.000Z"),
      feedsOverride: [travisFeed],
      fetchFn: mockFetch,
    });
    expect(offCycleRes.status).toBe("completed");
    expect(offCycleRes.feeds_attempted).toBe(0);
    expect(fetchedUrls).toHaveLength(0);

    // 2. Seed active 2028 general election window in D1 (2028-10-20 .. 2028-11-08T06:00:00Z).
    await env.WAIT_TIMES_DB.prepare(
      "INSERT INTO election_calendar (election_id, is_active, window_start_utc, window_end_utc, notes, updated_utc) " +
        "VALUES (?1, 1, ?2, ?3, ?4, ?5)",
    )
      .bind(
        "2028_general",
        "2028-10-20T00:00:00.000Z",
        "2028-11-08T06:00:00.000Z",
        "2028 General Election window",
        "2028-10-01T00:00:00.000Z",
      )
      .run();

    // 2a. Early Voting date (2028-10-25 < 2028-11-07) -> polls Early Voting Dashboard for 2028-11-07!
    const evRes = await runPollTick(env, {
      triggerMode: "cron",
      now: new Date("2028-10-25T16:00:00.000Z"),
      feedsOverride: [travisFeed],
      fetchFn: mockFetch,
    });
    expect(evRes.status).toBe("completed");
    expect(evRes.feeds_attempted).toBe(1);
    expect(fetchedUrls[0]).toBe(
      "https://updates.electionlink.net/widgets/travistx/2028-11-07/Early%20Voting%20Dashboard.html",
    );

    // 2b. Election Day date (2028-11-07) -> polls Election Day Voting Dashboard for 2028-11-07!
    const edRes = await runPollTick(env, {
      triggerMode: "cron",
      now: new Date("2028-11-07T16:00:00.000Z"),
      feedsOverride: [travisFeed],
      fetchFn: mockFetch,
    });
    expect(edRes.status).toBe("completed");
    expect(edRes.feeds_attempted).toBe(1);
    expect(fetchedUrls[1]).toBe(
      "https://updates.electionlink.net/widgets/travistx/2028-11-07/Election%20Day%20Voting%20Dashboard.html",
    );

    // 3. Unknown marker color rejects arbitrary unvalidated popup strings (defaults to unknown).
    const unknownHtml = `
      <script>
        var popup0 = new mapboxgl.Popup({ offset: 25 }).setHTML(
          '<table><tr><td>City Hall Annex<br>100 Main St</td><td style="font-size: 24px">UNEXPECTED_GARBAGE_TEXT</td></tr></table>'
        );
        new mapboxgl.Marker(el0).setLngLat([-97.74, 30.27]).setPopup(popup0).addTo(map);
      </script>
    `;
    const unkRecs = parseTenexDashboardHtml(unknownHtml, travisFeed, "2028-11-07T16:00:00.000Z");
    expect(unkRecs).toHaveLength(1);
    expect(unkRecs[0]!.wait_category).toBeNull();
    expect(unkRecs[0]!.wait_minutes).toBeNull();
    expect(unkRecs[0]!.site_status).toBe("unknown");
  });
});
