import { createExecutionContext, waitOnExecutionContext } from "cloudflare:test";
import { env } from "cloudflare:workers";
import { beforeEach, describe, expect, it } from "vitest";

import rawRegistry from "../feeds.json";
import schemaSql from "../schema.sql?raw";
import { runPollTick, timingSafeEqualStrings } from "../src/index";
import {
  ALLOWED_TELEMETRY_KEYS,
  type FeedConfig,
  type FeedRegistry,
  assertSafeOutFields,
  buildTickR2Key,
  isForbiddenPiiField,
  normalizeFeature,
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

describe("feeds.json declarative 10-feed registry", () => {
  it("contains all 10 live-verified feeds with safe allowlisted out_fields", () => {
    expect(REGISTRY.feeds).toHaveLength(10);
    expect(REGISTRY.max_free_tier_feeds).toBe(10);

    const ids = new Set(REGISTRY.feeds.map((f) => f.feed_id));
    expect(ids.size).toBe(10);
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
    ]) {
      expect(ids.has(requiredId)).toBe(true);
    }

    for (const feed of REGISTRY.feeds) {
      expect(feed.county_fips_2022).toMatch(/^\d{5}$/);
      expect(feed.state_abbr).toMatch(/^[A-Z]{2}$/);
      expect(feed.layer_url.startsWith("https://")).toBe(true);
      expect(() => assertSafeOutFields(feed.feed_id, feed.out_fields)).not.toThrow();
      for (const field of feed.out_fields) {
        expect(isForbiddenPiiField(field)).toBe(false);
      }
    }

    const laFeed = REGISTRY.feeds.find((f) => f.feed_id === "la_county_ca")!;
    expect(laFeed.out_fields).not.toContain("*");
    expect(laFeed.out_fields.length).toBeLessThanOrEqual(10);

    const adamsFeed = REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!;
    expect(adamsFeed.out_fields).toContain("people_in_line");
    expect(adamsFeed.field_map.people_in_line).toContain("people_in_line");

    const vmsFeed = REGISTRY.feeds.find((f) => f.feed_id === "burlington_nj_vms")!;
    expect(vmsFeed.out_fields).toContain("wait_staus");
    expect(vmsFeed.field_map.wait_minutes).toContain("wait_staus");
    expect(vmsFeed.field_map.wait_category).toContain("wait_staus");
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

describe("positive allowlist normalization and typo/domain mapping", () => {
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

  it("maps literal Burlington NJ VMS typo wait_staus for numeric and categorical values", () => {
    const vmsFeed = REGISTRY.feeds.find((f) => f.feed_id === "burlington_nj_vms")!;
    const numericRec = normalizeFeature(
      {
        attributes: {
          FacilityID: "34-2",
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
    expect(numericRec.wait_minutes).toBe(15);
    expect(numericRec.wait_category).toBeNull();
    expect(numericRec.site_status).toBe("Y");

    const catRec = normalizeFeature(
      {
        attributes: {
          FacilityID: "24-187",
          NAME_: "Masonville Fire Station",
          wait_staus: "Moderate (15-30 min)",
          wait_watch: "Y",
        },
        geometry: { x: -74.87074, y: 39.979365 },
      },
      vmsFeed,
      "2026-11-03T15:05:00.000Z",
      1,
    );
    expect(catRec.wait_minutes).toBeNull();
    expect(catRec.wait_category).toBe("Moderate (15-30 min)");
  });

  it("maps LA County coded WaitTime domain and Adams CO people_in_line cleanly", () => {
    const laFeed = REGISTRY.feeds.find((f) => f.feed_id === "la_county_ca")!;
    const laRec = normalizeFeature(
      {
        attributes: {
          VCID: 35443,
          PC_BuildingName: "Bonita Center for the Arts",
          WaitTime: 23,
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
    expect(laRec.wait_minutes).toBe(23);
    expect(laRec.wait_category).toBe("16 - 30 minutes");
    expect(laRec.people_in_line).toBe(50);
    expect(laRec.site_status).toBe("Active");

    const adamsFeed = REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!;
    const adamsRec = normalizeFeature(
      {
        attributes: {
          facilityid: "1",
          name: "Adams County Commerce City Motor Vehicle",
          waittime: 12,
          people_in_line: 14,
          publicview: "Yes",
          last_voter: "No",
          EditDate: 1793757644976,
          pocemail: "dropme@adamscountyco.gov",
        },
        geometry: { x: -104.938967, y: 39.826738 },
      },
      adamsFeed,
      "2026-11-03T15:00:00.000Z",
      0,
    );
    expect(adamsRec.wait_minutes).toBe(12);
    expect(adamsRec.people_in_line).toBe(14);
    expect(JSON.stringify(adamsRec)).not.toContain("dropme@adamscountyco.gov");
  });
});

describe("Workers runtime D1 gate, timeout isolation, and immutable R2 writes", () => {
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

  it("isolates AbortSignal.timeout and HTTP 500 failures without dropping healthy siblings", async () => {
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
        // Simulate hanging upstream that respects AbortSignal.timeout.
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
      // Healthy Burlington NJ VMS feed with injected PII columns that MUST be dropped.
      return Response.json({
        features: [
          {
            attributes: {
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

    // Verify gzipped R2 bundle exists and strictly drops injected PII.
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
    expect(ndjsonText).not.toContain("Leak Name");
    expect(ndjsonText).not.toContain("leak@example.gov");
    expect(ndjsonText).not.toContain("gis_staff_user");

    // Verify D1 feed_health updated for both failing and healthy feeds.
    const healthRows = await env.WAIT_TIMES_DB.prepare(
      "SELECT feed_id, consecutive_failures, backoff_until_utc, last_row_count FROM feed_health ORDER BY feed_id",
    ).all<{
      feed_id: string;
      consecutive_failures: number;
      backoff_until_utc: string | null;
      last_row_count: number;
    }>();
    const byId = new Map(healthRows.results.map((r) => [r.feed_id, r]));
    expect(byId.get("la_county_ca")?.consecutive_failures).toBe(1);
    expect(byId.get("la_county_ca")?.backoff_until_utc).not.toBeNull();
    expect(byId.get("broward_fl")?.consecutive_failures).toBe(1);
    expect(byId.get("burlington_nj_vms")?.consecutive_failures).toBe(0);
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

  it("rejects oversized upstream payloads via bounded streaming read without crashing siblings", async () => {
    const now = new Date("2026-11-03T17:20:00.000Z");
    const twoFeeds = [
      REGISTRY.feeds.find((f) => f.feed_id === "adams_co")!,
      REGISTRY.feeds.find((f) => f.feed_id === "spotsylvania_va")!,
    ];

    const mockFetch: typeof fetch = async (input) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
      if (url.includes("4PNQOtAivErR7nbT")) {
        const huge = "x".repeat(4096);
        return new Response(JSON.stringify({ features: [{ attributes: { name: huge } }] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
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

  it("compares manual canary secrets in constant time", async () => {
    expect(await timingSafeEqualStrings("secret-canary-token", "secret-canary-token")).toBe(true);
    expect(await timingSafeEqualStrings("secret-canary-token", "wrong")).toBe(false);
    expect(await timingSafeEqualStrings("secret-canary-token", "secret-canary-tokeX")).toBe(false);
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

  it("serves GET /health and returns 404 for unknown routes via ExportedHandler", async () => {
    const { default: worker } = await import("../src/index");
    const ctx = createExecutionContext();
    const healthResp = await worker.fetch(new Request("https://poller.local/health"), env, ctx);
    await waitOnExecutionContext(ctx);
    expect(healthResp.status).toBe(200);
    const body = (await healthResp.json()) as {
      status: string;
      feed_count: number;
      tier_mode: string;
      active_election_id: string | null;
    };
    expect(body.status).toBe("ok");
    expect(body.feed_count).toBe(10);
    expect(body.tier_mode).toBe("free_staging_canary");
    expect(body.active_election_id).toBeNull();

    const ctx2 = createExecutionContext();
    const notFoundResp = await worker.fetch(new Request("https://poller.local/unknown"), env, ctx2);
    await waitOnExecutionContext(ctx2);
    expect(notFoundResp.status).toBe(404);
  });
});
