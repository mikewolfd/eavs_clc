import assert from 'node:assert/strict';
import test from 'node:test';
import { gunzipSync } from 'node:zlib';
import { InMemoryWaitTimesStore } from './mock-storage.js';
import {
  ALLOWED_TELEMETRY_KEYS,
  type FeedConfig,
  assertSafeOutFields,
  buildTickR2Key,
  gzipUtf8,
  inferTenexDashboardKind,
  isEmptyShellRecord,
  isForbiddenPiiField,
  normalizeFeature,
  parseCoordinates,
  parsePeopleInLine,
  parseSourceEditUtc,
  parseTenexDashboardHtml,
  parseWaitCategory,
  parseWaitMinutes,
  resolveElectionDateFromWindow,
  resolveFeedUrl,
  serializeAllowlistedNdjson,
} from './normalize.js';
import {
  FEED_REGISTRY,
  pollSingleFeed,
  runPollTick,
  runWithConcurrencyLimit,
  timingSafeEqualStrings,
} from './poller.js';

const SAMPLE_ARCGIS_FEED: FeedConfig = {
  feed_id: 'test_county_ga',
  adapter: 'arcgis_feature_layer',
  jurisdiction_name: 'Test County',
  county_fips_2022: '13121',
  state_abbr: 'GA',
  wait_measurement_type: 'continuous',
  layer_url: 'https://example.gov/arcgis/rest/services/WaitTimes/FeatureServer/0',
  where: '1=1',
  out_fields: ['SITE_ID', 'SITE_NAME', 'WAIT_MIN', 'PEOPLE', 'STATUS', 'EDIT_DATE'],
  field_map: {
    site_id: ['SITE_ID'],
    facility_name: ['SITE_NAME'],
    wait_minutes: ['WAIT_MIN'],
    wait_category: ['WAIT_CAT'],
    people_in_line: ['PEOPLE'],
    site_status: ['STATUS'],
    source_edit_utc: ['EDIT_DATE'],
  },
  status_code_labels: { '1': 'Open', '0': 'Closed' },
};

const SAMPLE_TENEX_FEED: FeedConfig = {
  feed_id: 'test_tenex_nc',
  adapter: 'tenex_mapbox_html',
  default_election_date: '2026-11-03',
  default_dashboard_kind: 'election_day',
  jurisdiction_name: 'Test Tenex County',
  county_fips_2022: '37119',
  state_abbr: 'NC',
  wait_measurement_type: 'coded_interval_right_censored',
  layer_url: 'https://example.gov/tenex/{election_date}/{dashboard_file}',
  where: '1=1',
  out_fields: ['html_dashboard'],
  field_map: {
    site_id: [],
    facility_name: [],
    wait_minutes: [],
    wait_category: [],
    people_in_line: [],
    site_status: [],
    source_edit_utc: [],
  },
  wait_code_labels: {
    green: '0-15 minutes',
    yellow: '16-30 minutes',
    red: 'Over 30 minutes',
  },
};

test('isForbiddenPiiField blocks PII, voter IDs, contact details, and GIS audit users while allowing telemetry columns', () => {
  const forbidden = [
    'Editor',
    'last_edited_user',
    'Creator',
    'contact_email',
    'POC_Phone',
    'clerkName',
    'voter_id',
    'NCID',
    'SSN',
    'date_of_birth',
    'drivers_license',
    'home_address',
    'firstName',
    'ip_address',
  ];
  for (const col of forbidden) {
    assert.equal(isForbiddenPiiField(col), true, `expected "${col}" to be blocked as forbidden PII/audit field`);
  }

  const allowed = [
    'OBJECTID',
    'SITE_NAME',
    'WAIT_MINUTES',
    'PEOPLE_IN_LINE',
    'POLL_STATUS',
    'EditDate',
    'COUNTY_FIPS',
  ];
  for (const col of allowed) {
    assert.equal(isForbiddenPiiField(col), false, `expected "${col}" to be allowed`);
  }
});

test('assertSafeOutFields rejects empty lists, wildcards, and PII columns across all production FEED_REGISTRY entries', () => {
  assert.throws(() => assertSafeOutFields('f1', []), /non-empty/);
  assert.throws(() => assertSafeOutFields('f1', ['*']), /wildcard/);
  assert.throws(() => assertSafeOutFields('f1', ['SITE_ID', 'contact_email']), /forbidden PII/);

  // Every production feed in feeds.json must pass PII safety and have unique feed_ids
  const seenIds = new Set<string>();
  assert.ok(FEED_REGISTRY.feeds.length >= 20, 'expected production FEED_REGISTRY to contain feeds');
  for (const feed of FEED_REGISTRY.feeds) {
    assert.equal(seenIds.has(feed.feed_id), false, `duplicate feed_id in feeds.json: ${feed.feed_id}`);
    seenIds.add(feed.feed_id);
    assert.doesNotThrow(
      () => assertSafeOutFields(feed.feed_id, feed.out_fields),
      `production feed ${feed.feed_id} has unsafe out_fields`,
    );
  }
});

test('Scalar telemetry parsers handle edge cases, out-of-range numbers, and coded labels safely', () => {
  assert.equal(parseWaitMinutes(12.346), 12.35);
  assert.equal(parseWaitMinutes('15 mins'), 15);
  assert.equal(parseWaitMinutes('No Wait'), 0);
  assert.equal(parseWaitMinutes(-5), null);
  assert.equal(parseWaitMinutes(2000), null);

  assert.equal(parseWaitCategory('2', { '2': '15–30 min' }), '15–30 min');
  assert.equal(parseWaitCategory('15 min'), null); // single numeric minute belongs in wait_minutes, not category
  assert.equal(parseWaitCategory('Moderate line'), 'Moderate line');

  assert.equal(parsePeopleInLine('42'), 42);
  assert.equal(parsePeopleInLine(-1), null);
  assert.equal(parsePeopleInLine(500_000), null);

  assert.equal(parseSourceEditUtc(1730808000000), '2024-11-05T12:00:00.000Z');
  assert.equal(parseSourceEditUtc(1730808000), '2024-11-05T12:00:00.000Z');
  assert.equal(parseSourceEditUtc('1990-01-01T00:00:00Z'), null);

  assert.deepEqual(parseCoordinates({ x: -84.388, y: 33.749 }), { lat: 33.749, lon: -84.388 });
  assert.deepEqual(parseCoordinates({ x: 0, y: 0 }), { lat: null, lon: null });
  assert.deepEqual(parseCoordinates({ x: 250, y: 95 }), { lat: null, lon: null });
});

test('normalizeFeature and serializeAllowlistedNdjson project ONLY allowlisted telemetry keys and strip injected PII', async () => {
  const polledUtc = '2026-11-03T15:00:00.000Z';
  const rec = normalizeFeature(
    {
      attributes: {
        SITE_ID: 'PCT-101',
        SITE_NAME: 'Central Library',
        WAIT_MIN: '18 mins',
        PEOPLE: 24,
        STATUS: '1',
        EDIT_DATE: 1730808000000,
        contact_email: 'pollworker@example.gov',
        last_edited_user: 'jsmith',
        ssn: '123-45-6789',
      },
      geometry: { x: -84.39, y: 33.75 },
    },
    SAMPLE_ARCGIS_FEED,
    polledUtc,
    0,
  );

  assert.equal(rec.site_id, 'test_county_ga:PCT-101');
  assert.equal(rec.facility_name, 'Central Library');
  assert.equal(rec.wait_minutes, 18);
  assert.equal(rec.people_in_line, 24);
  assert.equal(rec.site_status, 'Open');
  assert.equal(isEmptyShellRecord(rec), false);

  const ndjson = serializeAllowlistedNdjson([rec]);
  assert.equal(ndjson.includes('pollworker@example.gov'), false);
  assert.equal(ndjson.includes('jsmith'), false);
  assert.equal(ndjson.includes('123-45-6789'), false);

  const parsed = JSON.parse(ndjson.trim()) as Record<string, unknown>;
  assert.deepEqual(Object.keys(parsed).sort(), [...ALLOWED_TELEMETRY_KEYS].sort());

  const gz = await gzipUtf8(ndjson);
  assert.equal(gunzipSync(gz).toString('utf-8'), ndjson);
});

test('parseTenexDashboardHtml extracts Mapbox markers, scrubs embedded emails/phones/scripts, and handles malformed HTML', () => {
  const html = `
    <html>
      <body>
        <table>
          <tr><td><img src="MarkerGreen.png"></td><td>0-15 min</td></tr>
          <tr><td><img src="MarkerRed.png"></td><td>Over 30 min</td></tr>
        </table>
        <script>
          var popup1 = new mapboxgl.Popup().setHTML('<table><tr><td>Oak Elementary<br/>123 Main St<script>alert(1)</script></td><td style="font-size:24px">10-15</td></tr></table>');
          el1.classList.add('green-marker');
          new mapboxgl.Marker(el1).setLngLat([-80.8431, 35.2271]).setPopup(popup1).addTo(map);

          var popup2 = new mapboxgl.Popup().setHTML('<table><tr><td>Pine Hall clerk@county.gov (704) 555-0199<br/>456 Oak</td><td style="font-size:24px">No Data</td></tr></table>');
          el2.classList.add('blue-marker');
          new mapboxgl.Marker(el2).setLngLat([-80.85, 35.23]).setPopup(popup2).addTo(map);
        </script>
      </body>
    </html>
  `;

  const records = parseTenexDashboardHtml(html, SAMPLE_TENEX_FEED, '2026-11-03T16:00:00.000Z');
  assert.equal(records.length, 2);
  assert.equal(records[0]?.facility_name, 'Oak Elementary');
  assert.equal(records[0]?.wait_category, '0-15 min');
  assert.equal(records[0]?.site_status, 'Active');
  assert.equal(records[0]?.lat, 35.2271);
  assert.equal(records[0]?.lon, -80.8431);

  assert.equal(records[1]?.facility_name, 'Pine Hall');
  assert.equal(records[1]?.site_status, 'No data available');
  assert.equal(records[1]?.wait_category, null);
  // Ensure PII scrubbing removed both email and phone
  assert.equal(JSON.stringify(records).includes('clerk@county.gov'), false);
  assert.equal(JSON.stringify(records).includes('555-0199'), false);
  assert.equal(JSON.stringify(records).includes('alert(1)'), false);

  assert.deepEqual(parseTenexDashboardHtml('', SAMPLE_TENEX_FEED, '2026-11-03T16:00:00.000Z'), []);
  assert.deepEqual(parseTenexDashboardHtml('<div>unclosed', SAMPLE_TENEX_FEED, '2026-11-03T16:00:00.000Z'), []);
});

test('Tenex URL resolution and R2 key generation are deterministic and sanitized', () => {
  assert.equal(resolveElectionDateFromWindow('general_2026-11-03', null), '2026-11-03');
  assert.equal(inferTenexDashboardKind('2026-10-28T15:00:00Z', '2026-11-03'), 'early_voting');
  assert.equal(inferTenexDashboardKind('2026-11-03T15:00:00Z', '2026-11-03'), 'election_day');
  assert.equal(
    resolveFeedUrl(SAMPLE_TENEX_FEED, { electionDate: '2026-11-03', dashboardKind: 'early_voting' }),
    'https://example.gov/tenex/2026-11-03/Early%20Voting%20Dashboard.html',
  );
  assert.equal(
    buildTickR2Key('general 2026/11!', new Date('2026-11-03T14:05:00Z')),
    'raw/general_2026_11/2026/11/03/14_05.ndjson.gz',
  );
});

test('timingSafeEqualStrings matches identical secrets and rejects mismatches of same or differing lengths', () => {
  assert.equal(timingSafeEqualStrings('secret-token-123', 'secret-token-123'), true);
  assert.equal(timingSafeEqualStrings('secret-token-123', 'secret-token-124'), false);
  assert.equal(timingSafeEqualStrings('short', 'much-longer-token'), false);
  assert.equal(timingSafeEqualStrings('', 'non-empty'), false);
});

test('InMemoryWaitTimesStore active window selection, idempotent putObjectIfAbsent, and poll tick lifecycle', async () => {
  const store = new InMemoryWaitTimesStore();
  store.upsertElectionWindow({
    election_id: 'general_2026-11-03',
    is_active: true,
    window_start_utc: '2026-11-03T11:00:00.000Z',
    window_end_utc: '2026-11-04T02:00:00.000Z',
    notes: '2026 General Election',
  });

  // Inside vs outside window
  assert.equal(store.getActiveWindow('2026-11-03T15:00:00.000Z')?.election_id, 'general_2026-11-03');
  assert.equal(store.getActiveWindow('2026-11-02T15:00:00.000Z'), null);

  // Cron outside active window skips cleanly
  const offCycle = await runPollTick({
    triggerMode: 'cron',
    now: new Date('2026-11-02T15:00:00.000Z'),
    store,
    feedsOverride: [SAMPLE_ARCGIS_FEED],
  });
  assert.equal(offCycle.status, 'skipped_off_cycle');
  assert.equal(offCycle.feeds_attempted, 0);

  // Mocked successful ArcGIS fetch inside window writes gzipped NDJSON once and records health
  const mockFetch: typeof fetch = async () =>
    new Response(
      JSON.stringify({
        features: [
          {
            attributes: { SITE_ID: 'A1', SITE_NAME: 'Civic Center', WAIT_MIN: 9, PEOPLE: 5, STATUS: '1' },
            geometry: { x: -84.38, y: 33.74 },
          },
          // Empty shell row should be dropped automatically
          { attributes: {}, geometry: null },
        ],
      }),
      { status: 200, headers: { 'Content-Type': 'application/json' } },
    );

  const tickTime = new Date('2026-11-03T15:00:00.000Z');
  const firstRun = await runPollTick({
    triggerMode: 'cron',
    now: tickTime,
    store,
    feedsOverride: [SAMPLE_ARCGIS_FEED],
    fetchFn: mockFetch,
  });
  assert.equal(firstRun.status, 'completed');
  assert.equal(firstRun.feeds_succeeded, 1);
  assert.equal(firstRun.total_records, 1);
  assert.equal(firstRun.outcomes[0]?.empty_shell_dropped, 1);
  assert.ok(firstRun.r2_key && store.headObject(firstRun.r2_key));

  // Second run at the same minute must skip idempotently without overwriting
  const duplicateRun = await runPollTick({
    triggerMode: 'cron',
    now: tickTime,
    store,
    feedsOverride: [SAMPLE_ARCGIS_FEED],
    fetchFn: mockFetch,
  });
  assert.equal(duplicateRun.status, 'skipped_existing');

  // Concurrency helper preserves order and enforces concurrency limit
  let active = 0;
  let maxActive = 0;
  const out = await runWithConcurrencyLimit([1, 2, 3, 4, 5], 2, async (n) => {
    active += 1;
    maxActive = Math.max(maxActive, active);
    await new Promise((r) => setTimeout(r, 10));
    active -= 1;
    return n * 10;
  });
  assert.deepEqual(out, [10, 20, 30, 40, 50]);
  assert.ok(maxActive <= 2);

  // Oversized response byte cap triggers bounded rejection
  const hugeFetch: typeof fetch = async () =>
    new Response('x'.repeat(4096), { status: 200, headers: { 'Content-Type': 'application/json' } });
  const capped = await pollSingleFeed(
    SAMPLE_ARCGIS_FEED,
    tickTime.toISOString(),
    2000,
    512,
    hugeFetch,
  );
  assert.equal(capped.ok, false);
  assert.match(capped.error ?? '', /maxResponseBytes/);
});
