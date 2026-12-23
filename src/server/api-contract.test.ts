import assert from 'node:assert/strict';
import http from 'node:http';
import test, { after, before } from 'node:test';
import { createApp } from '../server.js';

let server: http.Server;
let baseUrl = '';

before(async () => {
  const app = await createApp({ attachFrontend: false });
  server = http.createServer(app);
  await new Promise<void>((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  assert.ok(addr && typeof addr === 'object', 'expected ephemeral port address');
  baseUrl = `http://127.0.0.1:${addr.port}`;
});

after(async () => {
  if (server) {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});

async function getJson<T = any>(path: string): Promise<{ status: number; headers: Headers; body: T }> {
  const res = await fetch(`${baseUrl}${path}`);
  const body = (await res.json()) as T;
  return { status: res.status, headers: res.headers, body };
}

test('GET /health returns ok status and feed registry counts', async () => {
  const { status, body } = await getJson('/health');
  assert.equal(status, 200);
  assert.equal(body.status, 'ok');
  assert.ok(body.feed_count >= 20);
  assert.equal(body.arcgis_feed_count + body.tenex_feed_count, body.feed_count);
});

test('GET /api/ddk/summary returns valid 51-state, 3,144-county home payload', async () => {
  const { status, body } = await getJson('/api/ddk/summary');
  assert.equal(status, 200);
  assert.equal(body.stateCount, 51);
  assert.equal(body.jurisdictionCount, 3144);
  assert.equal(body.reportingBars.length, 51);
  assert.equal(body.reportingSummary.statesBelow80, 17);
  assert.ok(Array.isArray(body.findings) && body.findings.length >= 6);
  assert.equal(body.questions.length, 6);
});

test('Findings HTTP routes return filtered lists, detail, CSV attachment, and 404 for unknown ids', async () => {
  const all = await getJson('/api/findings');
  assert.equal(all.status, 200);
  assert.ok(all.body.findings.length >= 6);

  const mailOnly = await getJson('/api/findings?question=mail');
  assert.equal(mailOnly.status, 200);
  assert.ok(mailOnly.body.findings.length >= 1);
  for (const f of mailOnly.body.findings) {
    assert.equal(f.questionSlug, 'mail');
  }

  const detail = await getJson('/api/findings/pattern-paperless-dre-audit-2024');
  assert.equal(detail.status, 200);
  assert.equal(detail.body.id, 'pattern-paperless-dre-audit-2024');

  const csvRes = await fetch(`${baseUrl}/api/findings/pattern-paperless-dre-audit-2024/export.csv`);
  assert.equal(csvRes.status, 200);
  assert.match(csvRes.headers.get('content-type') ?? '', /text\/csv/);
  assert.match(csvRes.headers.get('content-disposition') ?? '', /attachment; filename=".*paperless-dre-audit_2024\.csv"/);
  const csvText = await csvRes.text();
  assert.match(csvText, /eavs_only_paperless_dre,verifier_only_paperless_dre/);

  const missing = await getJson('/api/findings/does-not-exist');
  assert.equal(missing.status, 404);
  assert.equal(missing.body.error, 'Finding not found');

  const missingCsv = await getJson('/api/findings/does-not-exist/export.csv');
  assert.equal(missingCsv.status, 404);
});

test('Questions, Places, State, and County HTTP routes validate params and return 404 for invalid places', async () => {
  const equip = await getJson('/api/questions/equipment');
  assert.equal(equip.status, 200);
  assert.equal(equip.body.kpis[0].value, '81');
  assert.ok(equip.body.equipmentBreakdown.paperlessDiscrepancies.some((r: any) => r.stateAbbr === 'OK' && r.verifiedStandalone === 0 && r.verifiedHybrid === 77));

  const badQ = await getJson('/api/questions/nonexistent-topic');
  assert.equal(badQ.status, 404);

  const places = await getJson('/api/places/states?year=2024&measure=wait_minutes');
  assert.equal(places.status, 200);
  assert.equal(places.body.measureKey, 'wait_minutes');
  assert.equal(places.body.tileMap.states.length, 51);
  assert.ok(places.body.tileMap.states.find((s: any) => s.stateAbbr === 'AK')?.value !== null);

  const ak = await getJson('/api/places/state/ak?year=2024&measure=wait_minutes');
  assert.equal(ak.status, 200);
  assert.equal(ak.body.kpis.countyCount, 30);

  const badState = await getJson('/api/places/state/ZZ');
  assert.equal(badState.status, 404);

  const fulton = await getJson('/api/places/county/13121?year=2024');
  assert.equal(fulton.status, 200);
  assert.equal(fulton.body.stateAbbr, 'GA');
  assert.ok(fulton.body.history.length >= 10);

  const badCounty = await getJson('/api/places/county/99999');
  assert.equal(badCounty.status, 404);
});

test('Explore JSON & CSV, Wait Times, Method, and Search endpoints return valid contracts', async () => {
  const exp = await getJson('/api/explore?measure=wait_minutes&level=county&year=2024&state=AK');
  assert.equal(exp.status, 200);
  assert.equal(exp.body.reportedCount, 30);

  const expCsv = await fetch(`${baseUrl}/api/explore/export.csv?measure=wait_minutes&level=county&year=2024&state=AK`);
  assert.equal(expCsv.status, 200);
  assert.match(expCsv.headers.get('content-type') ?? '', /text\/csv/);
  const lines = (await expCsv.text()).trim().split('\n');
  assert.equal(lines.length, 31, 'expected header + 30 AK borough rows in CSV export');

  const wt = await getJson('/api/wait-times');
  assert.equal(wt.status, 200);
  assert.equal(wt.body.mrpSummary.countiesEstimated, 3144);

  const method = await getJson('/api/method');
  assert.equal(method.status, 200);
  assert.equal(method.body.datasetCount, method.body.datasets.length);

  const search = await getJson('/api/search?q=DRE');
  assert.equal(search.status, 200);
  assert.ok(search.body.jargonNote);
});

test('Registry, normalize preview, election calendar validation, canary auth, and unknown /api/* 404s', async () => {
  const feeds = await getJson('/api/feeds?adapter=tenex_mapbox_html');
  assert.equal(feeds.status, 200);
  assert.ok(feeds.body.filtered_count >= 1);

  const errata = await getJson('/api/errata?state=TX');
  assert.equal(errata.status, 200);
  assert.ok(errata.body.filtered_count >= 1);

  const eric = await getJson('/api/eric-timeline?status=exited');
  assert.equal(eric.status, 200);
  assert.equal(eric.body.filtered_count, 9);

  // Normalize preview strips PII and flags unsafe out_fields
  const preview = await fetch(`${baseUrl}/api/normalize/preview`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      feed_id: 'la_county_ca',
      out_fields: ['OBJECTID', 'contact_email'],
      arcgis_feature: {
        attributes: { OBJECTID: 1, contact_email: 'leak@example.gov', WAIT_TIME: 12 },
        geometry: { x: -118.24, y: 34.05 },
      },
    }),
  });
  assert.equal(preview.status, 200);
  const previewJson = (await preview.json()) as any;
  assert.equal(previewJson.out_fields_safe, false);
  assert.ok(previewJson.dropped_input_keys.includes('contact_email'));

  const badFeed = await fetch(`${baseUrl}/api/normalize/preview`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ feed_id: 'unknown_feed_xyz' }),
  });
  assert.equal(badFeed.status, 404);

  // Election calendar input validation (400 on bad inputs, 201 on valid)
  const badCal1 = await fetch(`${baseUrl}/api/election-calendar`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ election_id: 'missing_dates' }),
  });
  assert.equal(badCal1.status, 400);

  const badCal2 = await fetch(`${baseUrl}/api/election-calendar`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      election_id: 'inverted_window',
      window_start_utc: '2026-11-05T00:00:00Z',
      window_end_utc: '2026-11-03T00:00:00Z',
    }),
  });
  assert.equal(badCal2.status, 400);

  const goodCal = await fetch(`${baseUrl}/api/election-calendar`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      election_id: 'contract_test_window',
      is_active: false,
      window_start_utc: '2026-11-03T10:00:00Z',
      window_end_utc: '2026-11-04T02:00:00Z',
      notes: 'HTTP contract test window',
    }),
  });
  assert.equal(goodCal.status, 201);

  // Canary auth enforcement: 503 when secret unset, 401 on wrong token
  const prevSecret = process.env.MANUAL_CANARY_TOKEN;
  try {
    delete process.env.MANUAL_CANARY_TOKEN;
    const disabled = await fetch(`${baseUrl}/canary`, { method: 'POST' });
    assert.equal(disabled.status, 503);

    process.env.MANUAL_CANARY_TOKEN = 'test-secret-canary-token';
    const unauth = await fetch(`${baseUrl}/canary`, {
      method: 'POST',
      headers: { Authorization: 'Bearer wrong-token' },
    });
    assert.equal(unauth.status, 401);
  } finally {
    if (prevSecret === undefined) delete process.env.MANUAL_CANARY_TOKEN;
    else process.env.MANUAL_CANARY_TOKEN = prevSecret;
  }

  // Unknown /api/* route always returns JSON 404, never HTML
  const unknownApi = await getJson('/api/does-not-exist-anywhere');
  assert.equal(unknownApi.status, 404);
  assert.equal(unknownApi.body.error, 'Not found');
});

test('VCU routes, level=town explore, and canonical >=67-row /api/errata contracts', async () => {
  const maVcus = await getJson('/api/places/state/ma/vcus?year=2024');
  assert.equal(maVcus.status, 200);
  assert.equal(maVcus.body.stateAbbr, 'MA');
  assert.equal(typeof maVcus.body.townLevelAvailable, 'boolean');
  assert.ok(Array.isArray(maVcus.body.rows));

  const badVcuState = await getJson('/api/places/state/ZZ/vcus');
  assert.equal(badVcuState.status, 404);

  const vcuQuery = await getJson('/api/vcu?state=MA&year=2024');
  assert.equal(vcuQuery.status, 200);
  assert.equal(typeof vcuQuery.body.townLevelAvailable, 'boolean');
  assert.ok(Array.isArray(vcuQuery.body.rows));

  const townExplore = await getJson('/api/explore?measure=mail_rejection_rate&level=town&year=2024&state=MA');
  assert.equal(townExplore.status, 200);
  assert.equal(townExplore.body.level, 'town');
  assert.equal(typeof townExplore.body.townLevelAvailable, 'boolean');

  const allErrata = await getJson('/api/errata');
  assert.equal(allErrata.status, 200);
  assert.ok(
    allErrata.body.total_count >= 67,
    `expected >= 67 canonical errata rows from /api/errata, got ${allErrata.body.total_count}`,
  );
  const ids = new Set(allErrata.body.rows.map((r: any) => r.erratum_id));
  assert.equal(ids.has('MA_2024_PWORKER_STATUTORY_FLOOR'), true);
  assert.equal(ids.has('MA_2020_MEDSL_BLANKS_IN_OTHER'), true);
  assert.equal(ids.has('ME_2020_MEDSL_BLANKS_IN_OTHER'), true);
});
