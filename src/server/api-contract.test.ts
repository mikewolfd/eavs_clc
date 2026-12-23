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
  assert.equal(body.topics.length, 9);
  assert.equal(body.dataLayers.reduce((n: number, l: any) => n + l.count, 0), body.datasetCount);
  assert.equal(body.sourceCount, body.dataLayers.find((l: any) => l.layer === 'source').count);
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
  assert.match(csvRes.headers.get('content-disposition') ?? '', /attachment; filename=".*paperless-dre-audit-2024\.csv"/);
  const csvText = await csvRes.text();
  assert.match(csvText, /eavs_only_paperless_dre,verifier_only_paperless_dre/);

  const missing = await getJson('/api/findings/does-not-exist');
  assert.equal(missing.status, 404);
  assert.equal(missing.body.error, 'Finding not found');

  const missingCsv = await getJson('/api/findings/does-not-exist/export.csv');
  assert.equal(missingCsv.status, 404);
});

test('Topic routes return all nine topics, their findings and tables, and 404 for unknown ones', async () => {
  const home = (await getJson('/api/ddk/summary')).body;
  const pages = await Promise.all(home.topics.map((t: any) => getJson(`/api/topics/${t.slug}`)));
  const listed: string[] = [];
  for (const [i, { status, body }] of pages.entries()) {
    const topic = home.topics[i];
    assert.equal(status, 200, topic.slug);
    assert.equal(body.title, topic.title);
    assert.equal(body.findings.length, topic.findingCount);
    assert.ok(body.tables.length > 0, `${topic.slug} has tables`);
    assert.ok(!/NaN|undefined|null|No years/.test(JSON.stringify([body.plainIntro, body.kpis, body.panels, body.yearSpan])), topic.slug);
    listed.push(...body.findings.map((f: any) => f.id));
  }
  // Every finding sits in exactly one topic.
  assert.deepEqual(listed.sort(), home.findings.map((f: any) => f.id).sort());

  const some = await getJson('/api/findings?topic=mail-voting');
  assert.ok(some.body.findings.every((f: any) => f.topicSlug === 'mail-voting'));

  const withResults = pages.filter((p) => p.body.showElectionResults).map((p) => p.body.slug);
  assert.deepEqual(withResults, ['votes'], 'election results are background in one topic only');
  assert.equal((await getJson('/api/topics/no-such-topic')).status, 404);
});

test('The way people voted adds up to all ballots, with all-mail places counted as mail', async () => {
  const { body } = await getJson('/api/topics/votes');
  const bars = body.panels.find((p: any) => p.id === 'how-people-voted').bars;
  const total = bars.reduce((n: number, b: any) => n + b.value, 0);
  assert.ok(Math.abs(total - 1) < 0.001, `shares add up to ${total}`);
  assert.ok(bars.find((b: any) => b.label === 'By mail').value > 0.25);
});

test('Rules already in force when the law table starts are not counted as changes', async () => {
  const { body } = await getJson('/api/topics/laws');
  assert.ok(body.lawsAndCourts.lawEventTotal > 0);
  assert.ok(body.lawsAndCourts.lawEvents.every((e: any) => !String(e.id ?? '').includes('baseline')));
  const onRecord = Number(body.kpis[0].value.replace(/,/g, ''));
  assert.ok(onRecord <= body.lawsAndCourts.lawEventTotal && onRecord < 1000, `${onRecord} changes`);
});

test('A county whose row is a reporting mistake is not listed among the biggest drops', async () => {
  const { body } = await getJson('/api/topics/polling-places');
  const rows = body.panels[0].table.rows.map((r: any) => r[0].text);
  assert.ok(rows.length > 0);
  assert.ok(!rows.includes('Stark County, IL'), 'its 2020 row has 117 polling places for 2,882 ballots');
});

test('No district is shown a range too wide to mean anything', async () => {
  const { body } = await getJson('/api/places/district/il/7');
  for (const m of body.measures) if (m.low !== null) assert.ok(m.high - m.low <= 0.3, m.label);
});

test('The data library lists every catalog table, each with a page and a download', async () => {
  const { body: library } = await getJson('/api/data');
  const { body: home } = await getJson('/api/ddk/summary');
  assert.equal(library.tables.length, home.datasetCount);
  assert.ok(library.tables.every((t: any) => t.topics.length > 0 && t.description));

  const details = await Promise.all(library.tables.map((t: any) => getJson(`/api/data/${t.alias}`)));
  for (const { status, body } of details) {
    assert.equal(status, 200);
    assert.ok(body.files.length > 0 && body.files.every((f: any) => f.url.startsWith('https://')), body.alias);
    assert.equal(body.columns.length, body.columnCount);
  }
  assert.equal((await getJson('/api/data/no-such-table')).status, 404);
});

test('District routes show an estimate with its range, and never a number the records cannot support', async () => {
  const { body } = await getJson('/api/places/districts');
  assert.equal(body.districts.length, 436, '435 seats and D.C.');

  // CA-01 in 120th Congress carries range-only Manski bounds on mail rejections (value=null)
  // while CA-02 carries a point estimate inside its interval.
  const ca1 = await getJson('/api/places/district/ca/1');
  assert.equal(ca1.status, 200);
  const ca1Mail = ca1.body.measures.find((m: any) => m.key === 'mail_rejection_rate');
  assert.equal(ca1Mail.isExact, false);
  assert.ok(ca1Mail.low !== null && ca1Mail.high !== null && ca1Mail.low <= ca1Mail.high);
  if (ca1Mail.value !== null) {
    assert.ok(ca1Mail.low <= ca1Mail.value && ca1Mail.value <= ca1Mail.high);
  }

  const ca2 = await getJson('/api/places/district/ca/2');
  assert.equal(ca2.status, 200);
  const ca2Mail = ca2.body.measures.find((m: any) => m.key === 'mail_rejection_rate');
  assert.equal(ca2Mail.isExact, false);
  assert.ok(
    ca2Mail.value !== null && ca2Mail.low !== null && ca2Mail.high !== null &&
    ca2Mail.low <= ca2Mail.value && ca2Mail.value <= ca2Mail.high,
  );

  // Texas 7 is one part of a few big counties, so its numbers can't be told apart from theirs.
  const tx7 = await getJson('/api/places/district/TX/7');
  assert.ok(tx7.body.measures.every((m: any) => m.value === null || m.isExact));
  assert.equal((await getJson('/api/places/district/ak/at-large')).status, 200);
  assert.equal((await getJson('/api/places/district/ca/99')).status, 404);
});

test('Districts and counties name each other, and offices are called what they are', async () => {
  const { body } = await getJson('/api/places/districts');
  for (const d of body.districts) {
    const { body: page } = await getJson(`/api/places/district/${d.stateAbbr}/${d.code}`);
    const total = page.counties.reduce((sum: number, c: any) => sum + c.shareOfDistrict, 0);
    assert.ok(Math.abs(total - 1) < 1e-9, `${d.name}: counties add up to ${total}`);
    assert.ok(page.counties.every((c: any) => /[a-z]/.test(c.name)), `${d.name} has a county with no name`);
  }

  const ma1 = (await getJson('/api/places/district/ma/1')).body;
  assert.equal(ma1.offices.kind, 'town', 'Massachusetts has 14 counties, so its 83 offices are cities and towns');
  assert.ok(ma1.counties.length < 14);
  assert.ok(ma1.measures.every((m: any) => !/count(y|ies)/.test(m.plainSentence)));
  assert.equal((await getJson('/api/places/district/ga/1')).body.offices.kind, 'county');
  assert.equal((await getJson('/api/places/district/wy/at-large')).body.offices.kind, 'whole');

  const la = (await getJson('/api/places/county/06037')).body;
  assert.ok(la.districts.length > 10);
  assert.ok(Math.abs(la.districts.reduce((sum: number, d: any) => sum + d.share, 0) - 1) < 1e-9);
  const back = (await getJson(`/api/places/district/ca/${la.districts[0].code}`)).body;
  assert.ok(back.counties.some((c: any) => c.fips === '06037'));
  // Connecticut's planning regions replaced its counties after the 2020 Census.
  assert.ok((await getJson('/api/places/county/09110')).body.districts.length > 1);
});

test('Presidential results list every state, and a state\'s counties, in alphabetical order', async () => {
  const all = await getJson('/api/background/president');
  assert.equal(all.body.rows.length, 51);
  for (const r of all.body.rows) assert.equal(r.democrat + r.republican + r.other, r.total, r.name);
  const names = all.body.rows.map((r: any) => r.name);
  assert.deepEqual(names, [...names].sort((a: string, b: string) => a.localeCompare(b)));
  const nc = await getJson('/api/background/president?state=nc&year=2020');
  assert.equal(nc.body.rows.length, 100);
  assert.equal((await getJson('/api/background/president?state=zz')).status, 404);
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
  assert.ok(Array.isArray(maVcus.body.rows) && maVcus.body.rows.length > 0);

  const badVcuState = await getJson('/api/places/state/ZZ/vcus');
  assert.equal(badVcuState.status, 404);

  const vcuQuery = await getJson('/api/vcu?state=MA&year=2024');
  assert.equal(vcuQuery.status, 200);
  assert.equal(typeof vcuQuery.body.townLevelAvailable, 'boolean');
  assert.ok(Array.isArray(vcuQuery.body.rows) && vcuQuery.body.rows.length > 0);

  const townExplore = await getJson('/api/explore?measure=mail_rejection_rate&level=town&year=2024&state=MA');
  assert.equal(townExplore.status, 200);
  assert.equal(townExplore.body.level, 'town');
  assert.equal(townExplore.body.townLevelAvailable, true);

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

test('GET /api/places/zips groups ZIP codes by first three digits and lists every county they reach', async () => {
  const dallas = await getJson('/api/places/zips/752');
  assert.equal(dallas.status, 200);
  const split = dallas.body.zips['75287'];
  assert.ok(split.counties.length > 1, '75287 crosses county lines');
  assert.ok(split.counties.every((c: any, i: number) => i === 0 || c.share <= split.counties[i - 1].share), 'largest share first');
  const dallasPart = split.counties.find((c: any) => c.fips === '48113');
  assert.ok(dallasPart.districts.length > 0 && dallasPart.districts.every((d: any) => /^Texas District \d+$/.test(d.name)));
  const austin = (await getJson('/api/places/zips/787')).body.zips['78704'];
  assert.equal(austin.counties[0].districts[0].name, 'Texas District 37', 'not District 21, which left Austin in 2023');
  const rockefeller = (await getJson('/api/places/zips/100')).body.zips['10020'];
  assert.equal(rockefeller.counties[0].districts[0].name, 'New York District 12', 'no homes, so matched by land');
  assert.ok(dallas.body.electionMail.lowPct <= dallas.body.electionMail.highPct);

  const dc = (await getJson('/api/places/zips/200')).body.zips['20001'];
  assert.deepEqual(dc.counties.map((c: any) => c.fips), ['11001']);
  assert.equal(dc.counties[0].districts[0].code, 'at-large');
  assert.equal(dc.mail.stateAbbr, 'DC');

  const ct = (await getJson('/api/places/zips/065')).body.zips['06511'];
  assert.equal(ct.counties[0].fips, '09170', 'Connecticut uses its 2022 planning regions');

  assert.deepEqual((await getJson('/api/places/zips/000')).body.zips, {});
  assert.equal((await getJson('/api/places/zips/20001')).status, 404);
});
