import test from 'node:test';
import assert from 'node:assert/strict';
import {
  exportExploreCsv,
  exportFindingCsv,
  getAllStatesSummary,
  getCountyDetail,
  getExploreData,
  getFindingById,
  getFindingsList,
  getHomeSummary,
  getQuestionDetail,
  getStateDetail,
  getWaitTimesPayload,
  searchAll,
} from './data-service.js';
import '../__tests__/vcu-remediation.test.js';

test('mail question counts ballot-curing states accurately (30 states, not 0)', async () => {
  const mail = await getQuestionDetail('mail');
  assert.ok(mail);
  const cureKpi = mail.kpis.find((k) => k.label === 'States with ballot curing');
  assert.ok(cureKpi);
  assert.equal(cureKpi.value, '30 states');
});

test('wait times respects MRP kill gate and surfaces real 2024 baselines instead of 0 counties', async () => {
  const wt = await getWaitTimesPayload();
  assert.ok(wt.mrpSummary.countiesEstimated > 0, 'expected non-zero estimated counties');
  assert.ok(wt.mrpSummary.longestCounties.length > 0, 'expected top wait counties populated');
  assert.ok(
    wt.feeds.filter((f) => f.mrpWaitMeanMinutes !== null).length === wt.feeds.length,
    'expected all registered live feeds to have a 2024 baseline',
  );
  // Burlington County NJ has two distinct feeds — their display labels must be distinguishable
  const burl = wt.feeds.filter((f) => f.countyFips === '34005');
  assert.equal(burl.length, 2);
  assert.notEqual(burl[0]!.displayName, burl[1]!.displayName);
});

test('paperless DRE finding has complete 2016-2024 trend, accurate chart labels, and dedicated equipment CSV', async () => {
  const finding = await getFindingById('pattern-paperless-dre-audit-2024');
  assert.ok(finding);
  for (const yr of [2016, 2018, 2020, 2022, 2024]) {
    const pt = finding.series.find((s) => s.year === yr);
    assert.ok(pt && pt.value !== null, `expected non-null value for ${yr}`);
  }
  const trendCheck = finding.checks.find((c) => c.id === 'trend');
  assert.ok(trendCheck);
  assert.equal(trendCheck.plainSummary.includes('Not reported'), false);
  // Root cause #1 & #2: chart must label the national series accurately & export equipment data
  assert.ok(finding.seriesLabel && !/2 states with reporting gaps/i.test(finding.seriesLabel));
  assert.equal(finding.csvExportUrl, '/api/findings/pattern-paperless-dre-audit-2024/export.csv');
  const csv = await exportFindingCsv('pattern-paperless-dre-audit-2024');
  assert.ok(csv);
  assert.ok(csv.csv.includes('eavs_paperless_dre'), 'equipment finding CSV should export paperless DRE columns');
});

test('Los Angeles County (06037) is bucketed as major metro urban and formats rural share as <1%, not 88%', async () => {
  const la = await getCountyDetail('06037', 2024);
  assert.ok(la);
  assert.equal(la.peerGroupLabel, 'major metro urban counties');
  assert.equal(la.formattedRuralPct, '0.9%');
});

test('ERIC finding headline reflects actual 2022-2024 trajectory rather than claiming divergence when gap narrowed', async () => {
  const eric = await getFindingById('pattern-eric-removals-2024');
  assert.ok(eric);
  const p22 = eric.groupComparison?.points.find((p) => p.year === 2022);
  const p24 = eric.groupComparison?.points.find((p) => p.year === 2024);
  assert.ok(p22 && p24 && p22.groupA !== null && p22.groupB !== null && p24.groupA !== null && p24.groupB !== null);
  const priorGap = Math.abs(p22.groupA - p22.groupB);
  const latestGap = Math.abs(p24.groupA - p24.groupB);
  if (latestGap < priorGap) {
    assert.equal(/\bdiverged\b/i.test(eric.title), false, `title should not claim "diverged": ${eric.title}`);
  }
});

test('provisional question KPI uses paired numerator/denominator matching the questions index', async () => {
  const [home, prov] = await Promise.all([getHomeSummary(), getQuestionDetail('provisional')]);
  assert.ok(prov);
  const provOverview = home.questions.find((q) => q.slug === 'provisional');
  const rateKpi = prov.kpis.find((k) => k.label === 'National rate per 1,000 votes');
  assert.ok(provOverview && rateKpi);
  assert.ok(
    provOverview.headlineStat.startsWith(rateKpi.value),
    `overview "${provOverview.headlineStat}" should match question KPI "${rateKpi.value}"`,
  );
});

test('missing data question & finding exclude territories consistently (50 states + D.C.)', async () => {
  const [home, missing, finding] = await Promise.all([
    getHomeSummary(),
    getQuestionDetail('missing'),
    getFindingById('pattern-missing-reporting-2024'),
  ]);
  assert.ok(missing && finding);
  const below80Kpi = missing.kpis.find((k) => k.label === 'States below 80%');
  assert.ok(below80Kpi);
  assert.equal(below80Kpi.value, `${home.reportingSummary.statesBelow80} states`);
  // 2022 50-states+DC median is ~0.8707 vs 0.8663 with territories
  const pt2022 = finding.series.find((s) => s.year === 2022);
  assert.ok(pt2022 && pt2022.value !== null && pt2022.value > 0.869, `expected 50+DC 2022 median >0.869, got ${pt2022?.value}`);
  assert.ok(finding.seriesLabel && /median/i.test(finding.seriesLabel));
});

test('equipment question RLA count aligns with authorized-or-required statute panel and excludes territories from breakdown', async () => {
  const equip = await getQuestionDetail('equipment');
  assert.ok(equip);
  const rlaKpi = equip.kpis.find((k) => k.label === 'Risk-limiting audit states');
  assert.ok(rlaKpi);
  assert.equal(rlaKpi.value, '19 states');
  assert.ok(equip.equipmentBreakdown);
  // 6,373 total rows minus 5 territory rows = 6,368 jurisdictions in 50 states & D.C.
  assert.equal(equip.equipmentBreakdown.totalJurisdictions, 6368);
});

test('Explore hideErrata on TX 2024 mail rejections does not hide all Texas counties for a Harris UOCAVA erratum', async () => {
  const txMail = await getExploreData({
    measure: 'mail_rejection_rate',
    level: 'county',
    year: 2024,
    state: 'TX',
    hideErrata: true,
    pageSize: 50,
  });
  assert.ok(txMail.totalMatched >= 200, `expected >= 200 TX counties visible, got ${txMail.totalMatched}`);
});

test('exportExploreCsv exports all matched county rows (>3,000, never clamped to 200) and includes compareWith column', async () => {
  const exp = await exportExploreCsv({
    measure: 'mail_rejection_rate',
    compareWith: 'wait_minutes',
    level: 'county',
    year: 2024,
  });
  const lines = exp.csv.trim().split(/\r?\n/);
  assert.ok(lines.length > 3000, `expected >3000 county CSV lines, got ${lines.length}`);
  assert.ok(lines[0]!.includes('wait_minutes'), 'expected compareWith column in CSV header');
});

test('ExploreResponse carries typed compareWithUnit matching MEASURE_SPECS', async () => {
  const data = await getExploreData({
    measure: 'mail_rejection_rate',
    compareWith: 'wait_minutes',
    level: 'county',
    year: 2024,
  });
  assert.equal(data.compareWithUnit, 'minutes');
});

test('Alaska boroughs (e.g. Matanuska-Susitna 02170) resolve cleanly with wait baseline instead of 404', async () => {
  const ak = await getCountyDetail('02170', 2024);
  assert.ok(ak, 'expected Matanuska-Susitna Borough (02170) to resolve instead of returning null');
  assert.equal(ak.stateAbbr, 'AK');
  const wait = ak.measures.find((m) => m.key === 'wait_minutes');
  assert.ok(wait && wait.value !== null && wait.value > 30, `expected SPAE wait ~40.9m, got ${wait?.value}`);
  assert.match(ak.summarySentence, /statewide/i);
});

test('State changeLog sorts newest-first BEFORE slicing so recent 2020-2024 TX events appear', async () => {
  const tx = await getStateDetail('TX', 2024);
  assert.ok(tx);
  assert.ok(tx.changeLog.length > 0);
  const newestYear = Number(tx.changeLog[0]!.date.slice(0, 4));
  assert.ok(newestYear >= 2021, `expected newest TX changeLog event >= 2021, got ${tx.changeLog[0]!.date}`);
});

test('Mail findings and county profiles filter errata via erratumMatchesPlace (no Bell/Harris leak on Fort Bend)', async () => {
  const mailFindings = await getFindingsList('mail');
  assert.ok(mailFindings.length >= 1, 'expected at least one mail finding');
  for (const summary of mailFindings) {
    const detail = await getFindingById(summary.id);
    assert.ok(detail);
    const joinedUnknowns = detail.unknowns.join(' ');
    assert.equal(/Harris County/i.test(joinedUnknowns), false, `${summary.id} must not leak Harris UOCAVA erratum`);
    assert.equal(/Bell County/i.test(joinedUnknowns), false, `${summary.id} must not leak Bell provisional erratum`);
  }

  const fortBendCounty = await getCountyDetail('48157', 2024);
  assert.ok(fortBendCounty);
  const countyErrataText = fortBendCounty.errata.map((e) => e.issue).join(' ');
  assert.equal(/Harris County/i.test(countyErrataText), false, 'Fort Bend county profile must not show Harris-only erratum');
});

test('State and County voting rules display plain-English labels with no raw snake_case tokens', async () => {
  const ca = await getStateDetail('CA', 2024);
  assert.ok(ca);
  for (const r of ca.rules) {
    assert.equal(/_/.test(r.value), false, `rule "${r.label}" should not expose raw snake_case value "${r.value}"`);
  }
});

test('Search prioritizes election acronym jargon (DRE) over partial county substring (Drew County)', async () => {
  const sr = await searchAll('DRE');
  assert.ok(sr.bestMatch, 'expected a bestMatch for DRE');
  assert.equal(sr.bestMatch.to, '/questions/equipment', `expected /questions/equipment, got ${sr.bestMatch.to}`);
});

test('Alaska state overview surfaces all 30 boroughs instead of 0 counties and empty grid', async () => {
  const states = await getAllStatesSummary(2024);
  const akRow = states.states.find((s) => s.stateAbbr === 'AK');
  assert.ok(akRow && akRow.countyCount === 30, `expected 30 AK boroughs in states list, got ${akRow?.countyCount}`);

  const akDetail = await getStateDetail('AK', 2024, 'wait_minutes');
  assert.ok(akDetail);
  assert.equal(akDetail.kpis.countyCount, 30);
  assert.equal(akDetail.countyGrid.length, 30);
  const matSu = akDetail.countyGrid.find((c) => c.fips === '02170');
  assert.ok(matSu && matSu.value !== null && matSu.value > 30, `expected Mat-Su wait baseline in AK grid, got ${matSu?.formattedValue}`);
});

test('State court logs and Question law events have clean plain-English formatting and accurate topic filtering', async () => {
  const ct = await getStateDetail('CT', 2024);
  const ak = await getStateDetail('AK', 2024);
  assert.ok(ct && ak);
  for (const ev of [...ct.changeLog, ...ak.changeLog]) {
    assert.equal(ev.detail.trim().startsWith('·'), false, `changeLog detail must not start with stray dot: "${ev.detail}"`);
    assert.equal(/\b[a-z]+_[a-z]+\b/.test(ev.detail), false, `changeLog detail must not leak snake_case: "${ev.detail}"`);
  }

  const mailQ = await getQuestionDetail('mail');
  assert.ok(mailQ);
  for (const ev of mailQ.lawsAndCourts.lawEvents) {
    if (ev.policy.toLowerCase().includes('automatic')) {
      assert.equal(ev.value.includes('polls'), false, `mail_automatic event must not say "polls": "${ev.value}"`);
    }
  }

  const removalsQ = await getQuestionDetail('removals');
  assert.ok(removalsQ);
  assert.equal(
    removalsQ.lawsAndCourts.lawEvents.some((e) => /automatic mailings/i.test(e.policy)),
    false,
    'removals question must not include mail_automatic law events',
  );

  const equipQ = await getQuestionDetail('equipment');
  assert.ok(equipQ);
  assert.equal(
    equipQ.lawsAndCourts.lawEvents.some((e) => /citizenship|automatic registration/i.test(e.policy)),
    false,
    'equipment question must not include DPOC or automatic voter registration laws',
  );
});

test('Explore narrows availableYears per measure and snaps unsupported years cleanly', async () => {
  const wait = await getExploreData({ measure: 'wait_minutes', level: 'county', year: 2016 });
  assert.deepEqual(wait.availableYears, [2024]);
  assert.equal(wait.year, 2024);
  assert.ok(wait.reportedCount > 3000, `expected wait_minutes to snap to 2024 with >3,000 reported, got ${wait.reportedCount}`);

  const rep = await getExploreData({ measure: 'reporting_score', level: 'county', year: 2016 });
  assert.deepEqual(rep.availableYears, [2024, 2022, 2020]);
  assert.equal(rep.year, 2024);
  assert.ok(rep.reportedCount > 3000);
});

test('Paperless DRE pattern finding sets peerMedian to null instead of stale 2016 share', async () => {
  const dre = await getFindingById('pattern-paperless-dre-audit-2024');
  assert.ok(dre);
  assert.equal(dre.peerMedian, null, `expected null peerMedian for DRE pattern finding, got ${dre.peerMedian}`);
});

test('Pattern findings expose per-state small multiples including counter-examples', async () => {
  const eric = await getFindingById('pattern-eric-removals-2024');
  assert.ok(eric && eric.stateMultiples, 'ERIC pattern finding must include stateMultiples');
  assert.ok(eric.stateMultiples.items.length >= 20, `expected >=20 ERIC-history states, got ${eric.stateMultiples.items.length}`);
  const exited = eric.stateMultiples.items.filter((i) => i.eventYear !== null);
  const stayed = eric.stateMultiples.items.filter((i) => i.eventYear === null);
  assert.ok(exited.length >= 8, `expected >=8 exited states, got ${exited.length}`);
  assert.ok(stayed.length >= 15, `expected >=15 continuing ERIC states, got ${stayed.length}`);
  assert.ok(
    exited.some((i) => i.tag === 'FELL AFTER EXIT'),
    'ERIC stateMultiples must honestly show exited states where removals fell',
  );
  const ericAbbrs = eric.stateMultiples.items.map((i) => i.stateAbbr);
  assert.equal(new Set(ericAbbrs).size, ericAbbrs.length, 'ERIC stateMultiples must not contain duplicate stateAbbr keys');
  assert.equal(ericAbbrs.filter((a) => a === 'VA').length, 1, 'Virginia must appear exactly once (as 2023 exited state)');
  assert.equal(ericAbbrs.includes('HI'), false, 'Post-2024 joiner HI must not be in 2024 continuing ERIC cohort');
  assert.equal(ericAbbrs.includes('NY'), false, 'Post-2024 joiner NY must not be in 2024 continuing ERIC cohort');

  const missing = await getFindingById('pattern-missing-reporting-2024');
  assert.ok(missing && missing.stateMultiples, 'Missing data finding must include stateMultiples');
  assert.equal(missing.stateMultiples.items.length, 17, 'expected 17 states below 80% in 2024');
  const missingAbbrs = missing.stateMultiples.items.map((i) => i.stateAbbr);
  assert.equal(new Set(missingAbbrs).size, missingAbbrs.length, 'Missing-data stateMultiples must have unique stateAbbr keys');
  for (const item of missing.stateMultiples.items) {
    assert.equal(item.points.length, 3, `expected 2020/2022/2024 series for ${item.stateAbbr}`);
  }
});

test('Places summary returns a 51-state national tileMap for any valid measure', async () => {
  const mailMap = await getAllStatesSummary(2024, 'mail_rejection_rate');
  assert.equal(mailMap.measureKey, 'mail_rejection_rate');
  assert.equal(mailMap.tileMap.states.length, 51);
  assert.ok(mailMap.tileMap.states.filter((s) => s.value !== null).length >= 40);
});

test('County historical cycles include pre-2008 rows when present in Parquet', async () => {
  const fulton = await getCountyDetail('13121', 2024);
  assert.ok(fulton);
  assert.ok(
    fulton.history.some((h) => h.year <= 2006),
    `expected Fulton County history to include 2004/2006, got ${fulton.history.map((h) => h.year).join(',')}`,
  );
  assert.ok(fulton.changeLog.length > 0, 'expected county detail to carry state changeLog');
});

test('New England, Wisconsin, and Michigan state & county details expose governance banners, peer separation, and unknowns', async () => {
  const [ma, mi, middlesex, nantucket, chittenden] = await Promise.all([
    getStateDetail('MA', 2024),
    getStateDetail('MI', 2024),
    getCountyDetail('25017', 2024),
    getCountyDetail('25019', 2024),
    getCountyDetail('50007', 2024),
  ]);

  assert.ok(ma);
  assert.equal(ma.isStatisticalCountyRollupState, true);
  assert.equal(ma.eavsReportingGrain, 'municipality');
  assert.ok(ma.governanceBanner && /cities and towns/i.test(ma.governanceBanner));

  assert.ok(mi);
  assert.equal(mi.eavsReportingGrain, 'county');
  assert.ok(
    mi.adminAuthorityGrain === 'municipality' || mi.adminAuthorityGrain === 'municipality_and_county',
    `expected MI adminAuthorityGrain to be municipality or municipality_and_county, got ${mi.adminAuthorityGrain}`,
  );
  assert.ok(mi.governanceBanner && /cities and townships/i.test(mi.governanceBanner) && /83 counties/i.test(mi.governanceBanner));

  // Middlesex County, MA (25017): town-grouped peer isolation + Cambridge partial registry + weighted reporting score
  assert.ok(middlesex);
  assert.equal(middlesex.isStatisticalCountyRollup, true);
  assert.match(middlesex.peerGroupLabel, /town-grouped county areas/i);
  assert.equal(middlesex.registryIsPartialCountyFeed, true);
  assert.equal(middlesex.registryCoveredJurisdictionName, 'Cambridge');
  assert.ok(middlesex.reportingPct !== null && middlesex.reportingPct >= 0 && middlesex.reportingPct <= 1);
  assert.ok(Array.isArray(middlesex.unknowns) && middlesex.unknowns.length >= 2);
  assert.match(middlesex.unknowns.join(' '), /Cambridge/i);
  assert.match(middlesex.unknowns.join(' '), /town-grouped county areas/i);

  // Nantucket County, MA (25019): pollworker statutory floor caveat & no bogus 1,296.5 voters/pollworker
  assert.ok(nantucket);
  assert.equal(nantucket.pworkerStatutoryFloorFlag, true);
  const pwMeasure = nantucket.measures.find((m) => m.key === 'voters_per_pollworker');
  assert.ok(pwMeasure);
  assert.equal(pwMeasure.value, null, 'Nantucket 2024 statutory-floor voters_per_pollworker must be masked');
  assert.ok(nantucket.unknowns && /four Election Day poll workers/i.test(nantucket.unknowns.join(' ')));

  // Chittenden County, VT (50007): VT S-town FIPS shift quarantine caveat
  assert.ok(chittenden);
  assert.equal(chittenden.vtShiftQuarantineFlag, true);
  assert.ok(chittenden.unknowns && /Vermont S-town/i.test(chittenden.unknowns.join(' ')));
});

test('Explore level=town degrades gracefully on older catalogs and lights up when mart-9 is available', async () => {
  const res = await getExploreData({
    measure: 'mail_rejection_rate',
    level: 'town',
    year: 2024,
    state: 'MA',
  });
  assert.equal(res.level, 'town');
  assert.equal(typeof res.townLevelAvailable, 'boolean');
  assert.ok(Array.isArray(res.rows));
  if (!res.townLevelAvailable) {
    assert.equal(res.rows.length, 0);
  } else {
    assert.ok(res.rows.length > 0);
  }
});


