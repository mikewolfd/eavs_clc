import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {
  ANALYTICAL_MARTS,
  DATA_DIR,
  EAVS_ASSETS_DIR,
  VCU_DIMENSION_TABLE,
  loadCsvFile,
  resolveCsvPath,
} from '../csv-data.js';
import {
  COUNTY_AND_BOARD_EAVS_STATES,
  KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS,
  MUNICIPALITY_AND_COUNTY_ADMIN_STATES,
  MUNICIPALITY_EAVS_STATES,
  STATEWIDE_EAVS_STATES,
  VT_SHIFT_YEARS,
  classifyStateTrajectory,
  classifyVsPeers,
  cleanNumeric,
  computePeerBucket,
  computeQuantiles,
  describeTwoGroupShift,
  erratumMatchesPlace,
  expandSearchQuery,
  formatCourtDetail,
  formatMeasureValue,
  formatPer100,
  formatPolicyName,
  formatPolicyRuleValue,
  formatRuralPercent,
  formatWilsonCI,
  hasBallotCuring,
  hasSameDayRegistration,
  resolveWaitTimeEstimate,
  sortEventsNewestFirst,
  sumPairedRatio,
  toCsv,
  toTitleCaseCounty,
  wilsonInterval,
} from './analytics.js';

test('cleanNumeric treats EAVS sentinels (-99, -88, -77) and blank/NaN as null, never zero', () => {
  assert.equal(cleanNumeric(-99), null);
  assert.equal(cleanNumeric(-88), null);
  assert.equal(cleanNumeric(-77), null);
  assert.equal(cleanNumeric(null), null);
  assert.equal(cleanNumeric(undefined), null);
  assert.equal(cleanNumeric(''), null);
  assert.equal(cleanNumeric(Number.NaN), null);
  assert.equal(cleanNumeric(0), 0);
  assert.equal(cleanNumeric(42n), 42);
  assert.equal(cleanNumeric(1.25, { maxRate: 1 }), null);
  assert.equal(cleanNumeric(-0.15, { allowNegative: true }), -0.15);
});

test('wilsonInterval computes valid 95% bounds and rejects zero denominators', () => {
  assert.equal(wilsonInterval(10, 0), null);
  assert.equal(wilsonInterval(null, 100), null);
  const ci = wilsonInterval(40, 1000);
  assert.ok(ci);
  assert.equal(ci.rate, 0.04);
  assert.ok(ci.low > 0.028 && ci.low < 0.031, `expected low ~0.0295, got ${ci.low}`);
  assert.ok(ci.high > 0.053 && ci.high < 0.056, `expected high ~0.0540, got ${ci.high}`);
});

test('computeQuantiles ignores nulls and returns median and IQR accurately', () => {
  const q = computeQuantiles([1, null, 2, 3, 4, 5, undefined]);
  assert.ok(q);
  assert.equal(q.count, 5);
  assert.equal(q.median, 3);
  assert.equal(q.p25, 2);
  assert.equal(q.p75, 4);
  assert.equal(q.iqr, 2);
});

test('classifyVsPeers distinguishes higher, lower, typical, and not_reported', () => {
  const peers = [0.01, 0.012, 0.014, 0.015, 0.016, 0.018, 0.02, 0.022, 0.025];
  const high = classifyVsPeers(0.065, peers);
  assert.equal(high.status, 'higher');
  assert.equal(high.label, 'Higher than most');
  assert.ok((high.zScore ?? 0) > 1.5);

  const typical = classifyVsPeers(0.016, peers);
  assert.equal(typical.status, 'typical');
  assert.equal(typical.label, 'In line with peers');

  const missing = classifyVsPeers(null, peers);
  assert.equal(missing.status, 'not_reported');
  assert.equal(missing.label, 'Not reported');
});

test('computePeerBucket treats pdb_pct_rural_pop_cen_2020 strictly as 0-100 percent', () => {
  const ruralSmall = computePeerBucket(8_000, 82);
  assert.equal(ruralSmall.bucketKey, 'small_rural');
  assert.equal(ruralSmall.label, 'small rural counties');

  // Los Angeles County (0.88% rural) and Miami-Dade (0.77% rural) must stay urban, never rural!
  const laMetro = computePeerBucket(6_290_572, 0.88);
  assert.equal(laMetro.bucketKey, 'metro_urban');
  assert.equal(laMetro.label, 'major metro urban counties');

  const alamedaMetro = computePeerBucket(1_096_859, 0.48);
  assert.equal(alamedaMetro.bucketKey, 'metro_urban');

  const suburbanMid = computePeerBucket(45_000, 40);
  assert.equal(suburbanMid.bucketKey, 'mid_mixed');
});

test('hasBallotCuring and hasSameDayRegistration accurately parse Law-in-Force codes', () => {
  assert.equal(hasBallotCuring('notice_and_cure'), true);
  assert.equal(hasBallotCuring('notice_only'), false);
  assert.equal(hasBallotCuring('no_notice'), false);
  assert.equal(hasBallotCuring(null), false);

  assert.equal(hasSameDayRegistration('yes'), true);
  assert.equal(hasSameDayRegistration('early_voting_only'), true);
  assert.equal(hasSameDayRegistration('no'), false);
  assert.equal(hasSameDayRegistration(undefined), false);
});

test('sumPairedRatio pairs numerators and denominators and excludes rows missing either side', () => {
  const rows = [
    { num: 10, den: 1000 },
    { num: 20, den: 1000 },
    { num: null, den: 5000 }, // missing numerator must NOT inflate denominator
    { num: 5, den: 0 }, // zero denominator excluded
  ];
  const res = sumPairedRatio(rows, (r) => r.num, (r) => r.den);
  assert.equal(res.numerator, 30);
  assert.equal(res.denominator, 2000);
  assert.equal(res.rate, 0.015);
  assert.equal(res.matchedCount, 2);
});

test('resolveWaitTimeEstimate respects county MRP kill gate, SPAE sample size gate, and site_load_change_pct', () => {
  // County MRP killed, small SPAE n=2 -> fall back to state MRP baseline
  const killedSmallN = resolveWaitTimeEstimate({
    mrp_point_estimates_killed: true,
    mrp_wait_mean_minutes: null,
    polling_wait_minutes: null,
    mrp_wait_over_30m_prob: null,
    spae_direct_wait_mean_minutes: 42,
    spae_direct_wait_valid_n: 2,
    spae_direct_wait_over_30m_share: 0.5,
    state_mrp_wait_mean_minutes: 11.4,
    state_mrp_wait_over_30m_prob: 0.14,
    site_load_change_pct: 25.5,
  });
  assert.equal(killedSmallN.source, 'state_mrp');
  assert.equal(killedSmallN.minutes, 11.4);
  assert.equal(killedSmallN.over30Prob, 0.14);
  assert.equal(killedSmallN.siteLoadChangePct, 25.5);
  assert.equal(killedSmallN.mrpKilled, true);

  // County MRP killed, reliable SPAE n=25 -> use direct SPAE county survey
  const killedReliableN = resolveWaitTimeEstimate({
    mrp_point_estimates_killed: true,
    mrp_wait_mean_minutes: null,
    spae_direct_wait_mean_minutes: 18.2,
    spae_direct_wait_valid_n: 25,
    spae_direct_wait_over_30m_share: 0.22,
    state_mrp_wait_mean_minutes: 11.4,
    state_mrp_wait_over_30m_prob: 0.14,
    site_load_change_pct: -5,
  });
  assert.equal(killedReliableN.source, 'spae_direct');
  assert.equal(killedReliableN.minutes, 18.2);
  assert.equal(killedReliableN.over30Prob, 0.22);
  assert.equal(killedReliableN.sampleN, 25);
});

test('describeTwoGroupShift distinguishes narrowing gap from diverging gap', () => {
  // 2022: 9.73% vs 6.97% (gap 2.76) -> 2024: 8.90% vs 7.93% (gap 0.96)
  const narrowed = describeTwoGroupShift(0.0973, 0.089, 0.0697, 0.0793);
  assert.equal(narrowed.gapDirection, 'narrowed');
  assert.equal(narrowed.groupAHigherNow, true);

  // 2022: 7.0% vs 6.5% (gap 0.5) -> 2024: 11.0% vs 6.0% (gap 5.0)
  const widened = describeTwoGroupShift(0.07, 0.11, 0.065, 0.06);
  assert.equal(widened.gapDirection, 'widened');
  assert.equal(widened.groupAHigherNow, true);
});

test('erratumMatchesPlace scopes jurisdiction errata by county FIPS and measure domain', () => {
  const harrisUocava = {
    state_abbr: 'TX',
    years: '2024',
    scope: 'jurisdiction',
    affected_columns: 'rej_tot;rej_late_tot',
    evidence_summary: 'Harris County TX (4820100000) reports UOCAVA rej_late_tot=585 exceeding rej_tot=359.',
  };
  // Must NOT flag Fort Bend County (48157) or Texas mail rejections
  assert.equal(
    erratumMatchesPlace(harrisUocava, { stateAbbr: 'TX', fips: '48157', year: 2024, measureKey: 'mail_rejection_rate' }),
    false,
  );
  // Must flag Harris County (48201) on UOCAVA
  assert.equal(
    erratumMatchesPlace(harrisUocava, { stateAbbr: 'TX', fips: '48201', year: 2024, measureKey: 'uocava_rejection_rate' }),
    true,
  );
  // Statewide AL UOCAVA erratum must flag AL on UOCAVA in 2024, not on mail or 2022
  const alUocava = {
    state_abbr: 'AL',
    years: '2024',
    scope: 'statewide',
    affected_columns: 'trans_tot;mail_trans_tot;retrn_tot',
    evidence_summary: 'All 67/67 Alabama counties report UOCAVA trans_tot identical to domestic mail_trans_tot.',
  };
  assert.equal(
    erratumMatchesPlace(alUocava, { stateAbbr: 'AL', year: 2024, measureKey: 'uocava_rejection_rate' }),
    true,
  );
  assert.equal(
    erratumMatchesPlace(alUocava, { stateAbbr: 'AL', year: 2022, measureKey: 'uocava_rejection_rate' }),
    false,
  );
});

test('formatPer100 and formatMeasureValue follow plain-English voice rules', () => {
  assert.equal(formatPer100(0.042, 'returned mail ballots'), 'About 4.2 in every 100 returned mail ballots');
  assert.equal(formatPer100(0.004, 'returned mail ballots'), 'About 4 in every 1,000 returned mail ballots');
  assert.equal(formatPer100(null, 'returned mail ballots'), 'No reported count of returned mail ballots');
  assert.equal(formatMeasureValue(null, 'percent'), 'Not reported');
  assert.equal(formatMeasureValue(0.0345, 'percent'), '3.45%');
  assert.equal(formatMeasureValue(0.892, 'score'), '89%');
});

test('expandSearchQuery translates election administration jargon to plain topics', () => {
  const cure = expandSearchQuery('ballot cure');
  assert.equal(cure.jargon?.questionSlug, 'mail');
  assert.ok(cure.tokens.includes('mail'));

  const purge = expandSearchQuery('A12e purge');
  assert.equal(purge.jargon?.questionSlug, 'removals');

  const dre = expandSearchQuery('paperless DRE');
  assert.equal(dre.jargon?.questionSlug, 'equipment');
});

test('toCsv escapes quotes, commas, and neutralizes formula injection', () => {
  const csv = toCsv(['County', 'Rate', 'Note'], [
    ['Cook, IL', 0.02, '=SUM(A1:A2)'],
    ['"Quote" County', null, 'normal'],
  ]);
  const lines = csv.trim().split('\r\n');
  assert.equal(lines[0], 'County,Rate,Note');
  assert.equal(lines[1], '"Cook, IL",0.02,\'=SUM(A1:A2)');
  assert.equal(lines[2], '"""Quote"" County",,normal');
});

test('toTitleCaseCounty converts ALL CAPS EAVS names into readable editorial case', () => {
  assert.equal(toTitleCaseCounty('FORT BEND COUNTY'), 'Fort Bend County');
  assert.equal(toTitleCaseCounty('MCLENNAN COUNTY'), 'McLennan County');
  assert.equal(toTitleCaseCounty("ST. MARY'S COUNTY"), "St. Mary's County");
  assert.equal(toTitleCaseCounty('CITY OF ALEXANDRIA'), 'City of Alexandria');
});

test('formatRuralPercent treats Census 0-100 rural shares accurately without inflating <1% metros', () => {
  assert.equal(formatRuralPercent(0.88007), '0.9%');
  assert.equal(formatRuralPercent(0.04), '<0.1%');
  assert.equal(formatRuralPercent(0), '0%');
  assert.equal(formatRuralPercent(66.54), '67%');
  assert.equal(formatRuralPercent(null), '—');
});

test('formatWilsonCI respects measure units (percent vs per1k)', () => {
  const ci = wilsonInterval(394, 10_000)!;
  assert.equal(formatWilsonCI(ci, 'percent'), '3.58% – 4.34%');
  assert.equal(formatWilsonCI(ci, 'per1k'), '35.8 – 43.4 / 1,000');
  assert.equal(formatWilsonCI(null, 'percent'), null);
});

test('formatPolicyRuleValue turns raw Law-in-Force snake_case tokens into plain English', () => {
  assert.equal(formatPolicyRuleValue('no_excuse'), 'No-excuse mail voting');
  assert.equal(formatPolicyRuleValue('notice_and_cure', 26), 'Notice and cure (26 days)');
  assert.equal(formatPolicyRuleValue('notice_only'), 'Notice only (no formal cure)');
  assert.equal(formatPolicyRuleValue('no_notice'), 'No statewide notice required');
  assert.equal(formatPolicyRuleValue('non_strict_non_photo'), 'Non-strict non-photo ID');
  assert.equal(formatPolicyRuleValue('early_voting_only'), 'Early voting only');
  assert.equal(formatPolicyRuleValue('available', 29), 'Available (29 days)');
  assert.equal(formatPolicyRuleValue('yes'), 'Yes');
  assert.equal(formatPolicyRuleValue('no'), 'No');
  assert.equal(formatPolicyRuleValue(null), 'Not recorded');
});

test('sortEventsNewestFirst sorts chronologically descending BEFORE taking limit', () => {
  const events = [
    { id: 'old1', date: '2016-01-01' },
    { id: 'old2', date: '2017-05-01' },
    { id: 'newest', date: '2024-03-15' },
    { id: 'mid', date: '2021-09-01' },
  ];
  const top2 = sortEventsNewestFirst(events, (e) => e.date, 2);
  assert.deepEqual(
    top2.map((e) => e.id),
    ['newest', 'mid'],
  );
});

test('formatPolicyRuleValue is context-aware for ambiguous tokens like none and DPOC codes', () => {
  assert.equal(formatPolicyRuleValue('none', undefined, 'mail_automatic'), 'No automatic mailings');
  assert.equal(formatPolicyRuleValue('none', undefined, 'voter_id'), 'No ID document required');
  assert.equal(formatPolicyRuleValue('none', undefined, 'early_voting'), 'Not offered');
  assert.equal(formatPolicyRuleValue('none', undefined, 'no_witness'), 'No witness or notary required');
  assert.equal(formatPolicyRuleValue('dpoc_required_some', undefined, 'no_dpoc'), 'Required for some voters');
  assert.equal(formatPolicyRuleValue('attestation_only', undefined, 'no_dpoc'), 'Citizenship attestation only');
});

test('formatPolicyName converts raw Law-in-Force policy keys into readable labels', () => {
  assert.equal(formatPolicyName('no_dpoc'), 'Proof of citizenship');
  assert.equal(formatPolicyName('voter_id'), 'Voter ID');
  assert.equal(formatPolicyName('mail_automatic'), 'Automatic mailings');
  assert.equal(formatPolicyName('no_witness'), 'Mail ballot witness / notary');
});

test('formatCourtDetail normalizes raw snake_case statuses and omits empty court separator', () => {
  assert.equal(formatCourtDetail('D. Conn.', 'pending_or_open'), 'D. Conn. · Pending / open');
  assert.equal(formatCourtDetail('D. Or.', 'terminated'), 'D. Or. · Terminated');
  assert.equal(formatCourtDetail('', 'Decided'), 'Decided');
  assert.equal(formatCourtDetail(null, 'Filed'), 'Filed');
});

test('classifyStateTrajectory surfaces counter-examples and non-changing states honestly', () => {
  assert.deepEqual(
    classifyStateTrajectory(0.08, 0.12, {
      hasPolicyChange: true,
      riseLabel: 'ROSE AFTER EXIT',
      fallLabel: 'FELL AFTER EXIT',
    }),
    { tag: 'ROSE AFTER EXIT', tone: 'orange' },
  );
  assert.deepEqual(
    classifyStateTrajectory(0.12, 0.08, {
      hasPolicyChange: true,
      riseLabel: 'ROSE AFTER EXIT',
      fallLabel: 'FELL AFTER EXIT',
    }),
    { tag: 'FELL AFTER EXIT', tone: 'blue' },
  );
  assert.deepEqual(
    classifyStateTrajectory(0.10, 0.102, {
      hasPolicyChange: true,
      steadyLabel: 'HELD STEADY',
    }),
    { tag: 'HELD STEADY', tone: 'neutral' },
  );
  assert.deepEqual(
    classifyStateTrajectory(0.09, 0.13, {
      hasPolicyChange: false,
      noChangeLabel: 'REMAINED IN ERIC',
    }),
    { tag: 'REMAINED IN ERIC', tone: 'neutral' },
  );
  assert.deepEqual(
    classifyStateTrajectory(null, 0.11, { hasPolicyChange: true }),
    { tag: 'PARTIAL DATA', tone: 'neutral' },
  );
});

test('computePeerBucket isolates statistical town-grouped county rollups from single-clerk counties', () => {
  const regular = computePeerBucket(1_000_000, 10);
  const rollup = computePeerBucket(1_000_000, 10, { isStatisticalCountyRollup: true });
  assert.equal(regular.bucketKey, 'metro_urban');
  assert.equal(regular.label, 'major metro urban counties');
  assert.equal(rollup.bucketKey, 'statistical_rollup_metro_urban');
  assert.equal(rollup.label, 'major metro urban town-grouped county areas');
  assert.notEqual(regular.bucketKey, rollup.bucketKey);

  // Governance constants exported cleanly
  assert.equal(MUNICIPALITY_EAVS_STATES.has('MA'), true);
  assert.equal(MUNICIPALITY_EAVS_STATES.has('WI'), true);
  assert.equal(MUNICIPALITY_AND_COUNTY_ADMIN_STATES.has('MI'), true);
  assert.equal(COUNTY_AND_BOARD_EAVS_STATES.has('IL'), true);
  assert.equal(STATEWIDE_EAVS_STATES.has('AK'), true);
  assert.equal(VT_SHIFT_YEARS.has(2024), true);
  assert.equal(KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS['25017'], 'Cambridge');
});

test('erratumMatchesPlace scopes MA_2024_PWORKER_STATUTORY_FLOOR to voters_per_pollworker on MA 2024 only', () => {
  const maPworker = {
    erratum_id: 'MA_2024_PWORKER_STATUTORY_FLOOR',
    state_abbr: 'MA',
    years: '2024',
    scope: 'multi_jurisdiction',
    affected_columns: 'pworker_tot;precinct_tot',
    evidence_summary:
      'All 351/351 Massachusetts municipalities report pworker_tot == 4 * precinct_tot in 2024, inflating Nantucket County (25019).',
  };
  assert.equal(
    erratumMatchesPlace(maPworker, {
      stateAbbr: 'MA',
      fips: '25019',
      year: 2024,
      measureKey: 'voters_per_pollworker',
    }),
    true,
  );
  assert.equal(
    erratumMatchesPlace(maPworker, {
      stateAbbr: 'MA',
      fips: '25017',
      year: 2024,
      measureKey: 'voters_per_pollworker',
    }),
    true,
  );
  assert.equal(
    erratumMatchesPlace(maPworker, {
      stateAbbr: 'MA',
      fips: '25017',
      year: 2024,
      measureKey: 'mail_rejection_rate',
    }),
    false,
  );
  assert.equal(
    erratumMatchesPlace(maPworker, {
      stateAbbr: 'MA',
      fips: '25019',
      year: 2022,
      measureKey: 'voters_per_pollworker',
    }),
    false,
  );
});

test('canonical CSV assets match eavs/assets byte-for-byte and catalog registers mart_9 + dim_vcu_jurisdiction', () => {
  for (const filename of [
    'upstream_errata.csv',
    'historical_geo_overrides.csv',
    'eric_membership_timeline.csv',
  ]) {
    const srcCopy = fs.readFileSync(path.join(DATA_DIR, filename));
    const canonical = fs.readFileSync(path.join(EAVS_ASSETS_DIR, filename));
    assert.equal(
      Buffer.compare(srcCopy, canonical),
      0,
      `src/data/${filename} must be byte-identical to eavs/assets/${filename}`,
    );
    assert.equal(resolveCsvPath(filename), path.join(EAVS_ASSETS_DIR, filename));
  }

  const errata = loadCsvFile('upstream_errata.csv');
  assert.ok(errata.length >= 67, `expected >= 67 canonical errata rows, got ${errata.length}`);
  const ids = new Set(errata.map((r) => r.erratum_id));
  assert.equal(ids.has('MA_2024_PWORKER_STATUTORY_FLOOR'), true);
  assert.equal(ids.has('MA_2020_MEDSL_BLANKS_IN_OTHER'), true);
  assert.equal(ids.has('ME_2020_MEDSL_BLANKS_IN_OTHER'), true);

  const mart9 = ANALYTICAL_MARTS.find((m) => m.id === 'mart_9');
  assert.ok(mart9, 'ANALYTICAL_MARTS must include mart_9');
  assert.equal(mart9.table, 'mart_9_vcu_jurisdictions.parquet');
  assert.equal(VCU_DIMENSION_TABLE, 'dim_vcu_jurisdiction.parquet');
});




