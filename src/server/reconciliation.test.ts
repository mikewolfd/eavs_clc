import assert from 'node:assert/strict';
import test from 'node:test';
import {
  exportFindingCsv,
  getAllStatesSummary,
  getCountyDetail,
  getExploreData,
  getFindingById,
  getFindingsList,
  getHomeSummary,
  getMethodPayload,
  getQuestionDetail,
  getStateDetail,
  getWaitTimesPayload,
} from './data-service.js';

/**
 * Categorical Cross-View Data Reconciliation Suite
 *
 * Enforces mathematical and semantic invariants across EVERY live API view so that
 * column-conflation bugs (e.g., Oklahoma standalone vs hybrid DREs), universe drift
 * (territory subdivisions or Alaska boroughs), threshold drift (<75% vs <80%), and
 * cross-endpoint mismatches are caught automatically before shipping.
 */

test('Invariant 1: EAVS vs Verified Voting DRE audit rows self-reconcile mathematically across every view', async () => {
  const [home, equipQ, dreFinding, dreCsv] = await Promise.all([
    getHomeSummary(),
    getQuestionDetail('equipment'),
    getFindingById('pattern-paperless-dre-audit-2024'),
    exportFindingCsv('pattern-paperless-dre-audit-2024'),
  ]);

  assert.ok(equipQ?.equipmentBreakdown, 'equipment question must expose equipmentBreakdown');
  assert.ok(dreFinding, 'pattern-paperless-dre-audit-2024 must exist');
  assert.ok(dreCsv, 'DRE finding CSV export must exist');

  const rows = equipQ.equipmentBreakdown.paperlessDiscrepancies;
  assert.ok(rows.length >= 4, `expected notable DRE audit rows (TX, AR, LA, OK, AL), got ${rows.length}`);

  for (const row of rows) {
    // Two-way discrepancy equation: discrepancies === EAVS-only + VV-only
    assert.equal(
      row.discrepancyCount,
      row.eavsOnly + row.verifierOnly,
      `${row.stateAbbr}: discrepancyCount (${row.discrepancyCount}) must equal eavsOnly (${row.eavsOnly}) + verifierOnly (${row.verifierOnly})`,
    );

    if (row.comparableJurisdictions > 0) {
      assert.notEqual(row.eavsPaperless, null, `${row.stateAbbr}: comparable state must have numeric eavsPaperless`);
      assert.notEqual(row.agreementPct, null, `${row.stateAbbr}: comparable state must have numeric agreementPct`);

      // Shared-agreement identity: (EAVS - eavsOnly) === agreePaperless === (VV_standalone - verifierOnly)
      assert.equal(
        (row.eavsPaperless ?? 0) - row.eavsOnly,
        row.agreePaperless,
        `${row.stateAbbr}: eavsPaperless - eavsOnly must equal agreePaperless`,
      );
      assert.equal(
        row.verifiedStandalone - row.verifierOnly,
        row.agreePaperless,
        `${row.stateAbbr}: verifiedStandalone - verifierOnly must equal agreePaperless`,
      );

      // Zero-discrepancy identity: 0 discrepancies implies EAVS === VV_standalone and 100.0% agreement
      if (row.discrepancyCount === 0) {
        assert.equal(
          row.eavsPaperless,
          row.verifiedStandalone,
          `${row.stateAbbr}: 0 discrepancies requires EAVS (${row.eavsPaperless}) === VV standalone (${row.verifiedStandalone})`,
        );
        assert.equal(row.agreementPct, 100, `${row.stateAbbr}: 0 discrepancies requires 100.0% agreement`);
      } else {
        assert.ok(
          (row.agreementPct ?? 100) < 100,
          `${row.stateAbbr}: non-zero discrepancies (${row.discrepancyCount}) cannot report 100.0% agreement`,
        );
      }
    } else {
      // Uncomparable state (e.g., AL with 67 missing EAVS counties) must NEVER fabricate 0 or 100%
      assert.equal(row.eavsPaperless, null, `${row.stateAbbr}: uncomparable state must report null eavsPaperless`);
      assert.equal(row.agreementPct, null, `${row.stateAbbr}: uncomparable state must report null agreementPct`);
      assert.ok(row.eavsMissing > 0, `${row.stateAbbr}: uncomparable state must carry eavsMissing > 0`);
    }
  }

  // Oklahoma must specifically keep standalone=0 separate from hybrid=77
  const okRow = rows.find((r) => r.stateAbbr === 'OK');
  assert.ok(okRow, 'OK row must be present in DRE audit table');
  assert.equal(okRow.eavsPaperless, 0);
  assert.equal(okRow.verifiedStandalone, 0);
  assert.equal(okRow.verifiedHybrid, 77);
  assert.equal(okRow.discrepancyCount, 0);
  assert.equal(okRow.agreementPct, 100);

  // Texas must expose 1 EAVS-only + 4 VV-only = 5 discrepancies
  const txRow = rows.find((r) => r.stateAbbr === 'TX');
  assert.ok(txRow, 'TX row must be present in DRE audit table');
  assert.equal(txRow.eavsPaperless, 14);
  assert.equal(txRow.verifiedStandalone, 17);
  assert.equal(txRow.eavsOnly, 1);
  assert.equal(txRow.verifierOnly, 4);
  assert.equal(txRow.discrepancyCount, 5);

  // Alabama missing EAVS counties must be surfaced honestly
  const alRow = rows.find((r) => r.stateAbbr === 'AL');
  assert.ok(alRow, 'AL row (67 EAVS blank counties) must be surfaced in DRE audit table');
  assert.equal(alRow.eavsPaperless, null);
  assert.equal(alRow.agreementPct, null);
  assert.equal(alRow.eavsMissing, 67);

  // Cross-view standalone headline parity: /questions card, /questions/equipment KPI, and DRE finding must all agree on standalone count (81)
  const standaloneSum = rows.reduce((s, r) => s + r.verifiedStandalone, 0);
  assert.equal(standaloneSum, 81, 'expected 81 standalone paperless DRE jurisdictions (64 LA + 17 TX)');
  const equipOverview = home.questions.find((q) => q.slug === 'equipment');
  assert.ok(equipOverview?.headlineStat.includes(String(standaloneSum)), `Questions card must show ${standaloneSum}, got ${equipOverview?.headlineStat}`);
  assert.equal(equipQ.kpis[0]?.value, String(standaloneSum), `Equipment KPI must show ${standaloneSum}, got ${equipQ.kpis[0]?.value}`);
  assert.ok(
    dreFinding.technicalStat.includes(`${standaloneSum} Verified Voting standalone`),
    `DRE finding technicalStat must reference ${standaloneSum} standalone jurisdictions`,
  );
  assert.ok(dreCsv.csv.includes('eavs_only_paperless_dre'), 'DRE CSV export must include two-way mismatch columns');
});

test('Invariant 2: Geographic universe parity (51 states & 3,144 non-territory counties including Alaska)', async () => {
  const [home, waitTimes, exploreWaitCounty, exploreWaitState, akExplore, akState, places] = await Promise.all([
    getHomeSummary(),
    getWaitTimesPayload(),
    getExploreData({ measure: 'wait_minutes', level: 'county', year: 2024 }),
    getExploreData({ measure: 'wait_minutes', level: 'state', year: 2024, pageSize: 60 }),
    getExploreData({ measure: 'wait_minutes', level: 'county', year: 2024, state: 'AK' }),
    getStateDetail('AK', 2024, 'wait_minutes'),
    getAllStatesSummary(2024, 'wait_minutes'),
  ]);

  // Home stateCount and jurisdictionCount must both exclude U.S. territories (51 states & 3,144 counties)
  assert.equal(home.stateCount, 51);
  assert.equal(home.jurisdictionCount, 3144, `Home jurisdictionCount must be 3,144 (excluding 91 territory subdivisions), got ${home.jurisdictionCount}`);

  // Wait-time universe must match 100% identically across Home, WaitTimes, Explore (county & state), and Places
  assert.equal(waitTimes.mrpSummary.countiesEstimated, 3144);
  assert.equal(exploreWaitCounty.reportedCount, 3144, `Explore wait_minutes county count must match WaitTimes (3,144), got ${exploreWaitCounty.reportedCount}`);
  assert.equal(exploreWaitState.totalMatched, 51);
  assert.equal(exploreWaitState.reportedCount, 51, `Explore wait_minutes state count must include all 51 states & D.C. (incl. AK), got ${exploreWaitState.reportedCount}`);

  // Alaska must appear consistently everywhere for wait_minutes
  assert.equal(akExplore.reportedCount, 30, 'Explore wait_minutes for AK must include all 30 boroughs');
  assert.ok(akState && akState.kpis.countyCount === 30);
  const akTile = places.tileMap.states.find((s) => s.stateAbbr === 'AK');
  assert.ok(akTile && akTile.value !== null, 'Places national wait_minutes tileMap must report Alaska');
});

test('Invariant 3: Every Finding is internally mathematically self-consistent', async () => {
  const list = await getFindingsList();
  assert.ok(list.length >= 6);

  for (const summary of list) {
    const f = await getFindingById(summary.id);
    assert.ok(f, `finding ${summary.id} must resolve`);

    // Check counts match actual array
    const actualAgree = f.checks.filter((c) => c.agrees).length;
    assert.equal(f.checksAgree, actualAgree, `${f.id}: checksAgree mismatch`);
    assert.equal(f.checksTotal, f.checks.length, `${f.id}: checksTotal mismatch`);

    // Headline value matches latest point in trend series when both exist
    if (f.value !== null && f.series.length > 0) {
      const last = f.series[f.series.length - 1];
      if (last && last.value !== null) {
        assert.ok(
          Math.abs(last.value - f.value) < 0.001,
          `${f.id}: value (${f.value}) disagrees with latest series point (${last.value})`,
        );
      }
    }

    // Numerator / denominator matches value when both are provided
    if (f.numerator !== null && f.denominator !== null && f.denominator > 0 && f.value !== null) {
      const ratio = f.numerator / f.denominator;
      const expected = f.measureUnit === 'per1k' ? ratio * 1000 : ratio;
      assert.ok(
        Math.abs(expected - f.value) < 0.005,
        `${f.id}: numerator/denominator (${f.numerator}/${f.denominator} = ${expected}) disagrees with value (${f.value})`,
      );
    }

    // Peer quantiles are monotonic when present
    if (f.peerP25 !== null && f.peerMedian !== null && f.peerP75 !== null) {
      assert.ok(f.peerP25 <= f.peerMedian + 1e-9 && f.peerMedian <= f.peerP75 + 1e-9, `${f.id}: non-monotonic peer quantiles`);
    }

    // State multiples have unique stateAbbr keys
    if (f.stateMultiples) {
      const abbrs = f.stateMultiples.items.map((x) => x.stateAbbr);
      assert.equal(new Set(abbrs).size, abbrs.length, `${f.id}: duplicate stateAbbr in stateMultiples`);
    }
  }
});

test('Invariant 4: Cross-view reporting thresholds, scorecard sums, and catalog totals reconcile identically', async () => {
  const [home, missingQ, missingFinding, method] = await Promise.all([
    getHomeSummary(),
    getQuestionDetail('missing'),
    getFindingById('pattern-missing-reporting-2024'),
    getMethodPayload(),
  ]);

  // All 51 reporting scorecard bars must sum reported + notAvailable + blank to ~100%
  assert.equal(home.reportingBars.length, 51);
  for (const bar of home.reportingBars) {
    const sum = bar.reportedPct + bar.notAvailablePct + bar.blankPct;
    assert.ok(Math.abs(sum - 100) <= 1.0, `${bar.stateAbbr}: scorecard parts sum to ${sum.toFixed(1)}%, expected ~100%`);
  }

  // Canonical below-80% threshold must match across Home, Missing Data question, and Missing Data finding
  const below80Count = home.reportingSummary.statesBelow80;
  assert.equal(below80Count, 17);
  const missingBelowKpi = missingQ?.kpis.find((k) => /below 80%/i.test(k.label));
  assert.ok(missingBelowKpi, 'Missing Data question must display "States below 80%" KPI');
  assert.equal(missingBelowKpi.value, `${below80Count} states`);
  assert.equal(missingFinding?.headlineNumber, `${below80Count} states`);
  assert.equal(missingFinding?.stateMultiples?.items.length, below80Count);

  // Method catalog counts must self-reconcile
  const layerSum = method.layerCounts.reduce((acc, l) => acc + l.count, 0);
  assert.equal(method.datasetCount, method.datasets.length);
  assert.equal(method.datasetCount, layerSum);
});

test('Invariant 5: Statistical town-grouped county rollups are isolated from single-clerk county peer groups and WI includes multi-county cities', async () => {
  const [middlesex, losAngeles, exploreCounties, wi, mke] = await Promise.all([
    getCountyDetail('25017', 2024),
    getCountyDetail('06037', 2024),
    getExploreData({ measure: 'mail_rejection_rate', level: 'county', year: 2024, pageSize: 200 }),
    getStateDetail('WI', 2024),
    getCountyDetail('55079', 2024),
  ]);

  assert.ok(middlesex && losAngeles && wi && mke);
  assert.equal(middlesex.isStatisticalCountyRollup, true);
  assert.match(middlesex.peerGroupLabel, /town-grouped county areas/i);
  assert.equal(losAngeles.isStatisticalCountyRollup, false);
  assert.equal(losAngeles.peerGroupLabel, 'major metro urban counties');
  assert.notEqual(middlesex.peerGroupLabel, losAngeles.peerGroupLabel);

  // Middlesex peer count must remain bounded inside the NE+WI statistical county areas,
  // never inflated by single-clerk metro counties nationwide.
  assert.ok(
    middlesex.peerCount < 50,
    `expected Middlesex statistical-rollup peerCount < 50, got ${middlesex.peerCount}`,
  );
  assert.ok(exploreCounties.rows.some((r) => typeof r.isStatisticalCountyRollup === 'boolean'));

  // Wisconsin state rollup includes multi-county City of Milwaukee and Milwaukee County surfaces it
  assert.ok(wi.vcuAvailable, 'WI must report vcuAvailable=true');
  const cityMke = mke.constituentVcus?.find((v) => v.canonicalGeoId === 'WI_53000');
  assert.ok(cityMke && cityMke.isMultiCountyVcu, 'Milwaukee County must surface multi-county City of Milwaukee');
  assert.match((mke.unknowns ?? []).join(' '), /City of Milwaukee/i);
});

test('Invariant 6: Vermont 2024 keeps statewide rates intact via timeseries fallback while sub-state shift rows stay quarantined', async () => {
  const [vt, chittenden] = await Promise.all([
    getStateDetail('VT', 2024),
    getCountyDetail('50007', 2024),
  ]);
  assert.ok(vt && chittenden);
  const mail = vt.measures.find((m) => m.key === 'mail_rejection_rate');
  const purge = vt.measures.find((m) => m.key === 'purge_rate');
  assert.ok(mail && mail.value !== null && mail.value > 0, 'VT 2024 statewide mail_rejection_rate must be populated');
  assert.ok(purge && purge.value !== null && purge.value > 0, 'VT 2024 statewide purge_rate must be populated');

  assert.equal(chittenden.vtShiftQuarantineFlag, true);
  assert.equal(chittenden.registeredVoters, null);
  assert.equal(chittenden.turnoutTotal, null);
  assert.match((chittenden.unknowns ?? []).join(' '), /VT_S_TOWN_FIPS_SHIFT/);
});
