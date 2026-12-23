import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { parquetMetadata, parquetReadObjects } from 'hyparquet';
import { compressors } from 'hyparquet-compressors';
import {
  formatVcuDisplayName,
  getStateGrainBadge,
  isMaterialPartialCounty,
  normalizeVcuSearchBaseName,
} from '../server/analytics.js';
import {
  PARQUET_TABLE_COLUMNS,
  buildCoreStoreFromTables,
  getCountyDetail,
  getExploreData,
  getStateDetail,
  getVcuList,
  searchAll,
  withCoreStoreForTest,
} from '../server/data-service.js';

const TIER_C_ROOT = process.env.EAVS_VERIFY_TIER_C_DIR || '';

async function readLocalParquet(
  relPath: string,
  columns?: readonly string[],
): Promise<Array<Record<string, any>>> {
  const fullPath = path.join(TIER_C_ROOT, relPath);
  const buf = fs.readFileSync(fullPath);
  const arrayBuffer = buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength);
  const rawRows = (await parquetReadObjects({
    file: arrayBuffer,
    compressors,
    ...(columns && columns.length > 0 ? { columns: [...columns] } : {}),
  })) as Array<Record<string, any>>;
  return rawRows.map((row) => {
    const out: Record<string, any> = {};
    for (const [k, v] of Object.entries(row)) {
      out[k] = typeof v === 'bigint' ? Number(v) : v;
    }
    return out;
  });
}

test('PARQUET_TABLE_COLUMNS matches live catalog schema requirements and drops nonexistent columns', () => {
  // mart-7: uses state_vra_case_count, never nonexistent vra_case_count
  assert.ok(PARQUET_TABLE_COLUMNS['mart-7-equity-disability-tribal-litigation'].includes('state_vra_case_count'));
  assert.equal(
    (PARQUET_TABLE_COLUMNS['mart-7-equity-disability-tribal-litigation'] as readonly string[]).includes('vra_case_count'),
    false,
  );

  // dim-county-2022: includes is_statistical_county_rollup, drops nonexistent admin_authority_grain/has_county_election_admin
  assert.ok(PARQUET_TABLE_COLUMNS['dim-county-2022'].includes('is_statistical_county_rollup'));
  assert.equal(
    (PARQUET_TABLE_COLUMNS['dim-county-2022'] as readonly string[]).includes('admin_authority_grain'),
    false,
  );
  assert.equal(
    (PARQUET_TABLE_COLUMNS['dim-county-2022'] as readonly string[]).includes('has_county_election_admin'),
    false,
  );

  // mart-2/3/4: drop nonexistent vt_shift_quarantine_flag
  for (const key of [
    'mart-2-mail-rejection-lost-votes',
    'mart-3-list-maintenance-policy',
    'mart-4-polling-access-voter-exp',
  ] as const) {
    assert.equal(
      (PARQUET_TABLE_COLUMNS[key] as readonly string[]).includes('vt_shift_quarantine_flag'),
      false,
      `${key} must not request nonexistent vt_shift_quarantine_flag`,
    );
  }

  // mart-9: drop nonexistent eavs_a12e_nonvoting_removal_rate; include has_upstream_errata_flag & fips_10_digit & eavs_remov_tot
  const m9Cols = PARQUET_TABLE_COLUMNS['mart-9-vcu-jurisdictions'] as readonly string[];
  assert.equal(m9Cols.includes('eavs_a12e_nonvoting_removal_rate'), false);
  assert.ok(m9Cols.includes('has_upstream_errata_flag'));
  assert.ok(m9Cols.includes('fips_10_digit'));
  assert.ok(m9Cols.includes('eavs_remov_tot'));

  // timeseries: includes VT fallback columns
  const tsCols = PARQUET_TABLE_COLUMNS['timeseries'] as readonly string[];
  for (const col of ['Year', 'State_Abbr', 'regist_tot', 'turnout_tot', 'mail_ret', 'mail_rej_tot', 'remov_tot']) {
    assert.ok(tsCols.includes(col), `timeseries must include ${col}`);
  }

  // transparency-scorecard-jurisdiction: includes FIPSCode and Jurisdiction_Name for VCU join
  const sjCols = PARQUET_TABLE_COLUMNS['transparency-scorecard-jurisdiction'] as readonly string[];
  assert.ok(sjCols.includes('FIPSCode'));
  assert.ok(sjCols.includes('Jurisdiction_Name'));

  // When an external Tier-C verification directory is supplied via env, verify EVERY requested column exists on disk
  if (TIER_C_ROOT && fs.existsSync(TIER_C_ROOT)) {
    const tablePaths: Array<[keyof typeof PARQUET_TABLE_COLUMNS, string]> = [
      ['dim-state', 'enriched/companions/dimensions/dim_state.parquet'],
      ['dim-county-2022', 'enriched/companions/dimensions/dim_county_2022.parquet'],
      ['dim-vcu-jurisdiction', 'enriched/companions/dimensions/dim_vcu_jurisdiction.parquet'],
      ['state-rates', 'processed/state_rates.parquet'],
      ['mart-1-turnout-residual-votes', 'enriched/companions_local/marts/mart_1_turnout_residual_votes.parquet'],
      ['mart-2-mail-rejection-lost-votes', 'enriched/companions_local/marts/mart_2_mail_rejection_lost_votes.parquet'],
      ['mart-3-list-maintenance-policy', 'enriched/companions_local/marts/mart_3_list_maintenance_policy.parquet'],
      ['mart-4-polling-access-voter-exp', 'enriched/companions_local/marts/mart_4_polling_access_voter_exp.parquet'],
      ['mart-5-tech-audits-certification', 'enriched/companions_local/marts/mart_5_tech_audits_certification.parquet'],
      ['mart-6-governance-finance-shocks', 'enriched/companions_local/marts/mart_6_governance_finance_shocks.parquet'],
      ['mart-7-equity-disability-tribal-litigation', 'enriched/companions_local/marts/mart_7_equity_disability_tribal_litigation.parquet'],
      ['mart-9-vcu-jurisdictions', 'enriched/companions_local/marts/mart_9_vcu_jurisdictions.parquet'],
      ['transparency-scorecard-state', 'processed/modules/transparency_scorecard_state.parquet'],
      ['transparency-scorecard-jurisdiction', 'processed/modules/transparency_scorecard_jurisdiction.parquet'],
    ];
    for (const [alias, relPath] of tablePaths) {
      const fullPath = path.join(TIER_C_ROOT, relPath);
      if (!fs.existsSync(fullPath)) continue;
      const buf = fs.readFileSync(fullPath);
      const ab = buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength);
      const meta = parquetMetadata(ab);
      const schemaCols = new Set(meta.schema.map((s) => s.name));
      const missing = PARQUET_TABLE_COLUMNS[alias].filter((c) => !schemaCols.has(c));
      assert.deepEqual(missing, [], `${alias} requested columns missing from ${relPath}: ${missing.join(', ')}`);
    }
  }
});

test('VT shift quarantine guards mart_7 and marts while preserving intact statewide rates via stateRates and timeseries fallback', async () => {
  const baseTables = {
    dimStates: [
      { State_Abbr: 'VT', state_fips: '50', state_full: 'Vermont', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
    ],
    dimCounties: [
      { county_fips_2022: '50007', state_fips: '50', State_Abbr: 'VT', county_name: 'CHITTENDEN COUNTY', is_statistical_county_rollup: true, eavs_reporting_grain: 'municipality' },
    ],
    mart2: [
      { Year: 2024, State_Abbr: 'VT', county_fips_2022: '50007', eavs_mail_ret: 55000, eavs_mail_rej_tot: 120, eavs_mail_rejection_rate: 120 / 55000 },
      { Year: 2022, State_Abbr: 'VT', county_fips_2022: '50007', eavs_mail_ret: 42000, eavs_mail_rej_tot: 90, eavs_mail_rejection_rate: 90 / 42000 },
    ],
    mart3: [
      { Year: 2024, State_Abbr: 'VT', county_fips_2022: '50007', eavs_regist_tot: 113251, eavs_remov_tot: 9500, eavs_purge_rate_tot: 9500 / 113251 },
      { Year: 2022, State_Abbr: 'VT', county_fips_2022: '50007', eavs_regist_tot: 110000, eavs_remov_tot: 7700, eavs_purge_rate_tot: 0.07 },
    ],
    mart4: [
      { Year: 2024, State_Abbr: 'VT', county_fips_2022: '50007', eavs_turnout_tot: 86068 },
      { Year: 2022, State_Abbr: 'VT', county_fips_2022: '50007', eavs_turnout_tot: 68000 },
    ],
    mart7: [
      { Year: 2024, State_Abbr: 'VT', county_fips_2022: '50007', eavs_turnout_tot: 86068, eavs_regist_tot: 113251, eavs_prov_rej: 15, pdb_pct_rural_pop_cen_2020: 28.4, state_vra_case_count: 0 },
      { Year: 2022, State_Abbr: 'VT', county_fips_2022: '50007', eavs_turnout_tot: 68000, eavs_regist_tot: 110000, eavs_prov_rej: 10, pdb_pct_rural_pop_cen_2020: 28.4, state_vra_case_count: 0 },
    ],
    errataRows: [],
    ericTimeline: [],
  };

  // Case A: explicit stateRates present
  const storeA = buildCoreStoreFromTables({
    ...baseTables,
    stateRates: [
      { Year: 2024, State_Abbr: 'VT', regist_tot: 500986, turnout_tot: 361604, mail_ret: 237565, mail_rej_tot: 467, mail_rejection_rate: 467 / 237565, remov_tot: 45202, purge_rate: 45202 / 500986 },
    ],
  });

  await withCoreStoreForTest(storeA, async () => {
    const chittenden = await getCountyDetail('50007', 2024);
    assert.ok(chittenden);
    assert.equal(chittenden.vtShiftQuarantineFlag, true);
    assert.equal(chittenden.registeredVoters, null, 'shifted VT 2024 registTot must NEVER leak onto CountyPage');
    assert.equal(chittenden.turnoutTotal, null, 'shifted VT 2024 turnoutTot must NEVER leak onto CountyPage');
    assert.match((chittenden.unknowns ?? []).join(' '), /VT_S_TOWN_FIPS_SHIFT/);
    const prov = chittenden.measures.find((m) => m.key === 'provisional_rejection_per_1k');
    assert.equal(prov?.value, null, 'shifted VT 2024 provRejPer1k must remain null');
    const h2024 = chittenden.history.find((h) => h.year === 2024);
    assert.ok(h2024);
    assert.equal(h2024.turnoutTotal, null);
    assert.equal(h2024.mailRejectionRate, null);
    assert.equal(h2024.purgeRate, null);
    const h2022 = chittenden.history.find((h) => h.year === 2022);
    assert.ok(h2022);
    assert.equal(h2022.turnoutTotal, 68000);
    assert.ok(h2022.purgeRate !== null && Math.abs(h2022.purgeRate - 0.07) < 1e-6);

    const vt = await getStateDetail('VT', 2024);
    assert.ok(vt);
    const vtMail = vt.measures.find((m) => m.key === 'mail_rejection_rate');
    assert.ok(vtMail && vtMail.value !== null && Math.abs(vtMail.value - 467 / 237565) < 1e-6);
  });

  // Case B: state-rates absent (internal in catalog) -> timeseries pairwise fallback supplies intact VT shift-year totals while ignoring -99/-88 sentinels
  const storeB = buildCoreStoreFromTables({
    ...baseTables,
    stateRates: [],
    timeseries: [
      { Year: 2024, State_Abbr: 'VT', regist_tot: 300000, turnout_tot: 210000, mail_ret: 137565, mail_rej_tot: 267, remov_tot: 25202 },
      { Year: 2024, State_Abbr: 'VT', regist_tot: 200986, turnout_tot: 151604, mail_ret: 100000, mail_rej_tot: 200, remov_tot: 20000 },
      { Year: 2024, State_Abbr: 'VT', regist_tot: -99, turnout_tot: -88, mail_ret: 5000, mail_rej_tot: -99, remov_tot: -77 },
    ],
  });

  await withCoreStoreForTest(storeB, async () => {
    const chittenden = await getCountyDetail('50007', 2024);
    assert.equal(chittenden?.vtShiftQuarantineFlag, true);
    assert.equal(chittenden?.registeredVoters, null);

    const vt = await getStateDetail('VT', 2024);
    assert.ok(vt);
    const vtMail = vt.measures.find((m) => m.key === 'mail_rejection_rate');
    const vtPurge = vt.measures.find((m) => m.key === 'purge_rate');
    // Unpaired mail row (5000, -99) and negative sentinel rows (-99, -77) must NOT distort sums
    assert.ok(vtMail && vtMail.value !== null && Math.abs(vtMail.value - 467 / 237565) < 1e-6);
    assert.equal(vtMail.denominator, 237565);
    assert.ok(vtPurge && vtPurge.value !== null && Math.abs(vtPurge.value - 45202 / 500986) < 1e-6);
  });

  // Case C: VT shift-year fallback coverage < 50% must fail closed (value: null)
  const storeC = buildCoreStoreFromTables({
    ...baseTables,
    stateRates: [],
    timeseries: [
      { Year: 2024, State_Abbr: 'VT', mail_ret: 20000, mail_rej_tot: 100 },
      { Year: 2024, State_Abbr: 'VT', mail_ret: 80000, mail_rej_tot: -99 },
    ],
  });

  await withCoreStoreForTest(storeC, async () => {
    const vt = await getStateDetail('VT', 2024);
    assert.ok(vt);
    const vtMail = vt.measures.find((m) => m.key === 'mail_rejection_rate');
    assert.equal(vtMail?.value, null, 'VT fallback with 20% paired coverage must fail closed');
  });

  // Case D: stateRates present WITHOUT polling/dropbox cols + timeseries supplied -> both survive
  const storeD = buildCoreStoreFromTables({
    ...baseTables,
    stateRates: [
      { Year: 2024, State_Abbr: 'VT', regist_tot: 500986, turnout_tot: 361604, mail_ret: 237565, mail_rej_tot: 467, mail_rejection_rate: 467 / 237565, remov_tot: 45202, purge_rate: 45202 / 500986 },
    ],
    timeseries: [
      { Year: 2024, State_Abbr: 'VT', turnout_ed: 120000, pollplace_ed_tot: 250, dropbox_tot: 150, regist_actv: 450000 },
    ],
  });

  await withCoreStoreForTest(storeD, async () => {
    const vt = await getStateDetail('VT', 2024);
    assert.ok(vt);
    const vtMail = vt.measures.find((m) => m.key === 'mail_rejection_rate');
    const vtPoll = vt.measures.find((m) => m.key === 'voters_per_polling_place');
    const vtDrop = vt.measures.find((m) => m.key === 'dropboxes_per_100k');
    assert.ok(vtMail && vtMail.value !== null && Math.abs(vtMail.value - 467 / 237565) < 1e-6);
    assert.ok(vtPoll && vtPoll.value !== null && Math.abs(vtPoll.value - 480) < 1e-6);
    assert.ok(vtDrop && vtDrop.value !== null && Math.abs(vtDrop.value - (150 / 450000) * 100_000) < 1e-6);
  });
});

test('WI statewide metrics include multi-county cities, Milwaukee surfaces City of Milwaukee, and partial_intra_county is not hidden', async () => {
  const store = buildCoreStoreFromTables({
    dimStates: [
      { State_Abbr: 'WI', state_fips: '55', state_full: 'Wisconsin', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
      { State_Abbr: 'IL', state_fips: '17', state_full: 'Illinois', is_territory: false, eavs_reporting_grain: 'county_and_board', admin_authority_grain: 'mixed', has_county_election_admin: true },
      { State_Abbr: 'MO', state_fips: '29', state_full: 'Missouri', is_territory: false, eavs_reporting_grain: 'county_and_board', admin_authority_grain: 'mixed', has_county_election_admin: true },
    ],
    dimCounties: [
      { county_fips_2022: '55079', state_fips: '55', State_Abbr: 'WI', county_name: 'MILWAUKEE COUNTY', is_statistical_county_rollup: true, eavs_reporting_grain: 'municipality' },
      { county_fips_2022: '17031', state_fips: '17', State_Abbr: 'IL', county_name: 'COOK COUNTY', is_statistical_county_rollup: false, eavs_reporting_grain: 'county_and_board' },
      { county_fips_2022: '29095', state_fips: '29', State_Abbr: 'MO', county_name: 'JACKSON COUNTY', is_statistical_county_rollup: false, eavs_reporting_grain: 'county_and_board' },
    ],
    mart2: [
      { Year: 2024, State_Abbr: 'WI', county_fips_2022: '55079', is_partial_county_reporting: true, dropped_muni_voter_share: 0.155139, county_rollup_completeness_tier: 'partial_dropped_mcds_material', eavs_mail_ret: 40000, eavs_mail_rej_tot: 180, eavs_mail_rejection_rate: 180 / 40000, is_statistical_county_rollup: true },
      { Year: 2024, State_Abbr: 'IL', county_fips_2022: '17031', is_partial_county_reporting: true, dropped_muni_voter_share: 0.0, county_rollup_completeness_tier: 'partial_intra_county', eavs_mail_ret: 418282, eavs_mail_rej_tot: 3603, eavs_mail_rejection_rate: 3603 / 418282, is_statistical_county_rollup: false },
      { Year: 2024, State_Abbr: 'MO', county_fips_2022: '29095', is_partial_county_reporting: true, dropped_muni_voter_share: 0.0, county_rollup_completeness_tier: 'partial_intra_county', eavs_mail_ret: 45000, eavs_mail_rej_tot: 500, eavs_mail_rejection_rate: 500 / 45000, is_statistical_county_rollup: false },
    ],
    mart3: [
      { Year: 2024, State_Abbr: 'WI', county_fips_2022: '55079', is_partial_county_reporting: true, dropped_muni_voter_share: 0.155139, county_rollup_completeness_tier: 'partial_dropped_mcds_material', eavs_regist_tot: 242919, eavs_remov_tot: 16000, eavs_purge_rate_tot: 16000 / 242919, is_statistical_county_rollup: true },
      { Year: 2024, State_Abbr: 'IL', county_fips_2022: '17031', is_partial_county_reporting: true, dropped_muni_voter_share: 0.0, county_rollup_completeness_tier: 'partial_intra_county', eavs_regist_tot: 3100000, eavs_remov_tot: 250000, eavs_purge_rate_tot: 250000 / 3100000, is_statistical_county_rollup: false },
      { Year: 2024, State_Abbr: 'MO', county_fips_2022: '29095', is_partial_county_reporting: true, dropped_muni_voter_share: 0.0, county_rollup_completeness_tier: 'partial_intra_county', eavs_regist_tot: 480000, eavs_remov_tot: 35000, eavs_purge_rate_tot: 35000 / 480000, is_statistical_county_rollup: false },
    ],
    mart9: [
      { Year: 2024, State_Abbr: 'WI', canonical_geo_id: 'WI_53000', fips_10_digit: null, Jurisdiction_Name: 'CITY OF MILWAUKEE - MULTIPLE COUNTIES', county_fips_2022: null, vcu_admin_grain: 'city', is_multi_county_vcu: true, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: false, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 319987, eavs_turnout_tot: 248967, eavs_mail_ret: 60000, eavs_mail_rej_tot: 311, eavs_mail_rejection_rate: 311 / 60000, eavs_remov_tot: 24200, eavs_purge_rate_tot: 24200 / 319987 },
      { Year: 2024, State_Abbr: 'WI', canonical_geo_id: 'WI_27300', fips_10_digit: null, Jurisdiction_Name: 'CITY OF FRANKLIN - MILWAUKEE COUNTY', county_fips_2022: '55079', vcu_admin_grain: 'city', is_multi_county_vcu: false, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: false, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 242919, eavs_turnout_tot: 213832, eavs_mail_ret: 40000, eavs_mail_rej_tot: 180, eavs_mail_rejection_rate: 180 / 40000, eavs_remov_tot: 16000, eavs_purge_rate_tot: 16000 / 242919 },
    ],
    errataRows: [],
    ericTimeline: [],
  });

  await withCoreStoreForTest(store, async () => {
    const wi = await getStateDetail('WI', 2024);
    assert.ok(wi);
    const wiMail = wi.measures.find((m) => m.key === 'mail_rejection_rate');
    const wiPurge = wi.measures.find((m) => m.key === 'purge_rate');
    assert.ok(wiMail && wiMail.value !== null);
    assert.equal(wiMail.denominator, 100000);
    assert.ok(Math.abs(wiMail.value - 0.00491) < 1e-6, `expected 0.00491, got ${wiMail.value}`);
    assert.ok(wiPurge && wiPurge.value !== null);
    assert.equal(wiPurge.denominator, 562906);
    assert.ok(Math.abs(wiPurge.value - 40200 / 562906) < 1e-6);

    const mke = await getCountyDetail('55079', 2024);
    assert.ok(mke);
    const cityMke = mke.constituentVcus?.find((v) => v.canonicalGeoId === 'WI_53000');
    assert.ok(cityMke, 'City of Milwaukee must appear in Milwaukee County constituentVcus');
    assert.equal(cityMke.jurisdictionName, 'City of Milwaukee');
    assert.equal(cityMke.isMultiCountyVcu, true);
    assert.equal(cityMke.countyFips, null);
    assert.equal(cityMke.primaryCountyFips, '55079');
    const unknownsText = (mke.unknowns ?? []).join(' ');
    assert.match(unknownsText, /City of Milwaukee/i);
    assert.match(unknownsText, /57%/);
    assert.match(unknownsText, /15\.5%/);
    assert.match(unknownsText, /Cities and towns table below/i);

    const vcuByCounty = await getVcuList({ county: '55079', year: 2024 });
    assert.ok(vcuByCounty.rows.some((r) => r.canonicalGeoId === 'WI_53000'));

    const exploreClean = await getExploreData({ measure: 'mail_rejection_rate', level: 'county', year: 2024, hideErrata: true });
    const ids = new Set(exploreClean.rows.map((r) => r.id));
    assert.equal(ids.has('17031'), true, 'Cook County (partial_intra_county, dropped=0) must NOT be hidden');
    assert.equal(ids.has('29095'), true, 'Jackson County (partial_intra_county, dropped=0) must NOT be hidden');
    assert.equal(ids.has('55079'), false, 'Milwaukee County (partial_dropped_mcds_material, dropped=15.5%) must be hidden by hideErrata');
  });
});

test('Explore level=town minCoverage80 joins jurisdiction scorecard, metric-specific small_n hideErrata, and mart_9 a12e guard', async () => {
  const store = buildCoreStoreFromTables({
    dimStates: [
      { State_Abbr: 'CT', state_fips: '09', state_full: 'Connecticut', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
      { State_Abbr: 'NH', state_fips: '33', state_full: 'New Hampshire', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
      { State_Abbr: 'WI', state_fips: '55', state_full: 'Wisconsin', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
      { State_Abbr: 'MA', state_fips: '25', state_full: 'Massachusetts', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
    ],
    dimCounties: [
      { county_fips_2022: '09120', state_fips: '09', State_Abbr: 'CT', county_name: 'GREATER BRIDGEPORT PLANNING REGION', is_statistical_county_rollup: true },
      { county_fips_2022: '33015', state_fips: '33', State_Abbr: 'NH', county_name: 'ROCKINGHAM COUNTY', is_statistical_county_rollup: true },
      { county_fips_2022: '55059', state_fips: '55', State_Abbr: 'WI', county_name: 'KENOSHA COUNTY', is_statistical_county_rollup: true },
      { county_fips_2022: '25009', state_fips: '25', State_Abbr: 'MA', county_name: 'ESSEX COUNTY', is_statistical_county_rollup: true },
    ],
    scoreJuris: [
      { Year: 2024, State_Abbr: 'NH', FIPSCode: '3301517940', county_fips: '33015', Jurisdiction_Name: 'DERRY 00', n_reported: 90, n_applicable: 100, reported_of_applicable_share: 0.90, completeness_tier: 'high' },
      { Year: 2024, State_Abbr: 'NH', FIPSCode: '3301599999', county_fips: '33015', Jurisdiction_Name: 'PARENT HIGH SCORE', n_reported: 95, n_applicable: 100, reported_of_applicable_share: 0.95, completeness_tier: 'high' },
      { Year: 2024, State_Abbr: 'CT', FIPSCode: '0900108070', county_fips: '09120', Jurisdiction_Name: 'BRIDGEPORT TOWN', n_reported: 69, n_applicable: 100, reported_of_applicable_share: 0.69, completeness_tier: 'low' },
      { Year: 2024, State_Abbr: 'WI', FIPSCode: '39225', county_fips: '55059', Jurisdiction_Name: 'CITY OF KENOSHA - KENOSHA COUNTY', n_reported: 84, n_applicable: 100, reported_of_applicable_share: 0.84, completeness_tier: 'medium' },
      { Year: 2024, State_Abbr: 'MA', FIPSCode: '2500937995', county_fips: '25009', Jurisdiction_Name: 'MANCHESTER-BY-THE-SEA T', n_reported: 85, n_applicable: 100, reported_of_applicable_share: 0.85, completeness_tier: 'medium' },
    ],
    mart9: [
      { Year: 2024, State_Abbr: 'NH', canonical_geo_id: '3301517940', fips_10_digit: '3301517940', Jurisdiction_Name: 'DERRY 00', county_fips_2022: '33015', vcu_admin_grain: 'town', is_multi_county_vcu: false, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: false, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 21871, eavs_turnout_tot: 17000, eavs_mail_ret: 2000, eavs_mail_rej_tot: 20, eavs_mail_rejection_rate: 0.01, eavs_remov_tot: 1500, eavs_remov_novote_a12e: 400, eavs_purge_rate_tot: 1500 / 21871 },
      { Year: 2024, State_Abbr: 'NH', canonical_geo_id: '3301500001', fips_10_digit: '3301500001', Jurisdiction_Name: 'UNSCORED TOWN', county_fips_2022: '33015', vcu_admin_grain: 'town', is_multi_county_vcu: false, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: false, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 5000, eavs_turnout_tot: 4000, eavs_mail_ret: 400, eavs_mail_rej_tot: 4, eavs_mail_rejection_rate: 0.01, eavs_remov_tot: 200, eavs_purge_rate_tot: 200 / 5000 },
      { Year: 2024, State_Abbr: 'CT', canonical_geo_id: '0900108070', fips_10_digit: '0900108070', Jurisdiction_Name: 'BRIDGEPORT TOWN', county_fips_2022: '09120', vcu_admin_grain: 'town', is_multi_county_vcu: false, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: true, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 82917, eavs_turnout_tot: 35000, eavs_mail_ret: null, eavs_mail_rej_tot: null, eavs_mail_rejection_rate: null, eavs_remov_tot: 6218, eavs_remov_novote_a12e: 1200, eavs_purge_rate_tot: 6218 / 82917 },
      { Year: 2024, State_Abbr: 'CT', canonical_geo_id: '0900387000', fips_10_digit: '0900387000', Jurisdiction_Name: 'WINDSOR TOWN', county_fips_2022: '09110', vcu_admin_grain: 'town', is_multi_county_vcu: false, has_upstream_errata_flag: true, vt_shift_quarantine_flag: false, small_n_suppressed_flag: false, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 10509, eavs_turnout_tot: 9000, eavs_remov_tot: 4134, eavs_remov_novote_a12e: 800, eavs_purge_rate_tot: null },
      { Year: 2024, State_Abbr: 'WI', canonical_geo_id: 'WI_39225', fips_10_digit: null, Jurisdiction_Name: 'CITY OF KENOSHA - KENOSHA COUNTY', county_fips_2022: '55059', vcu_admin_grain: 'city', is_multi_county_vcu: false, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: true, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 54035, eavs_turnout_tot: 46000, eavs_mail_ret: 8911, eavs_mail_rej_tot: 19, eavs_mail_rejection_rate: 19 / 8911, eavs_remov_tot: 6639, eavs_purge_rate_tot: 6639 / 54035 },
      { Year: 2024, State_Abbr: 'MA', canonical_geo_id: '2500937995', fips_10_digit: '2500937995', Jurisdiction_Name: 'MANCHESTER-BY-THE-SEA T', county_fips_2022: '25009', vcu_admin_grain: 'town', is_multi_county_vcu: false, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: true, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 4200, eavs_turnout_tot: 3600, eavs_mail_ret: 10, eavs_mail_rej_tot: 1, eavs_mail_rejection_rate: null, eavs_remov_tot: 300, eavs_purge_rate_tot: 300 / 4200 },
      { Year: 2018, State_Abbr: 'NH', canonical_geo_id: '3301517940', fips_10_digit: '3301517940', Jurisdiction_Name: 'DERRY 00', county_fips_2022: '33015', vcu_admin_grain: 'town', is_multi_county_vcu: false, has_upstream_errata_flag: false, vt_shift_quarantine_flag: false, small_n_suppressed_flag: false, eavs_pworker_statutory_floor_flag: false, eavs_regist_tot: 20000, eavs_turnout_tot: 12000, eavs_mail_ret: 1200, eavs_mail_rej_tot: 10, eavs_mail_rejection_rate: 10 / 1200 },
    ],
    errataRows: [],
    ericTimeline: [],
  });

  await withCoreStoreForTest(store, async () => {
    const cov80 = await getExploreData({ measure: 'mail_rejection_rate', level: 'town', year: 2024, minCoverage80: true });
    const covIds = new Set(cov80.rows.map((r) => r.id));
    assert.equal(covIds.has('3301517940'), true, 'NH Derry (90%) must pass minCoverage80');
    assert.equal(covIds.has('WI_39225'), true, 'WI Kenosha (84%, joined via 5-digit FIPSCode/name) must pass minCoverage80');
    assert.equal(covIds.has('2500937995'), true, 'MA Manchester-by-the-Sea (85%) must pass minCoverage80');
    assert.equal(covIds.has('0900108070'), false, 'CT Bridgeport (69%) must be excluded by minCoverage80');
    assert.equal(covIds.has('3301500001'), false, 'Unscored 2024 VCU must not borrow parent county score >=80%');
    assert.equal(cov80.rows.find((r) => r.id === '3301517940')?.reportingPct, 0.90);
    assert.equal(cov80.rows.find((r) => r.id === '2500937995')?.name, 'Manchester-by-the-Sea Town, MA');
    assert.equal(cov80.rows.find((r) => r.id === '3301517940')?.name, 'Derry, NH');

    const unscored = await getExploreData({ measure: 'mail_rejection_rate', level: 'town', year: 2018, minCoverage80: true });
    assert.equal(unscored.rows.length, 0, 'Pre-2020 unscored VCUs must not bypass minCoverage80');

    const purgeClean = await getExploreData({ measure: 'purge_rate', level: 'town', year: 2024, hideErrata: true });
    const purgeIds = new Set(purgeClean.rows.map((r) => r.id));
    assert.equal(purgeIds.has('0900108070'), true, 'Bridgeport must NOT be hidden on purge_rate by provisional small_n');
    assert.equal(purgeIds.has('WI_39225'), true, 'Kenosha must NOT be hidden on purge_rate by provisional small_n');
    assert.equal(purgeIds.has('0900387000'), false, 'CT Windsor (errata-masked purge_rate) MUST be hidden on purge_rate');

    const mailClean = await getExploreData({ measure: 'mail_rejection_rate', level: 'town', year: 2024, hideErrata: true });
    const mailIds = new Set(mailClean.rows.map((r) => r.id));
    assert.equal(mailIds.has('WI_39225'), true, 'Kenosha (8,911 mail_ret) must stay visible on mail_rejection_rate');
    assert.equal(mailIds.has('2500937995'), false, 'Town with mailRet=10 (<30) & suppressed rate must be hidden on mail_rejection_rate');

    const vcuList = await getVcuList({ state: 'CT', year: 2024 });
    const windsor = vcuList.rows.find((v) => v.canonicalGeoId === '0900387000');
    const bridgeport = vcuList.rows.find((v) => v.canonicalGeoId === '0900108070');
    assert.ok(windsor && bridgeport);
    assert.equal(windsor.nonvotingRemovalRate, null, 'CT Windsor with has_upstream_errata_flag=true must stay masked');
    assert.ok(bridgeport.nonvotingRemovalRate !== null && Math.abs(bridgeport.nonvotingRemovalRate - 1200 / 82917) < 1e-6);
  });
});

test('Explore county peer isolation separates statistical rollups from single-clerk counties, ALFIN carries 2022->2024, and VCU search works', async () => {
  const store = buildCoreStoreFromTables({
    dimStates: [
      { State_Abbr: 'MA', state_fips: '25', state_full: 'Massachusetts', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
      { State_Abbr: 'CA', state_fips: '06', state_full: 'California', is_territory: false, eavs_reporting_grain: 'county', admin_authority_grain: 'county', has_county_election_admin: true },
      { State_Abbr: 'CT', state_fips: '09', state_full: 'Connecticut', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
      { State_Abbr: 'ME', state_fips: '23', state_full: 'Maine', is_territory: false, eavs_reporting_grain: 'municipality', admin_authority_grain: 'municipality', has_county_election_admin: false },
    ],
    dimCounties: [
      { county_fips_2022: '25017', state_fips: '25', State_Abbr: 'MA', county_name: 'MIDDLESEX COUNTY', is_statistical_county_rollup: true },
      { county_fips_2022: '25025', state_fips: '25', State_Abbr: 'MA', county_name: 'SUFFOLK COUNTY', is_statistical_county_rollup: true },
      { county_fips_2022: '25021', state_fips: '25', State_Abbr: 'MA', county_name: 'NORFOLK COUNTY', is_statistical_county_rollup: true },
      { county_fips_2022: '06037', state_fips: '06', State_Abbr: 'CA', county_name: 'LOS ANGELES COUNTY', is_statistical_county_rollup: false },
      { county_fips_2022: '06073', state_fips: '06', State_Abbr: 'CA', county_name: 'SAN DIEGO COUNTY', is_statistical_county_rollup: false },
      { county_fips_2022: '06059', state_fips: '06', State_Abbr: 'CA', county_name: 'ORANGE COUNTY', is_statistical_county_rollup: false },
    ],
    mart2: [
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25017', is_statistical_county_rollup: true, eavs_mail_ret: 100000, eavs_mail_rej_tot: 1000, eavs_mail_rejection_rate: 0.01 },
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25025', is_statistical_county_rollup: true, eavs_mail_ret: 100000, eavs_mail_rej_tot: 1100, eavs_mail_rejection_rate: 0.011 },
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25021', is_statistical_county_rollup: true, eavs_mail_ret: 100000, eavs_mail_rej_tot: 1200, eavs_mail_rejection_rate: 0.012 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06037', is_statistical_county_rollup: false, eavs_mail_ret: 500000, eavs_mail_rej_tot: 30000, eavs_mail_rejection_rate: 0.06 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06073', is_statistical_county_rollup: false, eavs_mail_ret: 500000, eavs_mail_rej_tot: 31000, eavs_mail_rejection_rate: 0.062 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06059', is_statistical_county_rollup: false, eavs_mail_ret: 500000, eavs_mail_rej_tot: 32000, eavs_mail_rejection_rate: 0.064 },
    ],
    mart3: [
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25017', is_statistical_county_rollup: true, eavs_regist_tot: 900000 },
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25025', is_statistical_county_rollup: true, eavs_regist_tot: 500000 },
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25021', is_statistical_county_rollup: true, eavs_regist_tot: 450000 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06037', is_statistical_county_rollup: false, eavs_regist_tot: 5500000 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06073', is_statistical_county_rollup: false, eavs_regist_tot: 1900000 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06059', is_statistical_county_rollup: false, eavs_regist_tot: 1800000 },
    ],
    mart6: [
      { Year: 2022, State_Abbr: 'MA', county_fips_2022: '25017', alfin_has_county_gov: false, alfin_unit_scope: 'all_local_units_combined' },
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25017', alfin_has_county_gov: null, alfin_unit_scope: null },
    ],
    mart7: [
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25017', pdb_pct_rural_pop_cen_2020: 4.5 },
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25025', pdb_pct_rural_pop_cen_2020: 0.1 },
      { Year: 2024, State_Abbr: 'MA', county_fips_2022: '25021', pdb_pct_rural_pop_cen_2020: 6.0 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06037', pdb_pct_rural_pop_cen_2020: 0.9 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06073', pdb_pct_rural_pop_cen_2020: 3.0 },
      { Year: 2024, State_Abbr: 'CA', county_fips_2022: '06059', pdb_pct_rural_pop_cen_2020: 0.5 },
    ],
    mart9: [
      { Year: 2024, State_Abbr: 'MA', canonical_geo_id: '2502507000', fips_10_digit: '2502507000', Jurisdiction_Name: 'BOSTON CITY', county_fips_2022: '25025', vcu_admin_grain: 'city', is_multi_county_vcu: false, eavs_regist_tot: 438498 },
      { Year: 2024, State_Abbr: 'MA', canonical_geo_id: '2501711000', fips_10_digit: '2501711000', Jurisdiction_Name: 'CAMBRIDGE CITY', county_fips_2022: '25017', vcu_admin_grain: 'city', is_multi_county_vcu: false, eavs_regist_tot: 74616 },
      { Year: 2024, State_Abbr: 'CT', canonical_geo_id: '0900337000', fips_10_digit: '0900337000', Jurisdiction_Name: 'HARTFORD TOWN', county_fips_2022: '09110', vcu_admin_grain: 'town', is_multi_county_vcu: false, eavs_regist_tot: 65442 },
      { Year: 2024, State_Abbr: 'ME', canonical_geo_id: '2301518755', fips_10_digit: '2301518755', Jurisdiction_Name: 'DRESDEN', county_fips_2022: '23015', vcu_admin_grain: 'town', is_multi_county_vcu: false, eavs_regist_tot: 1300 },
    ],
    errataRows: [],
    ericTimeline: [],
  });

  await withCoreStoreForTest(store, async () => {
    const exp = await getExploreData({ measure: 'mail_rejection_rate', level: 'county', year: 2024 });
    const middlesexRow = exp.rows.find((r) => r.id === '25017');
    const laRow = exp.rows.find((r) => r.id === '06037');
    assert.ok(middlesexRow && laRow);
    assert.equal(middlesexRow.isStatisticalCountyRollup, true);
    assert.equal(laRow.isStatisticalCountyRollup, false);
    // The middle of the two other counties of its kind, as on the county's own page.
    assert.ok(Math.abs((middlesexRow.peerMedian ?? 0) - 0.0115) < 1e-6, `expected MA rollup peerMedian=0.0115, got ${middlesexRow.peerMedian}`);
    assert.ok(Math.abs((laRow.peerMedian ?? 0) - 0.063) < 1e-6, `expected CA single-clerk peerMedian=0.063, got ${laRow.peerMedian}`);

    const middlesexDetail = await getCountyDetail('25017', 2024);
    assert.ok(middlesexDetail);
    assert.equal(middlesexDetail.measures.find((m) => m.key === 'mail_rejection_rate')?.peerMedian, middlesexRow.peerMedian);
    assert.equal(middlesexDetail.alfinHasCountyGov, false);
    assert.equal(middlesexDetail.alfinUnitScope, 'all_local_units_combined');
    assert.match((middlesexDetail.unknowns ?? []).join(' '), /no separate county government budget/i);

    const bostonRes = await searchAll('Boston');
    assert.ok(bostonRes.bestMatch);
    assert.equal(bostonRes.bestMatch.badge, 'City or town · MA');
    assert.equal(bostonRes.bestMatch.to, '/places/ma/towns/2502507000');
    assert.ok(bostonRes.groups.places.some((p) => p.badge === 'City or town · MA' && /Boston/i.test(p.title)));

    const hartfordRes = await searchAll('Hartford');
    assert.ok(hartfordRes.groups.places.some((p) => p.badge === 'City or town · CT' && /Hartford/i.test(p.title)));

    const bostonExplore = await getExploreData({ measure: 'mail_rejection_rate', level: 'town', year: 2024, state: 'MA', q: 'Boston' });
    assert.equal(bostonExplore.rows.length, 1);
    assert.equal(bostonExplore.rows[0]?.id, '2502507000');

    // Jargon ("DRE") still beats partial VCU substring ("Dresden") and routes to /topics/machines
    const dreRes = await searchAll('DRE');
    assert.equal(dreRes.bestMatch?.to, '/topics/machines');
  });
});

test('PlacesIndexPage grain badge handles both municipality and municipality_and_county for Michigan, and VCU names clean cleanly', () => {
  assert.equal(
    getStateGrainBadge({ isStatisticalCountyRollupState: false, eavsReportingGrain: 'county', adminAuthorityGrain: 'municipality' }),
    'Local + county',
  );
  assert.equal(
    getStateGrainBadge({ isStatisticalCountyRollupState: false, eavsReportingGrain: 'county', adminAuthorityGrain: 'municipality_and_county' }),
    'Local + county',
  );
  assert.equal(
    getStateGrainBadge({ isStatisticalCountyRollupState: true, eavsReportingGrain: 'municipality', adminAuthorityGrain: 'municipality' }),
    'Town-run',
  );
  assert.equal(
    getStateGrainBadge({ isStatisticalCountyRollupState: false, eavsReportingGrain: 'statewide', adminAuthorityGrain: 'statewide' }),
    'Statewide',
  );
  assert.equal(
    getStateGrainBadge({ isStatisticalCountyRollupState: false, eavsReportingGrain: 'county', adminAuthorityGrain: 'county' }),
    null,
  );

  assert.equal(isMaterialPartialCounty({ isPartial: true, droppedMuniVoterShare: 0, countyRollupCompletenessTier: 'partial_intra_county' }), false);
  assert.equal(isMaterialPartialCounty({ isPartial: true, droppedMuniVoterShare: 0.155, countyRollupCompletenessTier: 'partial_dropped_mcds_material' }), true);
  assert.equal(isMaterialPartialCounty({ isPartial: true, droppedMuniVoterShare: 0.004, countyRollupCompletenessTier: 'partial_dropped_mcds_minor' }), false);

  assert.equal(formatVcuDisplayName('MANCHESTER-BY-THE-SEA T', { stateAbbr: 'MA', vcuAdminGrain: 'town' }), 'Manchester-by-the-Sea Town');
  assert.equal(formatVcuDisplayName('PLEASANT POINT VOTING D', { stateAbbr: 'ME', vcuAdminGrain: 'town' }), 'Pleasant Point Voting District');
  assert.equal(formatVcuDisplayName('PENOBSCOT NATION VOTING', { stateAbbr: 'ME', vcuAdminGrain: 'town' }), 'Penobscot Nation Voting District');
  assert.equal(formatVcuDisplayName('PRENTISS TWP T7 R3 NBPP', { stateAbbr: 'ME', vcuAdminGrain: 'township' }), 'Prentiss Twp T7 R3 NBPP');
  assert.equal(formatVcuDisplayName('DERRY 00', { stateAbbr: 'NH', vcuAdminGrain: 'town' }), 'Derry');
  assert.equal(formatVcuDisplayName('CONCORD 01', { stateAbbr: 'NH', vcuAdminGrain: 'ward' }), 'Concord Ward 1');
  assert.equal(formatVcuDisplayName('KANSAS CITY CITY', { stateAbbr: 'MO', vcuAdminGrain: 'municipal_board' }), 'Kansas City');
  assert.equal(formatVcuDisplayName('CITY OF MILWAUKEE - MULTIPLE COUNTIES', { stateAbbr: 'WI', vcuAdminGrain: 'city' }), 'City of Milwaukee');
  assert.equal(normalizeVcuSearchBaseName('City of Milwaukee'), 'milwaukee');
  assert.equal(normalizeVcuSearchBaseName('Boston City'), 'boston');
});

test('End-to-end verification against local Tier-C Parquets (when EAVS_VERIFY_TIER_C_DIR is set)', async (t) => {
  if (!TIER_C_ROOT || !fs.existsSync(TIER_C_ROOT)) {
    t.skip('EAVS_VERIFY_TIER_C_DIR not set');
    return;
  }

  const [
    dimStates,
    dimCounties,
    dimVcu,
    stateRates,
    mart1,
    mart2,
    mart3,
    mart4,
    mart6,
    mart7,
    mart9,
    scoreState,
    scoreJuris,
  ] = await Promise.all([
    readLocalParquet('enriched/companions/dimensions/dim_state.parquet', PARQUET_TABLE_COLUMNS['dim-state']),
    readLocalParquet('enriched/companions/dimensions/dim_county_2022.parquet', PARQUET_TABLE_COLUMNS['dim-county-2022']),
    readLocalParquet('enriched/companions/dimensions/dim_vcu_jurisdiction.parquet', PARQUET_TABLE_COLUMNS['dim-vcu-jurisdiction']),
    readLocalParquet('processed/state_rates.parquet', PARQUET_TABLE_COLUMNS['state-rates']),
    readLocalParquet('enriched/companions_local/marts/mart_1_turnout_residual_votes.parquet', PARQUET_TABLE_COLUMNS['mart-1-turnout-residual-votes']),
    readLocalParquet('enriched/companions_local/marts/mart_2_mail_rejection_lost_votes.parquet', PARQUET_TABLE_COLUMNS['mart-2-mail-rejection-lost-votes']),
    readLocalParquet('enriched/companions_local/marts/mart_3_list_maintenance_policy.parquet', PARQUET_TABLE_COLUMNS['mart-3-list-maintenance-policy']),
    readLocalParquet('enriched/companions_local/marts/mart_4_polling_access_voter_exp.parquet', PARQUET_TABLE_COLUMNS['mart-4-polling-access-voter-exp']),
    readLocalParquet('enriched/companions_local/marts/mart_6_governance_finance_shocks.parquet', PARQUET_TABLE_COLUMNS['mart-6-governance-finance-shocks']),
    readLocalParquet('enriched/companions_local/marts/mart_7_equity_disability_tribal_litigation.parquet', PARQUET_TABLE_COLUMNS['mart-7-equity-disability-tribal-litigation']),
    readLocalParquet('enriched/companions_local/marts/mart_9_vcu_jurisdictions.parquet', PARQUET_TABLE_COLUMNS['mart-9-vcu-jurisdictions']),
    readLocalParquet('processed/modules/transparency_scorecard_state.parquet', PARQUET_TABLE_COLUMNS['transparency-scorecard-state']),
    readLocalParquet('processed/modules/transparency_scorecard_jurisdiction.parquet', PARQUET_TABLE_COLUMNS['transparency-scorecard-jurisdiction']),
  ]);

  const store = buildCoreStoreFromTables({
    dimStates,
    dimCounties,
    dimVcu,
    stateRates,
    mart1,
    mart2,
    mart3,
    mart4,
    mart6,
    mart7,
    mart9,
    scoreState,
    scoreJuris,
  });

  await withCoreStoreForTest(store, async () => {
    const vtChitt = await getCountyDetail('50007', 2024);
    assert.ok(vtChitt);
    assert.equal(vtChitt.registeredVoters, null);
    assert.equal(vtChitt.turnoutTotal, null);
    for (const histRow of vtChitt.history) {
      if ([2014, 2016, 2020, 2024].includes(histRow.year)) {
        assert.equal(histRow.turnoutTotal, null, `VT 50007 ${histRow.year} history turnout must be null`);
      }
    }

    const wi = await getStateDetail('WI', 2024);
    assert.ok(wi);
    const wiMail = wi.measures.find((m) => m.key === 'mail_rejection_rate');
    const wiPurge = wi.measures.find((m) => m.key === 'purge_rate');
    assert.ok(wiMail && wiMail.value !== null && Math.abs(wiMail.value - 0.004907) < 0.0001, `WI mailRej=${wiMail?.value}`);
    assert.ok(wiPurge && wiPurge.value !== null && Math.abs(wiPurge.value - 0.07138) < 0.0005, `WI purge=${wiPurge?.value}`);
    assert.equal(wiPurge.denominator, 3933068);

    const mke = await getCountyDetail('55079', 2024);
    assert.ok(mke);
    const cityMke = mke.constituentVcus?.find((v) => v.canonicalGeoId === 'WI_53000');
    assert.ok(cityMke);
    assert.equal(cityMke.isMultiCountyVcu, true);
    assert.equal(cityMke.registeredVoters, 319987);
    assert.match((mke.unknowns ?? []).join(' '), /City of Milwaukee/i);
    assert.match((mke.unknowns ?? []).join(' '), /15\.5%/);

    const ilClean = await getExploreData({ measure: 'mail_rejection_rate', level: 'county', year: 2024, state: 'IL', hideErrata: true, pageSize: 200 });
    assert.ok(ilClean.rows.some((r) => r.id === '17031'), 'Cook County IL must remain visible under hideErrata');
    const moClean = await getExploreData({ measure: 'purge_rate', level: 'county', year: 2024, state: 'MO', hideErrata: true, pageSize: 200 });
    assert.ok(moClean.rows.some((r) => r.id === '29095'), 'Jackson County MO must remain visible under hideErrata');

    const towns80 = await getExploreData({ measure: 'mail_rejection_rate', level: 'town', year: 2024, minCoverage80: true, pageSize: 50 });
    assert.equal(towns80.totalMatched, 364, `expected 364 towns >=80% in 2024 Tier-C, got ${towns80.totalMatched}`);

    const mailTownsClean = await getExploreData({ measure: 'mail_rejection_rate', level: 'town', year: 2024, hideErrata: true, pageSize: 200, q: 'New Bedford' });
    assert.ok(mailTownsClean.rows.some((r) => /New Bedford/i.test(r.name)), 'New Bedford MA must remain visible on mail_rejection_rate');
    const portlandClean = await getExploreData({ measure: 'mail_rejection_rate', level: 'town', year: 2024, hideErrata: true, state: 'ME', q: 'Portland' });
    assert.ok(portlandClean.rows.some((r) => /^Portland, ME$/i.test(r.name)), 'Portland ME must remain visible on mail_rejection_rate');
    const bridgeportClean = await getExploreData({ measure: 'purge_rate', level: 'town', year: 2024, hideErrata: true, state: 'CT', q: 'Bridgeport' });
    assert.ok(bridgeportClean.rows.some((r) => /Bridgeport/i.test(r.name)), 'Bridgeport CT must remain visible on purge_rate');

    for (const city of ['Boston', 'Cambridge', 'Lowell', 'Bridgeport', 'Hartford', 'Milwaukee', 'Burlington']) {
      const sr = await searchAll(city);
      assert.ok(
        sr.groups.places.some((p) => p.badge.startsWith('City or town ·') && /^\/places\/[a-z]{2}\/towns\/\w+$/.test(p.to)),
        `searchAll("${city}") must include a city or town result`,
      );
    }

    const middlesex = await getCountyDetail('25017', 2024);
    assert.ok(middlesex);
    assert.equal(middlesex.alfinHasCountyGov, false);
    assert.equal(middlesex.alfinUnitScope, 'all_local_units_combined');
    assert.match((middlesex.unknowns ?? []).join(' '), /no separate county government budget/i);

    const essex = await getCountyDetail('25009', 2024);
    assert.ok(essex?.constituentVcus?.some((v) => v.jurisdictionName === 'Manchester-by-the-Sea Town'));
  });
});
