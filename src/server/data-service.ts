import { correctRuleChange, correctStateRules } from './law-corrections.js';
import { HELD_BACK, heldBackForCounty, heldBackForState, heldBackForTown, onlyTradedRows } from './held-back.js';
import { moveTownsToOwnCounty, ownCode, type MovedTown } from './town-corrections.js';
import { rulesNoLongerInForce } from './law-status.js';
import { MAIL_REASON_COLUMNS, mailReasonsByCounty } from './mail-reasons.js';
import {
  COUNTY_AND_BOARD_EAVS_STATES,
  KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS,
  MUNICIPALITY_AND_COUNTY_ADMIN_STATES,
  MUNICIPALITY_EAVS_STATES,
  sumPairedRatio,
  VT_SHIFT_YEARS,
  WI_MULTI_COUNTY_PRIMARY_COUNTY,
  classifyVsPeers,
  cleanNumeric,
  computePeerBucket,
  computeQuantiles,
  erratumMatchesPlace,
  formatCourtDetail,
  formatMeasureValue,
  formatPolicyName,
  formatPolicyRuleValue,
  formatRuralPercent,
  formatVcuDisplayName,
  isMaterialPartialCounty,
  normalizeVcuSearchBaseName,
  resolveWaitTimeEstimate,
  sortEventsNewestFirst,
  standing,
  toCsv,
  toTitleCaseCounty,
  wilsonInterval,
} from './analytics.js';
import { CATALOG_LAYERS, type DdkCatalogState } from './catalog.js';
import {
  FEED_REGISTRY,
  getDdkCatalog,
  loadErrata,
  loadEricTimeline,
  loadOptionalParquetTable,
  loadParquetTable,
  mockStore,
} from './sources.js';
import {
  buildDreAuditSummary,
  buildStateGovernanceBanner,
  buildStateReportingSummary,
  buildSyntheticCountyRecord,
  boolVal,
  computeStateMetric,
  getCountyUniverseForMeasure,
  getMetricFromCounty,
  getNonTerritoryCountyCount,
  HIGH_REPORTING_THRESHOLD,
  inferStateGrain,
  inferStatisticalCountyRollup,
  is50StateOrDc,
  LOW_REPORTING_THRESHOLD,
  MEASURE_SPECS,
  MIN_WAIT_RESPONSES,
  normalizeFips,
  NO_LOCAL_DETAIL,
  POLLING_PLACE_YEARS,
  str,
  buildMeasureOptions,
  getAvailableYearsForMeasure,
  getMetricFromVcu,
  type CoreStore,
  type CountyMeta,
  type CountyYearRecord,
  type MeasureSpec,
  type StateMeta,
  type VtRawStateCounts,
  MIN_STATE_COVERAGE,
} from './core-store.js';
import { buildFindings, FINDING_RULES, PLACE_LIMITS } from './findings.js';
import { countOf, capitalize, fractionWords, joinWords, perHundred, perHundredShort, yearSpan } from './narrative.js';
import { buildQuestionDetail, buildQuestionOverviews } from './question-pages.js';
import { buildDataLibrary, buildTableDetail } from './data-library.js';
import { allDistricts, buildDistrictDetail, districtsInCounty, districtsInState, newestCongress } from './districts.js';
import { buildZipArea } from './zip-codes.js';
import { buildElectionResults } from './election-results.js';
import { buildTopicCards, buildTopicDetail, plainLanguage, reportingBars } from './topic-pages.js';
import { questionPath, topicOfQuestion } from './topics.js';
import { searchIndex, type SearchIndex } from './search.js';
import { buildStateTileMap, toCardSummary } from './views.js';
import type {
  CountyDetailResponse,
  DataLibraryResponse,
  DistrictDetailResponse,
  DistrictSummary,
  ElectionResultsResponse,
  CountyGridTile,
  ExploreLevel,
  ExploreResponse,
  ExploreRow,
  FindingCardSummary,
  FindingDetail,
  HomeSummaryResponse,
  MeasureUnit,
  PeerComparison,
  PeerStatus,
  QuestionDetailResponse,
  SearchResponse,
  StateDetailResponse,
  TableDetailResponse,
  TopicDetailResponse,
  StateMeasureCompare,
  StateReportingBar,
  VcuJurisdictionRow,
  VcuListResponse,
  TownDetailResponse,
  ZipAreaResponse,
} from './types.js';

/** Highest year among catalog tables whose name matches `pattern` (first group = year). */
function newestTableYear(catalog: DdkCatalogState, pattern: RegExp): number {
  const years = Array.from(catalog.tableMap.keys())
    .map((name) => Number(pattern.exec(name)?.[1]))
    .filter((y) => Number.isFinite(y));
  if (years.length === 0) throw new Error(`No catalog table matches ${String(pattern)}`);
  return Math.max(...years);
}

let storeCache: CoreStore | null = null;
let storePromise: Promise<CoreStore> | null = null;
let testStoreOverride: CoreStore | null = null;

/**
 * The law table opens with the rules each state already had in 2016. Those rows are a starting
 * point, not changes, so counting them would nearly double the number of rule changes.
 */
export function isRuleChange(e: Record<string, unknown>): boolean {
  return !str(e.event_id).includes('-baseline') && str(e.effective_precision) !== 'on_or_before';
}

/**
 * Runs a test callback against an injected CoreStore without touching live DDK
 * or mutating the production store cache.
 */
export async function withCoreStoreForTest<T>(
  store: CoreStore,
  fn: () => Promise<T> | T,
): Promise<T> {
  const prev = testStoreOverride;
  testStoreOverride = store;
  try {
    return await fn();
  } finally {
    testStoreOverride = prev;
  }
}

export const PARQUET_TABLE_COLUMNS = {
  'dim-state': [
    'State_Abbr',
    'state_fips',
    'state_full',
    'is_territory',
    'eavs_reporting_grain',
    'admin_authority_grain',
    'has_county_election_admin',
  ],
  'dim-county-2022': [
    'county_fips_2022',
    'state_fips',
    'State_Abbr',
    'county_name',
    'is_statistical_county_rollup',
    'eavs_reporting_grain',
  ],
  'dim-vcu-jurisdiction': [
    'canonical_geo_id',
    'State_Abbr',
    'Jurisdiction_Name',
    'normalized_muni_name',
    'fips_10_digit',
    'county_fips_2022',
    'vcu_admin_grain',
    'is_multi_county_vcu',
  ],
  'state-rates': [
    'Year',
    'State_Abbr',
    'turnout_tot',
    'regist_tot',
    'mail_trans_tot',
    'mail_ret',
    'mail_rej_tot',
    'mail_rejection_rate',
    'remov_tot',
    'remov_novote',
    'purge_rate',
    'prov_rej',
    'provisional_rejection_rate',
  ],
  timeseries: [
    'Year',
    'State_Abbr',
    'regist_tot',
    'regist_actv',
    'turnout_tot',
    'turnout_ed',
    'mail_trans_tot',
    'mail_ret',
    'mail_rej_tot',
    'remov_tot',
    'remov_novote',
    'prov_rej',
    'dropbox_tot',
    'pollplace_ed_tot',
  ],
  'mart-1-turnout-residual-votes': [
    'Year',
    'State_Abbr',
    'eavs_jurisdiction_count',
    'eavs_county_count',
    'eavs_turnout_tot',
    'eavs_regist_tot',
    'eavs_regist_actv',
    'eavs_cvap_est',
    'eavs_turnout_rate_cvap',
    'uf_vep',
    'uf_total_ballots_counted',
    'uf_vep_turnout_rate',
    'medsl_pres_total_votes',
    'medsl_pres_residual_votes',
    'medsl_pres_residual_vote_rate',
    'eavs_uocava_trans_tot',
    'eavs_uocava_retrn_tot',
    'eavs_uocava_count_tot',
    'eavs_uocava_rej_tot',
    'eavs_uocava_return_rate',
    'eavs_uocava_rejection_rate',
    'eavs_uocava_late_rejection_share',
  ],
  'mart-2-mail-rejection-lost-votes': [
    'Year',
    'State_Abbr',
    'county_fips_2022',
    'is_partial_county_reporting',
    'dropped_muni_voter_share',
    'county_rollup_completeness_tier',
    'has_upstream_errata_flag',
    'eavs_jurisdiction_count',
    'geo_reporting_grain',
    'is_statistical_county_rollup',
    'eavs_mail_trans_tot',
    'eavs_mail_ret',
    'eavs_mail_rej_tot',
    'eavs_mail_rej_late',
    'eavs_mail_rej_novotersign',
    'eavs_mail_rej_nomatchsign',
    'eavs_mail_cure_tot',
    'eavs_mail_cure_count',
    'eavs_mail_return_rate',
    'eavs_mail_rejection_rate',
    'eavs_mail_cure_success_rate',
    'state_admin_mail_rejection_rate',
    'usps_spm_on_time_pct',
    'usps_spm_avg_days_to_deliver',
    'postal_delay_risk_tier',
    'lif_mail_cure_flag',
    'lif_all_mail_voting_flag',
  ],
  'mart-3-list-maintenance-policy': [
    'Year',
    'State_Abbr',
    'county_fips_2022',
    'is_partial_county_reporting',
    'dropped_muni_voter_share',
    'county_rollup_completeness_tier',
    'has_upstream_errata_flag',
    'eavs_jurisdiction_count',
    'geo_reporting_grain',
    'is_statistical_county_rollup',
    'excluded_errata_voter_share',
    'eavs_regist_tot',
    'eavs_regist_actv',
    'eavs_remov_tot',
    'eavs_remov_moved',
    'eavs_remov_death',
    'eavs_remov_novote_a12e',
    'eavs_confnotc_tot',
    'eavs_purge_rate_tot',
    'eavs_a12e_nonvoting_removal_rate',
    'eric_member_election_day',
    'expected_natural_churn_rate',
    'purge_vs_expected_churn_ratio',
    'excess_purge_anomaly_flag',
  ],
  'mart-4-polling-access-voter-exp': [
    'Year',
    'State_Abbr',
    'county_fips_2022',
    'has_upstream_errata_flag',
    'eavs_jurisdiction_count',
    'geo_reporting_grain',
    'is_statistical_county_rollup',
    'eavs_pworker_statutory_floor_flag',
    'registry_is_partial_county_feed',
    'registry_covered_jurisdiction_name',
    'eavs_turnout_tot',
    'eavs_turnout_ed',
    'eavs_dropbox_tot',
    'eavs_dropboxes_per_100k_registered',
    'eavs_dropbox_mail_return_share',
    'eavs_voters_per_pollworker',
    'spae_county_wait_mean_minutes',
    'mrp_wait_minutes_mean',
    'site_load_spike_pct',
  ],
  'mart-5-tech-audits-certification': [
    'Year',
    'State_Abbr',
    'eavs_jurisdiction_count',
    'eavs_paperless_dre_jurisdictions',
    'eavs_paperless_dre_voter_share',
    'eavs_epb_voter_share',
    'vv_jurisdiction_count',
    'vv_paperless_dre_count',
    'vv_has_audit_law',
    'vv_has_rla',
    'vv_audit_is_binding',
    'vv_all_ballots_audited',
    'vv_audit_main_text',
    'state_rla_contests_audited',
  ],
  'mart-6-governance-finance-shocks': [
    'Year',
    'State_Abbr',
    'county_fips_2022',
    'is_headline_comparable',
    'cycle4_total_spend_per_active_voter',
    'fema_disaster_count',
    'alfin_has_county_gov',
    'alfin_unit_scope',
  ],
  'mart-7-equity-disability-tribal-litigation': [
    'Year',
    'State_Abbr',
    'county_fips_2022',
    'eavs_turnout_tot',
    'eavs_regist_tot',
    'eavs_prov_rej',
    'pdb_pct_rural_pop_cen_2020',
    'svi_rpl_themes',
    'acs_b18101_adult_disability_rate',
    'state_vra_case_count',
    'acs_adult_18plus_lep_share',
    'acs_no_internet_share',
    'has_aiannh_overlap',
    'cps_raked_disability_turnout_rate',
    'cps_raked_nondisability_turnout_rate',
  ],
  'mart-9-vcu-jurisdictions': [
    'Year',
    'State_Abbr',
    'canonical_geo_id',
    'fips_10_digit',
    'Jurisdiction_Name',
    'county_fips_2022',
    'vcu_admin_grain',
    'is_multi_county_vcu',
    'has_upstream_errata_flag',
    'eavs_regist_tot',
    'eavs_turnout_tot',
    'eavs_mail_trans_tot',
    'eavs_mail_ret',
    'eavs_mail_rej_tot',
    'eavs_remov_tot',
    'eavs_mail_rejection_rate',
    'eavs_mail_return_rate',
    'eavs_purge_rate_tot',
    'eavs_remov_novote_a12e',
    'eavs_voters_per_pollworker',
    'eavs_prov_rej',
    'vt_shift_quarantine_flag',
    'small_n_suppressed_flag',
    'eavs_pworker_statutory_floor_flag',
  ],
  'transparency-scorecard-state': [
    'State_Abbr',
    'Year',
    'jurisdictions',
    'reported',
    'applicable_cells',
    'reported_of_applicable_share',
    'not_available_of_applicable_share',
    'blank_and_anomaly_of_applicable_share',
    'completeness_tier',
  ],
  'transparency-scorecard-jurisdiction': [
    'Year',
    'State_Abbr',
    'FIPSCode',
    'county_fips',
    'Jurisdiction_Name',
    'n_reported',
    'n_applicable',
    'reported_of_applicable_share',
    'completeness_tier',
  ],
  'law-in-force-events': [
    'event_id',
    'State_Abbr',
    'policy',
    'value',
    'effective_date',
    'effective_precision',
    'end_date',
    'ends_kind',
    'is_temporary',
    'is_judicial_override',
    'citation_normalized',
    'citation_raw',
    'direction',
    'notes',
    'source_name',
  ],
  'law-in-force-master-panel': [
    'State_Abbr',
    'Year',
    'tpm_mail_eligibility',
    'tpm_mail_cure',
    'tpm_mail_cure_days',
    'tpm_voter_identification',
    'tpm_early_voting',
    'tpm_early_voting_days',
    'tpm_same_day_registration',
    'tpm_automatic_registration',
    'tpm_drop_boxes',
    'tpm_ctx_eric_member',
    'vv_audit_statute_required_flag',
    'vv_rla_authorized_or_required_flag',
  ],
  'purcell-litigation-cases': [
    'case_uid',
    'source_feed',
    'source_url',
    'State_Abbr',
    'court_name',
    'case_name',
    'Year',
    'date_filed',
    'status',
    'topics',
    'purcell_mentioned_flag',
    'emergency_relief_flag',
    'summary_excerpt',
  ],
  'verified-voting-2024': [
    'State_Abbr',
    'verifier_ed_marking_method',
    'verifier_primary_manufacturer',
    'verifier_has_paperless_dre',
    'verifier_all_mail_ballot',
  ],
  'verified-voting-dre-audit-2024-state': [
    'State_Abbr',
    'comparable_jurisdictions',
    'eavs_paperless_dre_count',
    'verifier_standalone_paperless_dre_count',
    'verifier_hybrid_paperless_dre_count',
    'agree_paperless_dre',
    'eavs_only_paperless_dre',
    'verifier_only_paperless_dre',
    'eavs_missing',
    'discrepancy_count',
    'overall_agreement_rate',
  ],
  'polling-wait-times-mrp-county': [
    'Year',
    'State_Abbr',
    'county_fips_2022',
    'polling_wait_minutes',
    'polling_wait_source',
    'mrp_point_estimates_killed',
    'mrp_wait_mean_minutes',
    'mrp_wait_over_30m_prob',
    'state_mrp_wait_mean_minutes',
    'state_mrp_wait_over_30m_prob',
    'spae_direct_wait_mean_minutes',
    'spae_direct_wait_valid_n',
    'spae_direct_wait_over_30m_share',
    'site_load_change_pct',
  ],
  'county-polling-shock-features': [
    'county_fips_2022',
    ...POLLING_PLACE_YEARS.map((y) => `eavs_pollplace_ed_${y}`),
    'vote_center_indicator',
  ],
  'vra-sec203': ['LEVEL', 'ST', 'CNTY', 'NAMELSAD', 'LANGUAGE', 'determination_year'],
} as const;

export interface CoreStoreTableInputs {
  catalog?: DdkCatalogState;
  equipmentYear?: number;
  dimStates?: Array<Record<string, any>>;
  dimCounties?: Array<Record<string, any>>;
  dimVcu?: Array<Record<string, any>>;
  stateRates?: Array<Record<string, any>>;
  timeseries?: Array<Record<string, any>>;
  mart1?: Array<Record<string, any>>;
  mart2?: Array<Record<string, any>>;
  mart3?: Array<Record<string, any>>;
  mart4?: Array<Record<string, any>>;
  mart5?: Array<Record<string, any>>;
  mart6?: Array<Record<string, any>>;
  mart7?: Array<Record<string, any>>;
  mart9?: Array<Record<string, any>>;
  scoreState?: Array<Record<string, any>>;
  scoreJuris?: Array<Record<string, any>>;
  lawEvents?: Array<Record<string, any>>;
  lawPanel?: Array<Record<string, any>>;
  purcellCases?: Array<Record<string, any>>;
  vvInventory?: Array<Record<string, any>>;
  vv2024?: Array<Record<string, any>>;
  vvDreAudit?: Array<Record<string, any>>;
  waitMrp?: Array<Record<string, any>>;
  pollShocks?: Array<Record<string, any>>;
  languageHelp?: Array<Record<string, any>>;
  /** Rows of the survey table with every rejection reason, for `mailReasonsYear`. */
  mailReasonRows?: Array<Record<string, any>>;
  mailReasonsYear?: number;
  errataRows?: Array<Record<string, string>>;
  ericTimeline?: Array<Record<string, string>>;
}

/**
 * Numbers that only traded rows inside a state still add up to its right total. Keep the state's list removal
 * counts from the rows as filed, before the wrong ones are taken off their places.
 */
function keepTradedRowTotals(
  stateRates: Map<string, Record<string, any>>,
  townsByStateYear: Map<string, VcuJurisdictionRow[]>,
  counties: Iterable<CountyYearRecord>,
): void {
  type Counts = { removed: number | null; notVoting: number | null; registered: number | null };
  const byStateYear = new Map<string, Counts[]>();
  for (const { year, stateAbbr } of HELD_BACK) {
    if (onlyTradedRows(year, stateAbbr)) byStateYear.set(`${year}:${stateAbbr}`, []);
  }
  for (const [key, list] of byStateYear) {
    if (!MUNICIPALITY_EAVS_STATES.has(key.slice(5))) continue;
    for (const t of townsByStateYear.get(key) ?? []) {
      list.push({ removed: t.removTot ?? null, notVoting: t.removA12e ?? null, registered: t.registeredVoters });
    }
  }
  for (const c of counties) {
    if (MUNICIPALITY_EAVS_STATES.has(c.stateAbbr)) continue;
    byStateYear.get(`${c.year}:${c.stateAbbr}`)?.push({ removed: c.removTot, notVoting: c.removA12e, registered: c.registTot });
  }
  for (const [key, list] of byStateYear) {
    if (stateRates.has(key)) continue;
    const all = list.reduce((sum, c) => sum + (c.registered ?? 0), 0);
    const removed = sumPairedRatio(list, (c) => c.removed, (c) => c.registered);
    if (all === 0 || removed.denominator / all < MIN_STATE_COVERAGE) continue;
    const notVoting = sumPairedRatio(list, (c) => c.notVoting, (c) => c.registered);
    stateRates.set(key, {
      purge_rate: removed.numerator / removed.denominator,
      remov_tot: removed.numerator,
      regist_tot: removed.denominator,
      remov_novote: notVoting.denominator / all >= MIN_STATE_COVERAGE ? notVoting.numerator : null,
    });
  }
}

/** Takes the wrong numbers off a town, with every rate worked out from them. */
function holdBackTown(v: VcuJurisdictionRow): void {
  const held = new Set(v.heldBack?.counts);
  if (held.has('registered')) v.registeredVoters = null;
  if (held.has('removed')) v.removTot = v.removA12e = null;
  if (held.has('registered') || held.has('removed')) v.purgeRate = v.nonvotingRemovalRate = null;
  if (held.has('ballots')) v.turnoutTotal = v.provRejPer1k = v.votersPerPollworker = null;
  if (held.has('mail')) v.mailTrans = v.mailRet = v.mailRej = v.mailRejectionRate = v.mailReturnRate = null;
}

/** Takes the wrong numbers off a county, with every rate worked out from them. */
function holdBackCounty(c: CountyYearRecord): void {
  c.heldBack = heldBackForCounty(c.year, c.stateAbbr, c.fips, c.countyName);
  const held = new Set(c.heldBack?.counts);
  if (held.has('registered')) c.registTot = c.registActv = c.dropboxesPer100k = null;
  if (held.has('removed')) c.removTot = c.removMoved = c.removDeath = c.removA12e = c.confNotcTot = null;
  if (held.has('registered') || held.has('removed')) {
    c.purgeRate = c.a12eRate = c.purgeChurnRatio = null;
    c.excessPurgeFlag = false;
  }
  if (held.has('ballots')) {
    c.turnoutTot = c.electionDayVoters = c.votersPerPollworker = c.provRejPer1k = c.siteLoadSpikePct = null;
  }
  if (held.has('polling')) {
    c.pollingPlaces = c.votersPerPollworker = c.dropboxes = c.dropboxesPer100k = null;
    c.provRej = c.provRejPer1k = c.siteLoadSpikePct = null;
  }
  if (held.has('mail')) {
    c.mailTrans = c.mailRet = c.mailRej = c.mailRejLate = c.mailRejNoSig = c.mailRejMismatch = null;
    c.mailCureTot = c.mailCureCount = c.mailCureSuccess = c.mailReturnRate = c.mailRejRate = c.dropboxShare = null;
    c.mailRejReasons = null;
  }
}

/** The county's registered voters in the closest election that has a usable count. */
function nearestRegistered(history: CountyYearRecord[], year: number): number | null {
  const near = history
    .filter((h) => h.registTot !== null)
    .sort((a, b) => Math.abs(a.year - year) - Math.abs(b.year - year))[0];
  return near?.registTot ?? null;
}

export function buildCoreStoreFromTables(inputs: CoreStoreTableInputs): CoreStore {
  const catalog: DdkCatalogState = inputs.catalog ?? {
    fetchedAt: Date.now(),
    catalogVersion: 'test',
    activeReleaseId: 'test',
    releaseManifestUrl: '',
    datasets: [],
    tableMap: new Map(),
  };
  const dimStates = inputs.dimStates ?? [];
  const dimCounties = inputs.dimCounties ?? [];
  const dimVcu = inputs.dimVcu ?? [];
  const stateRates = inputs.stateRates ?? [];
  const timeseries = inputs.timeseries ?? [];
  const mart1 = inputs.mart1 ?? [];
  const mart2 = inputs.mart2 ?? [];
  const mart3 = inputs.mart3 ?? [];
  const mart4 = inputs.mart4 ?? [];
  const mart5 = inputs.mart5 ?? [];
  const mart6 = inputs.mart6 ?? [];
  const mart7 = inputs.mart7 ?? [];
  const mart9 = inputs.mart9 ?? [];
  const scoreState = inputs.scoreState ?? [];
  const scoreJuris = inputs.scoreJuris ?? [];
  const lawEvents = (inputs.lawEvents ?? []).map(correctRuleChange);
  const lawPanel = inputs.lawPanel ?? [];
  const purcellCases = inputs.purcellCases ?? [];
  const vvInventory = inputs.vvInventory ?? inputs.vv2024 ?? [];
  const vvDreAudit = inputs.vvDreAudit ?? [];
  const waitMrp = inputs.waitMrp ?? [];
  const pollShocks = inputs.pollShocks ?? [];
  const languageHelp = inputs.languageHelp ?? [];
  const equipmentYear = inputs.equipmentYear ?? 2024;

  const statesByAbbr = new Map<string, StateMeta>();
  for (const s of dimStates) {
    const abbr = str(s.State_Abbr).toUpperCase();
    if (!abbr) continue;
    const inferred = inferStateGrain(abbr);
    statesByAbbr.set(abbr, {
      abbr,
      name: str(s.state_full) || abbr,
      fips: str(s.state_fips).padStart(2, '0'),
      isTerritory: Boolean(s.is_territory),
      eavsReportingGrain: str(s.eavs_reporting_grain) || inferred.eavsReportingGrain,
      adminAuthorityGrain: str(s.admin_authority_grain) || inferred.adminAuthorityGrain,
      hasCountyElectionAdmin:
        boolVal(s.has_county_election_admin) ?? inferred.hasCountyElectionAdmin,
    });
  }

  const countiesByFips = new Map<string, CountyMeta>();
  const countyFipsByStateAndBaseName = new Map<string, string>();
  for (const c of dimCounties) {
    const fips = normalizeFips(c.county_fips_2022);
    const stateAbbr = str(c.State_Abbr).toUpperCase();
    if (!fips || !stateAbbr) continue;
    const displayName = toTitleCaseCounty(str(c.county_name)) || fips;
    countiesByFips.set(fips, {
      fips,
      stateAbbr,
      name: displayName,
      eavsReportingGrain: str(c.eavs_reporting_grain) || null,
      isStatisticalCountyRollup: boolVal(c.is_statistical_county_rollup),
    });
    const baseName = displayName
      .replace(/\s+(County|Parish|Borough|Census Area|Municipality|Planning Region)$/i, '')
      .trim()
      .toUpperCase();
    if (baseName) {
      countyFipsByStateAndBaseName.set(`${stateAbbr}:${baseName}`, fips);
    }
  }

  const dimVcuByGeoId = new Map<string, Record<string, any>>();
  for (const d of dimVcu) {
    const geoId = str(d.canonical_geo_id);
    if (geoId) dimVcuByGeoId.set(geoId, d);
  }

  const stateRatesByStateYear = new Map<string, Record<string, any>>();
  for (const r of stateRates) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (yr && abbr) stateRatesByStateYear.set(`${yr}:${abbr}`, r);
  }

  const waitMrpByFips = new Map<string, Record<string, any>>();
  const waitYear = waitMrp.length > 0 ? Math.max(...waitMrp.map((w) => cleanNumeric(w.Year) ?? 0)) : 2024;
  for (const w of waitMrp) {
    if (cleanNumeric(w.Year) !== waitYear) continue;
    const fips = normalizeFips(w.county_fips_2022);
    if (fips) waitMrpByFips.set(fips, w);
  }

  // Aggregate jurisdiction scorecard to county-year weighted by applicable cells,
  // AND index jurisdiction-level scores by (Year, State_Abbr, FIPSCode) and
  // (Year, State_Abbr, Jurisdiction_Name) so every VCU receives its true reportingPct.
  const jurisScoreAgg = new Map<
    string,
    { reportedSum: number; applicableSum: number; shareSum: number; count: number; tier: string }
  >();
  const vcuScoreByFips = new Map<string, { reportingPct: number; reportingTier: string | null }>();
  const vcuScoreByName = new Map<string, { reportingPct: number; reportingTier: string | null }>();
  for (const r of scoreJuris) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    const val = cleanNumeric(r.reported_of_applicable_share, { maxRate: 1 });
    if (!yr || val === null) continue;
    const tier = str(r.completeness_tier) || null;
    if (abbr) {
      const fipsCode = str(r.FIPSCode);
      if (fipsCode) {
        vcuScoreByFips.set(`${yr}:${abbr}:${fipsCode}`, { reportingPct: val, reportingTier: tier });
      }
      const rawName = str(r.Jurisdiction_Name).toUpperCase();
      if (rawName) {
        vcuScoreByName.set(`${yr}:${abbr}:${rawName}`, { reportingPct: val, reportingTier: tier });
      }
    }
    const fips = normalizeFips(r.county_fips ?? r.county_fips_2022);
    const repCells = cleanNumeric(r.n_reported ?? r.reported);
    const appCells = cleanNumeric(r.n_applicable ?? r.applicable_cells);
    if (!fips) continue;
    const key = `${yr}:${fips}`;
    const cur = jurisScoreAgg.get(key) ?? {
      reportedSum: 0,
      applicableSum: 0,
      shareSum: 0,
      count: 0,
      tier: tier ?? '',
    };
    if (repCells !== null && appCells !== null && appCells > 0) {
      cur.reportedSum += repCells;
      cur.applicableSum += appCells;
    }
    cur.shareSum += val;
    cur.count += 1;
    jurisScoreAgg.set(key, cur);
  }

  const vtRawStateFallback = new Map<string, VtRawStateCounts>();
  const ensureVtFallback = (year: number): VtRawStateCounts => {
    const key = `${year}:VT`;
    let fb = vtRawStateFallback.get(key);
    if (!fb) {
      fb = {
        mailTrans: 0,
        mailRetForReturn: 0,
        mailRetForRej: 0,
        mailRej: 0,
        removTot: 0,
        registForPurge: 0,
        removA12e: 0,
        registForA12e: 0,
        provRej: 0,
        turnoutForProv: 0,
        turnoutEd: 0,
        pollplaceEd: 0,
        dropboxes: 0,
        registActvForDropbox: 0,
        totalMailTrans: 0,
        totalMailRet: 0,
        totalRegistTot: 0,
        totalRegistActv: 0,
        totalTurnoutTot: 0,
        totalTurnoutEd: 0,
      };
      vtRawStateFallback.set(key, fb);
    }
    return fb;
  };

  // Build VT shift-year statewide totals directly from `timeseries` when available
  // (upstream VT_S_TOWN_FIPS_SHIFT leaves statewide totals intact while shifting sub-state FIPS).
  const vtTimeseriesYears = new Set<number>();
  for (const r of timeseries) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!yr || abbr !== 'VT' || !VT_SHIFT_YEARS.has(yr)) continue;
    vtTimeseriesYears.add(yr);
    const fb = ensureVtFallback(yr);
    const mTrans = cleanNumeric(r.mail_trans_tot);
    const mRet = cleanNumeric(r.mail_ret);
    const mRej = cleanNumeric(r.mail_rej_tot);
    const reg = cleanNumeric(r.regist_tot);
    const regActv = cleanNumeric(r.regist_actv);
    const rem = cleanNumeric(r.remov_tot);
    const a12e = cleanNumeric(r.remov_novote);
    const pRej = cleanNumeric(r.prov_rej);
    const turn = cleanNumeric(r.turnout_tot);
    const turnEd = cleanNumeric(r.turnout_ed);
    const pollEd = cleanNumeric(r.pollplace_ed_tot);
    const db = cleanNumeric(r.dropbox_tot);
    if (mTrans !== null && mTrans > 0) fb.totalMailTrans += mTrans;
    if (mRet !== null && mRet > 0) fb.totalMailRet += mRet;
    if (reg !== null && reg > 0) fb.totalRegistTot += reg;
    if (regActv !== null && regActv > 0) fb.totalRegistActv += regActv;
    if (turn !== null && turn > 0) fb.totalTurnoutTot += turn;
    if (turnEd !== null && turnEd > 0) fb.totalTurnoutEd += turnEd;
    if (mRet !== null && mTrans !== null && mTrans > 0) {
      fb.mailRetForReturn += mRet;
      fb.mailTrans += mTrans;
    }
    if (mRej !== null && mRet !== null && mRet > 0) {
      fb.mailRej += mRej;
      fb.mailRetForRej += mRet;
    }
    if (rem !== null && reg !== null && reg > 0) {
      fb.removTot += rem;
      fb.registForPurge += reg;
    }
    if (a12e !== null && reg !== null && reg > 0 && (rem === null || a12e <= rem)) {
      fb.removA12e += a12e;
      fb.registForA12e += reg;
    }
    if (pRej !== null && turn !== null && turn > 0) {
      fb.provRej += pRej;
      fb.turnoutForProv += turn;
    }
    if (turnEd !== null && pollEd !== null && pollEd > 0) {
      fb.turnoutEd += turnEd;
      fb.pollplaceEd += pollEd;
    }
    if (db !== null && regActv !== null && regActv > 0) {
      fb.dropboxes += db;
      fb.registActvForDropbox += regActv;
    }
  }

  const countyYearMap = new Map<string, CountyYearRecord>();
  const ensureCountyYear = (year: number, stateAbbr: string, fips: string): CountyYearRecord => {
    const key = `${year}:${fips}`;
    let rec = countyYearMap.get(key);
    if (!rec) {
      const meta = countiesByFips.get(fips);
      const resolvedState = stateAbbr || meta?.stateAbbr || '';
      const stMeta = statesByAbbr.get(resolvedState);
      const sc = jurisScoreAgg.get(key);
      const mrp = year === waitYear ? waitMrpByFips.get(fips) : undefined;
      const waitEst = mrp ? resolveWaitTimeEstimate(mrp) : null;
      const reportingPct = sc
        ? sc.applicableSum > 0
          ? Math.min(1, sc.reportedSum / sc.applicableSum)
          : sc.shareSum / sc.count
        : null;
      const defaultRollup =
        meta?.isStatisticalCountyRollup !== undefined && meta.isStatisticalCountyRollup !== null
          ? meta.isStatisticalCountyRollup && inferStatisticalCountyRollup(resolvedState, year)
          : inferStatisticalCountyRollup(resolvedState, year);
      const knownPartialFeedCity = KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS[fips] ?? null;
      rec = {
        year,
        stateAbbr: resolvedState,
        fips,
        countyName: meta?.name ?? `County ${fips}`,
        isPartial: false,
        droppedMuniVoterShare: null,
        countyRollupCompletenessTier: null,
        eavsJurisdictionCount: sc && sc.count > 1 ? sc.count : null,
        geoReportingGrain: defaultRollup
          ? 'municipality_rollup'
          : (stMeta?.eavsReportingGrain ?? 'county'),
        isStatisticalCountyRollup: defaultRollup,
        excludedErrataVoterShare: null,
        pworkerStatutoryFloorFlag:
          resolvedState === 'MA' && (year === 2022 || year === 2024),
        registryIsPartialCountyFeed: Boolean(knownPartialFeedCity),
        registryCoveredJurisdictionName: knownPartialFeedCity,
        vtShiftQuarantineFlag: resolvedState === 'VT' && VT_SHIFT_YEARS.has(year),
        heldBack: null,
        groupVoters: null,
        townsMovedNote: null,
        alfinHasCountyGov: null,
        alfinUnitScope: null,
        mailTrans: null,
        mailRet: null,
        mailRej: null,
        mailRejLate: null,
        mailRejNoSig: null,
        mailRejMismatch: null,
        mailRejReasons: null,
        mailCureTot: null,
        mailCureCount: null,
        mailReturnRate: null,
        mailRejRate: null,
        mailCureSuccess: null,
        stateAdminMailRejRate: null,
        uspsOnTimePct: null,
        uspsAvgDays: null,
        postalRiskTier: null,
        lifMailCure: null,
        lifAllMail: null,
        registTot: null,
        registActv: null,
        removTot: null,
        removMoved: null,
        removDeath: null,
        removA12e: null,
        confNotcTot: null,
        purgeRate: null,
        a12eRate: null,
        ericMember: null,
        expectedChurnRate: null,
        purgeChurnRatio: null,
        excessPurgeFlag: false,
        turnoutTot: null,
        votersPerPollworker: null,
        dropboxShare: null,
        siteLoadSpikePct: waitEst?.siteLoadChangePct ?? null,
        waitMinutes: waitEst?.minutes ?? null,
        provRej: null,
        provRejPer1k: null,
        ruralPct: null,
        sviThemes: null,
        disabilityRate: null,
        vraCaseCount: null,
        reportingPct,
        reportingTier: sc?.tier || null,
        ...NO_LOCAL_DETAIL,
      };
      countyYearMap.set(key, rec);
    }
    return rec;
  };

  for (const r of mart2) {
    const yr = cleanNumeric(r.Year);
    const fips = normalizeFips(r.county_fips_2022);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!yr || !fips || !abbr) continue;
    const rec = ensureCountyYear(yr, abbr, fips);
    rec.isPartial = rec.isPartial || Boolean(r.is_partial_county_reporting);
    const droppedShare = cleanNumeric(r.dropped_muni_voter_share, { maxRate: 1 });
    if (droppedShare !== null) {
      rec.droppedMuniVoterShare =
        rec.droppedMuniVoterShare !== null
          ? Math.max(rec.droppedMuniVoterShare, droppedShare)
          : droppedShare;
    }
    const tier = str(r.county_rollup_completeness_tier);
    if (tier && (!rec.countyRollupCompletenessTier || tier === 'partial_dropped_mcds_material')) {
      rec.countyRollupCompletenessTier = tier;
    }
    const jurisCount = cleanNumeric(r.eavs_jurisdiction_count);
    if (jurisCount !== null) rec.eavsJurisdictionCount = jurisCount;
    const grain = str(r.geo_reporting_grain);
    if (grain) rec.geoReportingGrain = grain;
    const rollupFlag = boolVal(r.is_statistical_county_rollup);
    if (rollupFlag !== null) rec.isStatisticalCountyRollup = rollupFlag;
    if (rec.vtShiftQuarantineFlag) {
      if (!vtTimeseriesYears.has(yr)) {
        const mTrans = cleanNumeric(r.eavs_mail_trans_tot);
        const mRet = cleanNumeric(r.eavs_mail_ret);
        const mRej = cleanNumeric(r.eavs_mail_rej_tot);
        const fb = ensureVtFallback(yr);
        if (mTrans !== null && mTrans > 0) fb.totalMailTrans += mTrans;
        if (mRet !== null && mRet > 0) fb.totalMailRet += mRet;
        if (mRet !== null && mTrans !== null && mTrans > 0) {
          fb.mailRetForReturn += mRet;
          fb.mailTrans += mTrans;
        }
        if (mRej !== null && mRet !== null && mRet > 0) {
          fb.mailRej += mRej;
          fb.mailRetForRej += mRet;
        }
      }
    } else {
      rec.mailTrans = cleanNumeric(r.eavs_mail_trans_tot);
      rec.mailRet = cleanNumeric(r.eavs_mail_ret);
      rec.mailRej = cleanNumeric(r.eavs_mail_rej_tot);
      rec.mailRejLate = cleanNumeric(r.eavs_mail_rej_late);
      rec.mailRejNoSig = cleanNumeric(r.eavs_mail_rej_novotersign);
      rec.mailRejMismatch = cleanNumeric(r.eavs_mail_rej_nomatchsign);
      rec.mailCureTot = cleanNumeric(r.eavs_mail_cure_tot);
      rec.mailCureCount = cleanNumeric(r.eavs_mail_cure_count);
      rec.mailReturnRate = cleanNumeric(r.eavs_mail_return_rate, { maxRate: 1 });
      rec.mailRejRate = cleanNumeric(r.eavs_mail_rejection_rate, { maxRate: 1 });
      rec.mailCureSuccess = cleanNumeric(r.eavs_mail_cure_success_rate, { maxRate: 1 });
      rec.stateAdminMailRejRate = cleanNumeric(r.state_admin_mail_rejection_rate, { maxRate: 1 });
    }
    const rawUsps = cleanNumeric(r.usps_spm_on_time_pct);
    rec.uspsOnTimePct = rawUsps !== null ? (rawUsps > 1 ? rawUsps / 100 : rawUsps) : null;
    rec.uspsAvgDays = cleanNumeric(r.usps_spm_avg_days_to_deliver);
    rec.postalRiskTier = str(r.postal_delay_risk_tier) || null;
    rec.lifMailCure = boolVal(r.lif_mail_cure_flag);
    rec.lifAllMail = boolVal(r.lif_all_mail_voting_flag);
  }

  for (const [fips, { total, reasons }] of mailReasonsByCounty(inputs.mailReasonRows ?? [])) {
    const rec = countyYearMap.get(`${inputs.mailReasonsYear}:${fips}`);
    // Rows that add up to another total are from a county the answer table corrected or put together differently.
    if (rec && rec.mailRej === total) rec.mailRejReasons = reasons;
  }

  for (const r of mart3) {
    const yr = cleanNumeric(r.Year);
    const fips = normalizeFips(r.county_fips_2022);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!yr || !fips || !abbr) continue;
    const rec = ensureCountyYear(yr, abbr, fips);
    rec.isPartial = rec.isPartial || Boolean(r.is_partial_county_reporting);
    const droppedShare = cleanNumeric(r.dropped_muni_voter_share, { maxRate: 1 });
    if (droppedShare !== null) {
      rec.droppedMuniVoterShare =
        rec.droppedMuniVoterShare !== null
          ? Math.max(rec.droppedMuniVoterShare, droppedShare)
          : droppedShare;
    }
    const tier = str(r.county_rollup_completeness_tier);
    if (tier && (!rec.countyRollupCompletenessTier || tier === 'partial_dropped_mcds_material')) {
      rec.countyRollupCompletenessTier = tier;
    }
    const jurisCount = cleanNumeric(r.eavs_jurisdiction_count);
    if (jurisCount !== null) rec.eavsJurisdictionCount = rec.eavsJurisdictionCount ?? jurisCount;
    const grain = str(r.geo_reporting_grain);
    if (grain) rec.geoReportingGrain = grain;
    const rollupFlag = boolVal(r.is_statistical_county_rollup);
    if (rollupFlag !== null) rec.isStatisticalCountyRollup = rollupFlag;
    const excludedShare = cleanNumeric(r.excluded_errata_voter_share, { maxRate: 1 });
    if (excludedShare !== null) rec.excludedErrataVoterShare = excludedShare;
    if (rec.vtShiftQuarantineFlag) {
      if (!vtTimeseriesYears.has(yr)) {
        const reg = cleanNumeric(r.eavs_regist_tot);
        const rem = cleanNumeric(r.eavs_remov_tot);
        const a12e = cleanNumeric(r.eavs_remov_novote_a12e);
        const fb = ensureVtFallback(yr);
        if (reg !== null && reg > 0) fb.totalRegistTot += reg;
        if (rem !== null && reg !== null && reg > 0) {
          fb.removTot += rem;
          fb.registForPurge += reg;
        }
        if (a12e !== null && reg !== null && reg > 0) {
          fb.removA12e += a12e;
          fb.registForA12e += reg;
        }
      }
    } else {
      rec.registTot = cleanNumeric(r.eavs_regist_tot);
      rec.registActv = cleanNumeric(r.eavs_regist_actv);
      rec.removTot = cleanNumeric(r.eavs_remov_tot);
      rec.removMoved = cleanNumeric(r.eavs_remov_moved);
      rec.removDeath = cleanNumeric(r.eavs_remov_death);
      rec.removA12e = cleanNumeric(r.eavs_remov_novote_a12e);
      rec.confNotcTot = cleanNumeric(r.eavs_confnotc_tot);
      rec.purgeRate = cleanNumeric(r.eavs_purge_rate_tot, { maxRate: 1 });
      rec.a12eRate = cleanNumeric(r.eavs_a12e_nonvoting_removal_rate, { maxRate: 1 });
      rec.purgeChurnRatio = cleanNumeric(r.purge_vs_expected_churn_ratio);
      rec.excessPurgeFlag = Boolean(r.excess_purge_anomaly_flag);
    }
    rec.ericMember = boolVal(r.eric_member_election_day);
    rec.expectedChurnRate = cleanNumeric(r.expected_natural_churn_rate, { maxRate: 1 });
  }

  for (const r of mart4) {
    const yr = cleanNumeric(r.Year);
    const fips = normalizeFips(r.county_fips_2022);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!yr || !fips || !abbr) continue;
    const rec = ensureCountyYear(yr, abbr, fips);
    const jurisCount = cleanNumeric(r.eavs_jurisdiction_count);
    if (jurisCount !== null) rec.eavsJurisdictionCount = rec.eavsJurisdictionCount ?? jurisCount;
    const grain = str(r.geo_reporting_grain);
    if (grain) rec.geoReportingGrain = grain;
    const rollupFlag = boolVal(r.is_statistical_county_rollup);
    if (rollupFlag !== null) rec.isStatisticalCountyRollup = rollupFlag;
    const pwFloor = boolVal(r.eavs_pworker_statutory_floor_flag);
    if (pwFloor !== null) rec.pworkerStatutoryFloorFlag = pwFloor;
    const partialReg = boolVal(r.registry_is_partial_county_feed);
    if (partialReg !== null) rec.registryIsPartialCountyFeed = partialReg;
    const coveredName = str(r.registry_covered_jurisdiction_name);
    if (coveredName) rec.registryCoveredJurisdictionName = coveredName;
    if (!rec.vtShiftQuarantineFlag) {
      rec.turnoutTot = cleanNumeric(r.eavs_turnout_tot) ?? rec.turnoutTot;
      rec.dropboxShare = cleanNumeric(r.eavs_dropbox_mail_return_share, { maxRate: 1 });
      // Zero means the county recorded no Election Day voters (all-mail places), not that workers stood idle.
      const rawVotersPerPw = cleanNumeric(r.eavs_voters_per_pollworker) || null;
      // Mask MA 2022/2024 statutory-floor voters_per_pollworker even on pre-VCU catalogs
      rec.votersPerPollworker =
        pwFloor === true || (pwFloor === null && rec.pworkerStatutoryFloorFlag && (yr === 2022 || yr === 2024) && abbr === 'MA')
          ? null
          : rawVotersPerPw;
      rec.electionDayVoters = cleanNumeric(r.eavs_turnout_ed);
      rec.dropboxes = cleanNumeric(r.eavs_dropbox_tot);
      rec.dropboxesPer100k = cleanNumeric(r.eavs_dropboxes_per_100k_registered);
    }
    rec.siteLoadSpikePct = cleanNumeric(r.site_load_spike_pct, { allowNegative: true }) ?? rec.siteLoadSpikePct;
    // Preserve kill-gate-resolved wait baselines (direct SPAE n>=10 or state MRP) instead of overwriting with un-gated n=1 SPAE
    if (rec.waitMinutes === null) {
      const w = cleanNumeric(r.mrp_wait_minutes_mean ?? r.spae_county_wait_mean_minutes);
      if (w !== null) rec.waitMinutes = w;
    }
  }

  for (const r of pollShocks) {
    const fips = normalizeFips(r.county_fips_2022);
    for (const y of POLLING_PLACE_YEARS) {
      const rec = countyYearMap.get(`${y}:${fips}`);
      if (!rec || rec.vtShiftQuarantineFlag) continue;
      // Zero polling places means an all-mail county, not a county nobody could vote in.
      rec.pollingPlaces = cleanNumeric(r[`eavs_pollplace_ed_${y}`]) || null;
      rec.voteCenters = boolVal(r.vote_center_indicator);
    }
  }

  const alfinHistoryByFips = new Map<
    string,
    Array<{ year: number; hasCountyGov: boolean | null; unitScope: string | null }>
  >();
  for (const r of mart6) {
    const yr = cleanNumeric(r.Year);
    const fips = normalizeFips(r.county_fips_2022);
    if (!yr || !fips) continue;
    const hasCountyGov = boolVal(r.alfin_has_county_gov);
    const unitScope = str(r.alfin_unit_scope) || null;
    if (hasCountyGov !== null || unitScope !== null) {
      const list = alfinHistoryByFips.get(fips) ?? [];
      list.push({ year: yr, hasCountyGov, unitScope });
      alfinHistoryByFips.set(fips, list);
    }
    const rec = countyYearMap.get(`${yr}:${fips}`);
    if (!rec) continue;
    // Other budgets mix elections with a clerk's other work, so they can't be compared.
    if (boolVal(r.is_headline_comparable)) {
      rec.spendingPerVoter = cleanNumeric(r.cycle4_total_spend_per_active_voter);
    }
    rec.disasterCount = cleanNumeric(r.fema_disaster_count);
    if (hasCountyGov !== null) rec.alfinHasCountyGov = hasCountyGov;
    if (unitScope) rec.alfinUnitScope = unitScope;
  }

  const disabilityByStateYear: CoreStore['disabilityByStateYear'] = new Map();
  for (const r of mart7) {
    const yr = cleanNumeric(r.Year);
    const fips = normalizeFips(r.county_fips_2022);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!yr || !fips || !abbr) continue;
    const rec = ensureCountyYear(yr, abbr, fips);
    // Guard against VT S-town FIPS shift leak from mart_7 (even on older R2 catalogs)
    if (rec.vtShiftQuarantineFlag) {
      if (!vtTimeseriesYears.has(yr)) {
        const pRej = cleanNumeric(r.eavs_prov_rej);
        const tTot = cleanNumeric(r.eavs_turnout_tot);
        if (tTot !== null && tTot > 0) ensureVtFallback(yr).totalTurnoutTot += tTot;
        if (pRej !== null && tTot !== null && tTot > 0) {
          const fb = ensureVtFallback(yr);
          fb.provRej += pRej;
          fb.turnoutForProv += tTot;
        }
      }
    } else {
      rec.turnoutTot = rec.turnoutTot ?? cleanNumeric(r.eavs_turnout_tot);
      rec.registTot = rec.registTot ?? cleanNumeric(r.eavs_regist_tot);
      rec.provRej = cleanNumeric(r.eavs_prov_rej);
      if (rec.provRej !== null && rec.turnoutTot !== null && rec.turnoutTot > 0) {
        rec.provRejPer1k = (rec.provRej / rec.turnoutTot) * 1000;
      }
    }
    rec.ruralPct = cleanNumeric(r.pdb_pct_rural_pop_cen_2020);
    rec.sviThemes = cleanNumeric(r.svi_rpl_themes, { maxRate: 1 });
    rec.disabilityRate = cleanNumeric(r.acs_b18101_adult_disability_rate, { maxRate: 1 });
    rec.vraCaseCount = cleanNumeric(r.state_vra_case_count ?? r.vra_case_count);
    rec.limitedEnglishRate = cleanNumeric(r.acs_adult_18plus_lep_share, { maxRate: 1 });
    rec.noInternetRate = cleanNumeric(r.acs_no_internet_share, { maxRate: 1 });
    rec.hasTribalLand = boolVal(r.has_aiannh_overlap);
    // A state figure, repeated on each of the state's counties.
    const withDisability = cleanNumeric(r.cps_raked_disability_turnout_rate, { maxRate: 1 });
    const without = cleanNumeric(r.cps_raked_nondisability_turnout_rate, { maxRate: 1 });
    if (withDisability !== null && without !== null) {
      disabilityByStateYear.set(`${yr}:${abbr}`, { withDisability, without, gap: without - withDisability });
    }
  }

  // Carry forward the latest available Census of Governments ALFIN scope (e.g., 2022 -> 2024)
  // onto county records whose active year has null so MA/CT/RI 2024 CountyPages show budget caveats.
  for (const list of alfinHistoryByFips.values()) {
    list.sort((a, b) => b.year - a.year);
  }
  for (const rec of countyYearMap.values()) {
    if (rec.alfinHasCountyGov !== null || rec.alfinUnitScope !== null) continue;
    const entries = alfinHistoryByFips.get(rec.fips);
    if (!entries || entries.length === 0) continue;
    const chosen = entries.find((e) => e.year <= rec.year) ?? entries[0]!;
    rec.alfinHasCountyGov = chosen.hasCountyGov;
    rec.alfinUnitScope = chosen.unitScope;
  }

  const vcuRows: VcuJurisdictionRow[] = [];
  const vcuByStateYear = new Map<string, VcuJurisdictionRow[]>();
  const vcuByCountyYear = new Map<string, VcuJurisdictionRow[]>();
  const movedTowns: MovedTown[] = [];
  for (const r of mart9) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    const reportedId = str(r.canonical_geo_id);
    if (!yr || !abbr || !reportedId) continue;
    const own = ownCode(abbr, str(r.Jurisdiction_Name), reportedId);
    const geoId = own?.id ?? reportedId;
    const dimRow = dimVcuByGeoId.get(geoId);
    const reportedCounty = normalizeFips(r.county_fips_2022 ?? dimVcuByGeoId.get(reportedId)?.county_fips_2022) || null;
    const countyFips = own?.countyFips ?? reportedCounty;
    const isMultiCountyVcu = Boolean(r.is_multi_county_vcu ?? dimRow?.is_multi_county_vcu);
    const hasUpstreamErrata = Boolean(r.has_upstream_errata_flag);
    const vtQuar = Boolean(r.vt_shift_quarantine_flag) || (abbr === 'VT' && VT_SHIFT_YEARS.has(yr));
    const smallN = Boolean(r.small_n_suppressed_flag);
    const pwFloor = Boolean(r.eavs_pworker_statutory_floor_flag);
    // An office with no voters or no ballots left the question blank.
    const regTot = vtQuar ? null : cleanNumeric(r.eavs_regist_tot) || null;
    const turnTot = vtQuar ? null : cleanNumeric(r.eavs_turnout_tot) || null;
    const removTot = vtQuar ? null : cleanNumeric(r.eavs_remov_tot);
    const removA12e = vtQuar ? null : cleanNumeric(r.eavs_remov_novote_a12e);
    // Guard removA12e / regTot fallback on !hasUpstreamErrata && !vtQuar so CT Windsor/Stratford
    // and VT 2024 are never unmasked when mart_9 omits eavs_a12e_nonvoting_removal_rate.
    const nonvotingRemovalRate =
      !hasUpstreamErrata &&
      !vtQuar &&
      removA12e !== null &&
      regTot !== null &&
      regTot >= 30 &&
      (removTot === null || removA12e <= removTot)
        ? Math.min(1, removA12e / regTot)
        : null;
    const provRej = vtQuar ? null : cleanNumeric(r.eavs_prov_rej);
    const provRejPer1k =
      !vtQuar && provRej !== null && turnTot !== null && turnTot >= 30
        ? (provRej / turnTot) * 1000
        : null;

    const rawName = str(r.Jurisdiction_Name) || str(dimRow?.Jurisdiction_Name);
    const vcuAdminGrain = str(r.vcu_admin_grain) || str(dimRow?.vcu_admin_grain) || null;
    const displayName =
      formatVcuDisplayName(rawName, { stateAbbr: abbr, vcuAdminGrain }) || geoId;

    // Join jurisdiction-level transparency scorecard by (Year, State_Abbr, FIPSCode/geoId) or name
    const fips10 = str(r.fips_10_digit) || str(dimRow?.fips_10_digit);
    const geoSuffix = geoId.replace(/^[A-Z]{2}_/, '');
    const vcuScore =
      (fips10 ? vcuScoreByFips.get(`${yr}:${abbr}:${fips10}`) : undefined) ??
      vcuScoreByFips.get(`${yr}:${abbr}:${geoId}`) ??
      (geoSuffix !== geoId ? vcuScoreByFips.get(`${yr}:${abbr}:${geoSuffix}`) : undefined) ??
      (rawName ? vcuScoreByName.get(`${yr}:${abbr}:${rawName.toUpperCase()}`) : undefined);

    // Resolve primaryCountyFips for multi-county cities (display-only on primary county's town table;
    // countyFips stays null so multi-county cities are never folded into single-county sums)
    let primaryCountyFips: string | null = countyFips;
    if (!primaryCountyFips && isMultiCountyVcu) {
      const explicitPrimary = normalizeFips(r.primary_county_fips);
      const baseMuni = (
        str(dimRow?.normalized_muni_name) || normalizeVcuSearchBaseName(displayName)
      ).toUpperCase();
      primaryCountyFips =
        explicitPrimary ||
        WI_MULTI_COUNTY_PRIMARY_COUNTY[geoId] ||
        countyFipsByStateAndBaseName.get(`${abbr}:${baseMuni}`) ||
        null;
    }

    const row: VcuJurisdictionRow = {
      year: yr,
      stateAbbr: abbr,
      canonicalGeoId: geoId,
      jurisdictionName: displayName,
      countyFips,
      primaryCountyFips,
      vcuAdminGrain,
      isMultiCountyVcu,
      registeredVoters: regTot,
      turnoutTotal: turnTot,
      mailTrans: vtQuar ? null : cleanNumeric(r.eavs_mail_trans_tot),
      mailRet: vtQuar ? null : cleanNumeric(r.eavs_mail_ret),
      mailRej: vtQuar ? null : cleanNumeric(r.eavs_mail_rej_tot),
      removTot,
      removA12e,
      mailRejectionRate: vtQuar ? null : cleanNumeric(r.eavs_mail_rejection_rate, { maxRate: 1 }),
      mailReturnRate: vtQuar ? null : cleanNumeric(r.eavs_mail_return_rate, { maxRate: 1 }),
      purgeRate: vtQuar ? null : cleanNumeric(r.eavs_purge_rate_tot, { maxRate: 1 }),
      nonvotingRemovalRate,
      votersPerPollworker: vtQuar || pwFloor ? null : (cleanNumeric(r.eavs_voters_per_pollworker) || null),
      provRej,
      provRejPer1k,
      reportingPct: vcuScore?.reportingPct ?? null,
      reportingTier: vcuScore?.reportingTier ?? null,
      hasUpstreamErrataFlag: hasUpstreamErrata,
      vtShiftQuarantineFlag: vtQuar,
      heldBack: heldBackForTown(yr, abbr, geoId, displayName),
      smallNSuppressedFlag: smallN,
      pworkerStatutoryFloorFlag: pwFloor,
    };
    vcuRows.push(row);
    if (own && reportedCounty) movedTowns.push({ town: row, fromCounty: reportedCounty });
    const syKey = `${yr}:${abbr}`;
    const syList = vcuByStateYear.get(syKey) ?? [];
    syList.push(row);
    vcuByStateYear.set(syKey, syList);
    const attachCountyFips = countyFips ?? primaryCountyFips;
    if (attachCountyFips) {
      const cyKey = `${yr}:${attachCountyFips}`;
      const cyList = vcuByCountyYear.get(cyKey) ?? [];
      cyList.push(row);
      vcuByCountyYear.set(cyKey, cyList);
    }
  }

  moveTownsToOwnCounty(movedTowns, countyYearMap);
  keepTradedRowTotals(stateRatesByStateYear, vcuByStateYear, countyYearMap.values());
  for (const row of vcuRows) holdBackTown(row);

  const countiesByYear = new Map<number, CountyYearRecord[]>();
  const countyHistoryByFips = new Map<string, CountyYearRecord[]>();
  // The table has the 2020 Census rural share on 2020 and later rows only. Earlier years are grouped by it too.
  const ruralByFips = new Map<string, number>();
  for (const rec of countyYearMap.values()) if (rec.ruralPct !== null) ruralByFips.set(rec.fips, rec.ruralPct);
  for (const rec of countyYearMap.values()) {
    rec.ruralPct ??= ruralByFips.get(rec.fips) ?? null;
    // No county has zero voters or holds a federal election with zero ballots: the question was left blank.
    rec.registTot ||= null;
    rec.turnoutTot ||= null;
    holdBackCounty(rec);
    const yrList = countiesByYear.get(rec.year) ?? [];
    yrList.push(rec);
    countiesByYear.set(rec.year, yrList);

    const hList = countyHistoryByFips.get(rec.fips) ?? [];
    hList.push(rec);
    countyHistoryByFips.set(rec.fips, hList);
  }

  for (const list of countyHistoryByFips.values()) {
    for (const rec of list) rec.groupVoters = rec.registTot ?? (rec.heldBack ? nearestRegistered(list, rec.year) : null);
  }

  const mart1ByStateYear = new Map<string, Record<string, any>>();
  for (const r of mart1) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (yr && abbr) mart1ByStateYear.set(`${yr}:${abbr}`, r);
  }

  const mart5ByStateYear = new Map<string, Record<string, any>>();
  for (const r of mart5) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (yr && abbr) mart5ByStateYear.set(`${yr}:${abbr}`, r);
  }

  const scoreStateByStateYear = new Map<string, Record<string, any>>();
  for (const r of scoreState) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (yr && abbr) scoreStateByStateYear.set(`${yr}:${abbr}`, r);
  }

  const lawPanelByStateYear = new Map<string, Record<string, any>>();
  for (const r of lawPanel) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (yr && abbr) lawPanelByStateYear.set(`${yr}:${abbr}`, correctStateRules(r));
  }

  const errataRows = inputs.errataRows ?? loadErrata();
  const errataByState = new Map<string, Array<Record<string, string>>>();
  for (const e of errataRows) {
    const abbr = (e.state_abbr ?? '').trim().toUpperCase();
    if (!abbr) continue;
    const list = errataByState.get(abbr) ?? [];
    list.push(e);
    errataByState.set(abbr, list);
  }
  const ericTimeline = inputs.ericTimeline ?? loadEricTimeline();

  const availableYears = Array.from(countiesByYear.keys()).sort((a, b) => b - a);
  const latestYear = availableYears[0] ?? 2024;

  const store: CoreStore = {
    loadedAt: Date.now(),
    catalog,
    statesByAbbr,
    countiesByFips,
    countyYearMap,
    countiesByYear,
    countyHistoryByFips,
    vcuRows,
    vcuByStateYear,
    vcuByCountyYear,
    stateRatesByStateYear,
    vtRawStateFallback,
    mart1ByStateYear,
    mart5ByStateYear,
    scoreStateByStateYear,
    disabilityByStateYear,
    languageHelp,
    lawPanelByStateYear,
    lawEvents: sortEventsNewestFirst(lawEvents.filter(isRuleChange), (e) => str(e.effective_date)),
    endedRules: rulesNoLongerInForce(lawEvents),
    purcellCases: sortEventsNewestFirst(
      purcellCases,
      (c) => str(c.date_filed) || `${String(cleanNumeric(c.Year) ?? 0).padStart(4, '0')}-01-01`,
    ),
    vvInventory,
    vvDreAudit,
    waitMrpByFips,
    waitYear,
    equipmentYear,
    measureYears: new Map(),
    errataRows,
    errataByState,
    ericTimeline,
    findings: [],
    findingsById: new Map(),
    latestYear,
    availableYears,
  };

  store.findings = buildFindings(store);
  for (const f of store.findings) {
    store.findingsById.set(f.id, f);
  }

  return store;
}

export async function getCoreStore(): Promise<CoreStore> {
  if (testStoreOverride) {
    return testStoreOverride;
  }
  if (storeCache && Date.now() - storeCache.loadedAt < 60 * 60 * 1000) {
    return storeCache;
  }
  if (storePromise) return storePromise;

  storePromise = (async () => {
    const catalog = await getDdkCatalog();
    // The newest Verified Voting release sets the equipment year, so a new release needs no code change.
    const equipmentYear = newestTableYear(catalog, /^verified-voting-(\d{4})$/);
    const [
      dimStates,
      dimCounties,
      dimVcu,
      stateRates,
      mart1,
      mart2,
      mart3,
      mart4,
      mart5,
      mart7,
      mart9,
      scoreState,
      scoreJuris,
      lawEvents,
      lawPanel,
      purcellCases,
      vvInventory,
      vvDreAudit,
      waitMrp,
      mart6,
      pollShocks,
      languageHelp,
    ] = await Promise.all([
      loadParquetTable('dim-state', [...PARQUET_TABLE_COLUMNS['dim-state']]),
      loadParquetTable('dim-county-2022', [...PARQUET_TABLE_COLUMNS['dim-county-2022']]),
      loadOptionalParquetTable('dim-vcu-jurisdiction', [...PARQUET_TABLE_COLUMNS['dim-vcu-jurisdiction']]),
      loadOptionalParquetTable('state-rates', [...PARQUET_TABLE_COLUMNS['state-rates']]),
      loadParquetTable('mart-1-turnout-residual-votes', [...PARQUET_TABLE_COLUMNS['mart-1-turnout-residual-votes']]),
      loadParquetTable('mart-2-mail-rejection-lost-votes', [...PARQUET_TABLE_COLUMNS['mart-2-mail-rejection-lost-votes']]),
      loadParquetTable('mart-3-list-maintenance-policy', [...PARQUET_TABLE_COLUMNS['mart-3-list-maintenance-policy']]),
      loadParquetTable('mart-4-polling-access-voter-exp', [...PARQUET_TABLE_COLUMNS['mart-4-polling-access-voter-exp']]),
      loadParquetTable('mart-5-tech-audits-certification', [...PARQUET_TABLE_COLUMNS['mart-5-tech-audits-certification']]),
      loadParquetTable('mart-7-equity-disability-tribal-litigation', [...PARQUET_TABLE_COLUMNS['mart-7-equity-disability-tribal-litigation']]),
      loadOptionalParquetTable('mart-9-vcu-jurisdictions', [...PARQUET_TABLE_COLUMNS['mart-9-vcu-jurisdictions']]),
      loadParquetTable('transparency-scorecard-state', [...PARQUET_TABLE_COLUMNS['transparency-scorecard-state']]),
      loadParquetTable('transparency-scorecard-jurisdiction', [...PARQUET_TABLE_COLUMNS['transparency-scorecard-jurisdiction']]),
      loadParquetTable('law-in-force-events', [...PARQUET_TABLE_COLUMNS['law-in-force-events']]),
      loadParquetTable('law-in-force-master-panel', [...PARQUET_TABLE_COLUMNS['law-in-force-master-panel']]),
      loadParquetTable('purcell-litigation-cases', [...PARQUET_TABLE_COLUMNS['purcell-litigation-cases']]),
      loadParquetTable(`verified-voting-${equipmentYear}`, [...PARQUET_TABLE_COLUMNS['verified-voting-2024']]),
      loadParquetTable(`verified-voting-dre-audit-${equipmentYear}-state`, [...PARQUET_TABLE_COLUMNS['verified-voting-dre-audit-2024-state']]),
      loadParquetTable('polling-wait-times-mrp-county', [...PARQUET_TABLE_COLUMNS['polling-wait-times-mrp-county']]),
      loadOptionalParquetTable('mart-6-governance-finance-shocks', [...PARQUET_TABLE_COLUMNS['mart-6-governance-finance-shocks']]),
      loadParquetTable('county-polling-shock-features', [...PARQUET_TABLE_COLUMNS['county-polling-shock-features']]),
      loadParquetTable('vra-sec203', [...PARQUET_TABLE_COLUMNS['vra-sec203']]),
    ]);

    const coveredVtYears = new Set(
      stateRates
        .filter(
          (r) =>
            str(r.State_Abbr).toUpperCase() === 'VT' &&
            cleanNumeric(r.pollplace_ed_tot) !== null &&
            cleanNumeric(r.dropbox_tot) !== null,
        )
        .map((r) => cleanNumeric(r.Year))
        .filter((y): y is number => y !== null),
    );
    const mailReasonsYear = Math.max(...mart2.map((r) => cleanNumeric(r.Year) ?? 0));
    const mailReasonRows = await loadParquetTable('timeseries', MAIL_REASON_COLUMNS, { year: mailReasonsYear });
    const needsTimeseriesForVt = Array.from(VT_SHIFT_YEARS).some((yr) => !coveredVtYears.has(yr));
    const timeseries = needsTimeseriesForVt
      ? await loadParquetTable('timeseries', [...PARQUET_TABLE_COLUMNS['timeseries']])
      : [];

    const store = buildCoreStoreFromTables({
      catalog,
      equipmentYear,
      dimStates,
      dimCounties,
      dimVcu,
      stateRates,
      timeseries,
      mart1,
      mart2,
      mart3,
      mart4,
      mart5,
      mart6,
      mart7,
      mart9,
      scoreState,
      scoreJuris,
      lawEvents,
      lawPanel,
      purcellCases,
      vvInventory,
      vvDreAudit,
      waitMrp,
      pollShocks,
      languageHelp,
      mailReasonRows,
      mailReasonsYear,
    });
    if (store.availableYears.length === 0) {
      throw new Error('No election years found in the county tables');
    }
    storeCache = store;
    return store;
  })();

  try {
    return await storePromise;
  } finally {
    storePromise = null;
  }
}

export function warmCoreData(): void {
  void getCoreStore().catch((err) => {
    console.error('[ddk] Background warm failed:', err instanceof Error ? err.message : String(err));
  });
}

export async function getHomeSummary(): Promise<HomeSummaryResponse> {
  const store = await getCoreStore();
  const yr = store.latestYear;

  const rep = buildStateReportingSummary(store, yr);
  const bars = reportingBars(store);
  const layers = buildDataLibrary(store.catalog).layers;

  const nowIso = new Date().toISOString();
  const activeWin = mockStore.getActiveWindow(nowIso);

  return {
    catalogVersion: store.catalog.catalogVersion,
    activeReleaseId: store.catalog.activeReleaseId,
    datasetCount: store.catalog.datasets.length,
    latestYear: yr,
    yearSpan: yearSpan(store.availableYears),
    jurisdictionCount: getNonTerritoryCountyCount(store),
    stateCount: bars.length,
    sourceCount: layers.find((l) => l.layer === 'source')?.count ?? 0,
    topics: buildTopicCards(store),
    dataLayers: layers,
    findings: store.findings.map(toCardSummary),
    questions: buildQuestionOverviews(store),
    reportingBars: bars,
    reportingSummary: {
      lowThresholdPct: Math.round(LOW_REPORTING_THRESHOLD * 100),
      highThresholdPct: Math.round(HIGH_REPORTING_THRESHOLD * 100),
      lowShareWords: fractionWords(1 - LOW_REPORTING_THRESHOLD),
      lowestState: rep.lowestState?.stateName ?? null,
      medianPct: rep.medianPct,
      statesAbove90: rep.above90Count,
      statesBelow80: rep.below80Count,
      year: yr,
    },
    liveWaitStatus: {
      activeElection: activeWin !== null,
      electionName: activeWin?.notes ?? activeWin?.election_id ?? null,
      electionDate: activeWin?.window_start_utc ?? null,
      feedCount: FEED_REGISTRY.feeds.length,
    },
  };
}

export async function getFindingsList(filter: { question?: string; topic?: string } = {}): Promise<FindingCardSummary[]> {
  const store = await getCoreStore();
  return store.findings
    .filter((f) => (!filter.question || f.questionSlug === filter.question) && (!filter.topic || f.topicSlug === filter.topic))
    .map(toCardSummary);
}

export async function getFindingById(id: string): Promise<FindingDetail | null> {
  const store = await getCoreStore();
  return store.findingsById.get(id) ?? null;
}

export async function getQuestionDetail(slug: string): Promise<QuestionDetailResponse | null> {
  return buildQuestionDetail(await getCoreStore(), slug);
}

export async function getTopicDetail(slug: string): Promise<TopicDetailResponse | null> {
  return buildTopicDetail(await getCoreStore(), slug);
}

export async function getDataLibrary(): Promise<DataLibraryResponse> {
  return buildDataLibrary((await getCoreStore()).catalog);
}

export async function getTableDetail(alias: string): Promise<TableDetailResponse | null> {
  return buildTableDetail((await getCoreStore()).catalog, alias);
}

export async function getZipArea(prefix: string): Promise<ZipAreaResponse | null> {
  return buildZipArea(await getCoreStore(), prefix);
}

export async function getDistricts(): Promise<DistrictSummary[]> {
  return allDistricts(await getCoreStore());
}

export async function getDistrictDetail(stateAbbr: string, code: string, year?: number): Promise<DistrictDetailResponse | null> {
  return buildDistrictDetail(await getCoreStore(), stateAbbr, code, year);
}

export async function getElectionResults(year?: number, state?: string): Promise<ElectionResultsResponse | null> {
  return buildElectionResults(await getCoreStore(), year, state);
}

export async function getAllStatesSummary(yearParam?: number, measureParam?: string) {
  const store = await getCoreStore();
  const year = yearParam && store.availableYears.includes(yearParam) ? yearParam : store.latestYear;
  const defaultMeasure = getAvailableYearsForMeasure(store, 'reporting_score').includes(year)
    ? 'reporting_score'
    : 'mail_rejection_rate';
  const measureKey = measureParam && MEASURE_SPECS[measureParam] ? measureParam : defaultMeasure;
  const states = Array.from(store.statesByAbbr.values())
    .filter((s) => !s.isTerritory)
    .map((st) => {
      const m1 = store.mart1ByStateYear.get(`${year}:${st.abbr}`);
      const sc = store.scoreStateByStateYear.get(`${year}:${st.abbr}`);
      const mailRej = computeStateMetric(store, st.abbr, year, 'mail_rejection_rate');
      const purge = computeStateMetric(store, st.abbr, year, 'purge_rate');
      const turnout = computeStateMetric(store, st.abbr, year, 'turnout_rate');
      const stateCountiesYear = (store.countiesByYear.get(year) ?? []).filter((c) => c.stateAbbr === st.abbr);
      const eavsCountyCount = stateCountiesYear.length;
      const dimBoroughCount =
        eavsCountyCount > 0
          ? eavsCountyCount
          : Array.from(store.countiesByFips.values()).filter((c) => c.stateAbbr === st.abbr).length;
      const isStatisticalCountyRollupState =
        stateCountiesYear.length > 0
          ? stateCountiesYear.every((c) => c.isStatisticalCountyRollup)
          : inferStatisticalCountyRollup(st.abbr, year);
      return {
        stateAbbr: st.abbr,
        stateName: st.name,
        ...stateTotals(m1, st.abbr, year),
        turnoutRate: turnout.value,
        mailRejectionRate: mailRej.value,
        purgeRate: purge.value,
        reportingPct: cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 }),
        countyCount: dimBoroughCount,
        eavsReportingGrain: st.eavsReportingGrain,
        adminAuthorityGrain: st.adminAuthorityGrain,
        hasCountyElectionAdmin: st.hasCountyElectionAdmin,
        isStatisticalCountyRollupState,
      };
    })
    .sort((a, b) => a.stateName.localeCompare(b.stateName));

  const tileMap = buildStateTileMap(store, year, measureKey);

  return {
    year,
    availableYears: store.availableYears,
    measureKey,
    measureOptions: buildMeasureOptions(store),
    yearSpan: yearSpan(store.availableYears),
    countyCount: getNonTerritoryCountyCount(store),
    tileMap,
    states,
  };
}

/** A state's registered voters and ballots cast, unless wrong local numbers throw the total off. */
function stateTotals(m1: Record<string, any> | undefined, stateAbbr: string, year: number) {
  const held = new Set(heldBackForState(year, stateAbbr, stateAbbr)?.counts);
  return {
    registeredVoters: held.has('registered') ? null : cleanNumeric(m1?.eavs_regist_tot) || null,
    turnoutTotal: held.has('ballots') ? null : cleanNumeric(m1?.eavs_turnout_tot) || null,
  };
}

/** Counties in the same year, in any state, with about as many voters and about as rural or urban. */
function similarCounties(store: CoreStore, rec: CountyYearRecord): CountyYearRecord[] {
  const key = computePeerBucket(rec.groupVoters, rec.ruralPct, {
    isStatisticalCountyRollup: rec.isStatisticalCountyRollup,
  }).bucketKey;
  return similarGroups(store, rec.year).get(key)?.filter((p) => p.fips !== rec.fips) ?? [];
}

const groupCache = new WeakMap<CoreStore, Map<number, Map<string, CountyYearRecord[]>>>();

function similarGroups(store: CoreStore, year: number): Map<string, CountyYearRecord[]> {
  const byYear = groupCache.get(store) ?? new Map<number, Map<string, CountyYearRecord[]>>();
  groupCache.set(store, byYear);
  const cached = byYear.get(year);
  if (cached) return cached;
  const groups = new Map<string, CountyYearRecord[]>();
  for (const c of store.countiesByYear.get(year) ?? []) {
    if (!is50StateOrDc(store, c.stateAbbr)) continue;
    const key = computePeerBucket(c.groupVoters, c.ruralPct, {
      isStatisticalCountyRollup: c.isStatisticalCountyRollup,
    }).bucketKey;
    groups.set(key, [...(groups.get(key) ?? []), c]);
  }
  byYear.set(year, groups);
  return groups;
}

/** How many similar counties a county page names. */
const SIMILAR_SHOWN = 9;

/** The smallest gap worth calling different, in the measure's own unit. */
function minGapFor(unit: MeasureUnit): number {
  switch (unit) {
    case 'per1k':
    case 'dollars':
    case 'per100k':
      return 1;
    case 'minutes':
      return 2;
    case 'ratio':
      return 5;
    default:
      return 0.005;
  }
}

/** One comparison for every page that shows a county, so no two pages label the same number differently. */
function compareWithSimilar(store: CoreStore, rec: CountyYearRecord, measureKey: string): PeerComparison {
  const unit = MEASURE_SPECS[measureKey]!.unit;
  return classifyVsPeers(
    getMetricFromCounty(rec, measureKey).value,
    similarCounties(store, rec).map((p) => getMetricFromCounty(p, measureKey).value),
    { minAbsoluteDiff: minGapFor(unit) },
  );
}

/** Says one measure in a sentence and compares it with the typical place. */
function describeMeasure(spec: MeasureSpec, value: number, cmp: PeerComparison, level: 'state' | 'county' | 'town'): string {
  const say = (v: number, short = false): string => {
    switch (spec.unit) {
      case 'percent':
        return short ? perHundredShort(v) : `${capitalize(perHundred(v))} ${spec.nounPlural}`;
      case 'score':
        return short ? perHundredShort(v) : `${capitalize(perHundred(v))} questions answered`;
      case 'per1k':
        return short ? v.toFixed(1) : `${v.toFixed(1)} for every 1,000 votes`;
      case 'minutes':
        return short ? `${Math.round(v)}` : `About ${Math.round(v)} minutes`;
      case 'dollars':
        return short ? formatMeasureValue(v, 'dollars') : `${formatMeasureValue(v, 'dollars')} a year for each voter`;
      case 'per100k':
        return short ? v.toFixed(1) : `${v.toFixed(1)} for every 100,000 registered voters`;
      case 'points':
        return short
          ? formatMeasureValue(v, 'points')
          : `Turnout was ${formatMeasureValue(Math.abs(v), 'points')} ${v >= 0 ? 'lower' : 'higher'} for people with disabilities`;
      default:
        return short ? Math.round(v).toLocaleString('en-US') : `${Math.round(v).toLocaleString('en-US')} voters for each ${spec.per ?? 'place'}`;
    }
  };
  const typical =
    cmp.peerMedian === null
      ? ''
      : level === 'state'
        ? ` The typical state: ${say(cmp.peerMedian, true)}.`
        : level === 'town'
          ? ` The typical office in the state: ${say(cmp.peerMedian, true)}.`
          : ` The typical similar county: ${say(cmp.peerMedian, true)}.`;
  return `${say(value)}.${typical}`;
}

/** Court cases on a state's page. Every rule change is listed. */
const CASES_LISTED = 6;

export async function getStateDetail(
  stateParam: string,
  yearParam?: number,
  measureParam?: string,
): Promise<StateDetailResponse | null> {
  const store = await getCoreStore();
  const abbr = stateParam.trim().toUpperCase();
  const st = store.statesByAbbr.get(abbr);
  if (!st) return null;

  const year = yearParam && store.availableYears.includes(yearParam) ? yearParam : store.latestYear;
  const measureKey = measureParam && MEASURE_SPECS[measureParam] ? measureParam : 'mail_rejection_rate';
  const spec = MEASURE_SPECS[measureKey]!;

  const m1 = store.mart1ByStateYear.get(`${year}:${abbr}`);
  const sc = store.scoreStateByStateYear.get(`${year}:${abbr}`);
  const eavsStateCounties = (store.countiesByYear.get(year) ?? [])
    .filter((c) => c.stateAbbr === abbr)
    .sort((a, b) => a.countyName.localeCompare(b.countyName));
  const isStatewideEavs = eavsStateCounties.length === 0;
  const stateCounties: CountyYearRecord[] =
    eavsStateCounties.length > 0
      ? eavsStateCounties
      : Array.from(store.countiesByFips.values())
          .filter((c) => c.stateAbbr === abbr)
          .sort((a, b) => a.name.localeCompare(b.name))
          .map((meta) => buildSyntheticCountyRecord(store, meta, year));

  const allStates = Array.from(store.statesByAbbr.values()).filter((s) => !s.isTerritory);
  const measureKeys = [
    'mail_rejection_rate',
    'mail_return_rate',
    'purge_rate',
    'nonvoting_removal_rate',
    'voters_per_polling_place',
    'dropboxes_per_100k',
    'wait_minutes',
    'voters_per_pollworker',
    'turnout_rate',
    'provisional_rejection_per_1k',
    'uocava_rejection_rate',
    'no_president_vote_rate',
    'spending_per_voter',
    'disability_turnout_gap',
    'reporting_score',
  ];

  const measures: StateMeasureCompare[] = measureKeys.map((mk) => {
    const ms = MEASURE_SPECS[mk]!;
    const stVal = computeStateMetric(store, abbr, year, mk);
    const peerVals = allStates
      .filter((s) => s.abbr !== abbr)
      .map((s) => computeStateMetric(store, s.abbr, year, mk).value);
    const cmp = classifyVsPeers(stVal.value, peerVals, {
      minAbsoluteDiff: minGapFor(ms.unit),
    });
    const wilson = ms.unit === 'percent' ? wilsonInterval(stVal.numerator, stVal.denominator) : null;
    const plainSentence =
      stVal.value === null
        ? stVal.coverage > 0 && stVal.coverage < 1
          ? `Too few counties reported this for ${year} to give a state number.`
          : `Not reported for ${year}.`
        : describeMeasure(ms, stVal.value, cmp, 'state');

    return {
      key: mk,
      topicSlug: ms.topicSlug,
      label: ms.label,
      source: ms.source,
      unit: ms.unit,
      value: stVal.value,
      formattedValue: formatMeasureValue(stVal.value, ms.unit),
      peerMedian: cmp.peerMedian,
      peerP25: cmp.peerP25,
      peerP75: cmp.peerP75,
      formattedPeerMedian: formatMeasureValue(cmp.peerMedian, ms.unit),
      status: cmp.status,
      statusLabel: cmp.label,
      plainSentence,
      numerator: stVal.numerator,
      denominator: stVal.denominator,
      wilsonCI: wilson,
      zScore: cmp.zScore,
    };
  });

  // County grid for the chosen measure. Each county is compared with similar counties in every state.
  const stateErrata = store.errataByState.get(abbr) ?? [];
  const gridRows = stateCounties.map((c) => ({ c, cmp: compareWithSimilar(store, c, measureKey) }));
  const countyGrid: CountyGridTile[] = gridRows.map(({ c, cmp }) => ({
    fips: c.fips,
    countyName: c.countyName,
    value: cmp.value,
    formattedValue: formatMeasureValue(cmp.value, spec.unit),
    status: cmp.status,
    statusLabel: cmp.label,
    registeredVoters: c.registTot,
    reportingPct: c.reportingPct,
    hasErrata:
      isMaterialPartialCounty(c) ||
      stateErrata.some((e) => erratumMatchesPlace(e, { stateAbbr: abbr, fips: c.fips, year, measureKey })),
  }));
  const furthestCounties = gridRows
    .map((row, idx) => ({ tile: countyGrid[idx]!, distance: Math.abs(row.cmp.zScore ?? 0) }))
    .filter((x) => x.tile.status === 'higher' || x.tile.status === 'lower')
    .sort((a, b) => b.distance - a.distance)
    .slice(0, 8)
    .map((x) => x.tile);

  const countStatus = (status: PeerStatus) => countyGrid.filter((c) => c.status === status).length;
  const reportedCounties = countyGrid.length - countStatus('not_reported');
  const gridSentence =
    reportedCounties === 0
      ? `No county in ${st.name} reported this for ${year}.`
      : `Compared with similar counties in every state, ${countStatus('higher')} of ${reportedCounties} counties that reported were higher than most, ${countStatus('lower')} were lower, and ${countStatus('typical')} were typical.`;

  // Rules from law-in-force-master-panel formatted via centralized plain-English mapper
  const rulesYear = [year, ...store.availableYears].find((y) => store.lawPanelByStateYear.has(`${y}:${abbr}`)) ?? null;
  const lp = rulesYear === null ? undefined : store.lawPanelByStateYear.get(`${rulesYear}:${abbr}`);
  const rules: Array<{ label: string; value: string; source: string }> = lp
    ? [
        { label: 'Who can vote by mail', value: formatPolicyRuleValue(lp.tpm_mail_eligibility, undefined, 'mail_eligibility'), source: 'State voting rules' },
        {
          label: 'Fixing a mail ballot problem',
          value: formatPolicyRuleValue(lp.tpm_mail_cure, lp.tpm_mail_cure_days, 'mail_cure'),
          source: 'State voting rules',
        },
        {
          label: 'Early in-person voting',
          value: formatPolicyRuleValue(lp.tpm_early_voting, lp.tpm_early_voting_days, 'early_voting'),
          source: 'State voting rules',
        },
        { label: 'Voter ID rule', value: formatPolicyRuleValue(lp.tpm_voter_identification, undefined, 'voter_id'), source: 'State voting rules' },
        { label: 'Same-day registration', value: formatPolicyRuleValue(lp.tpm_same_day_registration, undefined, 'same_day_registration'), source: 'State voting rules' },
        { label: 'Drop boxes', value: formatPolicyRuleValue(lp.tpm_drop_boxes, undefined, 'drop_boxes'), source: 'State voting rules' },
        { label: 'Shares voter lists through ERIC', value: formatPolicyRuleValue(lp.tpm_ctx_eric_member, undefined, 'eric'), source: 'ERIC membership records' },
        {
          label: 'Checking results after the election',
          value: lp.vv_rla_authorized_or_required_flag
            ? 'State law allows or requires a risk-limiting audit'
            : lp.vv_audit_statute_required_flag
              ? 'State law requires an audit'
              : 'No statewide audit law on record',
          source: 'Verified Voting',
        },
      ]
    : [];

  // Chronological change log (store.lawEvents & store.purcellCases are pre-sorted newest-first)
  const changeLog: StateDetailResponse['changeLog'] = [];
  for (const e of store.lawEvents.filter((x) => str(x.State_Abbr).toUpperCase() === abbr)) {
    const pKey = str(e.policy);
    changeLog.push({
      date: str(e.effective_date) || 'Recorded',
      category: 'law',
      title: `${formatPolicyName(pKey)}: ${formatPolicyRuleValue(e.value, undefined, pKey)}`,
      byCourt: Boolean(e.is_judicial_override),
      ended: store.endedRules.get(str(e.event_id)),
      detail: str(e.notes) || str(e.citation_normalized) || 'A change to state voting rules.',
    });
  }
  for (const er of store.ericTimeline.filter((x) => (x.state_abbr ?? '').trim().toUpperCase() === abbr)) {
    if (er.exit_effective_date) {
      changeLog.push({
        date: er.exit_effective_date,
        category: 'eric',
        title: `${st.name} left ERIC`,
        detail: `Stopped sharing voter lists through the Electronic Registration Information Center${er.join_date ? `, which it joined in ${er.join_date.slice(0, 4)}` : ''}.`,
      });
    } else if (er.join_date) {
      changeLog.push({
        date: er.join_date,
        category: 'eric',
        title: `${st.name} joined ERIC`,
        detail: 'Started sharing voter lists with other member states.',
      });
    }
  }
  const stateCases = store.purcellCases.filter((x) => str(x.State_Abbr).toUpperCase() === abbr);
  for (const pc of stateCases.slice(0, CASES_LISTED)) {
    changeLog.push({
      date: str(pc.date_filed) || `${pc.Year ?? ''}`,
      category: 'court',
      title: str(pc.case_name),
      detail: formatCourtDetail(pc.court_name, pc.status),
    });
  }
  changeLog.sort((a, b) => b.date.localeCompare(a.date));

  const reportingPct = cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 });
  const isStatisticalCountyRollupState =
    eavsStateCounties.length > 0
      ? eavsStateCounties.every((c) => c.isStatisticalCountyRollup)
      : inferStatisticalCountyRollup(abbr, year);
  const stateVcus = store.vcuByStateYear.get(`${year}:${abbr}`) ?? [];
  const governanceBanner = buildStateGovernanceBanner(st);
  const answered =
    reportingPct !== null
      ? `${st.name} answered ${Math.round(reportingPct * 100)} in every 100 federal survey questions that apply to it.`
      : '';
  const mailM = measures.find((m) => m.key === 'mail_rejection_rate');
  const summarySentence = isStatewideEavs
    ? `${st.name} reports to the federal survey as a whole, not area by area. ${answered}${year === store.waitYear ? ' Wait times are the one measure we have for each area.' : ''}`.trim()
    : [
        mailM && mailM.value !== null
          ? `In ${year}, ${perHundred(mailM.value)} mail ballots sent back in ${st.name} were not counted.`
          : `${st.name} did not report enough mail ballot numbers for ${year}.`,
        answered,
      ]
        .filter(Boolean)
        .join(' ');

  return {
    stateAbbr: abbr,
    stateName: st.name,
    stateFips: st.fips,
    year,
    availableYears: store.availableYears,
    measureKey,
    measureLabel: spec.label,
    measureOptions: buildMeasureOptions(
      store,
      Object.keys(MEASURE_SPECS).filter((k) => MEASURE_SPECS[k]!.levelSupport !== 'state'),
    ),
    rulesYear,
    gridSentence,
    summarySentence,
    eavsReportingGrain: st.eavsReportingGrain,
    adminAuthorityGrain: st.adminAuthorityGrain,
    hasCountyElectionAdmin: st.hasCountyElectionAdmin,
    isStatisticalCountyRollupState,
    governanceBanner,
    vcuAvailable: stateVcus.length > 0,
    vcuCount: stateVcus.length,
    kpis: {
      ...stateTotals(m1, st.abbr, year),
      turnoutRateCvap: cleanNumeric(m1?.uf_vep_turnout_rate ?? m1?.eavs_turnout_rate_cvap, { maxRate: 1 }),
      countyCount: stateCounties.length,
      reportingPct,
      reportingTier: str(sc?.completeness_tier) || 'unscored',
    },
    heldBack: heldBackForState(year, abbr, st.name),
    districts: await districtsInState(store, abbr),
    measures,
    findings: store.findings
      .filter((f) => f.stateAbbr === abbr)
      .map(toCardSummary),
    countyGrid,
    furthestCounties,
    rules,
    changeLog,
    courtCaseTotal: stateCases.length,
    errata: stateErrata.map((e) => ({
      year: e.years || 'All',
      item: e.affected_columns || e.erratum_id || 'Survey item',
      issue: e.evidence_summary || e.pipeline_handling || 'A known problem in the federal survey data',
      source: e.source_reference || 'Our list of known reporting errors',
    })),
  };
}

/** Facts about a county that help read its numbers. They are never compared or ranked. */
function localContextFor(store: CoreStore, rec: CountyYearRecord): CountyDetailResponse['localContext'] {
  const languages = [
    ...new Set(
      store.languageHelp
        .filter((r) => r.LEVEL === 'County' && `${r.ST}${r.CNTY}` === rec.fips)
        .map((r) => plainLanguage(String(r.LANGUAGE))),
    ),
  ];
  const share = (v: number | null) => (v === null ? null : formatMeasureValue(v, 'percent'));
  const facts: Array<{ label: string; value: string | null; detail: string }> = [
    { label: 'Adults with a disability', value: share(rec.disabilityRate), detail: 'Census estimate' },
    { label: 'Adults who speak limited English', value: share(rec.limitedEnglishRate), detail: 'Census estimate' },
    { label: 'Homes without internet', value: share(rec.noInternetRate), detail: 'Census estimate' },
    {
      label: 'Voting help in another language',
      value: languages.length > 0 ? joinWords(languages) : 'Not required',
      detail: 'Federal law, for the whole county',
    },
    {
      label: 'Tribal land',
      value: rec.hasTribalLand === null ? null : rec.hasTribalLand ? 'Yes' : 'No',
      detail: 'Any part of the county, from Census maps',
    },
    {
      label: 'Recent disasters',
      value: rec.disasterCount === null ? null : String(rec.disasterCount),
      detail: `Federal disaster declarations counted for the ${rec.year} election`,
    },
  ];
  return facts.flatMap((f) => (f.value === null ? [] : [{ ...f, value: f.value }]));
}

const RECENT_STATES = 8;
const recentStates = new WeakMap<CoreStore, Map<string, ReturnType<typeof getStateDetail>>>();

/** A state's page takes a while to work out, and each of its county pages needs it. Keeps the last few. */
function recentStateDetail(store: CoreStore, abbr: string, year: number): ReturnType<typeof getStateDetail> {
  const recent = recentStates.get(store) ?? new Map<string, ReturnType<typeof getStateDetail>>();
  recentStates.set(store, recent);
  const key = `${year}:${abbr}`;
  let detail = recent.get(key);
  if (!detail) {
    detail = getStateDetail(abbr, year);
    detail.catch(() => recent.delete(key));
    recent.set(key, detail);
    if (recent.size > RECENT_STATES) recent.delete(recent.keys().next().value!);
  }
  return detail;
}

/** A fall to a fifth or less in reported polling places gets a caution. */
const POLLING_PLACE_DROP = 5;

export async function getCountyDetail(fipsParam: string, yearParam?: number): Promise<CountyDetailResponse | null> {
  const store = await getCoreStore();
  const fips = normalizeFips(fipsParam);
  const meta = store.countiesByFips.get(fips);
  if (!meta) return null;

  // Offer only years this county has data for. Alaska reports statewide, so it falls back to all years.
  const ownYears = (store.countyHistoryByFips.get(fips) ?? []).map((h) => h.year).sort((a, b) => b - a);
  const statewideEavsOnly = ownYears.length === 0;
  const availableYears = statewideEavsOnly ? [store.waitYear] : ownYears;
  const year = yearParam && availableYears.includes(yearParam) ? yearParam : availableYears[0]!;
  const missingYear = yearParam && yearParam !== year ? yearParam : null;
  const rec: CountyYearRecord =
    store.countyYearMap.get(`${year}:${fips}`) ?? buildSyntheticCountyRecord(store, meta, year);

  const mrpRow = store.waitMrpByFips.get(fips);
  const waitEst = mrpRow ? resolveWaitTimeEstimate(mrpRow) : null;

  const st = store.statesByAbbr.get(rec.stateAbbr);
  const bucket = computePeerBucket(rec.groupVoters, rec.ruralPct, {
    isStatisticalCountyRollup: rec.isStatisticalCountyRollup,
  });
  const peers = similarCounties(store, rec);

  const measureKeys = [
    'mail_rejection_rate',
    'mail_return_rate',
    'purge_rate',
    'nonvoting_removal_rate',
    'voters_per_polling_place',
    'dropboxes_per_100k',
    'wait_minutes',
    'voters_per_pollworker',
    'provisional_rejection_per_1k',
    'spending_per_voter',
    'reporting_score',
  ];

  const measures: StateMeasureCompare[] = measureKeys.map((mk) => {
    const ms = MEASURE_SPECS[mk]!;
    const mv = getMetricFromCounty(rec, mk);
    const cmp = compareWithSimilar(store, rec, mk);
    const wilson = ms.unit === 'percent' ? wilsonInterval(mv.numerator, mv.denominator) : null;
    const plainSentence =
      mv.value === null
        ? statewideEavsOnly
          ? `${st?.name ?? rec.stateAbbr} reports this as a whole, not area by area.`
          : `Not reported for ${rec.year}.`
        : mk === 'wait_minutes' && waitEst
          ? `${describeMeasure(ms, mv.value, cmp, 'county')} ${waitEst.sourceLabel}.`
          : describeMeasure(ms, mv.value, cmp, 'county');

    return {
      key: mk,
      topicSlug: ms.topicSlug,
      label: ms.label,
      source: ms.source,
      unit: ms.unit,
      value: mv.value,
      formattedValue: formatMeasureValue(mv.value, ms.unit),
      peerMedian: cmp.peerMedian,
      peerP25: cmp.peerP25,
      peerP75: cmp.peerP75,
      formattedPeerMedian: formatMeasureValue(cmp.peerMedian, ms.unit),
      status: cmp.status,
      statusLabel: cmp.label,
      plainSentence,
      numerator: mv.numerator,
      denominator: mv.denominator,
      wilsonCI: wilson,
      zScore: cmp.zScore,
    };
  });

  const history = (store.countyHistoryByFips.get(fips) ?? [])
    .slice()
    .sort((a, b) => a.year - b.year)
    .map((h) => ({
      year: h.year,
      mailRejectionRate: h.mailRejRate,
      purgeRate: h.purgeRate,
      mailReturnRate: h.mailReturnRate,
      turnoutTotal: h.turnoutTot,
      heldBack: h.heldBack?.counts ?? [],
    }));

  const stateDetail = await recentStateDetail(store, rec.stateAbbr, rec.year);
  const matchingFeed = FEED_REGISTRY.feeds.find((f) => normalizeFips(f.county_fips_2022) === fips);

  // Scope county errata via erratumMatchesPlace so other counties' anomalies never leak here
  const countyErrata = (store.errataByState.get(rec.stateAbbr) ?? [])
    .filter(
      (e) =>
        e.erratum_id === rec.heldBack?.erratumId ||
        erratumMatchesPlace(e, { stateAbbr: rec.stateAbbr, fips, year: rec.year }),
    )
    .map((e) => ({
      year: e.years || 'All',
      item: e.affected_columns || e.erratum_id || 'Survey item',
      issue: e.evidence_summary || e.pipeline_handling || 'A known problem in the federal survey data',
      source: e.source_reference || 'Our list of known reporting errors',
    }));

  const constituentVcus = (store.vcuByCountyYear.get(`${rec.year}:${fips}`) ?? [])
    .slice()
    .sort(
      (a, b) =>
        (b.registeredVoters ?? -1) - (a.registeredVoters ?? -1) ||
        a.jurisdictionName.localeCompare(b.jurisdictionName),
    );

  const unknowns: string[] = [];
  if (rec.isStatisticalCountyRollup) {
    const officeCount = constituentVcus.length > 0 ? constituentVcus.length : rec.eavsJurisdictionCount;
    unknowns.push(
      officeCount && officeCount > 1
        ? `Cities and towns run elections in ${st?.name ?? rec.stateAbbr}, not a single county office. This page groups ${officeCount} local election offices inside ${rec.countyName} and compares it only with other town-grouped county areas.`
        : `Cities and towns run elections in ${st?.name ?? rec.stateAbbr}, not a single county office. This page groups town reports inside ${rec.countyName} and compares it only with other town-grouped county areas.`,
    );
  } else if (MUNICIPALITY_AND_COUNTY_ADMIN_STATES.has(rec.stateAbbr)) {
    unknowns.push(
      'Cities and townships run elections in Michigan. Federal EAVS combines local clerk reports into county totals, so individual city and township differences do not show separately here.',
    );
  } else if (COUNTY_AND_BOARD_EAVS_STATES.has(rec.stateAbbr)) {
    unknowns.push(
      `Both county offices and separate city election boards file federal reports in ${st?.name ?? rec.stateAbbr}. County totals here combine reports inside the county area.`,
    );
  }
  if (rec.townsMovedNote) unknowns.push(rec.townsMovedNote);
  if (rec.pworkerStatutoryFloorFlag) {
    unknowns.push(
      `In ${rec.year}, Massachusetts reported exactly four Election Day poll workers per precinct (the state legal floor) and left out early-voting staff. Voters per poll worker is masked or flagged so it is not read as full staffing.`,
    );
  }
  if (rec.registryIsPartialCountyFeed) {
    const coveredCity =
      rec.registryCoveredJurisdictionName ?? KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS[fips] ?? 'one city';
    unknowns.push(
      `Public polling-place registry feeds for this county area cover only ${coveredCity}, not every city or town in ${rec.countyName}.`,
    );
  }
  if (rec.vtShiftQuarantineFlag) {
    unknowns.push(
      `Upstream federal survey files for ${rec.year} shifted several Vermont town records into the wrong county codes (VT_S_TOWN_FIPS_SHIFT). County totals for this cycle are held back and should be checked against Vermont's statewide figures.`,
    );
  }
  if (rec.alfinUnitScope === 'all_local_units_combined') {
    unknowns.push(
      `Local budget denominators for ${rec.countyName} combine all municipal budgets because there is no separate county government budget here.`,
    );
  }
  if (rec.excludedErrataVoterShare !== null && rec.excludedErrataVoterShare > 0) {
    unknowns.push(
      `Town records covering ${(rec.excludedErrataVoterShare * 100).toFixed(1)}% of registered voters in ${rec.countyName} were excluded from list-removal rates due to known filing errors.`,
    );
  }
  if (
    rec.isPartial &&
    ((rec.droppedMuniVoterShare ?? 0) > 0.01 ||
      rec.countyRollupCompletenessTier === 'partial_dropped_mcds_material')
  ) {
    const multiCountyHere = constituentVcus.filter((v) => v.isMultiCountyVcu);
    const stateDroppedPct =
      rec.droppedMuniVoterShare !== null ? `${(rec.droppedMuniVoterShare * 100).toFixed(1)}%` : null;
    if (multiCountyHere.length > 0) {
      const lead = multiCountyHere[0]!;
      const multiVoters = multiCountyHere.reduce((s, v) => s + (v.registeredVoters ?? 0), 0);
      const combinedVoters = (rec.registTot ?? 0) + multiVoters;
      const localShareText =
        lead.registeredVoters !== null && combinedVoters > 0
          ? ` (${lead.registeredVoters.toLocaleString('en-US')} registered voters, ~${Math.round((lead.registeredVoters / combinedVoters) * 100)}% of combined voters here)`
          : lead.registeredVoters !== null
            ? ` (${lead.registeredVoters.toLocaleString('en-US')} registered voters)`
            : '';
      unknowns.push(
        `County totals here exclude multi-county municipalities that cross county lines and report separately at the city/town level — including ${lead.jurisdictionName}${localShareText}.${stateDroppedPct ? ` Statewide in ${st?.name ?? rec.stateAbbr}, multi-county municipalities represent ${stateDroppedPct} of registered voters.` : ''} The Cities and towns table below has their own numbers.`,
      );
    } else {
      unknowns.push(
        `County totals here exclude municipalities that cross county lines and are reported separately at the city/town level${stateDroppedPct ? ` (${stateDroppedPct} of registered voters statewide in ${st?.name ?? rec.stateAbbr})` : ''}. Chart and compare lists each of them under Cities and towns.`,
      );
    }
  }

  if (rec.turnoutTot !== null && rec.registTot !== null && rec.turnoutTot > rec.registTot) {
    unknowns.push(
      `${rec.countyName} reported more ballots cast (${rec.turnoutTot.toLocaleString('en-US')}) than registered voters (${rec.registTot.toLocaleString('en-US')}) for ${rec.year}. One of the two counts is probably wrong or incomplete, so take care with anything worked out from them.`,
    );
  }

  const placesBefore = (store.countyHistoryByFips.get(fips) ?? [])
    .filter((h) => h.year < rec.year && h.pollingPlaces !== null)
    .sort((a, b) => b.year - a.year)[0];
  if (rec.pollingPlaces !== null && placesBefore && rec.pollingPlaces * POLLING_PLACE_DROP <= placesBefore.pollingPlaces!) {
    unknowns.push(
      `${rec.countyName} reported ${countOf(rec.pollingPlaces, 'polling place')} in ${rec.year}, down from ${placesBefore.pollingPlaces} in ${placesBefore.year}. That may be a real change or a mistake in the report, so check voters per polling place with the county.`,
    );
  }

  // Places that cross county lines report on their own, so the county's numbers miss them.
  const crossing = constituentVcus.filter((v) => v.isMultiCountyVcu && v.registeredVoters !== null);
  const leftOut = crossing[0]
    ? { id: crossing[0].canonicalGeoId, name: crossing[0].jurisdictionName, registeredVoters: crossing[0].registeredVoters!, others: crossing.length - 1 }
    : null;

  const reported = measures.filter((m) => m.status !== 'not_reported');
  const sayList = (status: PeerStatus) => joinWords(measures.filter((m) => m.status === status).map((m) => m.label.toLowerCase()));
  const higherList = sayList('higher');
  const lowerList = sayList('lower');
  const summarySentence = statewideEavsOnly
    ? `${st?.name ?? rec.stateAbbr} reports to the federal survey statewide, not for each area. For ${rec.countyName} we have a wait time estimate and the state's voting rules.`
    : reported.length === 0
      ? `${rec.countyName} did not report any of these measures for ${rec.year}.`
      : higherList || lowerList
        ? [
            higherList ? `In ${rec.year}, ${rec.countyName} was higher than most similar counties on: ${higherList}.` : '',
            lowerList ? `${higherList ? 'It' : `In ${rec.year}, ${rec.countyName}`} was lower than most on: ${lowerList}.` : '',
          ]
            .filter(Boolean)
            .join(' ')
        : `In ${rec.year}, ${rec.countyName} looked typical next to similar counties on everything it reported.`;

  return {
    fips,
    countyName: rec.countyName,
    stateAbbr: rec.stateAbbr,
    stateName: st?.name ?? rec.stateAbbr,
    year: rec.year,
    availableYears,
    missingYear,
    rulesYear: stateDetail?.rulesYear ?? null,
    waitYear: store.waitYear,
    peerGroupLabel: bucket.label,
    peerCount: peers.length,
    similarCounties: statewideEavsOnly || rec.groupVoters === null
      ? []
      : peers
          .filter((p) => p.registTot !== null)
          .sort((a, b) => Math.abs(a.registTot! - rec.groupVoters!) - Math.abs(b.registTot! - rec.groupVoters!))
          .slice(0, SIMILAR_SHOWN)
          .map((p) => ({ fips: p.fips, name: p.countyName, stateAbbr: p.stateAbbr })),
    districts: await districtsInCounty(store, fips),
    districtCongress: await newestCongress(store),
    registeredVoters: rec.registTot,
    heldBack: rec.heldBack,
    turnoutTotal: rec.turnoutTot,
    ruralPct: rec.ruralPct,
    formattedRuralPct: formatRuralPercent(rec.ruralPct),
    statewideEavsOnly,
    geoReportingGrain: rec.geoReportingGrain,
    isStatisticalCountyRollup: rec.isStatisticalCountyRollup,
    droppedMuniVoterShare: rec.droppedMuniVoterShare,
    countyRollupCompletenessTier: rec.countyRollupCompletenessTier,
    eavsJurisdictionCount: rec.eavsJurisdictionCount,
    alfinHasCountyGov: rec.alfinHasCountyGov,
    alfinUnitScope: rec.alfinUnitScope,
    registryIsPartialCountyFeed: rec.registryIsPartialCountyFeed,
    registryCoveredJurisdictionName: rec.registryCoveredJurisdictionName,
    pworkerStatutoryFloorFlag: rec.pworkerStatutoryFloorFlag,
    vtShiftQuarantineFlag: rec.vtShiftQuarantineFlag,
    unknowns,
    leftOut,
    constituentVcus,
    reportingPct: rec.reportingPct,
    reportingTier: rec.reportingTier ?? 'unscored',
    hasLiveWaitFeed: Boolean(matchingFeed),
    liveWaitFeedId: matchingFeed?.feed_id ?? null,
    summarySentence,
    measures,
    history,
    localContext: localContextFor(store, rec),
    findings: store.findings.filter((f) => f.countyFips === fips).map(toCardSummary),
    rules: stateDetail?.rules ?? [],
    changeLog: stateDetail?.changeLog ?? [],
    courtCaseTotal: stateDetail?.courtCaseTotal ?? 0,
    errata: countyErrata,
  };
}

export async function getVcuList(params: {
  state?: string;
  county?: string;
  year?: number;
}): Promise<VcuListResponse> {
  const store = await getCoreStore();
  const stateAbbr = params.state ? params.state.trim().toUpperCase() : undefined;
  const countyFips = params.county ? normalizeFips(params.county) : undefined;
  const vcuYears = Array.from(new Set(store.vcuRows.map((r) => r.year))).sort((a, b) => b - a);
  const availableYears = vcuYears.length > 0 ? vcuYears : store.availableYears;
  const year =
    params.year && availableYears.includes(params.year)
      ? params.year
      : (availableYears[0] ?? store.latestYear);

  let rows: VcuJurisdictionRow[];
  if (countyFips) {
    rows = store.vcuByCountyYear.get(`${year}:${countyFips}`) ?? [];
    if (stateAbbr) {
      rows = rows.filter((r) => r.stateAbbr === stateAbbr);
    }
  } else if (stateAbbr) {
    rows = store.vcuByStateYear.get(`${year}:${stateAbbr}`) ?? [];
  } else {
    rows = store.vcuRows.filter((r) => r.year === year);
  }

  const sorted = rows
    .slice()
    .sort(
      (a, b) =>
        (b.registeredVoters ?? -1) - (a.registeredVoters ?? -1) ||
        a.jurisdictionName.localeCompare(b.jurisdictionName),
    );

  const stMeta = stateAbbr ? store.statesByAbbr.get(stateAbbr) : undefined;
  return {
    ...(stateAbbr ? { stateAbbr } : {}),
    ...(stMeta ? { stateName: stMeta.name } : {}),
    year,
    availableYears,
    townLevelAvailable: store.vcuRows.length > 0,
    totalCount: sorted.length,
    rows: sorted,
  };
}

const TOWN_MEASURES = [
  'mail_rejection_rate',
  'mail_return_rate',
  'purge_rate',
  'nonvoting_removal_rate',
  'voters_per_pollworker',
  'provisional_rejection_per_1k',
  'reporting_score',
];
/** With fewer offices than this in a state, "higher than most" would mean little. */
const MIN_TOWN_PEERS = 10;

const townValuesCache = new WeakMap<CoreStore, Map<string, Array<number | null>>>();

/** One comparison for every page that shows a city or town: the other offices in its state that year. */
function compareWithState(store: CoreStore, town: VcuJurisdictionRow, measureKey: string): PeerComparison {
  const cache = townValuesCache.get(store) ?? new Map<string, Array<number | null>>();
  townValuesCache.set(store, cache);
  const place = `${town.year}:${town.stateAbbr}`;
  let values = cache.get(`${place}:${measureKey}`);
  if (!values) {
    const reported = (store.vcuByStateYear.get(place) ?? []).map((o) => getMetricFromVcu(o, measureKey).value).filter((v) => v !== null);
    values = reported.length >= MIN_TOWN_PEERS ? reported : [];
    cache.set(`${place}:${measureKey}`, values);
  }
  const { value } = getMetricFromVcu(town, measureKey);
  const cmp = classifyVsPeers(value, values, { minAbsoluteDiff: minGapFor(MEASURE_SPECS[measureKey]!.unit) });
  return value !== null && values.length === 0 ? { ...cmp, label: 'Too few to compare' } : cmp;
}

const townHistoryCache = new WeakMap<CoreStore, Map<string, VcuJurisdictionRow[]>>();

/** Every year on record for each city, town or other local election office, newest first. */
function townHistories(store: CoreStore): Map<string, VcuJurisdictionRow[]> {
  let byId = townHistoryCache.get(store);
  if (!byId) {
    byId = new Map();
    for (const v of store.vcuRows) {
      const id = v.canonicalGeoId.toUpperCase();
      byId.set(id, [...(byId.get(id) ?? []), v]);
    }
    for (const rows of byId.values()) rows.sort((a, b) => b.year - a.year);
    townHistoryCache.set(store, byId);
  }
  return byId;
}

/** One city or town, compared with the others in its state, which follow the same rules. */
export async function getTownDetail(idParam: string, yearParam?: number): Promise<TownDetailResponse | null> {
  const store = await getCoreStore();
  const years = townHistories(store).get(idParam.trim().toUpperCase());
  if (!years || !is50StateOrDc(store, years[0]!.stateAbbr)) return null;

  const availableYears = years.map((v) => v.year);
  // Some years are held back whole, so open on the newest one with numbers.
  const latest = years.find((v) => v.registeredVoters !== null || v.turnoutTotal !== null) ?? years[0]!;
  const town = years.find((v) => v.year === yearParam) ?? latest;
  const { year, stateAbbr } = town;
  const stateName = store.statesByAbbr.get(stateAbbr)?.name ?? stateAbbr;
  const offices = store.vcuByStateYear.get(`${year}:${stateAbbr}`) ?? [];
  const canCompare = offices.length >= MIN_TOWN_PEERS;

  const measures: StateMeasureCompare[] = TOWN_MEASURES.map((key) => {
    const spec = MEASURE_SPECS[key]!;
    const mv = getMetricFromVcu(town, key);
    const cmp = compareWithState(store, town, key);
    return {
      key,
      topicSlug: spec.topicSlug,
      label: spec.label,
      source: spec.source,
      unit: spec.unit,
      value: mv.value,
      formattedValue: formatMeasureValue(mv.value, spec.unit),
      peerMedian: cmp.peerMedian,
      peerP25: cmp.peerP25,
      peerP75: cmp.peerP75,
      formattedPeerMedian: formatMeasureValue(cmp.peerMedian, spec.unit),
      status: cmp.status,
      statusLabel: cmp.label,
      plainSentence:
        mv.value !== null
          ? describeMeasure(spec, mv.value, cmp, 'town')
          : key === 'voters_per_pollworker' && town.pworkerStatutoryFloorFlag
            ? `Held back. ${stateName} reported the legal minimum number of poll workers, not how many really worked.`
            : `No usable number for ${year}.`,
      numerator: mv.numerator,
      denominator: mv.denominator,
      wilsonCI: spec.unit === 'percent' ? wilsonInterval(mv.numerator, mv.denominator) : null,
      zScore: cmp.zScore,
    };
  });

  const countyFips = town.countyFips ?? town.primaryCountyFips ?? null;
  const name = town.jurisdictionName;
  const sayList = (status: PeerStatus) => joinWords(measures.filter((m) => m.status === status).map((m) => m.label.toLowerCase()));
  const [higher, lower] = [sayList('higher'), sayList('lower')];
  const summarySentence = town.vtShiftQuarantineFlag
    ? `The federal survey file for ${year} put some ${stateName} towns' numbers on the wrong rows, so we show none for ${year}. Pick another year.`
    : measures.every((m) => m.value === null || m.key === 'reporting_score')
      ? `We have no usable rates for ${name} in ${year}.`
      : !canCompare
        ? `${name} reports to the federal survey on its own, apart from its county. Too few other places in ${stateName} do that to compare it with them.`
        : higher || lower
          ? [
              higher ? `In ${year}, ${name} was higher than most ${stateName} offices on: ${higher}.` : '',
              lower ? `${higher ? 'It' : `In ${year}, ${name}`} was lower than most on: ${lower}.` : '',
            ]
              .filter(Boolean)
              .join(' ')
          : `In ${year}, ${name} looked typical next to other ${stateName} offices on everything it reported.`;

  return {
    id: town.canonicalGeoId,
    name,
    kind: town.vcuAdminGrain === 'municipal_board' ? 'city election board' : (town.vcuAdminGrain ?? 'municipality').replace(/_/g, ' '),
    stateAbbr,
    stateName,
    county: countyFips
      ? { fips: countyFips, name: store.countiesByFips.get(countyFips)?.name ?? countyFips, crossesCountyLines: town.isMultiCountyVcu }
      : null,
    year,
    availableYears,
    missingYear: yearParam && yearParam !== year ? yearParam : null,
    officeCount: offices.length,
    canCompare,
    registeredVoters: town.registeredVoters,
    heldBack: town.heldBack,
    turnoutTotal: town.turnoutTotal,
    mailReturned: town.mailRet,
    reportingPct: town.reportingPct ?? null,
    summarySentence,
    measures,
    history: years
      .map((v) => ({
        year: v.year,
        registeredVoters: v.registeredVoters,
        turnoutTotal: v.turnoutTotal,
        mailRejectionRate: v.mailRejectionRate,
        purgeRate: v.purgeRate,
        heldBack: v.heldBack?.counts ?? [],
      }))
      .reverse(),
  };
}

export async function getStateVcus(
  stateParam: string,
  yearParam?: number,
  countyParam?: string,
): Promise<VcuListResponse | null> {
  const store = await getCoreStore();
  const abbr = stateParam.trim().toUpperCase();
  if (!store.statesByAbbr.has(abbr)) return null;
  return getVcuList({ state: abbr, county: countyParam, year: yearParam });
}

export interface ExploreQueryParams {
  measure?: string;
  compareWith?: string;
  level?: ExploreLevel;
  year?: number;
  state?: string;
  q?: string;
  hideErrata?: boolean;
  minCoverage80?: boolean;
  sortBy?: string;
  sortDir?: 'asc' | 'desc';
  page?: number;
  pageSize?: number;
}

const EXPLORE_LEVELS: ExploreLevel[] = ['county', 'state', 'town'];

function queryExploreRows(store: CoreStore, params: ExploreQueryParams) {
  const measureKey = params.measure && MEASURE_SPECS[params.measure] ? params.measure : 'mail_rejection_rate';
  const spec = MEASURE_SPECS[measureKey]!;
  const level: ExploreLevel = params.level === 'state' || params.level === 'town' ? params.level : 'county';
  const compareWithKey =
    params.compareWith && MEASURE_SPECS[params.compareWith] && MEASURE_SPECS[params.compareWith]!.key !== measureKey
      ? params.compareWith
      : null;
  const compareSpec = compareWithKey ? MEASURE_SPECS[compareWithKey]! : null;
  const availableYears = getAvailableYearsForMeasure(store, measureKey, level);
  const year = params.year && availableYears.includes(params.year) ? params.year : availableYears[0] ?? store.latestYear;
  const stateFilter = params.state ? params.state.trim().toUpperCase() : '';
  const qFilter = params.q ? params.q.trim().toLowerCase() : '';
  const hideErrata = Boolean(params.hideErrata);
  const minCoverage80 = Boolean(params.minCoverage80);

  let rows: ExploreRow[] = [];

  if (level === 'state') {
    const states = Array.from(store.statesByAbbr.values()).filter((s) => !s.isTerritory);
    const allVals = states.map((s) => ({ abbr: s.abbr, value: computeStateMetric(store, s.abbr, year, measureKey).value }));
    for (const st of states) {
      if (stateFilter && st.abbr !== stateFilter) continue;
      if (qFilter && !`${st.name} ${st.abbr}`.toLowerCase().includes(qFilter)) continue;
      const mv = computeStateMetric(store, st.abbr, year, measureKey);
      const cv = compareWithKey ? computeStateMetric(store, st.abbr, year, compareWithKey) : null;
      const sc = store.scoreStateByStateYear.get(`${year}:${st.abbr}`);
      const m1 = store.mart1ByStateYear.get(`${year}:${st.abbr}`);
      const repPct = cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 });
      const hasErrata = (store.errataByState.get(st.abbr) ?? []).some((e) =>
        erratumMatchesPlace(e, { stateAbbr: st.abbr, year, measureKey }),
      );
      if (hideErrata && hasErrata) continue;
      if (minCoverage80 && (repPct === null || repPct < LOW_REPORTING_THRESHOLD)) continue;

      // Compared with the other states, as on the state's own page.
      const cmp = classifyVsPeers(mv.value, allVals.filter((s) => s.abbr !== st.abbr).map((s) => s.value), {
        minAbsoluteDiff: minGapFor(spec.unit),
      });
      const wilson = spec.unit === 'percent' ? wilsonInterval(mv.numerator, mv.denominator) : null;
      rows.push({
        id: st.abbr,
        name: st.name,
        stateAbbr: st.abbr,
        stateName: st.name,
        countyFips: null,
        year,
        value: mv.value,
        formattedValue: formatMeasureValue(mv.value, spec.unit),
        compareValue: cv?.value ?? null,
        formattedCompareValue: compareSpec ? formatMeasureValue(cv?.value ?? null, compareSpec.unit) : null,
        peerMedian: cmp.peerMedian,
        zScore: cmp.zScore,
        wilsonLow: wilson?.low ?? null,
        wilsonHigh: wilson?.high ?? null,
        numerator: mv.numerator,
        denominator: mv.denominator,
        registeredVoters: stateTotals(m1, st.abbr, year).registeredVoters,
        reportingPct: repPct,
        status: cmp.status,
        statusLabel: cmp.label,
        hasErrata,
      });
    }
  } else if (level === 'town') {
    const vcus = store.vcuRows.filter(
      (v) => v.year === year && is50StateOrDc(store, v.stateAbbr) && (!stateFilter || v.stateAbbr === stateFilter),
    );

    for (const v of vcus) {
      if (
        qFilter &&
        !`${v.jurisdictionName} ${normalizeVcuSearchBaseName(v.jurisdictionName)} ${v.stateAbbr} ${v.canonicalGeoId}`
          .toLowerCase()
          .includes(qFilter)
      ) {
        continue;
      }

      const mv = getMetricFromVcu(v, measureKey);
      const cv = compareWithKey ? getMetricFromVcu(v, compareWithKey) : null;

      // Metric-specific small-N guard: do not hide large cities on mail/purge metrics just
      // because row-level smallNSuppressedFlag fired for <30 provisional ballots.
      const measureSmallNSuppressed =
        (mv.value === null && v.smallNSuppressedFlag) ||
        (mv.denominator !== null && mv.denominator < 30);
      const removalErrataSuppressed =
        (measureKey === 'purge_rate' || measureKey === 'nonvoting_removal_rate') &&
        Boolean(v.hasUpstreamErrataFlag) &&
        mv.value === null;
      const hasErrata =
        v.vtShiftQuarantineFlag ||
        (v.heldBack !== null && mv.value === null) ||
        measureSmallNSuppressed ||
        removalErrataSuppressed ||
        (measureKey === 'voters_per_pollworker' && v.pworkerStatutoryFloorFlag) ||
        (store.errataByState.get(v.stateAbbr) ?? []).some((e) =>
          erratumMatchesPlace(e, {
            stateAbbr: v.stateAbbr,
            fips: v.countyFips,
            year,
            measureKey,
          }),
        );
      if (hideErrata && hasErrata) continue;

      if (minCoverage80 && (v.reportingPct == null || v.reportingPct < LOW_REPORTING_THRESHOLD)) {
        continue;
      }

      const cmp = compareWithState(store, v, measureKey);
      const wilson = spec.unit === 'percent' ? wilsonInterval(mv.numerator, mv.denominator) : null;
      rows.push({
        id: v.canonicalGeoId,
        name: `${v.jurisdictionName}, ${v.stateAbbr}`,
        stateAbbr: v.stateAbbr,
        stateName: store.statesByAbbr.get(v.stateAbbr)?.name ?? v.stateAbbr,
        countyFips: v.countyFips,
        primaryCountyFips: v.primaryCountyFips ?? null,
        year,
        value: mv.value,
        formattedValue: formatMeasureValue(mv.value, spec.unit),
        compareValue: cv?.value ?? null,
        formattedCompareValue: compareSpec ? formatMeasureValue(cv?.value ?? null, compareSpec.unit) : null,
        peerMedian: cmp.peerMedian,
        zScore: cmp.zScore,
        wilsonLow: wilson?.low ?? null,
        wilsonHigh: wilson?.high ?? null,
        numerator: mv.numerator,
        denominator: mv.denominator,
        registeredVoters: v.registeredVoters,
        reportingPct: v.reportingPct ?? null,
        status: cmp.status,
        statusLabel: cmp.label,
        hasErrata,
        isStatisticalCountyRollup: false,
        isMultiCountyVcu: v.isMultiCountyVcu,
        vcuAdminGrain: v.vcuAdminGrain,
      });
    }
  } else {
    const counties = getCountyUniverseForMeasure(store, year, measureKey);

    const filtered = stateFilter ? counties.filter((c) => c.stateAbbr === stateFilter) : counties;

    for (const c of filtered) {
      if (qFilter && !`${c.countyName} ${c.stateAbbr} ${c.fips}`.toLowerCase().includes(qFilter)) {
        continue;
      }
      const hasErrata =
        isMaterialPartialCounty(c) ||
        (c.heldBack !== null && getMetricFromCounty(c, measureKey).value === null) ||
        (store.errataByState.get(c.stateAbbr) ?? []).some((e) =>
          erratumMatchesPlace(e, { stateAbbr: c.stateAbbr, fips: c.fips, year, measureKey }),
        );
      if (hideErrata && hasErrata) continue;
      if (minCoverage80 && (c.reportingPct === null || c.reportingPct < LOW_REPORTING_THRESHOLD)) continue;

      const mv = getMetricFromCounty(c, measureKey);
      const cv = compareWithKey ? getMetricFromCounty(c, compareWithKey) : null;
      const cmp = compareWithSimilar(store, c, measureKey);
      const wilson = spec.unit === 'percent' ? wilsonInterval(mv.numerator, mv.denominator) : null;
      rows.push({
        id: c.fips,
        name: `${c.countyName}, ${c.stateAbbr}`,
        stateAbbr: c.stateAbbr,
        stateName: store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr,
        countyFips: c.fips,
        year,
        value: mv.value,
        formattedValue: formatMeasureValue(mv.value, spec.unit),
        compareValue: cv?.value ?? null,
        formattedCompareValue: compareSpec ? formatMeasureValue(cv?.value ?? null, compareSpec.unit) : null,
        peerMedian: cmp.peerMedian,
        zScore: cmp.zScore,
        wilsonLow: wilson?.low ?? null,
        wilsonHigh: wilson?.high ?? null,
        numerator: mv.numerator,
        denominator: mv.denominator,
        registeredVoters: c.registTot,
        reportingPct: c.reportingPct,
        status: cmp.status,
        statusLabel: cmp.label,
        hasErrata,
        isStatisticalCountyRollup: c.isStatisticalCountyRollup,
        vcuAdminGrain: c.geoReportingGrain,
      });
    }
  }

  const sortBy = params.sortBy || 'value';
  const sortDir: 'asc' | 'desc' = params.sortDir === 'asc' ? 'asc' : 'desc';
  const dirMul = sortDir === 'asc' ? 1 : -1;

  const sortValue = (r: ExploreRow): number | null => {
    switch (sortBy) {
      case 'reportingPct':
        return r.reportingPct;
      case 'registeredVoters':
        return r.registeredVoters;
      case 'compareValue':
        return r.compareValue;
      case 'zScore':
        return r.zScore;
      case 'status':
        return standing(r);
      case 'margin':
        // Only a share has a margin of error. For the rest, that column shows the distance from typical.
        if (spec.unit !== 'percent') return r.zScore;
        return r.wilsonLow !== null && r.wilsonHigh !== null ? r.wilsonHigh - r.wilsonLow : null;
      default:
        return r.value;
    }
  };
  rows.sort((a, b) => {
    if (sortBy === 'name') return a.name.localeCompare(b.name) * dirMul;
    const av = sortValue(a);
    const bv = sortValue(b);
    if (av === null && bv === null) return a.name.localeCompare(b.name);
    if (av === null) return 1;
    if (bv === null) return -1;
    return (av - bv) * dirMul;
  });

  return { measureKey, spec, compareWithKey, compareSpec, level, year, availableYears, sortBy, sortDir, rows };
}

export async function getExploreData(params: ExploreQueryParams): Promise<ExploreResponse> {
  const store = await getCoreStore();
  const { measureKey, spec, compareWithKey, compareSpec, level, year, availableYears, sortBy, sortDir, rows } =
    queryExploreRows(store, params);

  const reportedRows = rows.filter((r) => r.value !== null);
  const summaryQ = computeQuantiles(reportedRows.map((r) => r.value));
  const otherLevels =
    reportedRows.length > 0
      ? []
      : EXPLORE_LEVELS.filter((l) => l !== level)
          .map((l) => {
            const other = queryExploreRows(store, { ...params, level: l, year });
            // A level without this year answers with its latest one, which is not what was asked.
            return { level: l, reportedCount: other.year === year ? other.rows.filter((r) => r.value !== null).length : 0 };
          })
          .filter((l) => l.reportedCount > 0);

  // Build balanced scatter points across higher, typical, and lower bands
  const scatterCandidates = reportedRows.filter((r) =>
    compareWithKey ? r.compareValue !== null : r.registeredVoters !== null && r.registeredVoters > 0,
  );
  const sampleEvenly = <T,>(arr: T[], maxCount: number): T[] => {
    if (arr.length <= maxCount) return arr;
    const stride = arr.length / maxCount;
    const out: T[] = [];
    for (let i = 0; i < maxCount; i++) {
      out.push(arr[Math.floor(i * stride)]!);
    }
    return out;
  };
  const typicalPts = sampleEvenly(
    scatterCandidates.filter((r) => r.status === 'typical'),
    210,
  );
  const lowerPts = sampleEvenly(
    scatterCandidates.filter((r) => r.status === 'lower'),
    70,
  );
  const higherPts = sampleEvenly(
    scatterCandidates.filter((r) => r.status === 'higher'),
    100,
  );
  const scatterPoints = [...typicalPts, ...lowerPts, ...higherPts].map((r) => ({
    id: r.id,
    name: r.name,
    stateAbbr: r.stateAbbr,
    countyFips: r.countyFips ?? r.primaryCountyFips ?? null,
    x: compareWithKey ? (r.compareValue as number) : Math.log10(Math.max(100, r.registeredVoters ?? 100)),
    y: r.value as number,
    status: r.status,
    size: r.registeredVoters ?? 10_000,
  }));

  const pageSize = Math.min(200, Math.max(10, params.pageSize ?? 50));
  const page = Math.max(1, params.page ?? 1);
  const start = (page - 1) * pageSize;

  return {
    measureKey,
    measureLabel: spec.label,
    measureUnit: spec.unit,
    compareWithKey,
    compareWithLabel: compareSpec?.label ?? null,
    compareWithUnit: compareSpec?.unit ?? null,
    level,
    otherLevels,
    townLevelAvailable: store.vcuRows.length > 0,
    year,
    availableYears,
    measureOptions: buildMeasureOptions(store),
    minCoveragePct: Math.round(LOW_REPORTING_THRESHOLD * 100),
    totalMatched: rows.length,
    reportedCount: reportedRows.length,
    notReportedCount: rows.length - reportedRows.length,
    page,
    pageSize,
    sortBy,
    sortDir,
    summary: {
      median: summaryQ?.median ?? null,
      p25: summaryQ?.p25 ?? null,
      p75: summaryQ?.p75 ?? null,
      coveragePct: rows.length > 0 ? Math.round((reportedRows.length / rows.length) * 100) : 0,
    },
    rows: rows.slice(start, start + pageSize),
    scatterPoints,
    stateMap: buildStateTileMap(store, year, measureKey).states,
  };
}

export async function exportExploreCsv(params: ExploreQueryParams): Promise<{ filename: string; csv: string }> {
  const store = await getCoreStore();
  // Query full unpaginated rows directly so bulk CSV exports are never truncated by UI page limits
  const { measureKey, compareWithKey, level, year, rows: allRows } = queryExploreRows(store, params);
  const headers = [
    'place_name',
    'state_abbr',
    'county_fips',
    'year',
    measureKey,
    'formatted_value',
    ...(compareWithKey ? [compareWithKey, 'formatted_compare_value'] : []),
    'status',
    'peer_median',
    'z_score',
    'wilson_95_low',
    'wilson_95_high',
    'numerator',
    'denominator',
    'registered_voters',
    'reporting_completeness',
    'has_known_errata',
  ];
  const rows = allRows.map((r) => [
    r.name,
    r.stateAbbr,
    r.countyFips ?? '',
    r.year,
    r.value,
    r.formattedValue,
    ...(compareWithKey ? [r.compareValue, r.formattedCompareValue ?? ''] : []),
    r.statusLabel,
    r.peerMedian,
    r.zScore !== null ? Number(r.zScore.toFixed(3)) : null,
    r.wilsonLow !== null ? Number(r.wilsonLow.toFixed(4)) : null,
    r.wilsonHigh !== null ? Number(r.wilsonHigh.toFixed(4)) : null,
    r.numerator,
    r.denominator,
    r.registeredVoters,
    r.reportingPct !== null ? Number(r.reportingPct.toFixed(4)) : null,
    r.hasErrata,
  ]);
  const filename = `data-and-democracy_${measureKey}_${level}_${year}.csv`;
  return { filename, csv: toCsv(headers, rows) };
}

/**
 * Exports the exact backing dataset for any finding (equipment audit table for DRE findings,
 * group comparison for ERIC findings, state scorecard for missing-data findings, or time series for place findings).
 */
export async function exportFindingCsv(id: string): Promise<{ filename: string; csv: string } | null> {
  const store = await getCoreStore();
  const finding = store.findingsById.get(id);
  if (!finding) return null;

  if (id.startsWith('pattern-paperless-dre-audit-')) {
    const headers = [
      'state_abbr',
      'state_name',
      'comparable_jurisdictions',
      'eavs_paperless_dre_count',
      'verifier_standalone_paperless_dre_count',
      'verifier_hybrid_paperless_dre_count',
      'agree_paperless_dre',
      'eavs_only_paperless_dre',
      'verifier_only_paperless_dre',
      'eavs_missing',
      'discrepancy_count',
      'overall_agreement_pct',
    ];
    const rows = buildDreAuditSummary(store).allRows
      .map((r) => [
        r.stateAbbr,
        r.stateName,
        r.comparableJurisdictions,
        r.eavsPaperless,
        r.verifiedStandalone,
        r.verifiedHybrid,
        r.agreePaperless,
        r.eavsOnly,
        r.verifierOnly,
        r.eavsMissing,
        r.discrepancyCount,
        r.agreementPct,
      ])
      .sort((a, b) => Number(b[10] ?? 0) - Number(a[10] ?? 0));
    return { filename: `data-and-democracy_${id}.csv`, csv: toCsv(headers, rows) };
  }

  if (finding.groupComparison) {
    const headers = [
      'year',
      'group_a_label',
      'group_a_median',
      'group_a_states_reporting',
      'group_b_label',
      'group_b_median',
      'group_b_states_reporting',
    ];
    const rows = finding.groupComparison.points.map((p) => [
      p.year,
      finding.groupComparison!.groupALabel,
      p.groupA,
      p.groupACount,
      finding.groupComparison!.groupBLabel,
      p.groupB,
      p.groupBCount,
    ]);
    return { filename: `data-and-democracy_${id}.csv`, csv: toCsv(headers, rows) };
  }

  if (id.startsWith('pattern-missing-reporting-')) {
    return exportExploreCsv({ measure: 'reporting_score', level: 'state', year: finding.year });
  }

  const headers = [
    'year',
    'place_name',
    'state_abbr',
    'county_fips',
    'measure_key',
    'value',
    'peer_median',
    'peer_p25',
    'peer_p75',
    'numerator',
    'denominator',
  ];
  const rows = finding.series.map((pt) => [
    pt.year,
    finding.placeName,
    finding.stateAbbr ?? '',
    finding.countyFips ?? '',
    finding.measureKey,
    pt.value,
    pt.peerMedian,
    pt.peerP25,
    pt.peerP75,
    pt.numerator ?? null,
    pt.denominator ?? null,
  ]);
  return { filename: `data-and-democracy_${id}.csv`, csv: toCsv(headers, rows) };
}

export async function getWaitTimesPayload() {
  const store = await getCoreStore();
  const nowIso = new Date().toISOString();
  const activeWindow = mockStore.getActiveWindow(nowIso);

  const feedCountByFips = new Map<string, number>();
  for (const f of FEED_REGISTRY.feeds) {
    const fips = normalizeFips(f.county_fips_2022);
    if (fips) feedCountByFips.set(fips, (feedCountByFips.get(fips) ?? 0) + 1);
  }

  let anyMrpKilled = false;
  const feeds = FEED_REGISTRY.feeds.map((f) => {
    const fips = normalizeFips(f.county_fips_2022);
    const mrp = store.waitMrpByFips.get(fips);
    const est = resolveWaitTimeEstimate(mrp);
    if (est.mrpKilled) anyMrpKilled = true;
    const meta = store.countiesByFips.get(fips);
    const countyName = meta?.name ?? f.jurisdiction_name;
    const isMultiFeedCounty = (feedCountByFips.get(fips) ?? 0) > 1;
    const endpointTag = f.adapter === 'tenex_mapbox_html' ? 'Tenex' : 'ArcGIS';
    const displayName = isMultiFeedCounty ? `${countyName} (${endpointTag})` : countyName;
    const health = mockStore.feedHealth.get(f.feed_id);
    const lastStatus = health?.last_error ? 'error' : health?.last_success_utc ? 'ok' : 'standby';
    return {
      feedId: f.feed_id,
      countyName,
      displayName,
      stateAbbr: f.state_abbr,
      stateName: store.statesByAbbr.get(f.state_abbr)?.name ?? f.state_abbr,
      countyFips: fips,
      adapter: f.adapter ?? 'arcgis_feature_layer',
      pollSchedule: f.poll_schedule ?? 'active_window',
      mrpWaitMeanMinutes: est.minutes,
      mrpOver30Prob: est.over30Prob,
      baselineSource: est.source,
      baselineSourceLabel: est.sourceLabel,
      sampleN: est.sampleN,
      lastStatus,
      lastSuccessUtc: health?.last_success_utc ?? null,
    };
  });

  // Resolve all counties respecting the county MRP quality kill gate:
  // prefer direct SPAE county surveys (n >= 10) for county rankings, and track state MRP coverage.
  const resolvedAll = Array.from(store.waitMrpByFips.entries()).map(([fips, r]) => {
    const est = resolveWaitTimeEstimate(r);
    if (est.mrpKilled) anyMrpKilled = true;
    const meta = store.countiesByFips.get(fips);
    const abbr = str(r.State_Abbr).toUpperCase();
    return {
      fips,
      countyName: meta?.name ?? fips,
      stateAbbr: abbr,
      stateName: store.statesByAbbr.get(abbr)?.name ?? abbr,
      waitMinutes: est.minutes,
      over30Prob: est.over30Prob,
      siteLoadSpikePct: est.siteLoadChangePct,
      source: est.source,
      sourceLabel: est.sourceLabel,
      sampleN: est.sampleN,
    };
  });

  const estimatedAll = resolvedAll.filter((c) => c.waitMinutes !== null);
  const directCountyList = estimatedAll
    .filter((c) => c.source === 'county_mrp' || c.source === 'spae_direct')
    .sort((a, b) => (b.waitMinutes ?? 0) - (a.waitMinutes ?? 0));
  const longestCounties = (
    directCountyList.length >= 6
      ? directCountyList
      : [...estimatedAll].sort((a, b) => (b.waitMinutes ?? 0) - (a.waitMinutes ?? 0))
  ).slice(0, 12);

  return {
    checkedUtc: nowIso,
    activeElection: activeWindow !== null,
    activeWindow,
    feedCount: feeds.length,
    feeds,
    mrpSummary: {
      year: store.waitYear,
      minResponses: MIN_WAIT_RESPONSES,
      countiesEstimated: estimatedAll.length,
      directSpaeCounties: directCountyList.length,
      countyMrpSuppressed: anyMrpKilled,
      medianMinutes: computeQuantiles(estimatedAll.map((c) => c.waitMinutes))?.median ?? null,
      longestCounties,
    },
  };
}

export async function getMethodPayload() {
  const store = await getCoreStore();
  const layers = new Map<string, number>();
  for (const ds of store.catalog.datasets) {
    layers.set(ds.layer, (layers.get(ds.layer) ?? 0) + 1);
  }
  return {
    catalogVersion: store.catalog.catalogVersion,
    activeReleaseId: store.catalog.activeReleaseId,
    releaseManifestUrl: store.catalog.releaseManifestUrl,
    datasetCount: store.catalog.datasets.length,
    layerCounts: [...CATALOG_LAYERS, 'unlabeled' as const].flatMap((layer) =>
      layers.has(layer) ? [{ layer, count: layers.get(layer)! }] : [],
    ),
    datasets: store.catalog.datasets.map((d) => ({
      alias: d.alias,
      name: d.name,
      layer: d.layer,
      description: d.description,
      rows: d.rows,
      sizeKb: Math.round(d.sizeBytes / 1024),
      columnCount: d.columns.length,
    })),
    errata: store.errataRows,
    ericTimeline: store.ericTimeline,
    measures: Object.values(MEASURE_SPECS),
    yearSpan: yearSpan(store.availableYears),
    latestYear: store.latestYear,
    equipmentYear: store.equipmentYear,
    waitYear: store.waitYear,
    rules: {
      ...FINDING_RULES,
      placeMinimums: {
        mailBallots: PLACE_LIMITS.mail_rejection_rate.minBase,
        registeredVoters: PLACE_LIMITS.purge_rate.minBase,
        votesCast: PLACE_LIMITS.provisional_rejection_per_1k.minBase,
        pollingPlaces: PLACE_LIMITS.voters_per_polling_place.minBase,
      },
      lowReportingPct: Math.round(LOW_REPORTING_THRESHOLD * 100),
      minWaitResponses: MIN_WAIT_RESPONSES,
      placesNow: store.findings.filter((f) => f.kind === 'place').length,
      patternsNow: store.findings.filter((f) => f.kind === 'pattern').length,
    },
  };
}

export async function getSearchIndex(): Promise<SearchIndex> {
  const store = await getCoreStore();
  const latestVcuByGeoId = new Map<string, VcuJurisdictionRow>();
  for (const v of store.vcuRows) {
    if (!is50StateOrDc(store, v.stateAbbr)) continue;
    const prev = latestVcuByGeoId.get(v.canonicalGeoId);
    if (!prev || v.year > prev.year) {
      latestVcuByGeoId.set(v.canonicalGeoId, v);
    }
  }
  const vcus = Array.from(latestVcuByGeoId.values()).map((v) => {
    const parentFips = v.countyFips ?? v.primaryCountyFips ?? null;
    const parentCounty = parentFips ? store.countiesByFips.get(parentFips)?.name ?? null : null;
    return {
      name: v.jurisdictionName,
      base: normalizeVcuSearchBaseName(v.jurisdictionName),
      stateAbbr: v.stateAbbr,
      geoId: v.canonicalGeoId,
      grain: v.vcuAdminGrain,
      parentCounty,
      isMultiCounty: v.isMultiCountyVcu,
      voters: v.registeredVoters,
    };
  });
  return {
    yearSpan: yearSpan(store.availableYears),
    states: Array.from(store.statesByAbbr.values())
      .filter((st) => !st.isTerritory)
      .map((st) => ({ name: st.name, abbr: st.abbr })),
    counties: Array.from(store.countiesByFips.values()).map((c) => ({ name: c.name, stateAbbr: c.stateAbbr, fips: c.fips })),
    vcus,
    findings: store.findings.map((f) => ({
      card: toCardSummary(f),
      text: `${f.title} ${f.subtitle} ${f.placeName} ${f.questionTitle}`,
    })),
    questions: buildQuestionOverviews(store),
    datasets: store.catalog.datasets.map((d) => ({
      alias: d.alias,
      name: d.name,
      layer: d.layer,
      rows: d.rows,
      description: d.description,
    })),
  };
}

export async function searchAll(rawQuery: string): Promise<SearchResponse> {
  return searchIndex(await getSearchIndex(), rawQuery);
}
