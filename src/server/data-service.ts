import { loadCsvFile } from '../csv-data.js';
import { FEED_REGISTRY } from '../poller.js';
import { mockStore } from '../mock-storage.js';
import {
  classifyVsPeers,
  cleanNumeric,
  computePeerBucket,
  computeQuantiles,
  erratumMatchesPlace,
  expandSearchQuery,
  formatCourtDetail,
  formatMeasureValue,
  formatPolicyName,
  formatPolicyRuleValue,
  formatRuralPercent,
  resolveWaitTimeEstimate,
  sortEventsNewestFirst,
  toCsv,
  toTitleCaseCounty,
  wilsonInterval,
} from './analytics.js';
import { CATALOG_LAYERS, getDdkCatalog, loadParquetTable, type DdkCatalogState } from './ddk-client.js';
import {
  buildDreAuditSummary,
  buildStateReportingSummary,
  buildSyntheticCountyRecord,
  boolVal,
  computeStateMetric,
  getCountyUniverseForMeasure,
  getMetricFromCounty,
  getNonTerritoryCountyCount,
  HIGH_REPORTING_THRESHOLD,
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
  type CoreStore,
  type CountyYearRecord,
  type MeasureSpec,
} from './core-store.js';
import { buildFindings, FINDING_RULES, PLACE_LIMITS } from './findings.js';
import { capitalize, fractionWords, joinWords, perHundred, perHundredShort, yearSpan } from './narrative.js';
import { buildQuestionDetail, buildQuestionOverviews } from './question-pages.js';
import { buildDataLibrary, buildTableDetail } from './data-library.js';
import { allDistricts, buildDistrictDetail, districtsInState } from './districts.js';
import { buildElectionResults } from './election-results.js';
import { buildTopicCards, buildTopicDetail, plainLanguage, reportingBars } from './topic-pages.js';
import { questionPath, topicOfQuestion } from './topics.js';
import { buildStateTileMap, toCardSummary } from './views.js';
import type {
  CountyDetailResponse,
  DataLibraryResponse,
  DistrictDetailResponse,
  DistrictSummary,
  ElectionResultsResponse,
  CountyGridTile,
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

/**
 * The law table opens with the rules each state already had in 2016. Those rows are a starting
 * point, not changes, so counting them would nearly double the number of rule changes.
 */
export function isRuleChange(e: Record<string, unknown>): boolean {
  return !str(e.event_id).includes('-baseline') && str(e.effective_precision) !== 'on_or_before';
}

export async function getCoreStore(): Promise<CoreStore> {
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
      mart1,
      mart2,
      mart3,
      mart4,
      mart5,
      mart7,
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
      loadParquetTable('dim-state', ['State_Abbr', 'state_fips', 'state_full', 'is_territory']),
      loadParquetTable('dim-county-2022', ['county_fips_2022', 'state_fips', 'State_Abbr', 'county_name']),
      loadParquetTable('mart-1-turnout-residual-votes', [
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
      ]),
      loadParquetTable('mart-2-mail-rejection-lost-votes', [
        'Year',
        'State_Abbr',
        'county_fips_2022',
        'is_partial_county_reporting',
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
      ]),
      loadParquetTable('mart-3-list-maintenance-policy', [
        'Year',
        'State_Abbr',
        'county_fips_2022',
        'is_partial_county_reporting',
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
      ]),
      loadParquetTable('mart-4-polling-access-voter-exp', [
        'Year',
        'State_Abbr',
        'county_fips_2022',
        'eavs_turnout_tot',
        'eavs_turnout_ed',
        'eavs_dropbox_tot',
        'eavs_dropboxes_per_100k_registered',
        'eavs_dropbox_mail_return_share',
        'eavs_voters_per_pollworker',
        'spae_county_wait_mean_minutes',
        'mrp_wait_minutes_mean',
        'site_load_spike_pct',
      ]),
      loadParquetTable('mart-5-tech-audits-certification', [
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
      ]),
      loadParquetTable('mart-7-equity-disability-tribal-litigation', [
        'Year',
        'State_Abbr',
        'county_fips_2022',
        'eavs_turnout_tot',
        'eavs_regist_tot',
        'eavs_prov_rej',
        'pdb_pct_rural_pop_cen_2020',
        'svi_rpl_themes',
        'acs_b18101_adult_disability_rate',
        'vra_case_count',
        'acs_adult_18plus_lep_share',
        'acs_no_internet_share',
        'has_aiannh_overlap',
        'cps_raked_disability_turnout_rate',
        'cps_raked_nondisability_turnout_rate',
      ]),
      loadParquetTable('transparency-scorecard-state', [
        'State_Abbr',
        'Year',
        'jurisdictions',
        'reported',
        'applicable_cells',
        'reported_of_applicable_share',
        'not_available_of_applicable_share',
        'blank_and_anomaly_of_applicable_share',
        'completeness_tier',
      ]),
      loadParquetTable('transparency-scorecard-jurisdiction', [
        'Year',
        'State_Abbr',
        'county_fips',
        'reported',
        'applicable_cells',
        'reported_of_applicable_share',
        'completeness_tier',
      ]),
      loadParquetTable('law-in-force-events', [
        'event_id',
        'State_Abbr',
        'policy',
        'value',
        'effective_date',
        'effective_precision',
        'is_judicial_override',
        'citation_normalized',
        'citation_raw',
        'direction',
        'notes',
        'source_name',
      ]),
      loadParquetTable('law-in-force-master-panel', [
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
      ]),
      loadParquetTable('purcell-litigation-cases', [
        'case_uid',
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
      ]),
      loadParquetTable(`verified-voting-${equipmentYear}`, [
        'State_Abbr',
        'verifier_ed_marking_method',
        'verifier_primary_manufacturer',
        'verifier_has_paperless_dre',
        'verifier_all_mail_ballot',
      ]),
      loadParquetTable(`verified-voting-dre-audit-${equipmentYear}-state`, [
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
      ]),
      loadParquetTable('polling-wait-times-mrp-county', [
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
      ]),
      loadParquetTable('mart-6-governance-finance-shocks', [
        'Year',
        'State_Abbr',
        'county_fips_2022',
        'is_headline_comparable',
        'cycle4_total_spend_per_active_voter',
        'fema_disaster_count',
      ]),
      loadParquetTable('county-polling-shock-features', [
        'county_fips_2022',
        ...POLLING_PLACE_YEARS.map((y) => `eavs_pollplace_ed_${y}`),
        'vote_center_indicator',
      ]),
      loadParquetTable('vra-sec203', ['LEVEL', 'ST', 'CNTY', 'NAMELSAD', 'LANGUAGE', 'determination_year']),
    ]);

    const statesByAbbr = new Map<string, { abbr: string; name: string; fips: string; isTerritory: boolean }>();
    for (const s of dimStates) {
      const abbr = str(s.State_Abbr).toUpperCase();
      if (!abbr) continue;
      statesByAbbr.set(abbr, {
        abbr,
        name: str(s.state_full) || abbr,
        fips: str(s.state_fips).padStart(2, '0'),
        isTerritory: Boolean(s.is_territory),
      });
    }

    const countiesByFips = new Map<string, { fips: string; stateAbbr: string; name: string }>();
    for (const c of dimCounties) {
      const fips = normalizeFips(c.county_fips_2022);
      const stateAbbr = str(c.State_Abbr).toUpperCase();
      if (!fips || !stateAbbr) continue;
      countiesByFips.set(fips, {
        fips,
        stateAbbr,
        name: toTitleCaseCounty(str(c.county_name)) || fips,
      });
    }

    const waitMrpByFips = new Map<string, Record<string, any>>();
    const waitYear = Math.max(...waitMrp.map((w) => cleanNumeric(w.Year) ?? 0));
    for (const w of waitMrp) {
      if (cleanNumeric(w.Year) !== waitYear) continue;
      const fips = normalizeFips(w.county_fips_2022);
      if (fips) waitMrpByFips.set(fips, w);
    }

    // Aggregate jurisdiction scorecard to county-year weighted by applicable cells
    const jurisScoreAgg = new Map<
      string,
      { reportedSum: number; applicableSum: number; shareSum: number; count: number; tier: string }
    >();
    for (const r of scoreJuris) {
      const yr = cleanNumeric(r.Year);
      const fips = normalizeFips(r.county_fips);
      const val = cleanNumeric(r.reported_of_applicable_share, { maxRate: 1 });
      const repCells = cleanNumeric(r.reported);
      const appCells = cleanNumeric(r.applicable_cells);
      if (!yr || !fips || val === null) continue;
      const key = `${yr}:${fips}`;
      const cur = jurisScoreAgg.get(key) ?? {
        reportedSum: 0,
        applicableSum: 0,
        shareSum: 0,
        count: 0,
        tier: str(r.completeness_tier),
      };
      if (repCells !== null && appCells !== null && appCells > 0) {
        cur.reportedSum += repCells;
        cur.applicableSum += appCells;
      }
      cur.shareSum += val;
      cur.count += 1;
      jurisScoreAgg.set(key, cur);
    }

    const countyYearMap = new Map<string, CountyYearRecord>();
    const ensureCountyYear = (year: number, stateAbbr: string, fips: string): CountyYearRecord => {
      const key = `${year}:${fips}`;
      let rec = countyYearMap.get(key);
      if (!rec) {
        const meta = countiesByFips.get(fips);
        const sc = jurisScoreAgg.get(key);
        const mrp = year === waitYear ? waitMrpByFips.get(fips) : undefined;
        const waitEst = mrp ? resolveWaitTimeEstimate(mrp) : null;
        const reportingPct = sc
          ? sc.applicableSum > 0
            ? Math.min(1, sc.reportedSum / sc.applicableSum)
            : sc.shareSum / sc.count
          : null;
        rec = {
          year,
          stateAbbr: stateAbbr || meta?.stateAbbr || '',
          fips,
          countyName: meta?.name ?? `County ${fips}`,
          isPartial: false,
          mailTrans: null,
          mailRet: null,
          mailRej: null,
          mailRejLate: null,
          mailRejNoSig: null,
          mailRejMismatch: null,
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
      const rawUsps = cleanNumeric(r.usps_spm_on_time_pct);
      rec.uspsOnTimePct = rawUsps !== null ? (rawUsps > 1 ? rawUsps / 100 : rawUsps) : null;
      rec.uspsAvgDays = cleanNumeric(r.usps_spm_avg_days_to_deliver);
      rec.postalRiskTier = str(r.postal_delay_risk_tier) || null;
      rec.lifMailCure = boolVal(r.lif_mail_cure_flag);
      rec.lifAllMail = boolVal(r.lif_all_mail_voting_flag);
    }

    for (const r of mart3) {
      const yr = cleanNumeric(r.Year);
      const fips = normalizeFips(r.county_fips_2022);
      const abbr = str(r.State_Abbr).toUpperCase();
      if (!yr || !fips || !abbr) continue;
      const rec = ensureCountyYear(yr, abbr, fips);
      rec.isPartial = rec.isPartial || Boolean(r.is_partial_county_reporting);
      rec.registTot = cleanNumeric(r.eavs_regist_tot);
      rec.registActv = cleanNumeric(r.eavs_regist_actv);
      rec.removTot = cleanNumeric(r.eavs_remov_tot);
      rec.removMoved = cleanNumeric(r.eavs_remov_moved);
      rec.removDeath = cleanNumeric(r.eavs_remov_death);
      rec.removA12e = cleanNumeric(r.eavs_remov_novote_a12e);
      rec.confNotcTot = cleanNumeric(r.eavs_confnotc_tot);
      rec.purgeRate = cleanNumeric(r.eavs_purge_rate_tot, { maxRate: 1 });
      rec.a12eRate = cleanNumeric(r.eavs_a12e_nonvoting_removal_rate, { maxRate: 1 });
      rec.ericMember = boolVal(r.eric_member_election_day);
      rec.expectedChurnRate = cleanNumeric(r.expected_natural_churn_rate, { maxRate: 1 });
      rec.purgeChurnRatio = cleanNumeric(r.purge_vs_expected_churn_ratio);
      rec.excessPurgeFlag = Boolean(r.excess_purge_anomaly_flag);
    }

    for (const r of mart4) {
      const yr = cleanNumeric(r.Year);
      const fips = normalizeFips(r.county_fips_2022);
      const abbr = str(r.State_Abbr).toUpperCase();
      if (!yr || !fips || !abbr) continue;
      const rec = ensureCountyYear(yr, abbr, fips);
      rec.turnoutTot = cleanNumeric(r.eavs_turnout_tot) ?? rec.turnoutTot;
      rec.dropboxShare = cleanNumeric(r.eavs_dropbox_mail_return_share, { maxRate: 1 });
      // Zero means the county recorded no Election Day voters (all-mail places), not that workers stood idle.
      rec.votersPerPollworker = cleanNumeric(r.eavs_voters_per_pollworker) || null;
      rec.siteLoadSpikePct = cleanNumeric(r.site_load_spike_pct, { allowNegative: true }) ?? rec.siteLoadSpikePct;
      rec.electionDayVoters = cleanNumeric(r.eavs_turnout_ed);
      rec.dropboxes = cleanNumeric(r.eavs_dropbox_tot);
      rec.dropboxesPer100k = cleanNumeric(r.eavs_dropboxes_per_100k_registered);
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
        if (!rec) continue;
        // Zero polling places means an all-mail county, not a county nobody could vote in.
        rec.pollingPlaces = cleanNumeric(r[`eavs_pollplace_ed_${y}`]) || null;
        rec.voteCenters = boolVal(r.vote_center_indicator);
      }
    }

    for (const r of mart6) {
      const rec = countyYearMap.get(`${cleanNumeric(r.Year)}:${normalizeFips(r.county_fips_2022)}`);
      if (!rec) continue;
      // Other budgets mix elections with a clerk's other work, so they can't be compared.
      if (boolVal(r.is_headline_comparable)) {
        rec.spendingPerVoter = cleanNumeric(r.cycle4_total_spend_per_active_voter);
      }
      rec.disasterCount = cleanNumeric(r.fema_disaster_count);
    }

    const disabilityByStateYear: CoreStore['disabilityByStateYear'] = new Map();
    for (const r of mart7) {
      const yr = cleanNumeric(r.Year);
      const fips = normalizeFips(r.county_fips_2022);
      const abbr = str(r.State_Abbr).toUpperCase();
      if (!yr || !fips || !abbr) continue;
      const rec = ensureCountyYear(yr, abbr, fips);
      rec.turnoutTot = rec.turnoutTot ?? cleanNumeric(r.eavs_turnout_tot);
      rec.registTot = rec.registTot ?? cleanNumeric(r.eavs_regist_tot);
      rec.provRej = cleanNumeric(r.eavs_prov_rej);
      if (rec.provRej !== null && rec.turnoutTot !== null && rec.turnoutTot > 0) {
        rec.provRejPer1k = (rec.provRej / rec.turnoutTot) * 1000;
      }
      rec.ruralPct = cleanNumeric(r.pdb_pct_rural_pop_cen_2020);
      rec.sviThemes = cleanNumeric(r.svi_rpl_themes, { maxRate: 1 });
      rec.disabilityRate = cleanNumeric(r.acs_b18101_adult_disability_rate, { maxRate: 1 });
      rec.vraCaseCount = cleanNumeric(r.vra_case_count);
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

    const countiesByYear = new Map<number, CountyYearRecord[]>();
    const countyHistoryByFips = new Map<string, CountyYearRecord[]>();
    for (const rec of countyYearMap.values()) {
      const yrList = countiesByYear.get(rec.year) ?? [];
      yrList.push(rec);
      countiesByYear.set(rec.year, yrList);

      const hList = countyHistoryByFips.get(rec.fips) ?? [];
      hList.push(rec);
      countyHistoryByFips.set(rec.fips, hList);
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
      if (yr && abbr) lawPanelByStateYear.set(`${yr}:${abbr}`, r);
    }

    const errataRows = loadCsvFile('upstream_errata.csv');
    const errataByState = new Map<string, Array<Record<string, string>>>();
    for (const e of errataRows) {
      const abbr = (e.state_abbr ?? '').trim().toUpperCase();
      if (!abbr) continue;
      const list = errataByState.get(abbr) ?? [];
      list.push(e);
      errataByState.set(abbr, list);
    }
    const ericTimeline = loadCsvFile('eric_membership_timeline.csv');

    const availableYears = Array.from(countiesByYear.keys()).sort((a, b) => b - a);
    const latestYear = availableYears[0];
    if (latestYear === undefined) throw new Error('No election years found in the county tables');

    const store: CoreStore = {
      loadedAt: Date.now(),
      catalog,
      statesByAbbr,
      countiesByFips,
      countyYearMap,
      countiesByYear,
      countyHistoryByFips,
      mart1ByStateYear,
      mart5ByStateYear,
      scoreStateByStateYear,
      disabilityByStateYear,
      languageHelp,
      lawPanelByStateYear,
      lawEvents: sortEventsNewestFirst(lawEvents.filter(isRuleChange), (e) => str(e.effective_date)),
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
      const eavsCountyCount = (store.countiesByYear.get(year) ?? []).filter((c) => c.stateAbbr === st.abbr).length;
      const dimBoroughCount =
        eavsCountyCount > 0
          ? eavsCountyCount
          : Array.from(store.countiesByFips.values()).filter((c) => c.stateAbbr === st.abbr).length;
      return {
        stateAbbr: st.abbr,
        stateName: st.name,
        registeredVoters: cleanNumeric(m1?.eavs_regist_tot),
        turnoutTotal: cleanNumeric(m1?.eavs_turnout_tot),
        turnoutRate: turnout.value,
        mailRejectionRate: mailRej.value,
        purgeRate: purge.value,
        reportingPct: cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 }),
        countyCount: dimBoroughCount,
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

/** Counties in the same year, in any state, with about as many voters and about as rural or urban. */
function similarCounties(store: CoreStore, rec: CountyYearRecord): CountyYearRecord[] {
  const key = computePeerBucket(rec.registTot, rec.ruralPct).bucketKey;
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
    const key = computePeerBucket(c.registTot, c.ruralPct).bucketKey;
    groups.set(key, [...(groups.get(key) ?? []), c]);
  }
  byYear.set(year, groups);
  return groups;
}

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

/** One rule for "higher than most", so the state grid and the county page never disagree. */
function compareWithSimilar(store: CoreStore, rec: CountyYearRecord, measureKey: string): PeerComparison {
  const unit = MEASURE_SPECS[measureKey]!.unit;
  return classifyVsPeers(
    getMetricFromCounty(rec, measureKey).value,
    similarCounties(store, rec).map((p) => getMetricFromCounty(p, measureKey).value),
    { zThreshold: 1.4, minAbsoluteDiff: minGapFor(unit) },
  );
}

/** Says one measure in a sentence and compares it with the typical place. */
function describeMeasure(spec: MeasureSpec, value: number, cmp: PeerComparison, level: 'state' | 'county'): string {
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
        : ` The typical similar county: ${say(cmp.peerMedian, true)}.`;
  return `${say(value)}.${typical}`;
}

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
      zThreshold: 1.4,
      minAbsoluteDiff: minGapFor(ms.unit),
    });
    const wilson = ms.unit === 'percent' ? wilsonInterval(stVal.numerator, stVal.denominator) : null;
    const plainSentence =
      stVal.value === null
        ? `Not reported for ${year}.`
        : describeMeasure(ms, stVal.value, cmp, 'state');

    return {
      key: mk,
      topicSlug: ms.topicSlug,
      label: ms.label,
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
      c.isPartial ||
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
  for (const e of store.lawEvents.filter((x) => str(x.State_Abbr).toUpperCase() === abbr).slice(0, 12)) {
    const pKey = str(e.policy);
    changeLog.push({
      date: str(e.effective_date) || 'Recorded',
      category: 'law',
      title: `${formatPolicyName(pKey)}: ${formatPolicyRuleValue(e.value, undefined, pKey)}`,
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
  for (const pc of store.purcellCases.filter((x) => str(x.State_Abbr).toUpperCase() === abbr).slice(0, 6)) {
    changeLog.push({
      date: str(pc.date_filed) || `${pc.Year ?? ''}`,
      category: 'court',
      title: str(pc.case_name),
      detail: formatCourtDetail(pc.court_name, pc.status),
    });
  }
  changeLog.sort((a, b) => b.date.localeCompare(a.date));

  const reportingPct = cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 });
  const answered =
    reportingPct !== null
      ? `${st.name} answered ${Math.round(reportingPct * 100)} in every 100 federal survey questions that apply to it.`
      : '';
  const mailM = measures.find((m) => m.key === 'mail_rejection_rate');
  const summarySentence = isStatewideEavs
    ? `${st.name} reports to the federal survey for the whole state, not for each of its ${stateCounties.length} boroughs and other areas. ${answered}${year === store.waitYear ? ' Wait times are the one measure we have for each area.' : ''}`.trim()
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
    kpis: {
      registeredVoters: cleanNumeric(m1?.eavs_regist_tot),
      turnoutTotal: cleanNumeric(m1?.eavs_turnout_tot),
      turnoutRateCvap: cleanNumeric(m1?.uf_vep_turnout_rate ?? m1?.eavs_turnout_rate_cvap, { maxRate: 1 }),
      countyCount: stateCounties.length,
      reportingPct,
      reportingTier: str(sc?.completeness_tier) || 'unscored',
    },
    districts: await districtsInState(store, abbr),
    measures,
    findings: store.findings
      .filter((f) => f.stateAbbr === abbr)
      .map(toCardSummary),
    countyGrid,
    furthestCounties,
    rules,
    changeLog: changeLog.slice(0, 14),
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
  const bucket = computePeerBucket(rec.registTot, rec.ruralPct);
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
          ? `${st?.name ?? rec.stateAbbr} reports this for the whole state, not for each area.`
          : `Not reported for ${rec.year}.`
        : mk === 'wait_minutes' && waitEst
          ? `${describeMeasure(ms, mv.value, cmp, 'county')} ${waitEst.sourceLabel}.`
          : describeMeasure(ms, mv.value, cmp, 'county');

    return {
      key: mk,
      topicSlug: ms.topicSlug,
      label: ms.label,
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
    }));

  const stateDetail = await getStateDetail(rec.stateAbbr, rec.year);
  const matchingFeed = FEED_REGISTRY.feeds.find((f) => normalizeFips(f.county_fips_2022) === fips);

  // Scope county errata via erratumMatchesPlace so other counties' anomalies never leak here
  const countyErrata = (store.errataByState.get(rec.stateAbbr) ?? [])
    .filter((e) => erratumMatchesPlace(e, { stateAbbr: rec.stateAbbr, fips, year: rec.year }))
    .map((e) => ({
      year: e.years || 'All',
      item: e.affected_columns || e.erratum_id || 'Survey item',
      issue: e.evidence_summary || e.pipeline_handling || 'A known problem in the federal survey data',
      source: e.source_reference || 'Our list of known reporting errors',
    }));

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
    registeredVoters: rec.registTot,
    turnoutTotal: rec.turnoutTot,
    ruralPct: rec.ruralPct,
    formattedRuralPct: formatRuralPercent(rec.ruralPct),
    statewideEavsOnly,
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
    errata: countyErrata,
  };
}

export interface ExploreQueryParams {
  measure?: string;
  compareWith?: string;
  level?: 'county' | 'state';
  year?: number;
  state?: string;
  hideErrata?: boolean;
  minCoverage80?: boolean;
  sortBy?: string;
  sortDir?: 'asc' | 'desc';
  page?: number;
  pageSize?: number;
}

function queryExploreRows(store: CoreStore, params: ExploreQueryParams) {
  const measureKey = params.measure && MEASURE_SPECS[params.measure] ? params.measure : 'mail_rejection_rate';
  const spec = MEASURE_SPECS[measureKey]!;
  const level: 'county' | 'state' =
    spec.levelSupport === 'state' ? 'state' : params.level === 'state' ? 'state' : 'county';
  const compareWithKey =
    params.compareWith && MEASURE_SPECS[params.compareWith] && params.compareWith !== measureKey
      ? params.compareWith
      : null;
  const compareSpec = compareWithKey ? MEASURE_SPECS[compareWithKey]! : null;
  const availableYears = getAvailableYearsForMeasure(store, measureKey);
  const year = params.year && availableYears.includes(params.year) ? params.year : availableYears[0] ?? store.latestYear;
  const stateFilter = params.state ? params.state.trim().toUpperCase() : '';
  const hideErrata = Boolean(params.hideErrata);
  const minCoverage80 = Boolean(params.minCoverage80);

  let rows: ExploreRow[] = [];

  if (level === 'state') {
    const states = Array.from(store.statesByAbbr.values()).filter((s) => !s.isTerritory);
    const allVals = states.map((s) => computeStateMetric(store, s.abbr, year, measureKey).value);
    for (const st of states) {
      if (stateFilter && st.abbr !== stateFilter) continue;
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

      const cmp = classifyVsPeers(mv.value, allVals, {
        zThreshold: 1.4,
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
        registeredVoters: cleanNumeric(m1?.eavs_regist_tot),
        reportingPct: repPct,
        status: cmp.status,
        statusLabel: cmp.label,
        hasErrata,
      });
    }
  } else {
    const counties = getCountyUniverseForMeasure(store, year, measureKey);
    const filtered = stateFilter ? counties.filter((c) => c.stateAbbr === stateFilter) : counties;
    const allVals = filtered.map((c) => getMetricFromCounty(c, measureKey).value);
    const q = computeQuantiles(allVals);
    const scale = q && q.iqr > 1e-9 ? q.iqr / 1.349 : q?.sd ?? 0;

    for (const c of filtered) {
      const hasErrata =
        c.isPartial ||
        (store.errataByState.get(c.stateAbbr) ?? []).some((e) =>
          erratumMatchesPlace(e, { stateAbbr: c.stateAbbr, fips: c.fips, year, measureKey }),
        );
      if (hideErrata && hasErrata) continue;
      if (minCoverage80 && (c.reportingPct === null || c.reportingPct < LOW_REPORTING_THRESHOLD)) continue;

      const mv = getMetricFromCounty(c, measureKey);
      const cv = compareWithKey ? getMetricFromCounty(c, compareWithKey) : null;
      let status: PeerStatus = 'not_reported';
      let statusLabel = 'Not reported';
      let zScore: number | null = null;
      if (mv.value !== null && q) {
        zScore = scale > 1e-9 ? (mv.value - q.median) / scale : 0;
        const minDiff = minGapFor(spec.unit);
        if ((zScore >= 1.5 || mv.value > q.p90) && mv.value - q.median >= minDiff) {
          status = 'higher';
          statusLabel = 'Higher than most';
        } else if ((zScore <= -1.5 || mv.value < q.p10) && q.median - mv.value >= minDiff) {
          status = 'lower';
          statusLabel = 'Lower than most';
        } else {
          status = 'typical';
          statusLabel = 'Typical';
        }
      }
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
        peerMedian: q?.median ?? null,
        zScore,
        wilsonLow: wilson?.low ?? null,
        wilsonHigh: wilson?.high ?? null,
        numerator: mv.numerator,
        denominator: mv.denominator,
        registeredVoters: c.registTot,
        reportingPct: c.reportingPct,
        status,
        statusLabel,
        hasErrata,
      });
    }
  }

  const sortBy = params.sortBy || 'value';
  const sortDir: 'asc' | 'desc' = params.sortDir === 'asc' ? 'asc' : 'desc';
  const dirMul = sortDir === 'asc' ? 1 : -1;

  rows.sort((a, b) => {
    if (sortBy === 'name') return a.name.localeCompare(b.name) * dirMul;
    const av =
      sortBy === 'reportingPct'
        ? a.reportingPct
        : sortBy === 'registeredVoters'
          ? a.registeredVoters
          : sortBy === 'compareValue'
            ? a.compareValue
            : sortBy === 'zScore'
              ? a.zScore
              : a.value;
    const bv =
      sortBy === 'reportingPct'
        ? b.reportingPct
        : sortBy === 'registeredVoters'
          ? b.registeredVoters
          : sortBy === 'compareValue'
            ? b.compareValue
            : sortBy === 'zScore'
              ? b.zScore
              : b.value;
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
    countyFips: r.countyFips,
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

export async function searchAll(rawQuery: string): Promise<SearchResponse> {
  const store = await getCoreStore();
  const query = rawQuery.trim();
  const { tokens, jargon } = expandSearchQuery(query);
  const qLower = query.toLowerCase();

  if (!query) {
    return {
      query: '',
      jargonNote: null,
      bestMatch: null,
      groups: {
        places: Array.from(store.statesByAbbr.values())
          .filter((s) => !s.isTerritory)
          .slice(0, 8)
          .map((s) => ({
            title: s.name,
            subtitle: `State overview · ${s.abbr}`,
            to: `/places/${s.abbr.toLowerCase()}`,
            badge: 'State',
          })),
        findings: store.findings.slice(0, 4).map(toCardSummary),
        questions: buildQuestionOverviews(store),
        measures: Object.values(MEASURE_SPECS).slice(0, 6).map((m) => ({
          key: m.key,
          title: m.label,
          subtitle: m.description,
          to: `/explore?measure=${m.key}`,
          officialCode: m.eavsItems,
        })),
        datasets: [],
      },
      totalCount: 0,
    };
  }

  const matchesText = (haystack: string): boolean => {
    const h = haystack.toLowerCase();
    if (h.includes(qLower)) return true;
    return tokens.length > 0 && tokens.every((t) => h.includes(t));
  };

  // Places: states first, then counties
  const stateMatches = Array.from(store.statesByAbbr.values())
    .filter((s) => !s.isTerritory && (s.abbr.toLowerCase() === qLower || matchesText(`${s.name} ${s.abbr}`)))
    .map((s) => ({
      title: s.name,
      subtitle: `State overview · ${s.abbr}`,
      to: `/places/${s.abbr.toLowerCase()}`,
      badge: 'State',
      exact: s.abbr.toLowerCase() === qLower || s.name.toLowerCase() === qLower,
    }));

  const countyMatches = Array.from(store.countiesByFips.values())
    .filter((c) => matchesText(`${c.name} ${c.stateAbbr} ${c.fips}`))
    .slice(0, 14)
    .map((c) => ({
      title: `${c.name}, ${c.stateAbbr}`,
      subtitle: `County profile · FIPS ${c.fips}`,
      to: `/places/${c.stateAbbr.toLowerCase()}/${c.fips}`,
      badge: 'County',
      exact: c.name.toLowerCase() === qLower,
    }));

  const places = [...stateMatches, ...countyMatches].slice(0, 16).map(({ exact: _e, ...rest }) => rest);

  const findings = store.findings
    .filter(
      (f) =>
        matchesText(`${f.title} ${f.subtitle} ${f.placeName} ${f.questionTitle}`) ||
        (jargon && f.questionSlug === jargon.questionSlug),
    )
    .map(toCardSummary);

  const questions = buildQuestionOverviews(store).filter(
    (q) => matchesText(`${q.title} ${q.shortDesc} ${q.sourceLabel}`) || (jargon && q.slug === jargon.questionSlug),
  );

  const measures = Object.values(MEASURE_SPECS)
    .filter(
      (m) =>
        matchesText(`${m.label} ${m.description} ${m.eavsItems} ${m.formula}`) ||
        (jargon && m.topicSlug === topicOfQuestion(jargon.questionSlug).slug),
    )
    .map((m) => ({
      key: m.key,
      title: m.label,
      subtitle: m.description,
      to: `/explore?measure=${m.key}`,
      officialCode: m.eavsItems,
    }));

  const datasets = store.catalog.datasets
    .filter((d) => matchesText(`${d.alias} ${d.name} ${d.description}`))
    .slice(0, 10)
    .map((d) => ({
      alias: d.alias,
      title: d.name,
      layer: d.layer,
      rows: d.rows,
      description: d.description.slice(0, 180),
    }));

  // Choose Best Match: exact state -> exact county -> election jargon/acronym -> partial county -> finding -> place -> measure
  const jargonQuestion = jargon ? questions.find((q) => q.slug === jargon.questionSlug) : undefined;
  let bestMatch: SearchResponse['bestMatch'] = null;
  if (stateMatches[0]?.exact) {
    bestMatch = {
      kind: 'State overview',
      title: stateMatches[0].title,
      subtitle: `See ${yearSpan(store.availableYears)} election records, county comparisons, and rules for ${stateMatches[0].title}.`,
      to: stateMatches[0].to,
      badge: 'State',
    };
  } else if (countyMatches[0]?.exact) {
    bestMatch = {
      kind: 'County profile',
      title: countyMatches[0].title,
      subtitle: `Compare ${countyMatches[0].title} against similar counties across mail ballots, removals, and wait times.`,
      to: countyMatches[0].to,
      badge: 'County',
    };
  } else if (jargonQuestion) {
    bestMatch = {
      kind: 'Big question',
      title: jargonQuestion.title,
      subtitle: jargonQuestion.shortDesc,
      to: questionPath(jargonQuestion.slug),
      badge: 'Question',
    };
  } else if (countyMatches[0]) {
    bestMatch = {
      kind: 'County profile',
      title: countyMatches[0].title,
      subtitle: `Compare ${countyMatches[0].title} against similar counties across mail ballots, removals, and wait times.`,
      to: countyMatches[0].to,
      badge: 'County',
    };
  } else if (findings[0]) {
    bestMatch = {
      kind: findings[0].kindLabel,
      title: findings[0].title,
      subtitle: findings[0].plainSentence,
      to: `/findings/${findings[0].id}`,
      badge: `${findings[0].checksAgree} of ${findings[0].checksTotal} checks agree`,
    };
  } else if (places[0]) {
    bestMatch = {
      kind: places[0].badge,
      title: places[0].title,
      subtitle: places[0].subtitle,
      to: places[0].to,
      badge: places[0].badge,
    };
  } else if (measures[0]) {
    bestMatch = {
      kind: 'Measure',
      title: measures[0].title,
      subtitle: measures[0].subtitle,
      to: measures[0].to,
      badge: measures[0].officialCode,
    };
  }

  return {
    query,
    jargonNote: jargon?.note ?? null,
    bestMatch,
    groups: { places, findings, questions, measures, datasets },
    totalCount: places.length + findings.length + questions.length + measures.length + datasets.length,
  };
}
