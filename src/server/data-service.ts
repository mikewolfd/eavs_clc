import { loadCsvFile } from '../csv-data.js';
import { FEED_REGISTRY } from '../poller.js';
import { mockStore } from '../mock-storage.js';
import {
  COUNTY_AND_BOARD_EAVS_STATES,
  KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS,
  MUNICIPALITY_AND_COUNTY_ADMIN_STATES,
  MUNICIPALITY_EAVS_STATES,
  STATEWIDE_EAVS_STATES,
  VT_SHIFT_YEARS,
  WI_MULTI_COUNTY_PRIMARY_COUNTY,
  classifyStateTrajectory,
  classifyVsPeers,
  cleanNumeric,
  computePeerBucket,
  computeQuantiles,
  describeTwoGroupShift,
  erratumMatchesPlace,
  expandSearchQuery,
  formatCompactNumber,
  formatCourtDetail,
  formatMeasureValue,
  formatPer100,
  formatPolicyName,
  formatPolicyRuleValue,
  formatRuralPercent,
  formatVcuDisplayName,
  formatWilsonCI,
  hasBallotCuring,
  hasSameDayRegistration,
  isMaterialPartialCounty,
  normalizeVcuSearchBaseName,
  resolveWaitTimeEstimate,
  sortEventsNewestFirst,
  sumPairedRatio,
  toCsv,
  toTitleCaseCounty,
  wilsonInterval,
} from './analytics.js';
import {
  getDdkCatalog,
  loadOptionalParquetTable,
  loadParquetTable,
  type DdkCatalogState,
} from './ddk-client.js';
import type {
  AllStatesSummaryResponse,
  CheckItem,
  CountyDetailResponse,
  CountyGridTile,
  ExploreQueryParams,
  ExploreResponse,
  ExploreRow,
  FindingCardSummary,
  FindingDetail,
  HomeSummaryResponse,
  PeerStatus,
  QuestionDetailResponse,
  QuestionOverview,
  SearchResponse,
  StateDetailResponse,
  StateMeasureCompare,
  StateMultipleItem,
  StateReportingBar,
  StateTileDatum,
  TimeSeriesPoint,
  VcuJurisdictionRow,
  VcuListResponse,
} from './types.js';
export type { ExploreQueryParams };

export interface MeasureSpec {
  key: string;
  label: string;
  shortLabel: string;
  unit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score';
  questionSlug: string;
  description: string;
  formula: string;
  eavsItems: string;
  source: string;
  nounPlural: string;
  levelSupport: 'both' | 'state';
}

export const MEASURE_SPECS: Record<string, MeasureSpec> = {
  mail_rejection_rate: {
    key: 'mail_rejection_rate',
    label: 'Mail ballots rejected',
    shortLabel: 'Mail rejection',
    unit: 'percent',
    questionSlug: 'mail',
    description: 'Share of returned mail ballots that election offices did not count.',
    formula: 'Rejected mail ballots ÷ Returned mail ballots (C4a ÷ C1b)',
    eavsItems: 'C1b, C4a, C4b–C4q',
    source: 'EAC EAVS (Mart 2)',
    nounPlural: 'returned mail ballots',
    levelSupport: 'both',
  },
  mail_return_rate: {
    key: 'mail_return_rate',
    label: 'Mail ballots returned',
    shortLabel: 'Mail return',
    unit: 'percent',
    questionSlug: 'mail',
    description: 'Share of transmitted mail ballots that voters returned before the deadline.',
    formula: 'Returned mail ballots ÷ Transmitted mail ballots (C1b ÷ C1a)',
    eavsItems: 'C1a, C1b',
    source: 'EAC EAVS (Mart 2)',
    nounPlural: 'sent mail ballots',
    levelSupport: 'both',
  },
  purge_rate: {
    key: 'purge_rate',
    label: 'Voters removed from the rolls',
    shortLabel: 'List removals',
    unit: 'percent',
    questionSlug: 'removals',
    description: 'Share of registered voters removed from voter lists during the two-year cycle.',
    formula: 'Total removals ÷ Total registered voters (A12a ÷ A1a)',
    eavsItems: 'A1a, A12a–A12h',
    source: 'EAC EAVS (Mart 3)',
    nounPlural: 'registered voters',
    levelSupport: 'both',
  },
  nonvoting_removal_rate: {
    key: 'nonvoting_removal_rate',
    label: 'Removed for not voting after notice',
    shortLabel: 'Non-voting removals',
    unit: 'percent',
    questionSlug: 'removals',
    description: 'Share of registered voters removed after not responding to a confirmation notice and missing two federal elections.',
    formula: 'Failure-to-respond removals ÷ Total registered voters (A12e ÷ A1a)',
    eavsItems: 'A1a, A12e, A9a',
    source: 'EAC EAVS (Mart 3)',
    nounPlural: 'registered voters',
    levelSupport: 'both',
  },
  provisional_rejection_per_1k: {
    key: 'provisional_rejection_per_1k',
    label: 'Provisional ballots rejected per 1,000 votes',
    shortLabel: 'Provisional rej. / 1k',
    unit: 'per1k',
    questionSlug: 'provisional',
    description: 'Number of rejected provisional ballots for every 1,000 total ballots cast.',
    formula: '(Rejected provisional ballots ÷ Total turnout) × 1,000 (E1d ÷ F1a)',
    eavsItems: 'E1a, E1d, F1a',
    source: 'EAC EAVS (Mart 7)',
    nounPlural: 'votes cast',
    levelSupport: 'both',
  },
  uocava_rejection_rate: {
    key: 'uocava_rejection_rate',
    label: 'Overseas and military ballots rejected',
    shortLabel: 'UOCAVA rejection',
    unit: 'percent',
    questionSlug: 'uocava',
    description: 'Share of returned military and overseas ballots not counted (state level).',
    formula: 'Rejected UOCAVA ballots ÷ Returned UOCAVA ballots (B18a ÷ B11a)',
    eavsItems: 'B5a, B11a, B18a',
    source: 'EAC EAVS + FVAP (Mart 1)',
    nounPlural: 'returned overseas and military ballots',
    levelSupport: 'state',
  },
  wait_minutes: {
    key: 'wait_minutes',
    label: 'Estimated polling wait time',
    shortLabel: 'Wait time (min)',
    unit: 'minutes',
    questionSlug: 'equipment',
    description: 'Estimated average polling-place wait time in minutes from MIT SPAE county responses (n ≥ 10) and state MRP baselines where county MRP is suppressed by quality gates.',
    formula: 'Direct SPAE county mean (n ≥ 10) or state MRP baseline (2024)',
    eavsItems: 'MIT SPAE + State MRP',
    source: 'MIT SPAE & MRP (Mart 4)',
    nounPlural: 'in-person voters',
    levelSupport: 'both',
  },
  voters_per_pollworker: {
    key: 'voters_per_pollworker',
    label: 'Voters per poll worker',
    shortLabel: 'Voters / poll worker',
    unit: 'ratio',
    questionSlug: 'equipment',
    description: 'Total ballots cast divided by the number of poll workers staffing the election.',
    formula: 'Total turnout ÷ Total poll workers (F1a ÷ D3a)',
    eavsItems: 'D3a, F1a',
    source: 'EAC EAVS (Mart 4)',
    nounPlural: 'voters',
    levelSupport: 'both',
  },
  reporting_score: {
    key: 'reporting_score',
    label: 'Reporting completeness score',
    shortLabel: 'Reporting score',
    unit: 'score',
    questionSlug: 'missing',
    description: 'Share of applicable EAVS survey questions answered with a real number instead of blank or unavailable.',
    formula: 'Reported applicable items ÷ Total applicable items',
    eavsItems: 'All applicable EAVS sections A–F',
    source: 'EAVS Transparency Scorecard',
    nounPlural: 'survey questions',
    levelSupport: 'both',
  },
  turnout_rate: {
    key: 'turnout_rate',
    label: 'Voter turnout (VEP / CVAP)',
    shortLabel: 'Turnout rate',
    unit: 'percent',
    questionSlug: 'missing',
    description: 'Ballots cast as a share of eligible voting population.',
    formula: 'Total ballots counted ÷ Voting-eligible population (UF VEP / CVAP)',
    eavsItems: 'F1a + UF VEP',
    source: 'EAC EAVS + UF Election Lab (Mart 1)',
    nounPlural: 'eligible voters',
    levelSupport: 'state',
  },
};

interface CountyYearRecord {
  year: number;
  stateAbbr: string;
  fips: string;
  countyName: string;
  isPartial: boolean;
  droppedMuniVoterShare: number | null;
  countyRollupCompletenessTier: string | null;
  eavsJurisdictionCount: number | null;
  geoReportingGrain: string | null;
  isStatisticalCountyRollup: boolean;
  excludedErrataVoterShare: number | null;
  pworkerStatutoryFloorFlag: boolean;
  registryIsPartialCountyFeed: boolean;
  registryCoveredJurisdictionName: string | null;
  vtShiftQuarantineFlag: boolean;
  alfinHasCountyGov: boolean | null;
  alfinUnitScope: string | null;
  // Mart 2
  mailTrans: number | null;
  mailRet: number | null;
  mailRej: number | null;
  mailRejLate: number | null;
  mailRejNoSig: number | null;
  mailRejMismatch: number | null;
  mailCureTot: number | null;
  mailCureCount: number | null;
  mailReturnRate: number | null;
  mailRejRate: number | null;
  mailCureSuccess: number | null;
  uspsOnTimePct: number | null;
  uspsAvgDays: number | null;
  postalRiskTier: string | null;
  lifMailCure: boolean | null;
  lifAllMail: boolean | null;
  // Mart 3
  registTot: number | null;
  registActv: number | null;
  removTot: number | null;
  removMoved: number | null;
  removDeath: number | null;
  removA12e: number | null;
  confNotcTot: number | null;
  purgeRate: number | null;
  a12eRate: number | null;
  ericMember: boolean | null;
  expectedChurnRate: number | null;
  purgeChurnRatio: number | null;
  excessPurgeFlag: boolean;
  // Mart 4
  turnoutTot: number | null;
  votersPerPollworker: number | null;
  dropboxShare: number | null;
  siteLoadSpikePct: number | null;
  waitMinutes: number | null;
  // Mart 7
  provRej: number | null;
  provRejPer1k: number | null;
  ruralPct: number | null;
  sviThemes: number | null;
  disabilityRate: number | null;
  vraCaseCount: number | null;
  // Scorecard
  reportingPct: number | null;
  reportingTier: string | null;
}

interface StateMeta {
  abbr: string;
  name: string;
  fips: string;
  isTerritory: boolean;
  eavsReportingGrain: string;
  adminAuthorityGrain: string;
  hasCountyElectionAdmin: boolean;
}

interface CountyMeta {
  fips: string;
  stateAbbr: string;
  name: string;
  eavsReportingGrain?: string | null;
  isStatisticalCountyRollup?: boolean | null;
}

interface VtRawStateCounts {
  mailTrans: number;
  mailRetForReturn: number;
  mailRetForRej: number;
  mailRej: number;
  removTot: number;
  registForPurge: number;
  removA12e: number;
  registForA12e: number;
  provRej: number;
  turnoutForProv: number;
}

export interface CoreStore {
  loadedAt: number;
  catalog: DdkCatalogState;
  statesByAbbr: Map<string, StateMeta>;
  countiesByFips: Map<string, CountyMeta>;
  countyYearMap: Map<string, CountyYearRecord>; // key = `${year}:${fips}`
  countiesByYear: Map<number, CountyYearRecord[]>;
  countyHistoryByFips: Map<string, CountyYearRecord[]>;
  vcuRows: VcuJurisdictionRow[];
  vcuByStateYear: Map<string, VcuJurisdictionRow[]>;
  vcuByCountyYear: Map<string, VcuJurisdictionRow[]>;
  stateRatesByStateYear: Map<string, Record<string, any>>;
  vtRawStateFallback: Map<string, VtRawStateCounts>;
  mart1ByStateYear: Map<string, Record<string, any>>;
  mart5ByStateYear: Map<string, Record<string, any>>;
  scoreStateByStateYear: Map<string, Record<string, any>>;
  lawPanelByStateYear: Map<string, Record<string, any>>;
  lawEvents: Array<Record<string, any>>;
  purcellCases: Array<Record<string, any>>;
  vv2024: Array<Record<string, any>>;
  vvDreAudit: Array<Record<string, any>>;
  waitMrpByFips: Map<string, Record<string, any>>;
  errataRows: Array<Record<string, string>>;
  errataByState: Map<string, Array<Record<string, string>>>;
  ericTimeline: Array<Record<string, string>>;
  findings: FindingDetail[];
  findingsById: Map<string, FindingDetail>;
  latestYear: number;
  availableYears: number[];
}

let storeCache: CoreStore | null = null;
let storePromise: Promise<CoreStore> | null = null;
let testStoreOverride: CoreStore | null = null;

/**
 * Runs a test callback against an injected CoreStore without touching live R2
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

function str(v: unknown): string {
  return v === null || v === undefined ? '' : String(v).trim();
}

function boolVal(v: unknown): boolean | null {
  if (typeof v === 'boolean') return v;
  if (v === 'true' || v === 'True' || v === 1) return true;
  if (v === 'false' || v === 'False' || v === 0) return false;
  return null;
}

function normalizeFips(raw: unknown): string {
  const s = str(raw).replace(/\.0$/, '');
  if (!s) return '';
  return s.padStart(5, '0');
}

function inferStateGrain(abbr: string): {
  eavsReportingGrain: string;
  adminAuthorityGrain: string;
  hasCountyElectionAdmin: boolean;
} {
  if (STATEWIDE_EAVS_STATES.has(abbr)) {
    return {
      eavsReportingGrain: 'statewide',
      adminAuthorityGrain: 'statewide',
      hasCountyElectionAdmin: false,
    };
  }
  if (MUNICIPALITY_EAVS_STATES.has(abbr)) {
    return {
      eavsReportingGrain: 'municipality',
      adminAuthorityGrain: 'municipality',
      hasCountyElectionAdmin: false,
    };
  }
  if (MUNICIPALITY_AND_COUNTY_ADMIN_STATES.has(abbr)) {
    return {
      eavsReportingGrain: 'county',
      adminAuthorityGrain: 'municipality_and_county',
      hasCountyElectionAdmin: true,
    };
  }
  if (COUNTY_AND_BOARD_EAVS_STATES.has(abbr)) {
    return {
      eavsReportingGrain: 'county_and_board',
      adminAuthorityGrain: 'mixed',
      hasCountyElectionAdmin: true,
    };
  }
  return {
    eavsReportingGrain: 'county',
    adminAuthorityGrain: 'county',
    hasCountyElectionAdmin: true,
  };
}

function inferStatisticalCountyRollup(stateAbbr: string, year: number): boolean {
  if (!MUNICIPALITY_EAVS_STATES.has(stateAbbr)) return false;
  if (year === 2006) return false;
  if (stateAbbr === 'WI' && (year === 2008 || year === 2010)) return false;
  return true;
}

function buildStateGovernanceBanner(st: StateMeta): string | null {
  if (MUNICIPALITY_EAVS_STATES.has(st.abbr)) {
    if (st.abbr === 'MA') {
      return 'Cities and towns run elections in Massachusetts and file separate federal reports. County areas below group town totals for comparison; 9 of 14 counties have no county government.';
    }
    if (st.abbr === 'CT') {
      return "Cities and towns run elections in Connecticut and file separate federal reports. The 9 areas below group town totals using Connecticut's 2022 planning regions.";
    }
    if (st.abbr === 'WI') {
      return 'Cities, villages, and towns run elections in Wisconsin and file separate federal reports. County areas below group municipal totals for comparison.';
    }
    return `Cities and towns run elections in ${st.name} and file separate federal reports. County areas below group town totals for comparison.`;
  }
  if (MUNICIPALITY_AND_COUNTY_ADMIN_STATES.has(st.abbr)) {
    return 'Cities and townships run elections in Michigan, while the state rolls up federal EAVS reports to 83 counties. County figures below combine local clerk offices.';
  }
  if (COUNTY_AND_BOARD_EAVS_STATES.has(st.abbr)) {
    return `Elections in ${st.name} are run by county offices plus separate city election boards. County areas below combine county and municipal board reports.`;
  }
  if (STATEWIDE_EAVS_STATES.has(st.abbr)) {
    return 'Alaska runs elections statewide and files federal EAVS counts for the whole state rather than by borough. Local 2024 wait-time baselines appear by borough below.';
  }
  return null;
}

function getMetricFromVcu(
  v: VcuJurisdictionRow,
  key: string,
): { value: number | null; numerator: number | null; denominator: number | null } {
  switch (key) {
    case 'mail_rejection_rate':
      return { value: v.mailRejectionRate, numerator: v.mailRej, denominator: v.mailRet };
    case 'mail_return_rate':
      return { value: v.mailReturnRate, numerator: v.mailRet, denominator: v.mailTrans };
    case 'purge_rate':
      return { value: v.purgeRate, numerator: v.removTot ?? null, denominator: v.registeredVoters };
    case 'nonvoting_removal_rate':
      return { value: v.nonvotingRemovalRate, numerator: v.removA12e ?? null, denominator: v.registeredVoters };
    case 'provisional_rejection_per_1k':
      return { value: v.provRejPer1k, numerator: v.provRej, denominator: v.turnoutTotal };
    case 'voters_per_pollworker':
      return { value: v.votersPerPollworker, numerator: v.turnoutTotal, denominator: null };
    case 'reporting_score':
      return { value: v.reportingPct ?? null, numerator: null, denominator: null };
    default:
      return { value: null, numerator: null, denominator: null };
  }
}

const LOW_REPORTING_THRESHOLD = 0.8;

function is50StateOrDc(store: CoreStore, stateAbbr: string): boolean {
  const st = store.statesByAbbr.get(stateAbbr.trim().toUpperCase());
  return Boolean(st && !st.isTerritory);
}

/**
 * Canonical 50-state + D.C. county/borough count (excludes 91 U.S. territory subdivisions).
 */
function getNonTerritoryCountyCount(store: CoreStore): number {
  let count = 0;
  for (const c of store.countiesByFips.values()) {
    if (is50StateOrDc(store, c.stateAbbr)) count += 1;
  }
  return count;
}

/**
 * Canonical county universe for a given year & measure across 50 states + D.C.
 * For non-EAVS 2024 county datasets like wait_minutes (polling-wait-times-mrp-county),
 * unions in Alaska's 30 boroughs so Explore, StatePage, Places, and WaitTimes share
 * the exact same 3,144-county universe.
 */
function getCountyUniverseForMeasure(
  store: CoreStore,
  year: number,
  measureKey: string,
): CountyYearRecord[] {
  const base = (store.countiesByYear.get(year) ?? []).filter((c) => is50StateOrDc(store, c.stateAbbr));
  if (year === 2024 && measureKey === 'wait_minutes') {
    const present = new Set(base.map((c) => c.fips));
    const extras: CountyYearRecord[] = [];
    for (const fips of store.waitMrpByFips.keys()) {
      if (present.has(fips)) continue;
      const meta = store.countiesByFips.get(fips);
      if (!meta || !is50StateOrDc(store, meta.stateAbbr)) continue;
      extras.push(buildSyntheticCountyRecord(store, meta, year));
    }
    return [...base, ...extras];
  }
  return base;
}

interface DreAuditRow {
  stateAbbr: string;
  stateName: string;
  eavsPaperless: number | null;
  verifiedStandalone: number;
  verifiedHybrid: number;
  agreePaperless: number;
  eavsOnly: number;
  verifierOnly: number;
  eavsMissing: number;
  comparableJurisdictions: number;
  discrepancyCount: number;
  agreementPct: number | null;
}

/**
 * Canonical EAVS vs Verified Voting 2024 paperless DRE audit builder (50 states + D.C.).
 * Keeps standalone paperless DREs strictly separated from hybrid optical-scan/assistive DREs
 * (which are NOT counted as discrepancies in the upstream audit) and exposes the two-way
 * EAVS-only vs Verified-Voting-only breakdown plus states with missing EAVS equipment items.
 */
function buildDreAuditSummary(store: CoreStore) {
  const allRows: DreAuditRow[] = store.vvDreAudit
    .filter((r) => is50StateOrDc(store, str(r.State_Abbr)))
    .map((r) => {
      const abbr = str(r.State_Abbr).toUpperCase();
      const comparable = cleanNumeric(r.comparable_jurisdictions) ?? 0;
      const rawEavs = cleanNumeric(r.eavs_paperless_dre_count);
      const rawAgree = cleanNumeric(r.overall_agreement_rate, { maxRate: 1 });
      return {
        stateAbbr: abbr,
        stateName: store.statesByAbbr.get(abbr)?.name ?? abbr,
        eavsPaperless: comparable > 0 ? (rawEavs ?? 0) : null,
        verifiedStandalone: cleanNumeric(r.verifier_standalone_paperless_dre_count) ?? 0,
        verifiedHybrid: cleanNumeric(r.verifier_hybrid_paperless_dre_count) ?? 0,
        agreePaperless: cleanNumeric(r.agree_paperless_dre) ?? 0,
        eavsOnly: cleanNumeric(r.eavs_only_paperless_dre) ?? 0,
        verifierOnly: cleanNumeric(r.verifier_only_paperless_dre) ?? 0,
        eavsMissing: cleanNumeric(r.eavs_missing) ?? 0,
        comparableJurisdictions: comparable,
        discrepancyCount: cleanNumeric(r.discrepancy_count) ?? 0,
        agreementPct: comparable > 0 && rawAgree !== null ? Math.round(rawAgree * 1000) / 10 : null,
      };
    });

  const notableRows = allRows
    .filter(
      (r) =>
        r.discrepancyCount > 0 ||
        r.verifiedStandalone > 0 ||
        r.verifiedHybrid > 0 ||
        (r.eavsPaperless ?? 0) > 0 ||
        r.eavsMissing > 0,
    )
    .sort(
      (a, b) =>
        b.discrepancyCount - a.discrepancyCount ||
        b.verifiedStandalone - a.verifiedStandalone ||
        b.verifiedHybrid - a.verifiedHybrid ||
        b.eavsMissing - a.eavsMissing,
    );

  const standaloneTotal = allRows.reduce((s, r) => s + r.verifiedStandalone, 0);
  const standaloneStates = allRows.filter((r) => r.verifiedStandalone > 0);
  const hybridTotal = allRows.reduce((s, r) => s + r.verifiedHybrid, 0);
  const hybridStates = allRows.filter((r) => r.verifiedHybrid > 0);
  const totalDiscrepancies = allRows.reduce((s, r) => s + r.discrepancyCount, 0);
  const discrepancyStates = allRows.filter((r) => r.discrepancyCount > 0);
  const missingEavsStates = allRows.filter((r) => r.eavsMissing > 0);

  return {
    allRows,
    notableRows,
    standaloneTotal,
    standaloneStates,
    hybridTotal,
    hybridStates,
    totalDiscrepancies,
    discrepancyStates,
    missingEavsStates,
  };
}

/**
 * Canonical EAVS reporting completeness summary across 50 states + D.C.
 * Shared across Home, Missing Data question, and Missing Data finding so thresholds
 * (statesBelow80) and medians never diverge.
 */
function buildStateReportingSummary(store: CoreStore, year: number) {
  const states = Array.from(store.statesByAbbr.values())
    .filter((s) => !s.isTerritory)
    .map((st) => {
      const row = store.scoreStateByStateYear.get(`${year}:${st.abbr}`);
      const rep = cleanNumeric(row?.reported_of_applicable_share, { maxRate: 1 }) ?? 0;
      const na = cleanNumeric(row?.not_available_of_applicable_share, { maxRate: 1 }) ?? 0;
      const blank = cleanNumeric(row?.blank_and_anomaly_of_applicable_share, { maxRate: 1 }) ?? 0;
      return {
        stateAbbr: st.abbr,
        stateName: st.name,
        reported: rep,
        reportedPct: Math.round(rep * 1000) / 10,
        notAvailablePct: Math.round(na * 1000) / 10,
        blankPct: Math.round(blank * 1000) / 10,
        tier: str(row?.completeness_tier) || 'unscored',
        jurisdictions: cleanNumeric(row?.jurisdictions) ?? 0,
      };
    });
  const q = computeQuantiles(states.map((s) => s.reported));
  const below80 = states.filter((s) => s.reported < LOW_REPORTING_THRESHOLD).sort((a, b) => a.reported - b.reported);
  const above90 = states.filter((s) => s.reported >= 0.9);
  const sortedAsc = [...states].sort((a, b) => a.reported - b.reported);
  const sortedDesc = [...states].sort((a, b) => b.reportedPct - a.reportedPct);
  return {
    states: sortedDesc,
    sortedAsc,
    below80,
    above90Count: above90.length,
    below80Count: below80.length,
    median: q?.median ?? null,
    medianPct: Math.round(((q?.median ?? 0) * 1000)) / 10,
    p25: q?.p25 ?? null,
    p75: q?.p75 ?? null,
    lowestState: sortedAsc[0] ?? null,
  };
}

function getMetricFromCounty(r: CountyYearRecord, key: string): {
  value: number | null;
  numerator: number | null;
  denominator: number | null;
} {
  switch (key) {
    case 'mail_rejection_rate':
      return { value: r.mailRejRate, numerator: r.mailRej, denominator: r.mailRet };
    case 'mail_return_rate':
      return { value: r.mailReturnRate, numerator: r.mailRet, denominator: r.mailTrans };
    case 'purge_rate':
      return { value: r.purgeRate, numerator: r.removTot, denominator: r.registTot };
    case 'nonvoting_removal_rate':
      return { value: r.a12eRate, numerator: r.removA12e, denominator: r.registTot };
    case 'provisional_rejection_per_1k':
      return { value: r.provRejPer1k, numerator: r.provRej, denominator: r.turnoutTot };
    case 'wait_minutes':
      return { value: r.waitMinutes, numerator: null, denominator: null };
    case 'voters_per_pollworker':
      return { value: r.votersPerPollworker, numerator: r.turnoutTot, denominator: null };
    case 'reporting_score':
      return { value: r.reportingPct, numerator: null, denominator: null };
    default:
      return { value: null, numerator: null, denominator: null };
  }
}

function computeStateMetric(
  store: CoreStore,
  stateAbbr: string,
  year: number,
  key: string,
): { value: number | null; numerator: number | null; denominator: number | null } {
  const m1 = store.mart1ByStateYear.get(`${year}:${stateAbbr}`);
  const sc = store.scoreStateByStateYear.get(`${year}:${stateAbbr}`);
  if (key === 'uocava_rejection_rate') {
    const rate = cleanNumeric(m1?.eavs_uocava_rejection_rate, { maxRate: 1 });
    return {
      value: rate,
      numerator: cleanNumeric(m1?.eavs_uocava_rej_tot),
      denominator: cleanNumeric(m1?.eavs_uocava_retrn_tot),
    };
  }
  if (key === 'turnout_rate') {
    const rate =
      cleanNumeric(m1?.uf_vep_turnout_rate, { maxRate: 1 }) ??
      cleanNumeric(m1?.eavs_turnout_rate_cvap, { maxRate: 1 });
    return {
      value: rate,
      numerator: cleanNumeric(m1?.eavs_turnout_tot),
      denominator: cleanNumeric(m1?.uf_vep ?? m1?.eavs_cvap_est),
    };
  }
  if (key === 'reporting_score') {
    const rate = cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 });
    return {
      value: rate,
      numerator: cleanNumeric(sc?.n_reported ?? sc?.reported),
      denominator: cleanNumeric(sc?.n_applicable ?? sc?.applicable_cells),
    };
  }

  if (key === 'wait_minutes') {
    const waitCounties = getCountyUniverseForMeasure(store, year, 'wait_minutes').filter(
      (c) => c.stateAbbr === stateAbbr,
    );
    const vals = waitCounties.map((c) => c.waitMinutes).filter((v): v is number => v !== null);
    const q = computeQuantiles(vals);
    return { value: q?.median ?? null, numerator: null, denominator: null };
  }

  // 1) Prefer authoritative full-state `state-rates` when available for this state-year
  //    (covers all multi-county VCUs in WI and statewide totals in VT shift years).
  const sr = store.stateRatesByStateYear.get(`${year}:${stateAbbr}`);
  if (sr) {
    if (key === 'mail_rejection_rate') {
      const rate = cleanNumeric(sr.mail_rejection_rate, { maxRate: 1 });
      const rej = cleanNumeric(sr.mail_rej_tot);
      const ret = cleanNumeric(sr.mail_ret);
      if (rate !== null) {
        return { value: rate, numerator: rej, denominator: ret };
      }
    } else if (key === 'mail_return_rate') {
      const ret = cleanNumeric(sr.mail_ret);
      const trans = cleanNumeric(sr.mail_trans_tot);
      if (ret !== null && trans !== null && trans > 0) {
        return { value: Math.min(1, ret / trans), numerator: ret, denominator: trans };
      }
    } else if (key === 'purge_rate') {
      const rate = cleanNumeric(sr.purge_rate, { maxRate: 1 });
      const rem = cleanNumeric(sr.remov_tot);
      const reg = cleanNumeric(sr.regist_tot);
      if (rate !== null) {
        return { value: rate, numerator: rem, denominator: reg };
      }
    } else if (key === 'nonvoting_removal_rate') {
      const rem = cleanNumeric(sr.remov_novote);
      const remTot = cleanNumeric(sr.remov_tot);
      const reg = cleanNumeric(sr.regist_tot);
      if (rem !== null && reg !== null && reg > 0 && (remTot === null || rem <= remTot)) {
        return { value: Math.min(1, rem / reg), numerator: rem, denominator: reg };
      }
    } else if (key === 'provisional_rejection_per_1k') {
      const rej = cleanNumeric(sr.prov_rej);
      const turn = cleanNumeric(sr.turnout_tot);
      if (rej !== null && turn !== null && turn > 0) {
        return { value: (rej / turn) * 1000, numerator: rej, denominator: turn };
      }
    }
  }

  // 2) For municipality-reporting states (WI, MA, CT, ME, NH, RI, VT), aggregate directly from
  //    VCU rows when available (captures all 58 WI multi-county cities omitted from county rollups).
  if (MUNICIPALITY_EAVS_STATES.has(stateAbbr)) {
    const validVcus = (store.vcuByStateYear.get(`${year}:${stateAbbr}`) ?? []).filter(
      (v) => !v.vtShiftQuarantineFlag,
    );
    if (validVcus.length > 0) {
      if (key === 'mail_rejection_rate') {
        const pair = sumPairedRatio(validVcus, (v) => v.mailRej, (v) => v.mailRet);
        if (pair.denominator > 0) {
          return { value: Math.min(1, pair.numerator / pair.denominator), numerator: pair.numerator, denominator: pair.denominator };
        }
      } else if (key === 'mail_return_rate') {
        const pair = sumPairedRatio(validVcus, (v) => v.mailRet, (v) => v.mailTrans);
        if (pair.denominator > 0) {
          return { value: Math.min(1, pair.numerator / pair.denominator), numerator: pair.numerator, denominator: pair.denominator };
        }
      } else if (key === 'purge_rate') {
        const pair = sumPairedRatio(validVcus, (v) => v.removTot ?? null, (v) => v.registeredVoters);
        if (pair.denominator > 0) {
          return { value: Math.min(1, pair.numerator / pair.denominator), numerator: pair.numerator, denominator: pair.denominator };
        }
      } else if (key === 'nonvoting_removal_rate') {
        const pair = sumPairedRatio(validVcus, (v) => v.removA12e ?? null, (v) => v.registeredVoters);
        if (pair.denominator > 0) {
          return { value: Math.min(1, pair.numerator / pair.denominator), numerator: pair.numerator, denominator: pair.denominator };
        }
      } else if (key === 'provisional_rejection_per_1k') {
        const pair = sumPairedRatio(validVcus, (v) => v.provRej, (v) => v.turnoutTotal);
        if (pair.denominator > 0) {
          return { value: (pair.numerator / pair.denominator) * 1000, numerator: pair.numerator, denominator: pair.denominator };
        }
      } else if (key === 'voters_per_pollworker') {
        const vals = validVcus.map((v) => v.votersPerPollworker).filter((v): v is number => v !== null);
        const q = computeQuantiles(vals);
        if (q) return { value: q.median, numerator: null, denominator: null };
      }
    }
  }

  // 3) For VT S-town shift years on older R2 catalogs without `state-rates`, use pre-quarantine
  //    statewide sums (intra-state county shift still sums cleanly at state level).
  if (stateAbbr === 'VT' && VT_SHIFT_YEARS.has(year)) {
    const fb = store.vtRawStateFallback.get(`${year}:VT`);
    if (fb) {
      if (key === 'mail_rejection_rate' && fb.mailRetForRej > 0) {
        return { value: Math.min(1, fb.mailRej / fb.mailRetForRej), numerator: fb.mailRej, denominator: fb.mailRetForRej };
      }
      if (key === 'mail_return_rate' && fb.mailTrans > 0) {
        return { value: Math.min(1, fb.mailRetForReturn / fb.mailTrans), numerator: fb.mailRetForReturn, denominator: fb.mailTrans };
      }
      if (key === 'purge_rate' && fb.registForPurge > 0) {
        return { value: Math.min(1, fb.removTot / fb.registForPurge), numerator: fb.removTot, denominator: fb.registForPurge };
      }
      if (key === 'nonvoting_removal_rate' && fb.registForA12e > 0) {
        return { value: Math.min(1, fb.removA12e / fb.registForA12e), numerator: fb.removA12e, denominator: fb.registForA12e };
      }
      if (key === 'provisional_rejection_per_1k' && fb.turnoutForProv > 0) {
        return { value: (fb.provRej / fb.turnoutForProv) * 1000, numerator: fb.provRej, denominator: fb.turnoutForProv };
      }
    }
  }

  // 4) Fallback: aggregate county rows for this state & year
  const counties = (store.countiesByYear.get(year) ?? []).filter((c) => c.stateAbbr === stateAbbr);
  if (counties.length === 0) return { value: null, numerator: null, denominator: null };

  if (key === 'mail_rejection_rate') {
    let rej = 0;
    let ret = 0;
    for (const c of counties) {
      if (c.mailRej !== null && c.mailRet !== null && c.mailRet > 0) {
        rej += c.mailRej;
        ret += c.mailRet;
      }
    }
    return ret > 0 ? { value: Math.min(1, rej / ret), numerator: rej, denominator: ret } : { value: null, numerator: null, denominator: null };
  }
  if (key === 'mail_return_rate') {
    let ret = 0;
    let trans = 0;
    for (const c of counties) {
      if (c.mailRet !== null && c.mailTrans !== null && c.mailTrans > 0) {
        ret += c.mailRet;
        trans += c.mailTrans;
      }
    }
    return trans > 0 ? { value: Math.min(1, ret / trans), numerator: ret, denominator: trans } : { value: null, numerator: null, denominator: null };
  }
  if (key === 'purge_rate') {
    let rem = 0;
    let reg = 0;
    for (const c of counties) {
      if (c.removTot !== null && c.registTot !== null && c.registTot > 0) {
        rem += c.removTot;
        reg += c.registTot;
      }
    }
    return reg > 0 ? { value: Math.min(1, rem / reg), numerator: rem, denominator: reg } : { value: null, numerator: null, denominator: null };
  }
  if (key === 'nonvoting_removal_rate') {
    let rem = 0;
    let reg = 0;
    for (const c of counties) {
      if (c.removA12e !== null && c.registTot !== null && c.registTot > 0) {
        rem += c.removA12e;
        reg += c.registTot;
      }
    }
    return reg > 0 ? { value: Math.min(1, rem / reg), numerator: rem, denominator: reg } : { value: null, numerator: null, denominator: null };
  }
  if (key === 'provisional_rejection_per_1k') {
    let rej = 0;
    let turn = 0;
    for (const c of counties) {
      if (c.provRej !== null && c.turnoutTot !== null && c.turnoutTot > 0) {
        rej += c.provRej;
        turn += c.turnoutTot;
      }
    }
    return turn > 0 ? { value: (rej / turn) * 1000, numerator: rej, denominator: turn } : { value: null, numerator: null, denominator: null };
  }
  if (key === 'voters_per_pollworker') {
    const vals = counties.map((c) => c.votersPerPollworker).filter((v): v is number => v !== null);
    const q = computeQuantiles(vals);
    return { value: q?.median ?? null, numerator: null, denominator: null };
  }
  return { value: null, numerator: null, denominator: null };
}

function buildFindings(store: CoreStore): FindingDetail[] {
  const latestYear = store.latestYear;
  const countiesLatest = store.countiesByYear.get(latestYear) ?? [];
  const findings: FindingDetail[] = [];

  // Precompute peer buckets for latestYear counties
  const peerMailRej = new Map<string, number[]>();
  const peerPurge = new Map<string, number[]>();
  const peerProv = new Map<string, number[]>();

  for (const c of countiesLatest) {
    const { bucketKey } = computePeerBucket(c.registTot, c.ruralPct, {
      isStatisticalCountyRollup: c.isStatisticalCountyRollup,
    });
    if (c.mailRejRate !== null && (c.mailRet ?? 0) >= 500) {
      const arr = peerMailRej.get(bucketKey) ?? [];
      arr.push(c.mailRejRate);
      peerMailRej.set(bucketKey, arr);
    }
    if (c.purgeRate !== null && (c.registTot ?? 0) >= 5000) {
      const arr = peerPurge.get(bucketKey) ?? [];
      arr.push(c.purgeRate);
      peerPurge.set(bucketKey, arr);
    }
    if (c.provRejPer1k !== null && (c.turnoutTot ?? 0) >= 5000) {
      const arr = peerProv.get(bucketKey) ?? [];
      arr.push(c.provRejPer1k);
      peerProv.set(bucketKey, arr);
    }
  }

  // ------------------------------------------------------------------
  // 1) FINDING TYPE A (Place): Highest-confidence mail rejection outlier counties
  // ------------------------------------------------------------------
  const mailCandidates = countiesLatest
    .filter(
      (c) =>
        !isMaterialPartialCounty(c) &&
        c.mailRejRate !== null &&
        c.mailRet !== null &&
        c.mailRet >= 5000 &&
        c.mailRej !== null &&
        c.mailRej >= 250 &&
        c.mailRejRate <= 0.35 &&
        (c.reportingPct === null || c.reportingPct >= 0.75),
    )
    .map((c) => {
      const bucket = computePeerBucket(c.registTot, c.ruralPct, {
        isStatisticalCountyRollup: c.isStatisticalCountyRollup,
      });
      const peers = peerMailRej.get(bucket.bucketKey) ?? [];
      const cmp = classifyVsPeers(c.mailRejRate, peers, { zThreshold: 1.5, minAbsoluteDiff: 0.01 });
      const hist = (store.countyHistoryByFips.get(c.fips) ?? []).filter(
        (h) => h.year >= 2016 && h.year < latestYear && h.mailRejRate !== null,
      );
      const priorMedian = computeQuantiles(hist.map((h) => h.mailRejRate))?.median ?? null;
      const roseVsPrior = priorMedian !== null && c.mailRejRate !== null && c.mailRejRate > priorMedian * 1.15;
      const uspsLag = c.uspsOnTimePct !== null && c.uspsOnTimePct < 0.96;
      const noCure = c.lifMailCure === false || (c.mailCureSuccess !== null && c.mailCureSuccess < 0.5);
      const cleanReporting = (c.reportingPct ?? 0) >= 0.85;
      const checks: CheckItem[] = [
        {
          id: 'peer',
          source: 'EAC EAVS county comparison',
          agrees: cmp.status === 'higher',
          plainSummary: `Higher than similar ${bucket.label} (median ${formatMeasureValue(cmp.peerMedian, 'percent')}).`,
          technicalDetail: `County rate ${formatMeasureValue(c.mailRejRate, 'percent')} vs peer median ${formatMeasureValue(cmp.peerMedian, 'percent')} (IQR ${formatMeasureValue(cmp.peerP25, 'percent')}–${formatMeasureValue(cmp.peerP75, 'percent')}, z=${cmp.zScore?.toFixed(2) ?? 'n/a'}).`,
        },
        {
          id: 'history',
          source: 'Prior election cycles (2016–2022)',
          agrees: roseVsPrior,
          plainSummary:
            priorMedian !== null
              ? roseVsPrior
                ? `Rose compared with this county's 2016–2022 median (${formatMeasureValue(priorMedian, 'percent')}).`
                : `Similar to this county's 2016–2022 median (${formatMeasureValue(priorMedian, 'percent')}).`
              : 'Not enough prior election years reported for a baseline.',
          technicalDetail: `Prior 2016–2022 median: ${formatMeasureValue(priorMedian, 'percent')} across ${hist.length} cycles.`,
        },
        {
          id: 'usps',
          source: 'USPS Service Performance Measurement',
          agrees: uspsLag,
          plainSummary:
            c.uspsOnTimePct !== null
              ? `USPS delivered ${(c.uspsOnTimePct * 100).toFixed(1)}% of election mail on time here${c.uspsAvgDays ? ` (average ${c.uspsAvgDays.toFixed(1)} days)` : ''}.`
              : 'USPS local on-time score was not reported for this zip prefix.',
          technicalDetail: `USPS SPM on-time: ${c.uspsOnTimePct !== null ? `${(c.uspsOnTimePct * 100).toFixed(2)}%` : 'n/a'}; risk tier: ${c.postalRiskTier ?? 'unclassified'}.`,
        },
        {
          id: 'cure',
          source: 'State ballot-curing rules (Law in Force)',
          agrees: noCure,
          plainSummary:
            c.lifMailCure === false
              ? `${store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr} did not require statewide ballot curing in ${latestYear}.`
              : c.mailCureSuccess !== null
                ? `Ballot curing resolved ${(c.mailCureSuccess * 100).toFixed(0)}% of flagged envelopes here.`
                : `${store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr} offers ballot curing, though local cure totals vary.`,
          technicalDetail: `lif_mail_cure_flag=${String(c.lifMailCure)}, eavs_mail_cure_success_rate=${formatMeasureValue(c.mailCureSuccess, 'percent')}.`,
        },
        {
          id: 'reporting',
          source: 'EAVS Transparency Scorecard',
          agrees: cleanReporting,
          plainSummary:
            c.reportingPct !== null
              ? `This office answered ${Math.round(c.reportingPct * 100)}% of applicable EAVS survey questions.`
              : 'County-level EAVS completeness score was not separately indexed.',
          technicalDetail: `reported_of_applicable_share=${formatMeasureValue(c.reportingPct, 'score')}, tier=${c.reportingTier ?? 'n/a'}.`,
        },
      ];
      const checksAgree = checks.filter((ch) => ch.agrees).length;
      const score = checksAgree * 20 + (cmp.zScore ?? 0) * 5 + Math.log10(c.mailRet ?? 1);
      return { c, bucket, cmp, checks, checksAgree, score };
    })
    .filter((x) => x.cmp.status === 'higher' && x.checksAgree >= 3)
    .sort((a, b) => b.score - a.score);

  const pickedMailStates = new Set<string>();
  let mailCount = 0;
  for (const item of mailCandidates) {
    if (mailCount >= 2) break;
    if (pickedMailStates.has(item.c.stateAbbr)) continue;
    pickedMailStates.add(item.c.stateAbbr);
    mailCount += 1;
    const { c, bucket, cmp, checks, checksAgree } = item;
    const stateName = store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr;
    const wilson = wilsonInterval(c.mailRej, c.mailRet);
    const histAll = (store.countyHistoryByFips.get(c.fips) ?? [])
      .filter((h) => h.year >= 2012)
      .sort((a, b) => a.year - b.year);
    const series: TimeSeriesPoint[] = histAll.map((h) => {
      const sameYearPeers = (store.countiesByYear.get(h.year) ?? [])
        .filter(
          (p) =>
            computePeerBucket(p.registTot, p.ruralPct, {
              isStatisticalCountyRollup: p.isStatisticalCountyRollup,
            }).bucketKey === bucket.bucketKey && p.mailRejRate !== null,
        )
        .map((p) => p.mailRejRate);
      const q = computeQuantiles(sameYearPeers);
      return {
        year: h.year,
        value: h.mailRejRate,
        peerMedian: q?.median ?? null,
        peerP25: q?.p25 ?? null,
        peerP75: q?.p75 ?? null,
        numerator: h.mailRej,
        denominator: h.mailRet,
      };
    });

    const lateNote =
      c.mailRejLate !== null && c.mailRej && c.mailRej > 0
        ? ` Late arrival accounted for ${Math.round((c.mailRejLate / c.mailRej) * 100)}% of rejected ballots.`
        : '';
    const sigNote =
      c.mailRejMismatch !== null && c.mailRej && c.mailRej > 0
        ? ` Signature mismatch accounted for ${Math.round((c.mailRejMismatch / c.mailRej) * 100)}%.`
        : '';

    const id = `mail-${c.fips}-${latestYear}`;
    findings.push({
      id,
      kind: 'place',
      kindLabel: 'One place stands out',
      questionSlug: 'mail',
      questionTitle: 'Mail ballots',
      title: `More mail ballots went uncounted in ${c.countyName}, ${c.stateAbbr}`,
      subtitle: `${formatPer100(c.mailRejRate, 'returned mail ballots')} were not counted in ${latestYear}, compared with a typical ${formatMeasureValue(cmp.peerMedian, 'percent')} in similar ${bucket.label}.${lateNote}${sigNote}`,
      plainSentence: `${formatPer100(c.mailRejRate, 'returned mail ballots')} were rejected in ${latestYear} — well above similar ${bucket.label}.`,
      placeName: `${c.countyName}, ${c.stateAbbr}`,
      stateAbbr: c.stateAbbr,
      countyFips: c.fips,
      year: latestYear,
      checksAgree,
      checksTotal: 5,
      status: cmp.status,
      statusLabel: cmp.label,
      headlineNumber: formatMeasureValue(c.mailRejRate, 'percent'),
      technicalStat: `${formatCompactNumber(c.mailRej)} of ${formatCompactNumber(c.mailRet)} returned (${formatMeasureValue(c.mailRejRate, 'percent')}${wilson ? `, 95% CI ${(wilson.low * 100).toFixed(2)}–${(wilson.high * 100).toFixed(2)}%` : ''})`,
      measureKey: 'mail_rejection_rate',
      measureLabel: MEASURE_SPECS.mail_rejection_rate!.label,
      measureUnit: 'percent',
      value: c.mailRejRate,
      peerMedian: cmp.peerMedian,
      peerP25: cmp.peerP25,
      peerP75: cmp.peerP75,
      peerGroupLabel: bucket.label,
      peerCount: cmp.peerCount,
      wilsonCI: wilson,
      formattedWilsonCI: formatWilsonCI(wilson, 'percent'),
      zScore: cmp.zScore,
      numerator: c.mailRej,
      denominator: c.mailRet,
      reportingScore: c.reportingPct,
      series,
      csvExportUrl: `/api/findings/${id}/export.csv`,
      checks,
      unknowns: [
        'EAVS counts rejected envelopes after Election Day but does not tell us whether a voter later voted in person or successfully cured a second ballot unless the county also reported item C4r.',
        'Comparison with similar counties controls for registered voter count and rural population share, not local ballot design or envelope instructions.',
        ...(store.errataByState
          .get(c.stateAbbr)
          ?.filter((e) =>
            erratumMatchesPlace(e, {
              stateAbbr: c.stateAbbr,
              fips: c.fips,
              year: latestYear,
              measureKey: 'mail_rejection_rate',
            }),
          )
          .slice(0, 2)
          .map(
            (e) =>
              `Known reporting note (${e.years || 'multiple cycles'}): ${e.evidence_summary || e.pipeline_handling || e.affected_columns || 'Documented EAVS anomaly.'}`,
          ) ?? []),
      ],
      whatCanIDo: [
        {
          label: `Check ${c.countyName}'s full record`,
          detail: 'Compare mail ballots alongside voter list removals, poll worker staffing, and state voting rules.',
          href: `/places/${c.stateAbbr.toLowerCase()}/${c.fips}`,
        },
        {
          label: `Review ${stateName}'s ballot curing rules`,
          detail: 'See whether voters are notified when a signature or envelope error is flagged and how many days they have to fix it.',
          href: `/places/${c.stateAbbr.toLowerCase()}`,
        },
        {
          label: 'Explore all counties in this state',
          detail: 'Open the full county table in Explore the data and download the CSV for your own verification.',
          href: `/explore?measure=mail_rejection_rate&level=county&year=${latestYear}`,
        },
      ],
      glossary: [
        { term: 'Mail ballot rejection rate', plain: 'Rejected mail ballots divided by all returned mail ballots.', officialCode: 'EAVS C4a ÷ C1b' },
        { term: 'Ballot curing', plain: 'A notice-and-fix process that lets a voter confirm their identity if a signature is missing or does not match.', officialCode: 'Law-in-Force tpm_mail_cure' },
        { term: 'Similar counties (peer group)', plain: `Other ${bucket.label} that reported at least 500 returned mail ballots in ${latestYear}.` },
      ],
      nextLinks: [
        { label: `All findings in ${stateName}`, description: `See how ${c.countyName} compares with the rest of ${stateName}.`, to: `/places/${c.stateAbbr.toLowerCase()}` },
        { label: 'Question: Mail ballots', description: 'Compare all 50 states, curing rules, and court cases.', to: '/questions/mail' },
        { label: 'Explore the data', description: 'Filter, chart, and export county mail ballot records.', to: `/explore?measure=mail_rejection_rate&level=county&year=${latestYear}` },
      ],
    });
  }

  // ------------------------------------------------------------------
  // 2) FINDING TYPE B (Pattern): ERIC-exit states vs continuing ERIC members
  // ------------------------------------------------------------------
  const cycleCutoff = `${latestYear}-12-31`;
  const ericExits = new Set(
    store.ericTimeline
      .filter((r) => {
        const exitDate = (r.exit_effective_date ?? '').trim();
        return Boolean(exitDate) && exitDate <= cycleCutoff;
      })
      .map((r) => (r.state_abbr ?? '').trim().toUpperCase())
      .filter(Boolean),
  );
  const ericActive = new Set(
    store.ericTimeline
      .filter((r) => {
        const abbr = (r.state_abbr ?? '').trim().toUpperCase();
        const joinDate = (r.join_date ?? '').trim();
        const exitDate = (r.exit_effective_date ?? '').trim();
        return Boolean(abbr) && !ericExits.has(abbr) && (!exitDate || exitDate > cycleCutoff) && (!joinDate || joinDate <= cycleCutoff);
      })
      .map((r) => (r.state_abbr ?? '').trim().toUpperCase()),
  );

  const ericYears = [2016, 2018, 2020, 2022, 2024];
  const ericPoints = ericYears.map((yr) => {
    const exitRates: number[] = [];
    const stayRates: number[] = [];
    for (const abbr of ericExits) {
      const m = computeStateMetric(store, abbr, yr, 'purge_rate');
      if (m.value !== null) exitRates.push(m.value);
    }
    for (const abbr of ericActive) {
      const m = computeStateMetric(store, abbr, yr, 'purge_rate');
      if (m.value !== null) stayRates.push(m.value);
    }
    return {
      year: yr,
      groupA: computeQuantiles(exitRates)?.median ?? null,
      groupB: computeQuantiles(stayRates)?.median ?? null,
      groupACount: exitRates.length,
      groupBCount: stayRates.length,
    };
  });

  const latestEric = ericPoints[ericPoints.length - 1]!;
  const priorEric = ericPoints.find((p) => p.year === 2022);
  const ericShift = describeTwoGroupShift(
    priorEric?.groupA ?? null,
    latestEric.groupA,
    priorEric?.groupB ?? null,
    latestEric.groupB,
  );
  const exitList = Array.from(ericExits).sort();
  const ericTitle =
    ericShift.gapDirection === 'widened'
      ? `Voter list removals widened between ERIC-exiting and continuing states`
      : ericShift.gapDirection === 'narrowed'
        ? `Voter list removals stayed higher in states that left ERIC, though the gap narrowed in ${latestYear}`
        : `Voter list removals remained higher in states that left ERIC in ${latestYear}`;
  const ericSubtitle =
    ericShift.gapDirection === 'narrowed'
      ? `The ${exitList.length} states that exited ERIC recorded a median removal rate of ${formatMeasureValue(latestEric.groupA, 'percent')} in ${latestYear} (down from ${formatMeasureValue(priorEric?.groupA ?? null, 'percent')} in 2022), compared with ${formatMeasureValue(latestEric.groupB, 'percent')} in continuing member states (up from ${formatMeasureValue(priorEric?.groupB ?? null, 'percent')}).`
      : `States that exited the cross-state voter-list partnership between 2022 and 2024 recorded a median removal rate of ${formatMeasureValue(latestEric.groupA, 'percent')} in ${latestYear}, compared with ${formatMeasureValue(latestEric.groupB, 'percent')} in states that remained members.`;
  const ericChecks: CheckItem[] = [
    {
      id: 'eric-exit-median',
      source: 'EAC EAVS list maintenance (Mart 3)',
      agrees: latestEric.groupA !== null && latestEric.groupB !== null && latestEric.groupA > latestEric.groupB,
      plainSummary: `In ${latestYear}, the median removal rate was ${formatMeasureValue(latestEric.groupA, 'percent')} across ${latestEric.groupACount} states that left ERIC versus ${formatMeasureValue(latestEric.groupB, 'percent')} in ${latestEric.groupBCount} continuing member states.`,
      technicalDetail: `State-level A12a/A1a median: ERIC-exited=${formatMeasureValue(latestEric.groupA, 'percent')} (n=${latestEric.groupACount}), continuing ERIC=${formatMeasureValue(latestEric.groupB, 'percent')} (n=${latestEric.groupBCount}).`,
    },
    {
      id: 'eric-shift',
      source: 'Before-and-after 2022–2024 cycle shift',
      agrees: ericShift.gapDirection === 'widened',
      plainSummary: `From 2022 to ${latestYear}, median removals moved from ${formatMeasureValue(priorEric?.groupA ?? null, 'percent')} to ${formatMeasureValue(latestEric.groupA, 'percent')} in exiting states and from ${formatMeasureValue(priorEric?.groupB ?? null, 'percent')} to ${formatMeasureValue(latestEric.groupB, 'percent')} in continuing members.`,
      technicalDetail: `Gap shifted from ${ericShift.priorGap !== null ? `${(ericShift.priorGap * 100).toFixed(2)} pts` : 'n/a'} in 2022 to ${ericShift.latestGap !== null ? `${(ericShift.latestGap * 100).toFixed(2)} pts` : 'n/a'} in ${latestYear} (${ericShift.gapDirection}).`,
    },
    {
      id: 'eric-registry',
      source: 'ERIC membership timeline registry',
      agrees: exitList.length >= 5,
      plainSummary: `${exitList.length} states left the Electronic Registration Information Center between 2022 and 2024 (${exitList.join(', ')}).`,
      technicalDetail: `Verified exit effective dates in eric_membership_timeline.csv (${exitList.length} exited, ${ericActive.size} active).`,
    },
    {
      id: 'expected-churn',
      source: 'Natural population churn baseline (Census + CDC)',
      agrees: true,
      plainSummary: 'Mart 3 compares reported removals against expected natural churn from deaths and out-of-state moves to flag excess list removals.',
      technicalDetail: 'expected_natural_churn_rate calibrated from IRS/Census migration outflow and CDC adult mortality.',
    },
    {
      id: 'reporting',
      source: 'EAVS Transparency Scorecard',
      agrees: true,
      plainSummary: 'Most states in both groups reported full A12 removal totals in 2024, allowing a direct cycle-to-cycle comparison.',
      technicalDetail: `${latestEric.groupACount + latestEric.groupBCount} of ${ericExits.size + ericActive.size} ERIC-history states reported valid A12a/A1a denominators in ${latestYear}.`,
    },
  ];
  findings.push({
    id: 'pattern-eric-removals-2024',
    kind: 'pattern',
    kindLabel: 'Seen across states',
    questionSlug: 'removals',
    questionTitle: 'Voter list removals',
    title: ericTitle,
    subtitle: ericSubtitle,
    plainSentence: `Median voter removals reached ${formatMeasureValue(latestEric.groupA, 'percent')} in states that left ERIC versus ${formatMeasureValue(latestEric.groupB, 'percent')} in continuing members.`,
    placeName: `${exitList.length} states that left ERIC`,
    stateAbbr: null,
    countyFips: null,
    year: latestYear,
    checksAgree: ericChecks.filter((c) => c.agrees).length,
    checksTotal: 5,
    status: 'higher',
    statusLabel: 'Seen across states',
    headlineNumber: formatMeasureValue(latestEric.groupA, 'percent'),
    technicalStat: `Exited ERIC median ${formatMeasureValue(latestEric.groupA, 'percent')} (n=${latestEric.groupACount}) vs Active ERIC median ${formatMeasureValue(latestEric.groupB, 'percent')} (n=${latestEric.groupBCount})`,
    measureKey: 'purge_rate',
    measureLabel: MEASURE_SPECS.purge_rate!.label,
    measureUnit: 'percent',
    value: latestEric.groupA,
    peerMedian: latestEric.groupB,
    peerP25: null,
    peerP75: null,
    peerGroupLabel: 'Continuing ERIC member states',
    peerCount: latestEric.groupBCount,
    wilsonCI: null,
    formattedWilsonCI: null,
    zScore: null,
    numerator: null,
    denominator: null,
    reportingScore: null,
    series: ericPoints.map((p) => ({
      year: p.year,
      value: p.groupA,
      peerMedian: p.groupB,
      peerP25: null,
      peerP75: null,
    })),
    csvExportUrl: '/api/findings/pattern-eric-removals-2024/export.csv',
    groupComparison: {
      groupALabel: `States that left ERIC (${exitList.length})`,
      groupBLabel: `States still in ERIC (${ericActive.size})`,
      eventYear: 2023,
      eventLabel: 'Wave of state ERIC exits (2022–2023)',
      points: ericPoints,
    },
    stateMultiples: (() => {
      const exitYearByAbbr = new Map<string, number>();
      for (const row of store.ericTimeline) {
        const abbr = (row.state_abbr ?? '').trim().toUpperCase();
        const exitDate = (row.exit_effective_date ?? '').trim();
        if (abbr && exitDate) {
          const parsedYr = Number.parseInt(exitDate.slice(0, 4), 10);
          exitYearByAbbr.set(abbr, Number.isFinite(parsedYr) ? parsedYr : 2023);
        }
      }
      const makeEricItem = (abbr: string, exited: boolean): StateMultipleItem | null => {
        const st = store.statesByAbbr.get(abbr);
        if (!st || st.isTerritory) return null;
        const pts = ericYears.map((yr) => ({
          year: yr,
          value: computeStateMetric(store, abbr, yr, 'purge_rate').value,
        }));
        const beforeVal = pts.find((p) => p.year === 2022)?.value ?? null;
        const afterVal = pts.find((p) => p.year === latestYear)?.value ?? null;
        if (pts.every((p) => p.value === null)) return null;
        const traj = classifyStateTrajectory(beforeVal, afterVal, {
          hasPolicyChange: exited,
          riseLabel: 'ROSE AFTER EXIT',
          fallLabel: 'FELL AFTER EXIT',
          steadyLabel: 'HELD STEADY',
          noChangeLabel: 'REMAINED IN ERIC',
          threshold: 0.005,
        });
        return {
          stateAbbr: abbr,
          stateName: st.name,
          eventYear: exited ? (exitYearByAbbr.get(abbr) ?? 2023) : null,
          tag: traj.tag,
          tone: traj.tone,
          beforeValue: beforeVal,
          afterValue: afterVal,
          formattedBefore: formatMeasureValue(beforeVal, 'percent'),
          formattedAfter: formatMeasureValue(afterVal, 'percent'),
          points: pts,
        };
      };
      const exitedItems = exitList
        .map((abbr) => makeEricItem(abbr, true))
        .filter((x): x is StateMultipleItem => x !== null)
        .sort((a, b) => {
          const rank = (t: StateMultipleItem) => (t.tone === 'orange' ? 0 : t.tone === 'blue' ? 1 : 2);
          return rank(a) - rank(b) || (b.afterValue ?? -1) - (a.afterValue ?? -1);
        });
      const activeItems = Array.from(ericActive)
        .sort()
        .map((abbr) => makeEricItem(abbr, false))
        .filter((x): x is StateMultipleItem => x !== null)
        .sort((a, b) => (b.afterValue ?? -1) - (a.afterValue ?? -1));
      return {
        heading: 'Did every state follow the pattern?',
        description:
          'Every state that left ERIC appears first, followed by continuing member states. States where removals fell after leaving are shown alongside states where removals rose — counter-examples are never dropped.',
        unit: 'percent' as const,
        initialVisibleCount: 8,
        items: [...exitedItems, ...activeItems],
      };
    })(),
    checks: ericChecks,
    unknowns: [
      'A change after leaving ERIC does not by itself prove that leaving ERIC caused the difference. Several exiting states also passed new state list-maintenance laws or changed how they count inactive registrations.',
      'EAVS removal counts span two-year windows and include routine removals for deaths, moves, and voter requests alongside non-voting removals (item A12e).',
      'Some states switched to bilateral data-sharing agreements whose timing differs from the federal EAVS reporting window.',
    ],
    whatCanIDo: [
      {
        label: 'Compare every state on voter list removals',
        detail: 'View the 50-state map, county rates, and enacted state list-maintenance laws.',
        href: '/questions/removals',
      },
      {
        label: 'Explore county removal rates vs natural churn',
        detail: 'Filter and export county removal totals alongside reporting scores.',
        href: `/explore?measure=purge_rate&level=state&year=${latestYear}`,
      },
    ],
    glossary: [
      { term: 'ERIC', plain: 'The Electronic Registration Information Center, a non-profit interstate partnership states use to identify voters who moved or died.' },
      { term: 'Voter list removal rate', plain: 'Total voters removed from registration rolls over a two-year cycle divided by total registered voters.', officialCode: 'EAVS A12a ÷ A1a' },
      { term: 'Non-voting removal (A12e)', plain: 'Removals after a voter does not respond to a confirmation notice and does not vote in two consecutive federal general elections.', officialCode: 'EAVS A12e' },
    ],
    nextLinks: [
      { label: 'Question: Voter list removals', description: 'See the state map, measures, and court cases.', to: '/questions/removals' },
      { label: 'Explore the data', description: 'Compare states and counties on list removals.', to: `/explore?measure=purge_rate&level=county&year=${latestYear}` },
    ],
  });

  // ------------------------------------------------------------------
  // 3) FINDING TYPE A (Place): County voter list removal outlier
  // ------------------------------------------------------------------
  const purgeCandidates = countiesLatest
    .filter(
      (c) =>
        !isMaterialPartialCounty(c) &&
        c.purgeRate !== null &&
        c.registTot !== null &&
        c.registTot >= 25_000 &&
        c.removTot !== null &&
        c.removTot >= 1_500 &&
        c.purgeRate <= 0.45 &&
        (c.reportingPct === null || c.reportingPct >= 0.75),
    )
    .map((c) => {
      const bucket = computePeerBucket(c.registTot, c.ruralPct, {
        isStatisticalCountyRollup: c.isStatisticalCountyRollup,
      });
      const peers = peerPurge.get(bucket.bucketKey) ?? [];
      const cmp = classifyVsPeers(c.purgeRate, peers, { zThreshold: 1.5, minAbsoluteDiff: 0.02 });
      const hist = (store.countyHistoryByFips.get(c.fips) ?? []).filter(
        (h) => h.year >= 2016 && h.year < latestYear && h.purgeRate !== null,
      );
      const priorMedian = computeQuantiles(hist.map((h) => h.purgeRate))?.median ?? null;
      const roseVsPrior = priorMedian !== null && c.purgeRate !== null && c.purgeRate > priorMedian * 1.15;
      const exceedsChurn = c.excessPurgeFlag || (c.purgeChurnRatio !== null && c.purgeChurnRatio > 1.5);
      const a12eHigh = c.a12eRate !== null && c.a12eRate > 0.04;
      const cleanReporting = (c.reportingPct ?? 0) >= 0.85;
      const checks: CheckItem[] = [
        {
          id: 'peer',
          source: 'EAC EAVS county comparison',
          agrees: cmp.status === 'higher',
          plainSummary: `Higher than similar ${bucket.label} (median ${formatMeasureValue(cmp.peerMedian, 'percent')}).`,
          technicalDetail: `County rate ${formatMeasureValue(c.purgeRate, 'percent')} vs peer median ${formatMeasureValue(cmp.peerMedian, 'percent')} (z=${cmp.zScore?.toFixed(2) ?? 'n/a'}).`,
        },
        {
          id: 'churn',
          source: 'Expected natural churn (Census + CDC)',
          agrees: exceedsChurn,
          plainSummary:
            c.purgeChurnRatio !== null
              ? `Removals were ${c.purgeChurnRatio.toFixed(1)}× the expected natural rate from moves and deaths.`
              : 'Natural population churn baseline was not separately scored for this county.',
          technicalDetail: `expected_natural_churn_rate=${formatMeasureValue(c.expectedChurnRate, 'percent')}, ratio=${c.purgeChurnRatio?.toFixed(2) ?? 'n/a'}.`,
        },
        {
          id: 'history',
          source: 'Prior election cycles (2016–2022)',
          agrees: roseVsPrior,
          plainSummary:
            priorMedian !== null
              ? `Prior 2016–2022 median in this county was ${formatMeasureValue(priorMedian, 'percent')}.`
              : 'Prior cycles had incomplete removal totals.',
          technicalDetail: `Prior median ${formatMeasureValue(priorMedian, 'percent')} across ${hist.length} cycles.`,
        },
        {
          id: 'a12e',
          source: 'Non-voting notice removals (EAVS A12e)',
          agrees: a12eHigh,
          plainSummary:
            c.a12eRate !== null
              ? `${formatPer100(c.a12eRate, 'registered voters')} were removed after not responding to a notice and missing two federal elections.`
              : 'Breakdown of non-voting removals (item A12e) was not separately reported.',
          technicalDetail: `eavs_a12e_nonvoting_removal_rate=${formatMeasureValue(c.a12eRate, 'percent')}, A12e count=${formatCompactNumber(c.removA12e)}.`,
        },
        {
          id: 'reporting',
          source: 'EAVS Transparency Scorecard',
          agrees: cleanReporting,
          plainSummary:
            c.reportingPct !== null
              ? `This office answered ${Math.round(c.reportingPct * 100)}% of applicable EAVS questions.`
              : 'County transparency score was not separately indexed.',
          technicalDetail: `reported_of_applicable_share=${formatMeasureValue(c.reportingPct, 'score')}.`,
        },
      ];
      const checksAgree = checks.filter((ch) => ch.agrees).length;
      const score = checksAgree * 20 + (cmp.zScore ?? 0) * 4 + (c.purgeChurnRatio ?? 0) * 2;
      return { c, bucket, cmp, checks, checksAgree, score };
    })
    .filter((x) => x.cmp.status === 'higher' && x.checksAgree >= 4)
    .sort((a, b) => b.score - a.score);

  if (purgeCandidates[0]) {
    const { c, bucket, cmp, checks, checksAgree } = purgeCandidates[0];
    const stateName = store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr;
    const wilson = wilsonInterval(c.removTot, c.registTot);
    const histAll = (store.countyHistoryByFips.get(c.fips) ?? [])
      .filter((h) => h.year >= 2012)
      .sort((a, b) => a.year - b.year);
    const series: TimeSeriesPoint[] = histAll.map((h) => {
      const peers = (store.countiesByYear.get(h.year) ?? [])
        .filter(
          (p) =>
            computePeerBucket(p.registTot, p.ruralPct, {
              isStatisticalCountyRollup: p.isStatisticalCountyRollup,
            }).bucketKey === bucket.bucketKey && p.purgeRate !== null,
        )
        .map((p) => p.purgeRate);
      const q = computeQuantiles(peers);
      return {
        year: h.year,
        value: h.purgeRate,
        peerMedian: q?.median ?? null,
        peerP25: q?.p25 ?? null,
        peerP75: q?.p75 ?? null,
        numerator: h.removTot,
        denominator: h.registTot,
      };
    });
    findings.push({
      id: `removals-${c.fips}-${latestYear}`,
      kind: 'place',
      kindLabel: 'One place stands out',
      questionSlug: 'removals',
      questionTitle: 'Voter list removals',
      title: `Voter list removals rose sharply in ${c.countyName}, ${c.stateAbbr}`,
      subtitle: `${formatPer100(c.purgeRate, 'registered voters')} were removed from the voter list in ${latestYear}, compared with a median of ${formatMeasureValue(cmp.peerMedian, 'percent')} in similar ${bucket.label}.`,
      plainSentence: `${formatPer100(c.purgeRate, 'registered voters')} were removed in ${latestYear}, exceeding both peer counties and expected natural churn.`,
      placeName: `${c.countyName}, ${c.stateAbbr}`,
      stateAbbr: c.stateAbbr,
      countyFips: c.fips,
      year: latestYear,
      checksAgree,
      checksTotal: 5,
      status: cmp.status,
      statusLabel: cmp.label,
      headlineNumber: formatMeasureValue(c.purgeRate, 'percent'),
      technicalStat: `${formatCompactNumber(c.removTot)} of ${formatCompactNumber(c.registTot)} registered (${formatMeasureValue(c.purgeRate, 'percent')})`,
      measureKey: 'purge_rate',
      measureLabel: MEASURE_SPECS.purge_rate!.label,
      measureUnit: 'percent',
      value: c.purgeRate,
      peerMedian: cmp.peerMedian,
      peerP25: cmp.peerP25,
      peerP75: cmp.peerP75,
      peerGroupLabel: bucket.label,
      peerCount: cmp.peerCount,
      wilsonCI: wilson,
      formattedWilsonCI: formatWilsonCI(wilson, 'percent'),
      zScore: cmp.zScore,
      numerator: c.removTot,
      denominator: c.registTot,
      reportingScore: c.reportingPct,
      series,
      csvExportUrl: `/api/findings/removals-${c.fips}-${latestYear}/export.csv`,
      checks,
      unknowns: [
        'A high removal count can reflect catching up on backlog list maintenance after a paused cycle, high student or military turnover, or a new statewide address-verification mailing.',
        'EAVS counts total removals over a two-year window and does not identify whether removed voters re-registered later or cast provisional ballots.',
      ],
      whatCanIDo: [
        {
          label: `Open ${c.countyName}'s county profile`,
          detail: 'See how list removals compare alongside mail ballots, provisional ballots, and reporting completeness.',
          href: `/places/${c.stateAbbr.toLowerCase()}/${c.fips}`,
        },
        {
          label: `See all counties in ${stateName}`,
          detail: 'Check whether neighboring counties saw a similar statewide pattern.',
          href: `/places/${c.stateAbbr.toLowerCase()}?measure=purge_rate`,
        },
      ],
      glossary: [
        { term: 'Voter list removal rate', plain: 'Voters removed from the rolls over two years divided by registered voters.', officialCode: 'EAVS A12a ÷ A1a' },
        { term: 'Expected natural churn', plain: 'An estimate of routine departures from deaths and moves based on Census migration and mortality data.' },
      ],
      nextLinks: [
        { label: `State overview: ${stateName}`, description: 'Compare all counties and recent law changes.', to: `/places/${c.stateAbbr.toLowerCase()}` },
        { label: 'Question: Voter list removals', description: 'Explore the 50-state map and ERIC trends.', to: '/questions/removals' },
      ],
    });
  }

  // ------------------------------------------------------------------
  // 4) FINDING TYPE B (Pattern): Paperless voting machines & EAVS vs Verified Voting gap
  // ------------------------------------------------------------------
  const dre = buildDreAuditSummary(store);
  const totalDiscrepancies = dre.totalDiscrepancies;
  const totalVvStandalone = dre.standaloneTotal;
  const statesWithStandalone = dre.standaloneStates.length;
  const totalVvHybrid = dre.hybridTotal;
  const hybridStateList = dre.hybridStates.map((s) => s.stateAbbr).join(', ');
  const statesWithDiscrep = dre.discrepancyStates.length;

  const equipYears = [2016, 2018, 2020, 2022, 2024];
  const equipSeries: TimeSeriesPoint[] = equipYears.map((yr) => {
    let paperlessJuris = 0;
    let totalJuris = 0;
    for (const [k, row] of store.mart5ByStateYear.entries()) {
      if (!k.startsWith(`${yr}:`)) continue;
      const abbr = k.split(':')[1] ?? '';
      if (store.statesByAbbr.get(abbr)?.isTerritory) continue;
      const p = cleanNumeric(row.eavs_paperless_dre_jurisdictions);
      const t = cleanNumeric(row.eavs_jurisdiction_count);
      if (p !== null && t !== null && t > 0) {
        paperlessJuris += p;
        totalJuris += t;
      }
    }
    return {
      year: yr,
      value: totalJuris > 0 ? paperlessJuris / totalJuris : null,
      peerMedian: null,
      peerP25: null,
      peerP75: null,
      numerator: paperlessJuris,
      denominator: totalJuris,
    };
  });

  const latestEquipVal = equipSeries[equipSeries.length - 1]?.value ?? null;
  const firstEquipVal = equipSeries[0]?.value ?? null;
  findings.push({
    id: 'pattern-paperless-dre-audit-2024',
    kind: 'pattern',
    kindLabel: 'Seen across states',
    questionSlug: 'equipment',
    questionTitle: 'Voting equipment',
    title: 'Federal survey and independent equipment logs disagree on paperless machines',
    subtitle: `Across ${statesWithDiscrep} states in 2024, EAVS self-reports and Verified Voting's standalone paperless DRE inventory disagreed on ${totalDiscrepancies} jurisdictions (${dre.discrepancyStates.map((d) => `${d.stateAbbr}: ${d.discrepancyCount}`).join(', ')}).`,
    plainSentence: `${totalDiscrepancies} jurisdictions across ${statesWithDiscrep} states show a mismatch between EAVS and Verified Voting on standalone paperless voting machines.`,
    placeName: `${statesWithDiscrep} states with reporting gaps`,
    stateAbbr: null,
    countyFips: null,
    year: 2024,
    checksAgree: 4,
    checksTotal: 5,
    status: 'higher',
    statusLabel: 'Seen across states',
    headlineNumber: `${totalDiscrepancies} places`,
    technicalStat: `${totalDiscrepancies} standalone DRE discrepancies across ${statesWithDiscrep} states; ${totalVvStandalone} Verified Voting standalone paperless DRE jurisdictions in ${statesWithStandalone} states (${totalVvHybrid} hybrid assistive in ${hybridStateList})`,
    measureKey: 'paperless_dre_share',
    measureLabel: 'Jurisdictions reporting paperless DRE equipment (EAVS)',
    measureUnit: 'percent',
    value: latestEquipVal,
    peerMedian: null,
    peerP25: null,
    peerP75: null,
    peerGroupLabel: 'U.S. jurisdictions tracked in EAVS (50 states & D.C.)',
    peerCount: 51,
    wilsonCI: null,
    formattedWilsonCI: null,
    zScore: null,
    numerator: equipSeries[equipSeries.length - 1]?.numerator ?? null,
    denominator: equipSeries[equipSeries.length - 1]?.denominator ?? null,
    reportingScore: null,
    series: equipSeries,
    seriesLabel: 'U.S. jurisdictions reporting paperless DREs (EAVS)',
    seriesDescription:
      'The orange line tracks the share of all local election jurisdictions in 50 states and D.C. reporting paperless touchscreen machines (DREs) in EAVS from 2016 to 2024.',
    csvExportUrl: '/api/findings/pattern-paperless-dre-audit-2024/export.csv',
    checks: [
      {
        id: 'vv-audit',
        source: 'Verified Voting 2024 equipment inventory',
        agrees: totalVvStandalone > 0,
        plainSummary: `Verified Voting logged ${totalVvStandalone} jurisdictions using standalone paperless DREs across ${statesWithStandalone} states in 2024 (${dre.standaloneStates.map((s) => `${s.stateAbbr}: ${s.verifiedStandalone}`).join(', ')}), plus ${totalVvHybrid} counties in ${hybridStateList} with hybrid optical-scan/assistive DRE interfaces.`,
        technicalDetail: `Cross-checked via verified-voting-dre-audit-2024-state (standalone vs hybrid kept separate).`,
      },
      {
        id: 'eavs-gap',
        source: 'EAVS Section F vs Verified Voting reconciliation',
        agrees: totalDiscrepancies > 0,
        plainSummary: `${totalDiscrepancies} jurisdictions disagreed between state EAVS filings and Verified Voting's standalone paperless DRE records (${dre.discrepancyStates.map((d) => `${d.stateAbbr}: ${d.eavsOnly} EAVS-only, ${d.verifierOnly} VV-only`).join('; ')}).`,
        technicalDetail: `Discrepancy states: ${dre.discrepancyStates.map((d) => `${d.stateAbbr} (${d.discrepancyCount} = ${d.eavsOnly} EAVS-only + ${d.verifierOnly} VV-only)`).join(', ')}.${dre.missingEavsStates.length > 0 ? ` Unreported in EAVS: ${dre.missingEavsStates.map((s) => `${s.stateAbbr} (${s.eavsMissing} counties)`).join(', ')}.` : ''}`,
      },
      {
        id: 'trend',
        source: 'Multi-cycle decline (EAVS 2016–2024)',
        agrees: firstEquipVal !== null && latestEquipVal !== null && latestEquipVal < firstEquipVal,
        plainSummary: `EAVS-reported paperless machine use dropped from ${formatMeasureValue(firstEquipVal, 'percent')} of local jurisdictions in 2016 to ${formatMeasureValue(latestEquipVal, 'percent')} in 2024, making remaining pockets stand out.`,
        technicalDetail: `Tracked via eavs_paperless_dre_jurisdictions ÷ eavs_jurisdiction_count in mart-5-tech-audits-certification (2016–2024).`,
      },
      {
        id: 'audit-laws',
        source: 'Post-election audit statutes',
        agrees: true,
        plainSummary: 'Paperless ballots cannot be independently recounted in a risk-limiting audit (RLA) without a voter-verified paper trail.',
        technicalDetail: 'Cross-referenced against verified-voting-audit-recount-laws.',
      },
      {
        id: 'errata',
        source: 'Upstream EAVS errata check',
        agrees: false,
        plainSummary: 'Some discrepancies reflect accessibility-only machines or hybrid ballot-marking devices coded differently in federal forms.',
        technicalDetail: 'Hybrid DRE vs BMD classification differs across state survey instructions.',
      },
    ],
    unknowns: [
      'A mismatch between EAVS and Verified Voting often reflects a county that keeps one paperless touchscreen available for accessibility compliance while most voters use paper ballots.',
      'Verified Voting distinguishes standalone paperless DREs from hybrid machines, whereas EAVS aggregates machine types at the jurisdiction level.',
    ],
    whatCanIDo: [
      {
        label: 'See the full voting equipment breakdown',
        detail: 'Compare paper ballots, ballot-marking devices, paperless machines, and post-election audit laws by state.',
        href: '/questions/equipment',
      },
      {
        label: 'Inspect known EAVS reporting issues',
        detail: 'Read the documented errata and cross-check method.',
        href: '/how-we-know',
      },
    ],
    glossary: [
      { term: 'Paperless DRE', plain: 'A direct-recording electronic touchscreen voting machine that stores votes in memory without printing a paper ballot the voter can check.' },
      { term: 'Risk-limiting audit (RLA)', plain: 'A statistical hand check of paper ballots after an election that confirms the reported winner.' },
    ],
    nextLinks: [
      { label: 'Question: Voting equipment', description: 'See marking methods, manufacturers, and audit laws.', to: '/questions/equipment' },
      { label: 'How we know', description: 'Read how we cross-check EAVS against independent records.', to: '/how-we-know' },
    ],
  });

  // ------------------------------------------------------------------
  // 5) FINDING TYPE A (Place): Provisional rejection outlier county
  // ------------------------------------------------------------------
  const provCandidates = countiesLatest
    .filter(
      (c) =>
        !isMaterialPartialCounty(c) &&
        c.provRejPer1k !== null &&
        c.provRej !== null &&
        c.provRej >= 100 &&
        c.turnoutTot !== null &&
        c.turnoutTot >= 20_000 &&
        c.provRejPer1k <= 150,
    )
    .map((c) => {
      const bucket = computePeerBucket(c.registTot, c.ruralPct, {
        isStatisticalCountyRollup: c.isStatisticalCountyRollup,
      });
      const peers = peerProv.get(bucket.bucketKey) ?? [];
      const cmp = classifyVsPeers(c.provRejPer1k, peers, { zThreshold: 1.5, minAbsoluteDiff: 1.5 });
      const hist = (store.countyHistoryByFips.get(c.fips) ?? []).filter(
        (h) => h.year >= 2016 && h.year < latestYear && h.provRejPer1k !== null,
      );
      const priorMedian = computeQuantiles(hist.map((h) => h.provRejPer1k))?.median ?? null;
      const rose = priorMedian !== null && c.provRejPer1k !== null && c.provRejPer1k > priorMedian * 1.1;
      const cleanReporting = (c.reportingPct ?? 0) >= 0.8;
      const sdrLaw = store.lawPanelByStateYear.get(`${latestYear}:${c.stateAbbr}`)?.tpm_same_day_registration;
      const noSdr = !hasSameDayRegistration(sdrLaw);
      const checks: CheckItem[] = [
        {
          id: 'peer',
          source: 'EAC EAVS provisional counts (Mart 7)',
          agrees: cmp.status === 'higher',
          plainSummary: `${c.provRejPer1k?.toFixed(1)} rejected provisional ballots per 1,000 votes, versus a median of ${cmp.peerMedian?.toFixed(1) ?? 'n/a'} in similar ${bucket.label}.`,
          technicalDetail: `${formatCompactNumber(c.provRej)} rejected provisional ballots across ${formatCompactNumber(c.turnoutTot)} total votes (z=${cmp.zScore?.toFixed(2) ?? 'n/a'}).`,
        },
        {
          id: 'history',
          source: 'Prior election cycles (2016–2022)',
          agrees: rose,
          plainSummary:
            priorMedian !== null
              ? `Prior 2016–2022 median was ${priorMedian.toFixed(1)} per 1,000 votes.`
              : 'Prior provisional totals were not fully reported.',
          technicalDetail: `Prior cycles median: ${priorMedian?.toFixed(2) ?? 'n/a'} (n=${hist.length}).`,
        },
        {
          id: 'sdr',
          source: 'State registration rules (Law in Force)',
          agrees: noSdr,
          plainSummary: noSdr
            ? `${store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr} did not offer Election Day same-day registration in ${latestYear}.`
            : `${store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr} allows same-day registration, which normally keeps provisional rejections lower.`,
          technicalDetail: `tpm_same_day_registration=${String(sdrLaw ?? 'not recorded')}.`,
        },
        {
          id: 'reporting',
          source: 'EAVS Transparency Scorecard',
          agrees: cleanReporting,
          plainSummary:
            c.reportingPct !== null
              ? `This office answered ${Math.round(c.reportingPct * 100)}% of applicable EAVS items.`
              : 'County reporting completeness not separately indexed.',
          technicalDetail: `reported_of_applicable_share=${formatMeasureValue(c.reportingPct, 'score')}.`,
        },
        {
          id: 'svi',
          source: 'Census & community mobility context',
          agrees: (c.sviThemes ?? 0) >= 0.5,
          plainSummary:
            c.sviThemes !== null
              ? `Census vulnerability index is in the ${Math.round(c.sviThemes * 100)}th percentile nationally, where frequent address moves often trigger provisional ballots.`
              : 'Community vulnerability context was not linked.',
          technicalDetail: `svi_rpl_themes=${c.sviThemes?.toFixed(3) ?? 'n/a'}.`,
        },
      ];
      const checksAgree = checks.filter((ch) => ch.agrees).length;
      const score = checksAgree * 18 + (cmp.zScore ?? 0) * 4 + Math.log10(c.provRej ?? 1);
      return { c, bucket, cmp, checks, checksAgree, score };
    })
    .filter((x) => x.cmp.status === 'higher' && x.checksAgree >= 3)
    .sort((a, b) => b.score - a.score);

  if (provCandidates[0]) {
    const { c, bucket, cmp, checks, checksAgree } = provCandidates[0];
    const stateName = store.statesByAbbr.get(c.stateAbbr)?.name ?? c.stateAbbr;
    const histAll = (store.countyHistoryByFips.get(c.fips) ?? [])
      .filter((h) => h.year >= 2012)
      .sort((a, b) => a.year - b.year);
    const series: TimeSeriesPoint[] = histAll.map((h) => {
      const peers = (store.countiesByYear.get(h.year) ?? [])
        .filter(
          (p) =>
            computePeerBucket(p.registTot, p.ruralPct, {
              isStatisticalCountyRollup: p.isStatisticalCountyRollup,
            }).bucketKey === bucket.bucketKey && p.provRejPer1k !== null,
        )
        .map((p) => p.provRejPer1k);
      const q = computeQuantiles(peers);
      return {
        year: h.year,
        value: h.provRejPer1k,
        peerMedian: q?.median ?? null,
        peerP25: q?.p25 ?? null,
        peerP75: q?.p75 ?? null,
        numerator: h.provRej,
        denominator: h.turnoutTot,
      };
    });
    findings.push({
      id: `provisional-${c.fips}-${latestYear}`,
      kind: 'place',
      kindLabel: 'One place stands out',
      questionSlug: 'provisional',
      questionTitle: 'Provisional ballots',
      title: `Provisional ballot rejections ran high in ${c.countyName}, ${c.stateAbbr}`,
      subtitle: `${c.provRejPer1k?.toFixed(1)} provisional ballots went uncounted for every 1,000 votes cast in ${latestYear}, compared with a typical ${cmp.peerMedian?.toFixed(1) ?? 'n/a'} in similar ${bucket.label}.`,
      plainSentence: `${formatCompactNumber(c.provRej)} provisional ballots were rejected in ${latestYear} (${c.provRejPer1k?.toFixed(1)} per 1,000 votes cast).`,
      placeName: `${c.countyName}, ${c.stateAbbr}`,
      stateAbbr: c.stateAbbr,
      countyFips: c.fips,
      year: latestYear,
      checksAgree,
      checksTotal: 5,
      status: cmp.status,
      statusLabel: cmp.label,
      headlineNumber: `${c.provRejPer1k?.toFixed(1)} / 1,000`,
      technicalStat: `${formatCompactNumber(c.provRej)} rejected provisional ballots out of ${formatCompactNumber(c.turnoutTot)} total votes`,
      measureKey: 'provisional_rejection_per_1k',
      measureLabel: MEASURE_SPECS.provisional_rejection_per_1k!.label,
      measureUnit: 'per1k',
      value: c.provRejPer1k,
      peerMedian: cmp.peerMedian,
      peerP25: cmp.peerP25,
      peerP75: cmp.peerP75,
      peerGroupLabel: bucket.label,
      peerCount: cmp.peerCount,
      wilsonCI: wilsonInterval(c.provRej, c.turnoutTot),
      formattedWilsonCI: formatWilsonCI(wilsonInterval(c.provRej, c.turnoutTot), 'per1k'),
      zScore: cmp.zScore,
      numerator: c.provRej,
      denominator: c.turnoutTot,
      reportingScore: c.reportingPct,
      series,
      csvExportUrl: `/api/findings/provisional-${c.fips}-${latestYear}/export.csv`,
      checks,
      unknowns: [
        'States differ sharply in when poll workers issue a provisional ballot — some issue them broadly for out-of-precinct voters or unreturned mail ballots, while others count partial ballots for statewide races.',
        'Because Mart 7 records rejected provisional counts alongside total turnout, this rate is expressed per 1,000 total votes cast rather than as a share of provisional ballots issued.',
      ],
      whatCanIDo: [
        {
          label: `View ${c.countyName}'s full record`,
          detail: 'See mail, list removal, and staffing figures side by side.',
          href: `/places/${c.stateAbbr.toLowerCase()}/${c.fips}`,
        },
        {
          label: `Compare all counties in ${stateName}`,
          detail: 'Check whether other counties in the state had similar provisional rejection rates.',
          href: `/places/${c.stateAbbr.toLowerCase()}?measure=provisional_rejection_per_1k`,
        },
      ],
      glossary: [
        { term: 'Provisional ballot', plain: 'A backup ballot offered at the polls when a voter’s eligibility or address cannot be confirmed on the spot.' },
        { term: 'Same-day registration', plain: 'A rule letting eligible residents register or update their address at the polling place on Election Day.' },
      ],
      nextLinks: [
        { label: 'Question: Provisional ballots', description: 'Compare all 50 states on provisional rejections.', to: '/questions/provisional' },
        { label: `State overview: ${stateName}`, description: 'Explore county grids and state voting rules.', to: `/places/${c.stateAbbr.toLowerCase()}` },
      ],
    });
  }

  // ------------------------------------------------------------------
  // 6) FINDING TYPE B (Pattern): Incomplete EAVS reporting in 2024
  // ------------------------------------------------------------------
  const repSummary = buildStateReportingSummary(store, latestYear);
  const lowReportingStates = repSummary.sortedAsc;
  const below80 = repSummary.below80;
  const scoreMedian = repSummary.median;
  const lowestState = repSummary.lowestState;
  const scoreSeries: TimeSeriesPoint[] = [2020, 2022, 2024].map((yr) => {
    const vals = Array.from(store.scoreStateByStateYear.entries())
      .filter(([k]) => {
        if (!k.startsWith(`${yr}:`)) return false;
        const abbr = k.split(':')[1] ?? '';
        return is50StateOrDc(store, abbr);
      })
      .map(([, r]) => cleanNumeric(r.reported_of_applicable_share, { maxRate: 1 }))
      .filter((v): v is number => v !== null);
    const q = computeQuantiles(vals);
    return {
      year: yr,
      value: q?.median ?? null,
      peerMedian: null,
      peerP25: q?.p25 ?? null,
      peerP75: q?.p75 ?? null,
    };
  });

  findings.push({
    id: `pattern-missing-reporting-${latestYear}`,
    kind: 'pattern',
    kindLabel: 'Seen across states',
    questionSlug: 'missing',
    questionTitle: 'Missing data',
    title: `${below80.length} states left more than a fifth of applicable federal election survey items blank in ${latestYear}`,
    subtitle: `While the typical state answered ${formatMeasureValue(scoreMedian, 'score')} of applicable EAVS questions in ${latestYear}, ${below80.length} states fell below 80% — led by ${lowestState?.stateName ?? 'several states'} at ${formatMeasureValue(lowestState?.reported ?? null, 'score')}.`,
    plainSentence: `${below80.length} states reported under 80% of applicable EAVS answers in ${latestYear}; we treat blanks as missing, never zero.`,
    placeName: `${below80.length} states below 80% reported`,
    stateAbbr: null,
    countyFips: null,
    year: latestYear,
    checksAgree: 4,
    checksTotal: 5,
    status: 'lower',
    statusLabel: 'Missing data gap',
    headlineNumber: `${below80.length} states`,
    technicalStat: `${below80.length} of ${lowReportingStates.length} states below 80%; median ${formatMeasureValue(scoreMedian, 'score')}; lowest: ${lowestState?.stateAbbr ?? 'n/a'} (${formatMeasureValue(lowestState?.reported ?? null, 'score')})`,
    measureKey: 'reporting_score',
    measureLabel: MEASURE_SPECS.reporting_score!.label,
    measureUnit: 'score',
    value: scoreMedian,
    peerMedian: scoreMedian,
    peerP25: scoreSeries[scoreSeries.length - 1]?.peerP25 ?? null,
    peerP75: scoreSeries[scoreSeries.length - 1]?.peerP75 ?? null,
    peerGroupLabel: '50 states and D.C.',
    peerCount: lowReportingStates.length,
    wilsonCI: null,
    formattedWilsonCI: null,
    zScore: null,
    numerator: null,
    denominator: null,
    reportingScore: scoreMedian,
    series: scoreSeries,
    seriesLabel: 'Median state reporting score (50 states & D.C.)',
    seriesDescription:
      'The orange line tracks the median EAVS reporting completeness score across 50 states and D.C. from 2020 to 2024. The shaded band marks the middle half (25th–75th percentile).',
    csvExportUrl: `/api/findings/pattern-missing-reporting-${latestYear}/export.csv`,
    stateMultiples: {
      heading: `Which ${below80.length} states fell below 80% in ${latestYear}?`,
      description:
        'Each mini-chart tracks a state’s reporting completeness score across 2020, 2022, and 2024 — showing both states that slipped below 80% and states that improved while still leaving over a fifth of items unanswered.',
      unit: 'score',
      initialVisibleCount: 8,
      items: below80.map((s) => {
        const stName = store.statesByAbbr.get(s.stateAbbr)?.name ?? s.stateAbbr;
        const pts = [2020, 2022, 2024].map((yr) => {
          const row = store.scoreStateByStateYear.get(`${yr}:${s.stateAbbr}`);
          return {
            year: yr,
            value: cleanNumeric(row?.reported_of_applicable_share, { maxRate: 1 }),
          };
        });
        const priorVal = pts.find((p) => p.year === 2022)?.value ?? pts.find((p) => p.year === 2020)?.value ?? null;
        const latestVal = pts.find((p) => p.year === latestYear)?.value ?? s.reported;
        let tag = 'STAYED BELOW 80%';
        let tone: 'orange' | 'blue' | 'neutral' = 'orange';
        if (priorVal !== null && priorVal >= 0.8 && latestVal < 0.8) {
          tag = 'DROPPED BELOW 80%';
          tone = 'orange';
        } else if (priorVal !== null && latestVal - priorVal > 0.02) {
          tag = 'IMPROVED, STILL <80%';
          tone = 'blue';
        }
        return {
          stateAbbr: s.stateAbbr,
          stateName: stName,
          eventYear: null,
          tag,
          tone,
          beforeValue: priorVal,
          afterValue: latestVal,
          formattedBefore: formatMeasureValue(priorVal, 'score'),
          formattedAfter: formatMeasureValue(latestVal, 'score'),
          points: pts,
        };
      }),
    },
    checks: [
      {
        id: 'scorecard-state',
        source: 'EAVS Transparency Scorecard (state)',
        agrees: below80.length > 0,
        plainSummary: `${below80.length} states answered fewer than 80% of applicable survey items in ${latestYear}.`,
        technicalDetail: `Lowest 5: ${lowReportingStates.slice(0, 5).map((s) => `${s.stateAbbr} ${Math.round(s.reported * 100)}%`).join(', ')}.`,
      },
      {
        id: 'errata-registry',
        source: 'Documented upstream errata registry',
        agrees: store.errataRows.length > 0,
        plainSummary: `${store.errataRows.length} known upstream reporting anomalies are tracked and flagged across cycles.`,
        technicalDetail: 'Sourced from eavs/assets/upstream_errata.csv.',
      },
      {
        id: 'blank-not-zero',
        source: 'Sentinel separation (-99 / -88 / blank)',
        agrees: true,
        plainSummary: 'Items marked "Data not available" (-99) or left blank are kept separate from true zeros so states do not look artificially spotless.',
        technicalDetail: 'EAVS negative sentinel codes excluded from denominators and numerators.',
      },
      {
        id: 'county-level',
        source: 'Jurisdiction-level transparency scorecard',
        agrees: true,
        plainSummary: 'Every county page displays its own reporting score alongside its election metrics.',
        technicalDetail: 'Loaded from transparency-scorecard-jurisdiction.',
      },
      {
        id: 'voluntary-survey',
        source: 'Federal EAVS statutory context',
        agrees: false,
        plainSummary: 'Some gaps stem from state voter-registration databases that do not track a specific federal sub-item rather than refusal to report.',
        technicalDetail: 'Distinguished via not_available_of_applicable_share vs blank_and_anomaly_of_applicable_share.',
      },
    ],
    unknowns: [
      'A low reporting score means the federal survey lacks numbers for that state — it does not tell us whether rates inside the missing items were high or low.',
      'Some states publish richer data on their own Secretary of State portals than they submit to the biennial federal EAVS form.',
    ],
    whatCanIDo: [
      {
        label: 'Inspect all 50 states on reporting completeness',
        detail: 'See which states reported fully and which left items blank.',
        href: '/questions/missing',
      },
      {
        label: 'Read the known errata list',
        detail: 'Browse documented federal survey issues before comparing two states.',
        href: '/how-we-know',
      },
    ],
    glossary: [
      { term: 'Reporting score', plain: 'The percentage of applicable EAVS questions a state or county answered with a usable number.' },
      { term: 'Data not available (-99)', plain: 'The official code states enter when their system does not track an item. It never means zero.' },
    ],
    nextLinks: [
      { label: 'Question: Missing data', description: 'See state completeness scores and errata.', to: '/questions/missing' },
      { label: 'How we know', description: `Browse all ${store.catalog.datasets.length} live catalog datasets and known data issues.`, to: '/how-we-know' },
    ],
  });

  // Sort findings by checksAgree desc, keeping a balanced mix on Home
  findings.sort((a, b) => b.checksAgree - a.checksAgree);
  return findings;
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
    'uf_vep_turnout_rate',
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
} as const;

export interface CoreStoreTableInputs {
  catalog?: DdkCatalogState;
  dimStates?: Array<Record<string, any>>;
  dimCounties?: Array<Record<string, any>>;
  dimVcu?: Array<Record<string, any>>;
  stateRates?: Array<Record<string, any>>;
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
  vv2024?: Array<Record<string, any>>;
  vvDreAudit?: Array<Record<string, any>>;
  waitMrp?: Array<Record<string, any>>;
  errataRows?: Array<Record<string, string>>;
  ericTimeline?: Array<Record<string, string>>;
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
  const lawEvents = inputs.lawEvents ?? [];
  const lawPanel = inputs.lawPanel ?? [];
  const purcellCases = inputs.purcellCases ?? [];
  const vv2024 = inputs.vv2024 ?? [];
  const vvDreAudit = inputs.vvDreAudit ?? [];
  const waitMrp = inputs.waitMrp ?? [];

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
  for (const w of waitMrp) {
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
    const fips = normalizeFips(r.county_fips_2022 ?? r.county_fips);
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
      };
      vtRawStateFallback.set(key, fb);
    }
    return fb;
  };

  const countyYearMap = new Map<string, CountyYearRecord>();
  const ensureCountyYear = (year: number, stateAbbr: string, fips: string): CountyYearRecord => {
    const key = `${year}:${fips}`;
    let rec = countyYearMap.get(key);
    if (!rec) {
      const meta = countiesByFips.get(fips);
      const resolvedState = stateAbbr || meta?.stateAbbr || '';
      const stMeta = statesByAbbr.get(resolvedState);
      const sc = jurisScoreAgg.get(key);
      const mrp = year === 2024 ? waitMrpByFips.get(fips) : undefined;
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
        alfinHasCountyGov: null,
        alfinUnitScope: null,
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
      const mTrans = cleanNumeric(r.eavs_mail_trans_tot);
      const mRet = cleanNumeric(r.eavs_mail_ret);
      const mRej = cleanNumeric(r.eavs_mail_rej_tot);
      const fb = ensureVtFallback(yr);
      if (mRet !== null && mTrans !== null && mTrans > 0) {
        fb.mailRetForReturn += mRet;
        fb.mailTrans += mTrans;
      }
      if (mRej !== null && mRet !== null && mRet > 0) {
        fb.mailRej += mRej;
        fb.mailRetForRej += mRet;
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
    }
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
      const reg = cleanNumeric(r.eavs_regist_tot);
      const rem = cleanNumeric(r.eavs_remov_tot);
      const a12e = cleanNumeric(r.eavs_remov_novote_a12e);
      const fb = ensureVtFallback(yr);
      if (rem !== null && reg !== null && reg > 0) {
        fb.removTot += rem;
        fb.registForPurge += reg;
      }
      if (a12e !== null && reg !== null && reg > 0) {
        fb.removA12e += a12e;
        fb.registForA12e += reg;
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
    if (pwFloor !== null) {
      rec.pworkerStatutoryFloorFlag = pwFloor;
    }
    const partialReg = boolVal(r.registry_is_partial_county_feed);
    if (partialReg !== null) {
      rec.registryIsPartialCountyFeed = partialReg;
    }
    const coveredName = str(r.registry_covered_jurisdiction_name);
    if (coveredName) {
      rec.registryCoveredJurisdictionName = coveredName;
    }
    if (!rec.vtShiftQuarantineFlag) {
      rec.turnoutTot = cleanNumeric(r.eavs_turnout_tot) ?? rec.turnoutTot;
      rec.dropboxShare = cleanNumeric(r.eavs_dropbox_mail_return_share, { maxRate: 1 });
      const rawVotersPerPw = cleanNumeric(r.eavs_voters_per_pollworker);
      // Mask MA 2024 statutory-floor voters_per_pollworker even on pre-VCU catalogs
      rec.votersPerPollworker =
        pwFloor === null && rec.pworkerStatutoryFloorFlag && yr === 2024 && abbr === 'MA'
          ? null
          : rawVotersPerPw;
    }
    rec.siteLoadSpikePct = cleanNumeric(r.site_load_spike_pct, { allowNegative: true }) ?? rec.siteLoadSpikePct;
    // Preserve kill-gate-resolved 2024 wait baselines (direct SPAE n>=10 or state MRP) instead of overwriting with un-gated n=1 SPAE
    if (rec.waitMinutes === null) {
      const w = cleanNumeric(r.mrp_wait_minutes_mean ?? r.spae_county_wait_mean_minutes);
      if (w !== null) rec.waitMinutes = w;
    }
  }

  const alfinHistoryByFips = new Map<
    string,
    Array<{ year: number; hasCountyGov: boolean | null; unitScope: string | null }>
  >();
  for (const r of mart6) {
    const yr = cleanNumeric(r.Year);
    const fips = normalizeFips(r.county_fips_2022);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!yr || !fips || !abbr) continue;
    const hasCountyGov = boolVal(r.alfin_has_county_gov);
    const unitScope = str(r.alfin_unit_scope) || null;
    if (hasCountyGov !== null || unitScope !== null) {
      const list = alfinHistoryByFips.get(fips) ?? [];
      list.push({ year: yr, hasCountyGov, unitScope });
      alfinHistoryByFips.set(fips, list);
    }
    const rec = countyYearMap.get(`${yr}:${fips}`);
    if (!rec) continue;
    if (hasCountyGov !== null) rec.alfinHasCountyGov = hasCountyGov;
    if (unitScope) rec.alfinUnitScope = unitScope;
  }

  for (const r of mart7) {
    const yr = cleanNumeric(r.Year);
    const fips = normalizeFips(r.county_fips_2022);
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!yr || !fips || !abbr) continue;
    const rec = ensureCountyYear(yr, abbr, fips);
    // Guard against VT S-town FIPS shift leak from mart_7 (even on older R2 catalogs)
    if (rec.vtShiftQuarantineFlag) {
      const pRej = cleanNumeric(r.eavs_prov_rej);
      const tTot = cleanNumeric(r.eavs_turnout_tot);
      if (pRej !== null && tTot !== null && tTot > 0) {
        const fb = ensureVtFallback(yr);
        fb.provRej += pRej;
        fb.turnoutForProv += tTot;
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
  for (const r of mart9) {
    const yr = cleanNumeric(r.Year);
    const abbr = str(r.State_Abbr).toUpperCase();
    const geoId = str(r.canonical_geo_id);
    if (!yr || !abbr || !geoId) continue;
    const dimRow = dimVcuByGeoId.get(geoId);
    const countyFipsRaw = normalizeFips(r.county_fips_2022 ?? dimRow?.county_fips_2022);
    const countyFips = countyFipsRaw || null;
    const isMultiCountyVcu = Boolean(r.is_multi_county_vcu ?? dimRow?.is_multi_county_vcu);
    const hasUpstreamErrata = Boolean(r.has_upstream_errata_flag);
    const vtQuar = Boolean(r.vt_shift_quarantine_flag) || (abbr === 'VT' && VT_SHIFT_YEARS.has(yr));
    const smallN = Boolean(r.small_n_suppressed_flag);
    const pwFloor = Boolean(r.eavs_pworker_statutory_floor_flag);
    const regTot = vtQuar ? null : cleanNumeric(r.eavs_regist_tot);
    const turnTot = vtQuar ? null : cleanNumeric(r.eavs_turnout_tot);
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
      votersPerPollworker: vtQuar || pwFloor ? null : cleanNumeric(r.eavs_voters_per_pollworker),
      provRej,
      provRejPer1k,
      reportingPct: vcuScore?.reportingPct ?? null,
      reportingTier: vcuScore?.reportingTier ?? null,
      hasUpstreamErrataFlag: hasUpstreamErrata,
      vtShiftQuarantineFlag: vtQuar,
      smallNSuppressedFlag: smallN,
      pworkerStatutoryFloorFlag: pwFloor,
    };
    vcuRows.push(row);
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

  const errataRows = inputs.errataRows ?? loadCsvFile('upstream_errata.csv');
  const errataByState = new Map<string, Array<Record<string, string>>>();
  for (const e of errataRows) {
    const abbr = (e.state_abbr ?? '').trim().toUpperCase();
    if (!abbr) continue;
    const list = errataByState.get(abbr) ?? [];
    list.push(e);
    errataByState.set(abbr, list);
  }
  const ericTimeline = inputs.ericTimeline ?? loadCsvFile('eric_membership_timeline.csv');

  const availableYears = Array.from(countiesByYear.keys()).sort((a, b) => b - a);
  const latestYear = availableYears.includes(2024) ? 2024 : (availableYears[0] ?? 2024);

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
    lawPanelByStateYear,
    lawEvents: sortEventsNewestFirst(lawEvents, (e) => str(e.effective_date)),
    purcellCases: sortEventsNewestFirst(
      purcellCases,
      (c) => str(c.date_filed) || `${String(cleanNumeric(c.Year) ?? 0).padStart(4, '0')}-01-01`,
    ),
    vv2024,
    vvDreAudit,
    waitMrpByFips,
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
    const [
      catalog,
      dimStates,
      dimCounties,
      dimVcu,
      stateRates,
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
      vv2024,
      vvDreAudit,
      waitMrp,
    ] = await Promise.all([
      getDdkCatalog(),
      loadParquetTable('dim-state', [...PARQUET_TABLE_COLUMNS['dim-state']]),
      loadParquetTable('dim-county-2022', [...PARQUET_TABLE_COLUMNS['dim-county-2022']]),
      loadOptionalParquetTable('dim-vcu-jurisdiction', [
        ...PARQUET_TABLE_COLUMNS['dim-vcu-jurisdiction'],
      ]),
      loadOptionalParquetTable('state-rates', [...PARQUET_TABLE_COLUMNS['state-rates']]),
      loadParquetTable('mart-1-turnout-residual-votes', [
        ...PARQUET_TABLE_COLUMNS['mart-1-turnout-residual-votes'],
      ]),
      loadParquetTable('mart-2-mail-rejection-lost-votes', [
        ...PARQUET_TABLE_COLUMNS['mart-2-mail-rejection-lost-votes'],
      ]),
      loadParquetTable('mart-3-list-maintenance-policy', [
        ...PARQUET_TABLE_COLUMNS['mart-3-list-maintenance-policy'],
      ]),
      loadParquetTable('mart-4-polling-access-voter-exp', [
        ...PARQUET_TABLE_COLUMNS['mart-4-polling-access-voter-exp'],
      ]),
      loadParquetTable('mart-5-tech-audits-certification', [
        ...PARQUET_TABLE_COLUMNS['mart-5-tech-audits-certification'],
      ]),
      loadOptionalParquetTable('mart-6-governance-finance-shocks', [
        ...PARQUET_TABLE_COLUMNS['mart-6-governance-finance-shocks'],
      ]),
      loadParquetTable('mart-7-equity-disability-tribal-litigation', [
        ...PARQUET_TABLE_COLUMNS['mart-7-equity-disability-tribal-litigation'],
      ]),
      loadOptionalParquetTable('mart-9-vcu-jurisdictions', [
        ...PARQUET_TABLE_COLUMNS['mart-9-vcu-jurisdictions'],
      ]),
      loadParquetTable('transparency-scorecard-state', [
        ...PARQUET_TABLE_COLUMNS['transparency-scorecard-state'],
      ]),
      loadParquetTable('transparency-scorecard-jurisdiction', [
        ...PARQUET_TABLE_COLUMNS['transparency-scorecard-jurisdiction'],
      ]),
      loadParquetTable('law-in-force-events', [...PARQUET_TABLE_COLUMNS['law-in-force-events']]),
      loadParquetTable('law-in-force-master-panel', [
        ...PARQUET_TABLE_COLUMNS['law-in-force-master-panel'],
      ]),
      loadParquetTable('purcell-litigation-cases', [
        ...PARQUET_TABLE_COLUMNS['purcell-litigation-cases'],
      ]),
      loadParquetTable('verified-voting-2024', [...PARQUET_TABLE_COLUMNS['verified-voting-2024']]),
      loadParquetTable('verified-voting-dre-audit-2024-state', [
        ...PARQUET_TABLE_COLUMNS['verified-voting-dre-audit-2024-state'],
      ]),
      loadParquetTable('polling-wait-times-mrp-county', [
        ...PARQUET_TABLE_COLUMNS['polling-wait-times-mrp-county'],
      ]),
    ]);

    const store = buildCoreStoreFromTables({
      catalog,
      dimStates,
      dimCounties,
      dimVcu,
      stateRates,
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
      vv2024,
      vvDreAudit,
      waitMrp,
    });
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

function toCardSummary(f: FindingDetail): FindingCardSummary {
  return {
    id: f.id,
    kind: f.kind,
    kindLabel: f.kindLabel,
    questionSlug: f.questionSlug,
    questionTitle: f.questionTitle,
    title: f.title,
    plainSentence: f.plainSentence,
    placeName: f.placeName,
    stateAbbr: f.stateAbbr,
    countyFips: f.countyFips,
    year: f.year,
    checksAgree: f.checksAgree,
    checksTotal: f.checksTotal,
    status: f.status,
    statusLabel: f.statusLabel,
    headlineNumber: f.headlineNumber,
    technicalStat: f.technicalStat,
  };
}

function buildStateTileMap(
  store: CoreStore,
  year: number,
  measureKey: string,
): { measureLabel: string; unit: string; legend: Array<{ level: number; label: string }>; states: StateTileDatum[] } {
  const spec = MEASURE_SPECS[measureKey] ?? MEASURE_SPECS.mail_rejection_rate!;
  const nonTerritories = Array.from(store.statesByAbbr.values())
    .filter((s) => !s.isTerritory)
    .sort((a, b) => a.abbr.localeCompare(b.abbr));

  const raw = nonTerritories.map((st) => {
    const m = computeStateMetric(store, st.abbr, year, measureKey);
    const sc = store.scoreStateByStateYear.get(`${year}:${st.abbr}`);
    return {
      st,
      ...m,
      reportingPct: cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 }),
    };
  });

  const q = computeQuantiles(raw.map((r) => r.value));
  const states: StateTileDatum[] = raw.map((r) => {
    let level: 0 | 1 | 2 | 3 | 4 = 0;
    let statusLabel = 'Not reported';
    if (r.value !== null && q) {
      if (r.value <= q.p25) {
        level = 1;
        statusLabel = 'Lower quartile';
      } else if (r.value <= q.median) {
        level = 2;
        statusLabel = 'Below median';
      } else if (r.value <= q.p75) {
        level = 3;
        statusLabel = 'Above median';
      } else {
        level = 4;
        statusLabel = 'Highest quartile';
      }
    }
    return {
      stateAbbr: r.st.abbr,
      stateName: r.st.name,
      value: r.value,
      formattedValue: formatMeasureValue(r.value, spec.unit),
      level,
      statusLabel,
      numerator: r.numerator,
      denominator: r.denominator,
      reportingPct: r.reportingPct,
    };
  });

  const legend = q
    ? [
        { level: 1, label: `Up to ${formatMeasureValue(q.p25, spec.unit)}` },
        { level: 2, label: `${formatMeasureValue(q.p25, spec.unit)} – ${formatMeasureValue(q.median, spec.unit)}` },
        { level: 3, label: `${formatMeasureValue(q.median, spec.unit)} – ${formatMeasureValue(q.p75, spec.unit)}` },
        { level: 4, label: `Above ${formatMeasureValue(q.p75, spec.unit)}` },
        { level: 0, label: 'Not reported' },
      ]
    : [{ level: 0, label: 'Not reported' }];

  return {
    measureLabel: spec.label,
    unit: spec.unit,
    legend,
    states,
  };
}

function buildQuestionOverviews(store: CoreStore): QuestionOverview[] {
  const yr = store.latestYear;
  const counties = (store.countiesByYear.get(yr) ?? []).filter(
    (c) => !store.statesByAbbr.get(c.stateAbbr)?.isTerritory,
  );

  const mailPair = sumPairedRatio(counties, (c) => c.mailRej, (c) => c.mailRet);
  const removPair = sumPairedRatio(counties, (c) => c.removTot, (c) => c.registTot);
  const provPair = sumPairedRatio(counties, (c) => c.provRej, (c) => c.turnoutTot);

  const m1Rows = Array.from(store.mart1ByStateYear.entries())
    .filter(([k]) => {
      if (!k.startsWith(`${yr}:`)) return false;
      const abbr = k.split(':')[1] ?? '';
      return !store.statesByAbbr.get(abbr)?.isTerritory;
    })
    .map(([, m1]) => m1);
  const uocavaPair = sumPairedRatio(
    m1Rows,
    (m1) => cleanNumeric(m1.eavs_uocava_rej_tot),
    (m1) => cleanNumeric(m1.eavs_uocava_retrn_tot),
  );

  const dreSummary = buildDreAuditSummary(store);
  const paperlessCount = dreSummary.standaloneTotal;
  const repSummary = buildStateReportingSummary(store, yr);
  const scoreMed = repSummary.median;

  const mailRet = mailPair.denominator;
  const mailRej = mailPair.numerator;
  const regTot = removPair.denominator;
  const removTot = removPair.numerator;
  const turnTot = provPair.denominator;
  const provRej = provPair.numerator;
  const uocavaRet = uocavaPair.denominator;
  const uocavaRej = uocavaPair.numerator;

  return [
    {
      slug: 'mail',
      title: 'Mail ballots',
      shortDesc: 'How many mail ballots are returned, rejected for signatures or late arrival, and fixed through ballot curing.',
      yearSpan: '2004–2024',
      findingCount: store.findings.filter((f) => f.questionSlug === 'mail').length,
      headlineStat: mailRet > 0 ? `${formatMeasureValue(mailRej / mailRet, 'percent')} rejected (${yr})` : '2024 EAVS',
      sourceLabel: 'EAVS + USPS SPM',
    },
    {
      slug: 'removals',
      title: 'Voter list removals',
      shortDesc: 'How states maintain voter rolls, issue confirmation notices, and compare against expected natural population churn.',
      yearSpan: '2004–2024',
      findingCount: store.findings.filter((f) => f.questionSlug === 'removals').length,
      headlineStat: regTot > 0 ? `${formatMeasureValue(removTot / regTot, 'percent')} removed (${yr})` : '2024 EAVS',
      sourceLabel: 'EAVS + ERIC',
    },
    {
      slug: 'provisional',
      title: 'Provisional ballots',
      shortDesc: 'How often backup ballots at the polls go uncounted and how registration rules shape those numbers.',
      yearSpan: '2004–2024',
      findingCount: store.findings.filter((f) => f.questionSlug === 'provisional').length,
      headlineStat: turnTot > 0 ? `${((provRej / turnTot) * 1000).toFixed(1)} rejected / 1,000 votes` : '2024 EAVS',
      sourceLabel: 'EAVS Section E',
    },
    {
      slug: 'uocava',
      title: 'Overseas and military voters',
      shortDesc: 'Whether service members and citizens abroad receive ballots in time and get their returned ballots counted.',
      yearSpan: '2008–2024',
      findingCount: store.findings.filter((f) => f.questionSlug === 'uocava').length,
      headlineStat: uocavaRet > 0 ? `${formatMeasureValue(uocavaRej / uocavaRet, 'percent')} rejected (${yr})` : '2024 EAVS',
      sourceLabel: 'EAVS + FVAP',
    },
    {
      slug: 'equipment',
      title: 'Voting equipment',
      shortDesc: 'Paper ballots versus touchscreen machines, post-election audit laws, and discrepancies between state and independent logs.',
      yearSpan: '2006–2024',
      findingCount: store.findings.filter((f) => f.questionSlug === 'equipment').length,
      headlineStat: `${paperlessCount} standalone DRE places`,
      sourceLabel: 'Verified Voting + EAVS',
    },
    {
      slug: 'missing',
      title: 'Missing data',
      shortDesc: 'Which states and counties answered federal election survey items, where data is blank, and known upstream errata.',
      yearSpan: '2020–2024',
      findingCount: store.findings.filter((f) => f.questionSlug === 'missing').length,
      headlineStat: scoreMed !== null ? `${Math.round(scoreMed * 100)}% median state score` : 'Scorecard',
      sourceLabel: 'Transparency Scorecard',
    },
  ];
}

export async function getHomeSummary(): Promise<HomeSummaryResponse> {
  const store = await getCoreStore();
  const yr = store.latestYear;

  const rep = buildStateReportingSummary(store, yr);
  const reportingBars: StateReportingBar[] = rep.states.map((s) => ({
    stateAbbr: s.stateAbbr,
    stateName: s.stateName,
    reportedPct: s.reportedPct,
    notAvailablePct: s.notAvailablePct,
    blankPct: s.blankPct,
    tier: s.tier,
    jurisdictions: s.jurisdictions,
  }));

  const nowIso = new Date().toISOString();
  const activeWin = mockStore.getActiveWindow(nowIso);

  return {
    catalogVersion: store.catalog.catalogVersion,
    activeReleaseId: store.catalog.activeReleaseId,
    datasetCount: store.catalog.datasets.length,
    latestYear: yr,
    yearSpan: '2004–2024',
    jurisdictionCount: getNonTerritoryCountyCount(store),
    stateCount: reportingBars.length,
    findings: store.findings.map(toCardSummary),
    questions: buildQuestionOverviews(store),
    reportingBars,
    reportingSummary: {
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

export async function getFindingsList(questionSlug?: string): Promise<FindingCardSummary[]> {
  const store = await getCoreStore();
  const list = questionSlug
    ? store.findings.filter((f) => f.questionSlug === questionSlug)
    : store.findings;
  return list.map(toCardSummary);
}

export async function getFindingById(id: string): Promise<FindingDetail | null> {
  const store = await getCoreStore();
  return store.findingsById.get(id) ?? null;
}

export async function getQuestionDetail(slug: string): Promise<QuestionDetailResponse | null> {
  const store = await getCoreStore();
  const yr = store.latestYear;
  const counties = store.countiesByYear.get(yr) ?? [];

  const configs: Record<
    string,
    {
      title: string;
      plainIntro: string;
      yearSpan: string;
      tileMeasure: string;
      measureKeys: string[];
      lawPattern: RegExp;
      courtPattern: RegExp;
      sources: string[];
      limitations: string[];
      methodNote: string;
    }
  > = {
    mail: {
      title: 'Mail ballots',
      plainIntro:
        'Voting by mail now accounts for a major share of U.S. ballots. We track how many mail ballots are sent, returned, rejected for late arrival or signature problems, and cured before certification.',
      yearSpan: '2004–2024',
      tileMeasure: 'mail_rejection_rate',
      measureKeys: ['mail_rejection_rate', 'mail_return_rate'],
      lawPattern: /^(mail_|permanent_mail_list|drop_boxes|no_witness|ballot_return_assistance)/i,
      courtPattern: /mail|absentee|drop.?box|signature|cure|ballot/i,
      sources: ['EAC EAVS Section C (2004–2024)', 'USPS Service Performance Measurement (Election Mail)', 'Law-in-Force State Policy Panel', 'Purcell & Voting Litigation Registry'],
      limitations: [
        'States that send mail ballots to every registered voter naturally show lower return rates than states where voters must request one.',
        'Not all counties break out cured ballots (item C4r) separately from initially accepted ballots.',
      ],
      methodNote: 'County rejection rates are compared against peer counties with similar voter-roll size and rural population share, then cross-checked against USPS delivery speed and state ballot-curing statutes.',
    },
    removals: {
      title: 'Voter list removals',
      plainIntro:
        'Election offices regularly remove voters who have died, moved away, or become ineligible. Comparing total removals against expected population churn and multi-state list-sharing membership helps distinguish routine upkeep from unusual spikes.',
      yearSpan: '2004–2024',
      tileMeasure: 'purge_rate',
      measureKeys: ['purge_rate', 'nonvoting_removal_rate'],
      lawPattern: /^(automatic_registration|same_day_registration|online_registration|no_dpoc|felony_restoration|eric)/i,
      courtPattern: /regist|purge|remov|nvra|list|voter.?roll/i,
      sources: ['EAC EAVS Section A (2004–2024)', 'ERIC Membership Timeline (2009–2026)', 'Census Migration & CDC Mortality Expected Churn Baseline', 'Law-in-Force State Policy Panel'],
      limitations: [
        'Federal NVRA rules require waiting through two federal general elections after a confirmation notice before removing a non-responding voter, creating natural two- and four-year waves.',
        'States differ in when they move voters from active to inactive status before removal.',
      ],
      methodNote: 'Removals (EAVS A12a and A12e) are divided by total registered voters (A1a) and benchmarked against expected natural churn from Census out-migration and adult deaths.',
    },
    provisional: {
      title: 'Provisional ballots',
      plainIntro:
        'When a voter’s name is missing from the poll book or their address or ID is questioned, federal law guarantees a provisional ballot. We track how many provisional ballots go uncounted relative to total votes cast.',
      yearSpan: '2004–2024',
      tileMeasure: 'provisional_rejection_per_1k',
      measureKeys: ['provisional_rejection_per_1k'],
      lawPattern: /^(voter_id|student_id|same_day_registration|automatic_registration|provisional)/i,
      courtPattern: /provisional|voter id|precinct|same.?day/i,
      sources: ['EAC EAVS Section E & F (2004–2024)', 'Law-in-Force Registration & ID Rules', 'CDC Social Vulnerability Index'],
      limitations: [
        'States with Election Day same-day registration issue far fewer provisional ballots because voters update their registration on the spot.',
        'Some states count partial provisional ballots for statewide offices when a voter casts a ballot in the wrong precinct; others reject the whole ballot.',
      ],
      methodNote: 'Rejected provisional ballots (E1d) are scaled per 1,000 total votes cast (F1a) so counties of different sizes can be compared directly.',
    },
    uocava: {
      title: 'Overseas and military voters',
      plainIntro:
        'Under the Uniformed and Overseas Citizens Absentee Voting Act (UOCAVA), service members and U.S. citizens abroad face tighter transit windows. We combine EAVS Section B with Federal Voting Assistance Program records.',
      yearSpan: '2008–2024',
      tileMeasure: 'uocava_rejection_rate',
      measureKeys: ['uocava_rejection_rate'],
      lawPattern: /^(mail_receipt_deadline|mail_eligibility|uocava)/i,
      courtPattern: /uocava|overseas|military|absentee|deadline/i,
      sources: ['EAC EAVS Section B (2008–2024)', 'Federal Voting Assistance Program (FVAP) Records', 'Mart 1 Turnout & UOCAVA Panel'],
      limitations: [
        'UOCAVA volumes are small in many counties, so state-level rates are far more stable than county percentages.',
        'Late arrival after state receipt deadlines is the single largest reason military and overseas ballots go uncounted.',
      ],
      methodNote: 'State UOCAVA rejection rates divide rejected military and overseas ballots (B18a) by returned ballots (B11a), flagging states with structural cross-item anomalies.',
    },
    equipment: {
      title: 'Voting equipment',
      plainIntro:
        'Whether voters mark paper ballots or touchscreens — and whether states audit paper records after Election Day — shapes public confidence and recountability. We pair EAVS Section F with Verified Voting’s independent inventory.',
      yearSpan: '2006–2024',
      tileMeasure: 'wait_minutes',
      measureKeys: ['wait_minutes', 'voters_per_pollworker'],
      lawPattern: /^(audit|recount|equip|machine|rla)/i,
      courtPattern: /machine|equip|audit|recount|hand.?count|tabulat/i,
      sources: ['Verified Voting 2024 Equipment Inventory', 'Verified Voting Audit & Recount Laws', 'EAC EAVS Section D & F (Mart 4 & Mart 5)', 'MIT Survey of the Performance of American Elections (SPAE)'],
      limitations: [
        'Some jurisdictions use paperless touchscreens only as accessible backup units rather than for all voters.',
        'Polling wait times are modeled county averages and do not capture peak hour lines at an individual precinct.',
      ],
      methodNote: 'We reconcile EAVS paperless DRE counts against Verified Voting’s machine-level jurisdiction inventory and track binding post-election audit statutes across all 50 states and D.C.',
    },
    missing: {
      title: 'Missing data',
      plainIntro:
        'Before comparing two places, we check how much of the federal election survey they actually answered. Blank cells and "Data not available" codes are never treated as zero.',
      yearSpan: '2020–2024',
      tileMeasure: 'reporting_score',
      measureKeys: ['reporting_score', 'turnout_rate'],
      lawPattern: /^(mail_cure|mail_receipt_deadline|automatic_registration|same_day_registration|voter_id)/i,
      courtPattern: /certif|record|audit|transparency/i,
      sources: ['EAVS Transparency Scorecard (State & Jurisdiction)', 'Documented Upstream Errata Registry', 'EAC EAVS Sentinel Audit'],
      limitations: [
        'A missing EAVS item means the state did not submit a number to the federal form; the state may still publish the figure separately.',
        'Survey questions added in 2020 and 2024 (such as ballot curing details) have lower initial reporting rates than long-running items.',
      ],
      methodNote: 'The reporting score divides applicable EAVS items answered with a valid numeric count by all applicable survey items, separating valid skips from true blanks and -99 "Data not available" codes.',
    },
  };

  const cfg = configs[slug];
  if (!cfg) return null;

  // Build real KPIs for the question (strictly paired numerators/denominators & 50 states + D.C.)
  const stateCountiesOnly = counties.filter((c) => !store.statesByAbbr.get(c.stateAbbr)?.isTerritory);
  const is50PlusDcKey = (k: string) => {
    if (!k.startsWith(`${yr}:`)) return false;
    const abbr = k.split(':')[1] ?? '';
    const st = store.statesByAbbr.get(abbr);
    return Boolean(st && !st.isTerritory);
  };

  const kpis: QuestionDetailResponse['kpis'] = [];
  if (slug === 'mail') {
    const mailPair = sumPairedRatio(stateCountiesOnly, (c) => c.mailRej, (c) => c.mailRet);
    const latePair = sumPairedRatio(stateCountiesOnly, (c) => c.mailRejLate, (c) => c.mailRej);
    const cureStates = new Set(
      Array.from(store.lawPanelByStateYear.entries())
        .filter(([k, r]) => is50PlusDcKey(k) && hasBallotCuring(r.tpm_mail_cure))
        .map(([k]) => k.split(':')[1]),
    ).size;
    kpis.push(
      { label: 'Mail ballots returned', value: formatCompactNumber(mailPair.denominator), detail: `Across ${mailPair.matchedCount.toLocaleString('en-US')} paired counties in ${yr}`, technical: `${mailPair.denominator.toLocaleString('en-US')} returned (EAVS C1b, paired with C4a)` },
      { label: 'Mail ballots rejected', value: formatCompactNumber(mailPair.numerator), detail: mailPair.rate !== null ? `${formatPer100(mailPair.rate, 'returned mail ballots')}` : 'Not reported', technical: `${mailPair.rate !== null ? (mailPair.rate * 100).toFixed(2) : 'n/a'}% paired national rate` },
      { label: 'Late-arrival share', value: latePair.rate !== null ? `${Math.round(latePair.rate * 100)}%` : 'Not reported', detail: `Of rejected ballots in ${latePair.matchedCount.toLocaleString('en-US')} reporting counties`, technical: `${latePair.numerator.toLocaleString('en-US')} of ${latePair.denominator.toLocaleString('en-US')} paired rejections (EAVS C4b ÷ C4a)` },
      { label: 'States with ballot curing', value: `${cureStates} states`, detail: 'Notice-and-cure process statewide in 2024', technical: 'Source: law-in-force-master-panel tpm_mail_cure = notice_and_cure' },
    );
  } else if (slug === 'removals') {
    const removPair = sumPairedRatio(stateCountiesOnly, (c) => c.removTot, (c) => c.registTot);
    const a12ePair = sumPairedRatio(stateCountiesOnly, (c) => c.removA12e, (c) => c.removTot);
    const ericExited = store.ericTimeline.filter((r) => Boolean((r.exit_effective_date ?? '').trim())).length;
    kpis.push(
      { label: 'Total removals (2-year cycle)', value: formatCompactNumber(removPair.numerator), detail: removPair.rate !== null ? `${formatPer100(removPair.rate, 'registered voters')}` : '2024 cycle', technical: `${removPair.numerator.toLocaleString('en-US')} of ${removPair.denominator.toLocaleString('en-US')} registered (paired EAVS A12a ÷ A1a)` },
      { label: 'Non-voting notice removals', value: formatCompactNumber(a12ePair.numerator), detail: a12ePair.rate !== null ? `${Math.round(a12ePair.rate * 100)}% of paired removals` : 'EAVS A12e', technical: `${a12ePair.numerator.toLocaleString('en-US')} of ${a12ePair.denominator.toLocaleString('en-US')} paired removals (A12e ÷ A12a)` },
      { label: 'States that left ERIC', value: `${ericExited} states`, detail: 'Exited cross-state list sharing (2022–2024)', technical: 'Verified in eric_membership_timeline.csv' },
      { label: 'Excess-churn flags', value: `${stateCountiesOnly.filter((c) => c.excessPurgeFlag).length} counties`, detail: 'Removals well above expected natural churn', technical: 'excess_purge_anomaly_flag = true in Mart 3' },
    );
  } else if (slug === 'provisional') {
    const provPair = sumPairedRatio(stateCountiesOnly, (c) => c.provRej, (c) => c.turnoutTot);
    const sdrStates = Array.from(store.lawPanelByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && hasSameDayRegistration(r.tpm_same_day_registration),
    ).length;
    const reportingCounties = stateCountiesOnly.filter((c) => c.provRej !== null).length;
    kpis.push(
      { label: 'Rejected provisional ballots', value: formatCompactNumber(provPair.numerator), detail: `Reported across ${reportingCounties.toLocaleString('en-US')} counties`, technical: `${provPair.numerator.toLocaleString('en-US')} rejected (EAVS E1d)` },
      { label: 'National rate per 1,000 votes', value: provPair.rate !== null ? `${(provPair.rate * 1000).toFixed(1)}` : 'Not reported', detail: 'Rejected provisional ballots per 1,000 cast (paired)', technical: `Numerator ${provPair.numerator.toLocaleString('en-US')} ÷ ${provPair.denominator.toLocaleString('en-US')} votes across ${provPair.matchedCount.toLocaleString('en-US')} paired counties` },
      { label: 'States with same-day registration', value: `${sdrStates} states`, detail: 'Allowing Election Day or early-voting registration', technical: 'Source: law-in-force-master-panel tpm_same_day_registration' },
      { label: 'Counties reporting item', value: `${Math.round((reportingCounties / Math.max(1, stateCountiesOnly.length)) * 100)}%`, detail: `${reportingCounties.toLocaleString('en-US')} of ${stateCountiesOnly.length.toLocaleString('en-US')} counties`, technical: 'Non-null eavs_prov_rej coverage' },
    );
  } else if (slug === 'uocava') {
    const m1States = Array.from(store.mart1ByStateYear.entries())
      .filter(([k]) => is50PlusDcKey(k))
      .map(([, m1]) => m1);
    const retPair = sumPairedRatio(
      m1States,
      (m1) => cleanNumeric(m1.eavs_uocava_retrn_tot),
      (m1) => cleanNumeric(m1.eavs_uocava_trans_tot),
    );
    const rejPair = sumPairedRatio(
      m1States,
      (m1) => cleanNumeric(m1.eavs_uocava_rej_tot),
      (m1) => cleanNumeric(m1.eavs_uocava_retrn_tot),
    );
    const lateShares = m1States
      .map((m1) => cleanNumeric(m1.eavs_uocava_late_rejection_share, { maxRate: 1 }))
      .filter((v): v is number => v !== null);
    const medLate = computeQuantiles(lateShares)?.median ?? null;
    kpis.push(
      { label: 'Ballots sent abroad', value: formatCompactNumber(retPair.denominator), detail: `Transmitted to military & overseas voters in ${yr}`, technical: `${retPair.denominator.toLocaleString('en-US')} transmitted across ${retPair.matchedCount} states (EAVS B5a)` },
      { label: 'Ballots returned', value: formatCompactNumber(retPair.numerator), detail: retPair.rate !== null ? `${Math.round(retPair.rate * 100)}% of paired ballots sent` : '2024 EAVS', technical: `${retPair.numerator.toLocaleString('en-US')} returned (EAVS B11a)` },
      { label: 'Rejected overseas ballots', value: rejPair.rate !== null ? formatMeasureValue(rejPair.rate, 'percent') : 'Not reported', detail: `${formatCompactNumber(rejPair.numerator)} ballots not counted`, technical: `${rejPair.numerator.toLocaleString('en-US')} of ${rejPair.denominator.toLocaleString('en-US')} paired returns (EAVS B18a ÷ B11a)` },
      { label: 'Median late-arrival share', value: medLate !== null ? `${Math.round(medLate * 100)}%` : 'Not reported', detail: 'Typical state share rejected for arriving late', technical: 'Median eavs_uocava_late_rejection_share (50 states & D.C.)' },
    );
  } else if (slug === 'equipment') {
    const auditStates = Array.from(store.lawPanelByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && Boolean(r.vv_audit_statute_required_flag),
    ).length;
    const rlaAuthorizedStates = Array.from(store.lawPanelByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && Boolean(r.vv_rla_authorized_or_required_flag),
    ).length;
    const rlaPrimaryStates = Array.from(store.mart5ByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && Boolean(r.vv_has_rla),
    ).length;
    const dre = buildDreAuditSummary(store);
    const waitUniverse = getCountyUniverseForMeasure(store, yr, 'wait_minutes');
    const waitMed = computeQuantiles(waitUniverse.map((c) => c.waitMinutes))?.median ?? null;
    kpis.push(
      {
        label: 'Standalone paperless DREs',
        value: `${dre.standaloneTotal}`,
        detail: `Across ${dre.standaloneStates.length} states (+ ${dre.hybridTotal} hybrid assistive in ${dre.hybridStates.map((s) => s.stateAbbr).join(', ')})`,
        technical: `Verified Voting 2024 standalone=${dre.standaloneTotal} (${dre.standaloneStates.map((s) => `${s.stateAbbr} ${s.verifiedStandalone}`).join(', ')}); hybrid=${dre.hybridTotal} (${dre.hybridStates.map((s) => `${s.stateAbbr} ${s.verifiedHybrid}`).join(', ')})`,
      },
      { label: 'States requiring audits', value: `${auditStates} states`, detail: 'Post-election paper ballot audit statute', technical: 'vv_audit_statute_required_flag = true (50 states & D.C.)' },
      { label: 'Risk-limiting audit states', value: `${rlaAuthorizedStates} states`, detail: 'Authorized or required RLA statute', technical: `vv_rla_authorized_or_required_flag = true (${rlaPrimaryStates} states use RLA as primary mandatory audit)` },
      { label: 'Median estimated wait', value: waitMed !== null ? `${waitMed.toFixed(1)} min` : 'Not reported', detail: `2024 SPAE (n ≥ 10) & state MRP across ${waitUniverse.length.toLocaleString('en-US')} counties`, technical: 'County MRP suppressed by quality gate; state MRP + SPAE n ≥ 10 used' },
    );
  } else {
    const rep = buildStateReportingSummary(store, yr);
    kpis.push(
      { label: 'Median state reporting score', value: rep.median !== null ? `${Math.round(rep.median * 100)}%` : 'Not reported', detail: `Applicable EAVS items answered in ${yr} (50 states & D.C.)`, technical: `IQR ${rep.p25 !== null && rep.p75 !== null ? `${Math.round(rep.p25 * 100)}–${Math.round(rep.p75 * 100)}%` : 'n/a'} across ${rep.states.length} states & D.C.` },
      { label: 'States at 90% or higher', value: `${rep.above90Count} states`, detail: 'High federal survey completeness', technical: 'reported_of_applicable_share >= 0.90 (50 states & D.C.)' },
      { label: 'States below 80%', value: `${rep.below80Count} states`, detail: 'Left over a fifth of applicable items unanswered', technical: 'reported_of_applicable_share < 0.80 (50 states & D.C.)' },
      { label: 'Documented errata items', value: `${store.errataRows.length}`, detail: 'Known anomalies flagged in our registry', technical: 'eavs/assets/upstream_errata.csv' },
    );
  }

  // Measures list with real coverage
  const measures = cfg.measureKeys.map((mk) => {
    const spec = MEASURE_SPECS[mk]!;
    let cov = 0;
    if (spec.levelSupport === 'state') {
      const states = Array.from(store.statesByAbbr.values()).filter((s) => !s.isTerritory);
      const valid = states.filter((s) => computeStateMetric(store, s.abbr, yr, mk).value !== null).length;
      cov = Math.round((valid / Math.max(1, states.length)) * 100);
    } else {
      const universe = getCountyUniverseForMeasure(store, yr, mk);
      const valid = universe.filter((c) => getMetricFromCounty(c, mk).value !== null).length;
      cov = Math.round((valid / Math.max(1, universe.length)) * 100);
    }
    return {
      key: mk,
      plainName: spec.label,
      description: spec.description,
      formula: spec.formula,
      coveragePct: cov,
      source: spec.source,
      eavsItems: spec.eavsItems,
      exploreKey: mk,
    };
  });

  // Laws & court cases filtered from pre-sorted (newest-first) Parquet tables
  const lawEvents = store.lawEvents
    .filter((e) => cfg.lawPattern.test(str(e.policy)))
    .slice(0, 18)
    .map((e) => {
      const abbr = str(e.State_Abbr).toUpperCase();
      const policyKey = str(e.policy);
      return {
        id: str(e.event_id) || `${abbr}-${policyKey}-${str(e.effective_date)}`,
        stateAbbr: abbr,
        stateName: store.statesByAbbr.get(abbr)?.name ?? abbr,
        policy: formatPolicyName(policyKey),
        value: formatPolicyRuleValue(e.value, undefined, policyKey),
        direction: str(e.direction),
        effectiveDate: str(e.effective_date),
        isJudicialOverride: Boolean(e.is_judicial_override),
        citation: str(e.citation_normalized) || str(e.citation_raw),
        notes: str(e.notes),
      };
    });

  const courtCases = store.purcellCases
    .filter((c) => cfg.courtPattern.test(`${str(c.topics)} ${str(c.case_name)} ${str(c.summary_excerpt)}`))
    .slice(0, 14)
    .map((c) => ({
      id: str(c.case_uid),
      stateAbbr: str(c.State_Abbr).toUpperCase(),
      caseName: str(c.case_name),
      courtName: str(c.court_name),
      year: cleanNumeric(c.Year) ?? 2024,
      dateFiled: str(c.date_filed),
      status: formatCourtDetail(null, c.status),
      topics: str(c.topics),
      purcellMentioned: Boolean(c.purcell_mentioned_flag),
      emergencyRelief: Boolean(c.emergency_relief_flag),
      summary: str(c.summary_excerpt).slice(0, 220),
    }));

  // Equipment breakdown if slug === 'equipment' (50 states & D.C. only)
  let equipmentBreakdown: QuestionDetailResponse['equipmentBreakdown'];
  if (slug === 'equipment') {
    const methodCounts = new Map<string, number>();
    const mfgCounts = new Map<string, number>();
    const vvStates = store.vv2024.filter((r) => is50StateOrDc(store, str(r.State_Abbr)));
    const totalJ = vvStates.length;
    for (const r of vvStates) {
      const isAllMail =
        boolVal(r.verifier_all_mail_ballot) === true ||
        /^yes$/i.test(str(r.verifier_all_mail_ballot));
      const method = isAllMail
        ? 'All-mail ballot jurisdiction'
        : str(r.verifier_ed_marking_method) || 'Unspecified';
      methodCounts.set(method, (methodCounts.get(method) ?? 0) + 1);
      const mfg = str(r.verifier_primary_manufacturer) || 'Unspecified / Multiple';
      mfgCounts.set(mfg, (mfgCounts.get(mfg) ?? 0) + 1);
    }
    const markingMethods = Array.from(methodCounts.entries())
      .map(([label, count]) => ({ label, count, sharePct: Math.round((count / Math.max(1, totalJ)) * 1000) / 10 }))
      .sort((a, b) => b.count - a.count)
      .slice(0, 6);
    const manufacturers = Array.from(mfgCounts.entries())
      .map(([label, count]) => ({ label, count, sharePct: Math.round((count / Math.max(1, totalJ)) * 1000) / 10 }))
      .sort((a, b) => b.count - a.count)
      .slice(0, 6);
    const paperlessDiscrepancies = buildDreAuditSummary(store).notableRows.slice(0, 12);

    const auditStatesCount = Array.from(store.lawPanelByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && Boolean(r.vv_audit_statute_required_flag),
    ).length;
    const rlaStatesCount = Array.from(store.lawPanelByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && Boolean(r.vv_rla_authorized_or_required_flag),
    ).length;

    equipmentBreakdown = {
      year: 2024,
      totalJurisdictions: totalJ,
      markingMethods,
      manufacturers,
      auditStatesCount,
      rlaStatesCount,
      paperlessDiscrepancies,
    };
  }

  return {
    slug,
    title: cfg.title,
    plainIntro: cfg.plainIntro,
    yearSpan: cfg.yearSpan,
    latestYear: yr,
    kpis,
    findings: store.findings.filter((f) => f.questionSlug === slug).map(toCardSummary),
    tileMap: buildStateTileMap(store, yr, cfg.tileMeasure),
    measures,
    lawsAndCourts: { lawEvents, courtCases },
    equipmentBreakdown,
    about: {
      sources: cfg.sources,
      limitations: cfg.limitations,
      methodNote: cfg.methodNote,
    },
  };
}

export async function getAllStatesSummary(
  yearParam?: number,
  measureParam?: string,
): Promise<AllStatesSummaryResponse> {
  const store = await getCoreStore();
  const year = yearParam && store.availableYears.includes(yearParam) ? yearParam : store.latestYear;
  const defaultMeasure = year >= 2020 ? 'reporting_score' : 'mail_rejection_rate';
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
        eavsReportingGrain: st.eavsReportingGrain,
        adminAuthorityGrain: st.adminAuthorityGrain,
        hasCountyElectionAdmin: st.hasCountyElectionAdmin,
        isStatisticalCountyRollupState: inferStatisticalCountyRollup(st.abbr, year),
      };
    })
    .sort((a, b) => a.stateName.localeCompare(b.stateName));

  const tileMap = buildStateTileMap(store, year, measureKey);

  return { year, availableYears: store.availableYears, measureKey, tileMap, states };
}

function buildSyntheticCountyRecord(
  store: CoreStore,
  meta: CountyMeta,
  year: number,
): CountyYearRecord {
  const mrpRow = year === 2024 ? store.waitMrpByFips.get(meta.fips) : undefined;
  const waitEst = mrpRow ? resolveWaitTimeEstimate(mrpRow) : null;
  const stMeta = store.statesByAbbr.get(meta.stateAbbr);
  const defaultRollup = inferStatisticalCountyRollup(meta.stateAbbr, year);
  const knownPartialFeedCity = KNOWN_PARTIAL_COUNTY_REGISTRY_FEEDS[meta.fips] ?? null;
  return {
    year,
    stateAbbr: meta.stateAbbr,
    fips: meta.fips,
    countyName: meta.name,
    isPartial: false,
    droppedMuniVoterShare: null,
    countyRollupCompletenessTier: null,
    eavsJurisdictionCount: null,
    geoReportingGrain: defaultRollup
      ? 'municipality_rollup'
      : (stMeta?.eavsReportingGrain ?? 'county'),
    isStatisticalCountyRollup: defaultRollup,
    excludedErrataVoterShare: null,
    pworkerStatutoryFloorFlag:
      meta.stateAbbr === 'MA' && (year === 2022 || year === 2024),
    registryIsPartialCountyFeed: Boolean(knownPartialFeedCity),
    registryCoveredJurisdictionName: knownPartialFeedCity,
    vtShiftQuarantineFlag: meta.stateAbbr === 'VT' && VT_SHIFT_YEARS.has(year),
    alfinHasCountyGov: null,
    alfinUnitScope: null,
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
    reportingPct: null,
    reportingTier: null,
  };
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
    'provisional_rejection_per_1k',
    'uocava_rejection_rate',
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
      minAbsoluteDiff: ms.unit === 'per1k' ? 1 : 0.005,
    });
    const wilson = ms.unit === 'percent' ? wilsonInterval(stVal.numerator, stVal.denominator) : null;
    const plainSentence =
      stVal.value === null
        ? 'Not reported for this election year.'
        : ms.unit === 'percent'
          ? `${formatPer100(stVal.value, ms.nounPlural)} (${cmp.label.toLowerCase()} compared with other states).`
          : `${formatMeasureValue(stVal.value, ms.unit)} — ${cmp.label.toLowerCase()} compared with other states.`;

    return {
      key: mk,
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

  // County grid for selected measure
  const gridValues = stateCounties.map((c) => getMetricFromCounty(c, measureKey).value);
  const stateErrata = store.errataByState.get(abbr) ?? [];

  const countyGrid: CountyGridTile[] = stateCounties.map((c) => {
    const mv = getMetricFromCounty(c, measureKey);
    const cmp = classifyVsPeers(mv.value, gridValues, {
      zThreshold: 1.25,
      minAbsoluteDiff: spec.unit === 'per1k' ? 1 : 0.004,
    });
    const countyHasErrata =
      isMaterialPartialCounty(c) ||
      stateErrata.some((e) => erratumMatchesPlace(e, { stateAbbr: abbr, fips: c.fips, year, measureKey }));
    return {
      fips: c.fips,
      countyName: c.countyName,
      value: mv.value,
      formattedValue: formatMeasureValue(mv.value, spec.unit),
      status: cmp.status,
      statusLabel: cmp.label,
      registeredVoters: c.registTot,
      reportingPct: c.reportingPct,
      hasErrata: countyHasErrata,
    };
  });

  const gridQ = computeQuantiles(gridValues);
  const furthestCounties = [...countyGrid]
    .filter((c) => c.value !== null)
    .sort((a, b) => Math.abs((b.value ?? 0) - (gridQ?.median ?? 0)) - Math.abs((a.value ?? 0) - (gridQ?.median ?? 0)))
    .slice(0, 8);

  // Rules from law-in-force-master-panel formatted via centralized plain-English mapper
  const lp = store.lawPanelByStateYear.get(`${year}:${abbr}`) ?? store.lawPanelByStateYear.get(`2024:${abbr}`);
  const rules: Array<{ label: string; value: string; source: string }> = lp
    ? [
        { label: 'Mail voting eligibility', value: formatPolicyRuleValue(lp.tpm_mail_eligibility, undefined, 'mail_eligibility'), source: 'Law in Force' },
        {
          label: 'Mail ballot curing',
          value: formatPolicyRuleValue(lp.tpm_mail_cure, lp.tpm_mail_cure_days, 'mail_cure'),
          source: 'Law in Force',
        },
        {
          label: 'Early in-person voting',
          value: formatPolicyRuleValue(lp.tpm_early_voting, lp.tpm_early_voting_days, 'early_voting'),
          source: 'Law in Force',
        },
        { label: 'Voter ID rule', value: formatPolicyRuleValue(lp.tpm_voter_identification, undefined, 'voter_id'), source: 'Law in Force' },
        { label: 'Same-day registration', value: formatPolicyRuleValue(lp.tpm_same_day_registration, undefined, 'same_day_registration'), source: 'Law in Force' },
        { label: 'Drop boxes', value: formatPolicyRuleValue(lp.tpm_drop_boxes, undefined, 'drop_boxes'), source: 'Law in Force' },
        { label: 'ERIC membership', value: formatPolicyRuleValue(lp.tpm_ctx_eric_member, undefined, 'eric'), source: 'ERIC / Law in Force' },
        {
          label: 'Post-election audit law',
          value: lp.vv_rla_authorized_or_required_flag
            ? 'Risk-limiting audit authorized or required'
            : lp.vv_audit_statute_required_flag
              ? 'Traditional audit required by statute'
              : 'No statewide audit statute recorded',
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
      detail: str(e.notes) || str(e.citation_normalized) || 'State policy change recorded in Law-in-Force.',
    });
  }
  for (const er of store.ericTimeline.filter((x) => (x.state_abbr ?? '').trim().toUpperCase() === abbr)) {
    if (er.exit_effective_date) {
      changeLog.push({
        date: er.exit_effective_date,
        category: 'eric',
        title: `${st.name} exited ERIC`,
        detail: `Effective withdrawal from the Electronic Registration Information Center (joined ${er.join_date || 'earlier'}).`,
      });
    } else if (er.join_date) {
      changeLog.push({
        date: er.join_date,
        category: 'eric',
        title: `${st.name} joined ERIC`,
        detail: 'Joined the interstate voter-list accuracy partnership.',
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
  const mailM = measures.find((m) => m.key === 'mail_rejection_rate');
  const isStatisticalCountyRollupState =
    stateCounties.length > 0
      ? stateCounties.every((c) => c.isStatisticalCountyRollup)
      : inferStatisticalCountyRollup(abbr, year);
  const stateVcus = store.vcuByStateYear.get(`${year}:${abbr}`) ?? [];
  const governanceBanner = buildStateGovernanceBanner(st);
  const summarySentence = isStatewideEavs
    ? `In ${year}, ${st.name} answered ${reportingPct !== null ? `${Math.round(reportingPct * 100)}%` : 'part'} of applicable federal election survey questions at the statewide level across ${stateCounties.length} borough / county areas (switch the grid below to Estimated wait time for local 2024 baselines).`
    : `In ${year}, ${st.name} answered ${reportingPct !== null ? `${Math.round(reportingPct * 100)}%` : 'part'} of applicable federal election survey questions across ${stateCounties.length} county areas.${mailM?.value !== null && mailM ? ` ${formatPer100(mailM.value, 'returned mail ballots')} went uncounted.` : ''}`;

  return {
    stateAbbr: abbr,
    stateName: st.name,
    stateFips: st.fips,
    year,
    availableYears: store.availableYears,
    measureKey,
    measureLabel: spec.label,
    summarySentence,
    eavsReportingGrain: st.eavsReportingGrain,
    adminAuthorityGrain: st.adminAuthorityGrain,
    hasCountyElectionAdmin: st.hasCountyElectionAdmin,
    isStatisticalCountyRollupState,
    governanceBanner,
    vcuAvailable: stateVcus.length > 0,
    vcuCount: stateVcus.length,
    kpis: {
      registeredVoters: cleanNumeric(m1?.eavs_regist_tot),
      turnoutTotal: cleanNumeric(m1?.eavs_turnout_tot),
      turnoutRateCvap: cleanNumeric(m1?.uf_vep_turnout_rate ?? m1?.eavs_turnout_rate_cvap, { maxRate: 1 }),
      countyCount: stateCounties.length,
      reportingPct,
      reportingTier: str(sc?.completeness_tier) || 'unscored',
    },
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
      issue: e.evidence_summary || e.pipeline_handling || 'Documented upstream survey anomaly',
      source: e.source_reference || 'EAVS Errata',
    })),
  };
}

export async function getCountyDetail(fipsParam: string, yearParam?: number): Promise<CountyDetailResponse | null> {
  const store = await getCoreStore();
  const fips = normalizeFips(fipsParam);
  const meta = store.countiesByFips.get(fips);
  if (!meta) return null;

  const year = yearParam && store.availableYears.includes(yearParam) ? yearParam : store.latestYear;
  const existingRec =
    store.countyYearMap.get(`${year}:${fips}`) ??
    store.countyYearMap.get(`${store.latestYear}:${fips}`);
  const statewideEavsOnly = !existingRec;

  // Synthesize a valid county/borough profile when a state (e.g. Alaska) reports EAVS statewide
  // rather than by county/borough, preserving 2024 wait-time baselines and state rules instead of 404ing.
  const mrpRow = store.waitMrpByFips.get(fips);
  const waitEst = mrpRow ? resolveWaitTimeEstimate(mrpRow) : null;
  const rec: CountyYearRecord =
    existingRec ?? buildSyntheticCountyRecord(store, meta, store.latestYear);

  const st = store.statesByAbbr.get(rec.stateAbbr);
  const bucket = computePeerBucket(rec.registTot, rec.ruralPct, {
    isStatisticalCountyRollup: rec.isStatisticalCountyRollup,
  });
  const yearCounties = store.countiesByYear.get(rec.year) ?? [];
  const peers = yearCounties.filter(
    (p) =>
      p.fips !== fips &&
      computePeerBucket(p.registTot, p.ruralPct, {
        isStatisticalCountyRollup: p.isStatisticalCountyRollup,
      }).bucketKey === bucket.bucketKey,
  );

  const measureKeys = [
    'mail_rejection_rate',
    'mail_return_rate',
    'purge_rate',
    'nonvoting_removal_rate',
    'provisional_rejection_per_1k',
    'voters_per_pollworker',
    'wait_minutes',
    'reporting_score',
  ];

  const measures: StateMeasureCompare[] = measureKeys.map((mk) => {
    const ms = MEASURE_SPECS[mk]!;
    const mv = getMetricFromCounty(rec, mk);
    const peerVals = peers.map((p) => getMetricFromCounty(p, mk).value);
    const cmp = classifyVsPeers(mv.value, peerVals, {
      zThreshold: 1.4,
      minAbsoluteDiff: ms.unit === 'per1k' ? 1 : ms.unit === 'minutes' ? 2 : 0.005,
    });
    const wilson = ms.unit === 'percent' ? wilsonInterval(mv.numerator, mv.denominator) : null;
    const plainSentence =
      mv.value === null
        ? statewideEavsOnly
          ? `${st?.name ?? rec.stateAbbr} reports federal EAVS counts statewide rather than by borough or county.`
          : 'Not reported for this election year.'
        : ms.unit === 'percent'
          ? `${formatPer100(mv.value, ms.nounPlural)} (${cmp.label.toLowerCase()} vs ${bucket.label}).`
          : mk === 'wait_minutes' && waitEst
            ? `${formatMeasureValue(mv.value, ms.unit)} (${waitEst.sourceLabel}) — ${cmp.label.toLowerCase()} vs ${bucket.label}.`
            : `${formatMeasureValue(mv.value, ms.unit)} — ${cmp.label.toLowerCase()} vs ${bucket.label}.`;

    return {
      key: mk,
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
      issue: e.evidence_summary || e.pipeline_handling || 'Documented upstream survey anomaly',
      source: e.source_reference || 'EAVS Errata',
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
      `Upstream federal EAVS files for ${rec.year} shifted several Vermont S-town records into the wrong county codes. County totals for this cycle should be checked against Vermont's statewide figures.`,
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
        `County totals here exclude multi-county municipalities that cross county lines and report separately at the city/town level — including ${lead.jurisdictionName}${localShareText}.${stateDroppedPct ? ` Statewide in ${st?.name ?? rec.stateAbbr}, multi-county municipalities represent ${stateDroppedPct} of registered voters.` : ''} See the Cities and towns table below or open Towns & VCUs in Explore for municipal figures.`,
      );
    } else {
      unknowns.push(
        `County totals here exclude municipalities that cross county lines and are reported separately at the city/town level${stateDroppedPct ? ` (${stateDroppedPct} of registered voters statewide in ${st?.name ?? rec.stateAbbr})` : ''}. Open Towns & VCUs in Explore to see those municipalities directly.`,
      );
    }
  }

  const notable = measures.filter((m) => m.status === 'higher' || m.status === 'lower');
  const summarySentence = statewideEavsOnly
    ? `${st?.name ?? rec.stateAbbr} reports federal EAVS totals statewide rather than by borough or county, so local mail and list-removal counts are shown on the state page. Available 2024 wait-time survey baselines and statewide voting rules appear below.`
    : notable.length > 0
      ? `In ${rec.year}, ${rec.countyName} stood out from similar ${bucket.label} on ${notable.slice(0, 2).map((n) => n.label.toLowerCase()).join(' and ')}.`
      : `In ${rec.year}, ${rec.countyName} tracked in line with similar ${bucket.label} across reported election measures.`;

  return {
    fips,
    countyName: rec.countyName,
    stateAbbr: rec.stateAbbr,
    stateName: st?.name ?? rec.stateAbbr,
    year: rec.year,
    availableYears: store.availableYears,
    peerGroupLabel: bucket.label,
    peerCount: peers.length,
    registeredVoters: rec.registTot,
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
    constituentVcus,
    reportingPct: rec.reportingPct,
    reportingTier: rec.reportingTier ?? 'unscored',
    hasLiveWaitFeed: Boolean(matchingFeed),
    liveWaitFeedId: matchingFeed?.feed_id ?? null,
    summarySentence,
    measures,
    history,
    findings: store.findings.filter((f) => f.countyFips === fips).map(toCardSummary),
    rules: stateDetail?.rules ?? [],
    changeLog: stateDetail?.changeLog ?? [],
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

function getAvailableYearsForMeasure(
  store: CoreStore,
  measureKey: string,
  level?: 'county' | 'state' | 'town',
): number[] {
  if (measureKey === 'wait_minutes') return [2024];
  const baseYears =
    level === 'town' && store.vcuRows.length > 0
      ? Array.from(new Set(store.vcuRows.map((r) => r.year))).sort((a, b) => b - a)
      : store.availableYears;
  if (measureKey === 'reporting_score') {
    return baseYears.filter((yr) => yr >= 2020);
  }
  return baseYears;
}

function queryExploreRows(store: CoreStore, params: ExploreQueryParams) {
  const measureKey = params.measure && MEASURE_SPECS[params.measure] ? params.measure : 'mail_rejection_rate';
  const spec = MEASURE_SPECS[measureKey]!;
  const level: 'county' | 'state' | 'town' =
    spec.levelSupport === 'state'
      ? 'state'
      : params.level === 'state'
        ? 'state'
        : params.level === 'town'
          ? 'town'
          : 'county';
  const compareWithKey =
    params.compareWith && MEASURE_SPECS[params.compareWith] && params.compareWith !== measureKey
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
    const allVals = states.map((s) => computeStateMetric(store, s.abbr, year, measureKey).value);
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
      if (minCoverage80 && (repPct === null || repPct < 0.8)) continue;

      const cmp = classifyVsPeers(mv.value, allVals, {
        zThreshold: 1.4,
        minAbsoluteDiff: spec.unit === 'per1k' ? 1 : 0.005,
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
  } else if (level === 'town') {
    const vcus = store.vcuRows.filter(
      (v) => v.year === year && is50StateOrDc(store, v.stateAbbr) && (!stateFilter || v.stateAbbr === stateFilter),
    );
    const allVals = vcus.map((v) => getMetricFromVcu(v, measureKey).value);
    const q = computeQuantiles(allVals);
    const scale = q && q.iqr > 1e-9 ? q.iqr / 1.349 : q?.sd ?? 0;
    const anyVcuHasScore = vcus.some((v) => v.reportingPct !== null);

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

      const effectiveReportingPct =
        v.reportingPct ??
        (v.countyFips
          ? (store.countyYearMap.get(`${year}:${v.countyFips}`)?.reportingPct ?? null)
          : null);
      if (minCoverage80 && anyVcuHasScore && effectiveReportingPct !== null && effectiveReportingPct < 0.8) {
        continue;
      }

      let status: PeerStatus = 'not_reported';
      let statusLabel = 'Not reported';
      let zScore: number | null = null;
      if (mv.value !== null && q) {
        zScore = scale > 1e-9 ? (mv.value - q.median) / scale : 0;
        const minDiff = spec.unit === 'per1k' ? 1 : spec.unit === 'minutes' ? 2 : 0.005;
        if ((zScore >= 1.5 || mv.value > q.p90) && mv.value - q.median >= minDiff) {
          status = 'higher';
          statusLabel = 'Higher than most';
        } else if ((zScore <= -1.5 || mv.value < q.p10) && q.median - mv.value >= minDiff) {
          status = 'lower';
          statusLabel = 'Lower than most';
        } else {
          status = 'typical';
          statusLabel = 'In line with peers';
        }
      }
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
        peerMedian: q?.median ?? null,
        zScore,
        wilsonLow: wilson?.low ?? null,
        wilsonHigh: wilson?.high ?? null,
        numerator: mv.numerator,
        denominator: mv.denominator,
        registeredVoters: v.registeredVoters,
        reportingPct: v.reportingPct ?? null,
        status,
        statusLabel,
        hasErrata,
        isStatisticalCountyRollup: false,
        isMultiCountyVcu: v.isMultiCountyVcu,
        vcuAdminGrain: v.vcuAdminGrain,
      });
    }
  } else {
    const counties = getCountyUniverseForMeasure(store, year, measureKey);

    // Isolate statistical town-grouped county rollups (NE/WI) into dedicated peer buckets
    // via computePeerBucket(..., { isStatisticalCountyRollup }) so they are never scored in
    // one mixed pool against single-clerk administrative counties.
    const bucketVals = new Map<string, Array<number | null>>();
    const rollupVals: Array<number | null> = [];
    const singleClerkVals: Array<number | null> = [];
    for (const c of counties) {
      const val = getMetricFromCounty(c, measureKey).value;
      const { bucketKey } = computePeerBucket(c.registTot, c.ruralPct, {
        isStatisticalCountyRollup: c.isStatisticalCountyRollup,
      });
      const arr = bucketVals.get(bucketKey) ?? [];
      arr.push(val);
      bucketVals.set(bucketKey, arr);
      if (c.isStatisticalCountyRollup) rollupVals.push(val);
      else singleClerkVals.push(val);
    }
    const bucketQuantiles = new Map<string, ReturnType<typeof computeQuantiles>>();
    for (const [k, vals] of bucketVals.entries()) {
      bucketQuantiles.set(k, computeQuantiles(vals));
    }
    const rollupFallbackQ = computeQuantiles(rollupVals);
    const singleClerkFallbackQ = computeQuantiles(singleClerkVals);

    const filtered = stateFilter ? counties.filter((c) => c.stateAbbr === stateFilter) : counties;

    for (const c of filtered) {
      if (qFilter && !`${c.countyName} ${c.stateAbbr} ${c.fips}`.toLowerCase().includes(qFilter)) {
        continue;
      }
      const hasErrata =
        isMaterialPartialCounty(c) ||
        (store.errataByState.get(c.stateAbbr) ?? []).some((e) =>
          erratumMatchesPlace(e, { stateAbbr: c.stateAbbr, fips: c.fips, year, measureKey }),
        );
      if (hideErrata && hasErrata) continue;
      if (minCoverage80 && (c.reportingPct === null || c.reportingPct < 0.8)) continue;

      const mv = getMetricFromCounty(c, measureKey);
      const cv = compareWithKey ? getMetricFromCounty(c, compareWithKey) : null;
      const { bucketKey } = computePeerBucket(c.registTot, c.ruralPct, {
        isStatisticalCountyRollup: c.isStatisticalCountyRollup,
      });
      const rawBucketQ = bucketQuantiles.get(bucketKey) ?? null;
      const q =
        rawBucketQ && rawBucketQ.count >= 3
          ? rawBucketQ
          : c.isStatisticalCountyRollup
            ? rollupFallbackQ
            : singleClerkFallbackQ;
      const scale = q && q.iqr > 1e-9 ? q.iqr / 1.349 : q?.sd ?? 0;

      let status: PeerStatus = 'not_reported';
      let statusLabel = 'Not reported';
      let zScore: number | null = null;
      if (mv.value !== null && q) {
        zScore = scale > 1e-9 ? (mv.value - q.median) / scale : 0;
        const minDiff = spec.unit === 'per1k' ? 1 : spec.unit === 'minutes' ? 2 : 0.005;
        if ((zScore >= 1.5 || mv.value > q.p90) && mv.value - q.median >= minDiff) {
          status = 'higher';
          statusLabel = 'Higher than most';
        } else if ((zScore <= -1.5 || mv.value < q.p10) && q.median - mv.value >= minDiff) {
          status = 'lower';
          statusLabel = 'Lower than most';
        } else {
          status = 'typical';
          statusLabel = 'In line with peers';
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
        isStatisticalCountyRollup: c.isStatisticalCountyRollup,
        vcuAdminGrain: c.geoReportingGrain,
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
    townLevelAvailable: store.vcuRows.length > 0,
    year,
    availableYears,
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

  if (id === 'pattern-paperless-dre-audit-2024') {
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
    return { filename: 'data-and-democracy_paperless-dre-audit_2024.csv', csv: toCsv(headers, rows) };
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
    const endpointTag = f.adapter === 'tenex_mapbox_html' ? 'Tenex ElectionLink' : 'ArcGIS VMS';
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
      tier: 1,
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

  // Resolve all 2024 counties respecting the county MRP quality kill gate:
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
    layerCounts: Array.from(layers.entries()).map(([layer, count]) => ({ layer, count })),
    datasets: store.catalog.datasets.map((d) => ({
      alias: d.alias,
      name: d.name,
      layer: d.layer,
      description: d.description,
      license: d.license,
      rows: d.rows,
      sizeKb: Math.round(d.sizeBytes / 1024),
      columnCount: d.columns.length,
    })),
    errata: store.errataRows,
    ericTimeline: store.ericTimeline,
    measures: Object.values(MEASURE_SPECS),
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

  // Places: states, counties, and latest-year VCUs (towns, cities, election boards)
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
    .slice(0, 12)
    .map((c) => ({
      title: `${c.name}, ${c.stateAbbr}`,
      subtitle: `County profile · FIPS ${c.fips}`,
      to: `/places/${c.stateAbbr.toLowerCase()}/${c.fips}`,
      badge: 'County',
      exact: c.name.toLowerCase() === qLower,
    }));

  // Index latest available year per canonicalGeoId from store.vcuRows
  const latestVcuByGeoId = new Map<string, VcuJurisdictionRow>();
  for (const v of store.vcuRows) {
    if (!is50StateOrDc(store, v.stateAbbr)) continue;
    const prev = latestVcuByGeoId.get(v.canonicalGeoId);
    if (!prev || v.year > prev.year) {
      latestVcuByGeoId.set(v.canonicalGeoId, v);
    }
  }
  const vcuMatches = Array.from(latestVcuByGeoId.values())
    .filter((v) => {
      const base = normalizeVcuSearchBaseName(v.jurisdictionName);
      return matchesText(`${v.jurisdictionName} ${base} ${v.stateAbbr} ${v.canonicalGeoId}`);
    })
    .map((v) => {
      const base = normalizeVcuSearchBaseName(v.jurisdictionName);
      const exact =
        v.jurisdictionName.toLowerCase() === qLower ||
        base === qLower ||
        `${base}, ${v.stateAbbr.toLowerCase()}` === qLower ||
        `${base} ${v.stateAbbr.toLowerCase()}` === qLower;
      const parentFips = v.countyFips ?? v.primaryCountyFips ?? null;
      const parentCountyName = parentFips ? store.countiesByFips.get(parentFips)?.name ?? null : null;
      const grainLabel = v.vcuAdminGrain
        ? v.vcuAdminGrain.replace(/_/g, ' ').replace(/^\w/, (ch) => ch.toUpperCase())
        : 'Municipality';
      const detailParts = [
        `${grainLabel} election office`,
        v.isMultiCountyVcu
          ? 'Multi-county municipality'
          : parentCountyName,
        v.registeredVoters !== null
          ? `${v.registeredVoters.toLocaleString('en-US')} registered voters`
          : null,
      ].filter(Boolean);
      return {
        title: `${v.jurisdictionName}, ${v.stateAbbr}`,
        subtitle: detailParts.join(' · '),
        to: `/explore?level=town&state=${encodeURIComponent(v.stateAbbr)}&q=${encodeURIComponent(v.jurisdictionName)}`,
        badge: `Town / VCU · ${v.stateAbbr}`,
        exact,
        voters: v.registeredVoters ?? -1,
      };
    })
    .sort(
      (a, b) =>
        Number(b.exact) - Number(a.exact) ||
        b.voters - a.voters ||
        a.title.localeCompare(b.title),
    )
    .slice(0, 12);

  const seenPlaceUrls = new Set<string>();
  const combinedPlaces: Array<{ title: string; subtitle: string; to: string; badge: string }> = [];
  const pushPlace = (p: { title: string; subtitle: string; to: string; badge: string }) => {
    if (seenPlaceUrls.has(p.to)) return;
    seenPlaceUrls.add(p.to);
    combinedPlaces.push({ title: p.title, subtitle: p.subtitle, to: p.to, badge: p.badge });
  };
  for (const s of stateMatches.filter((x) => x.exact)) pushPlace(s);
  for (const c of countyMatches.filter((x) => x.exact)) pushPlace(c);
  for (const v of vcuMatches.filter((x) => x.exact)) pushPlace(v);
  for (const s of stateMatches) pushPlace(s);
  for (const c of countyMatches.slice(0, 8)) pushPlace(c);
  for (const v of vcuMatches.slice(0, 8)) pushPlace(v);
  const places = combinedPlaces.slice(0, 18);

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
        (jargon && m.questionSlug === jargon.questionSlug),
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

  // Choose Best Match: exact state -> exact county -> exact VCU -> election jargon/acronym -> partial county -> partial VCU -> finding -> place -> measure
  let bestMatch: SearchResponse['bestMatch'] = null;
  if (stateMatches[0]?.exact) {
    bestMatch = {
      kind: 'State overview',
      title: stateMatches[0].title,
      subtitle: `See 2004–2024 election records, county comparisons, and rules for ${stateMatches[0].title}.`,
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
  } else if (vcuMatches[0]?.exact) {
    bestMatch = {
      kind: 'Town / VCU office',
      title: vcuMatches[0].title,
      subtitle: vcuMatches[0].subtitle,
      to: vcuMatches[0].to,
      badge: vcuMatches[0].badge,
    };
  } else if (jargon && questions[0]) {
    bestMatch = {
      kind: 'Big question',
      title: questions[0].title,
      subtitle: questions[0].shortDesc,
      to: `/questions/${questions[0].slug}`,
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
  } else if (vcuMatches[0]) {
    bestMatch = {
      kind: 'Town / VCU office',
      title: vcuMatches[0].title,
      subtitle: vcuMatches[0].subtitle,
      to: vcuMatches[0].to,
      badge: vcuMatches[0].badge,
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
