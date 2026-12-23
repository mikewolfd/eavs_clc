import {
  cleanNumeric,
  computeQuantiles,
  resolveWaitTimeEstimate,
} from './analytics.js';
import type { DdkCatalogState } from './catalog.js';
import { HIGH_REPORTING_THRESHOLD, LOW_REPORTING_THRESHOLD } from './thresholds.js';
import type { FindingDetail, MeasureOption, MeasureUnit } from './types.js';

export { HIGH_REPORTING_THRESHOLD, LOW_REPORTING_THRESHOLD };
/** Fewest survey answers a county needs before we show its own wait-time average. */
export const MIN_WAIT_RESPONSES = 10;

/** Elections for which the catalog counts each county's Election Day polling places. */
export const POLLING_PLACE_YEARS = [2020, 2024] as const;

export interface MeasureSpec {
  key: string;
  label: string;
  shortLabel: string;
  unit: MeasureUnit;
  topicSlug: string;
  description: string;
  formula: string;
  eavsItems: string;
  source: string;
  nounPlural: string;
  levelSupport: 'both' | 'state';
  /** For a count per something, what it is counted per, e.g. "poll worker". */
  per?: string;
}

export const MEASURE_SPECS: Record<string, MeasureSpec> = {
  mail_rejection_rate: {
    key: 'mail_rejection_rate',
    label: 'Mail ballots rejected',
    shortLabel: 'Mail rejection',
    unit: 'percent',
    topicSlug: 'mail-voting',
    description: 'Of the mail ballots sent back, the share not counted.',
    formula: 'Rejected mail ballots ÷ Returned mail ballots (C4a ÷ C1b)',
    eavsItems: 'C1b, C4a, C4b–C4q',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'returned mail ballots',
    levelSupport: 'both',
  },
  mail_return_rate: {
    key: 'mail_return_rate',
    label: 'Mail ballots returned',
    shortLabel: 'Mail return',
    unit: 'percent',
    topicSlug: 'mail-voting',
    description: 'Of the mail ballots sent to voters, the share that came back.',
    formula: 'Returned mail ballots ÷ Transmitted mail ballots (C1b ÷ C1a)',
    eavsItems: 'C1a, C1b',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'sent mail ballots',
    levelSupport: 'both',
  },
  purge_rate: {
    key: 'purge_rate',
    label: 'Taken off the voter list',
    shortLabel: 'Taken off the list',
    unit: 'percent',
    topicSlug: 'voter-rolls',
    description: 'Of the people on the voter list, the share taken off in the two years before the election.',
    formula: 'Total removals ÷ Total registered voters (A12a ÷ A1a)',
    eavsItems: 'A1a, A12a–A12h',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'registered voters',
    levelSupport: 'both',
  },
  nonvoting_removal_rate: {
    key: 'nonvoting_removal_rate',
    label: 'Removed for not voting',
    shortLabel: 'Removed for not voting',
    unit: 'percent',
    topicSlug: 'voter-rolls',
    description: 'Of the people on the voter list, the share taken off after not answering a mailed address check and not voting in two federal elections.',
    formula: 'Failure-to-respond removals ÷ Total registered voters (A12e ÷ A1a)',
    eavsItems: 'A1a, A12e, A9a',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'registered voters',
    levelSupport: 'both',
  },
  provisional_rejection_per_1k: {
    key: 'provisional_rejection_per_1k',
    label: 'Provisional ballots rejected per 1,000 votes',
    shortLabel: 'Provisional ballots rejected',
    unit: 'per1k',
    topicSlug: 'votes',
    description: 'Provisional ballots not counted, for every 1,000 votes cast.',
    formula: '(Rejected provisional ballots ÷ Total turnout) × 1,000 (E1d ÷ F1a)',
    eavsItems: 'E1a, E1d, F1a',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'votes cast',
    levelSupport: 'both',
  },
  uocava_rejection_rate: {
    key: 'uocava_rejection_rate',
    label: 'Military and overseas ballots rejected',
    shortLabel: 'Military and overseas',
    unit: 'percent',
    topicSlug: 'votes',
    description: 'Of the ballots sent back by military and overseas voters, the share not counted. Shown for states only.',
    formula: 'Rejected UOCAVA ballots ÷ Returned UOCAVA ballots (B18a ÷ B11a)',
    eavsItems: 'B5a, B11a, B18a',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'returned overseas and military ballots',
    levelSupport: 'state',
  },
  wait_minutes: {
    key: 'wait_minutes',
    label: 'Estimated wait at the polls',
    shortLabel: 'Wait at the polls',
    unit: 'minutes',
    topicSlug: 'polling-places',
    description: 'Estimated average wait to vote in person, from a national voter survey. Where too few people in a county answered, we show the state estimate. For a state, this is its middle county.',
    formula: `Direct SPAE county mean (n ≥ ${MIN_WAIT_RESPONSES}) or state MRP baseline`,
    eavsItems: 'MIT SPAE + State MRP',
    source: 'Survey of the Performance of American Elections (MIT)',
    nounPlural: 'in-person voters',
    levelSupport: 'both',
  },
  voters_per_pollworker: {
    key: 'voters_per_pollworker',
    label: 'Voters per poll worker',
    shortLabel: 'Voters / poll worker',
    unit: 'ratio',
    topicSlug: 'machines',
    description: 'People who voted in person on Election Day, for each poll worker. Where a county did not report that count, we use everyone who voted. For a state, this is its middle county.',
    formula: 'Election Day in-person voters, or total turnout if blank ÷ Total poll workers (F1b or F1a ÷ D3a)',
    eavsItems: 'D3a, F1b, F1a',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'voters',
    per: 'poll worker',
    levelSupport: 'both',
  },
  reporting_score: {
    key: 'reporting_score',
    label: 'Reporting score',
    shortLabel: 'Reporting score',
    unit: 'score',
    topicSlug: 'records',
    description: 'Of the federal survey questions that apply to an office, the share it answered with a number.',
    formula: 'Reported applicable items ÷ Total applicable items',
    eavsItems: 'All applicable EAVS sections A–F',
    source: 'Our reporting scorecard, from EAVS',
    nounPlural: 'survey questions',
    levelSupport: 'both',
  },
  turnout_rate: {
    key: 'turnout_rate',
    label: 'Voter turnout',
    shortLabel: 'Turnout',
    unit: 'percent',
    topicSlug: 'votes',
    description: 'Of the people eligible to vote, the share who cast a ballot. Shown for states only.',
    formula: 'Total ballots counted ÷ Voting-eligible population (UF VEP / CVAP)',
    eavsItems: 'F1a + UF VEP',
    source: 'EAVS and the UF Election Lab',
    nounPlural: 'eligible voters',
    levelSupport: 'state',
  },
  voters_per_polling_place: {
    key: 'voters_per_polling_place',
    label: 'Voters per polling place',
    shortLabel: 'Voters / polling place',
    unit: 'ratio',
    topicSlug: 'polling-places',
    description: 'People who voted in person on Election Day, for each polling place open that day.',
    formula: 'Election Day in-person voters ÷ Election Day polling places (F1b ÷ D2a)',
    eavsItems: 'F1b, Election Day polling places',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'voters',
    per: 'polling place',
    levelSupport: 'both',
  },
  dropboxes_per_100k: {
    key: 'dropboxes_per_100k',
    label: 'Drop boxes per 100,000 voters',
    shortLabel: 'Drop boxes',
    unit: 'per100k',
    topicSlug: 'polling-places',
    description: 'Ballot drop boxes for every 100,000 active registered voters. Some states do not allow them.',
    formula: '(Drop boxes ÷ Active registered voters) × 100,000',
    eavsItems: 'Drop boxes, A1b',
    source: 'Federal election survey (EAVS)',
    nounPlural: 'registered voters',
    levelSupport: 'both',
  },
  spending_per_voter: {
    key: 'spending_per_voter',
    label: 'Election spending per voter, per year',
    shortLabel: 'Spending per voter',
    unit: 'dollars',
    topicSlug: 'money',
    description:
      'What local offices spent on elections in a year, for each active registered voter. It is averaged over four years, because buying machines makes one year look high.',
    formula: '(Four years of election spending ÷ 4) ÷ Active registered voters',
    eavsItems: 'State and county budgets, A1b',
    source: 'State-published county budgets',
    nounPlural: 'active registered voters',
    levelSupport: 'both',
  },
  disability_turnout_gap: {
    key: 'disability_turnout_gap',
    label: 'Turnout gap for voters with disabilities',
    shortLabel: 'Disability turnout gap',
    unit: 'points',
    topicSlug: 'equal-access',
    description:
      'Turnout of people without a disability, minus turnout of people with one. Estimated from a Census survey and shown for states only.',
    formula: 'Turnout without a disability − Turnout with a disability (CPS, adjusted to official turnout)',
    eavsItems: 'Census CPS Voting Supplement',
    source: 'Census voting survey, adjusted to official turnout',
    nounPlural: 'eligible voters',
    levelSupport: 'state',
  },
  no_president_vote_rate: {
    key: 'no_president_vote_rate',
    label: 'Ballots with no countable vote for president',
    shortLabel: 'No countable vote',
    unit: 'percent',
    topicSlug: 'votes',
    description:
      'Of all ballots, the share with no vote for president that could be counted. The voter skipped it, or marked too many choices. Few states publish this.',
    formula: 'Ballots with no countable vote for president ÷ All ballots in the presidential returns',
    eavsItems: 'MIT Election Data and Science Lab returns',
    source: 'Certified results, from MIT Election Lab',
    nounPlural: 'ballots',
    levelSupport: 'state',
  },
};

export interface CountyYearRecord {
  year: number;
  stateAbbr: string;
  fips: string;
  countyName: string;
  isPartial: boolean;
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
  /** Rejection rate in the state's own mail ballot file, where one is published. */
  stateAdminMailRejRate: number | null;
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
  // Polling places, money and local context
  electionDayVoters: number | null;
  /** True where any voter in the county can use any polling place. */
  voteCenters: boolean | null;
  pollingPlaces: number | null;
  dropboxes: number | null;
  dropboxesPer100k: number | null;
  /** Only where the budget covers elections alone and can be compared with other counties. */
  spendingPerVoter: number | null;
  limitedEnglishRate: number | null;
  noInternetRate: number | null;
  hasTribalLand: boolean | null;
  /** Major disasters declared before the election that year. */
  disasterCount: number | null;
}

/** Starting values for the fields that not every county-year has a row for. */
export const NO_LOCAL_DETAIL = {
  electionDayVoters: null,
  voteCenters: null,
  pollingPlaces: null,
  dropboxes: null,
  dropboxesPer100k: null,
  spendingPerVoter: null,
  limitedEnglishRate: null,
  noInternetRate: null,
  hasTribalLand: null,
  disasterCount: null,
} satisfies Partial<CountyYearRecord>;

export interface CoreStore {
  loadedAt: number;
  catalog: DdkCatalogState;
  statesByAbbr: Map<string, { abbr: string; name: string; fips: string; isTerritory: boolean }>;
  countiesByFips: Map<string, { fips: string; stateAbbr: string; name: string }>;
  countyYearMap: Map<string, CountyYearRecord>; // key = `${year}:${fips}`
  countiesByYear: Map<number, CountyYearRecord[]>;
  countyHistoryByFips: Map<string, CountyYearRecord[]>;
  mart1ByStateYear: Map<string, Record<string, any>>;
  mart5ByStateYear: Map<string, Record<string, any>>;
  scoreStateByStateYear: Map<string, Record<string, any>>;
  /** Turnout with and without a disability, and the gap between them, by state and year. */
  disabilityByStateYear: Map<string, { withDisability: number; without: number; gap: number }>;
  /** Places that must offer voting help in a language, from the Census. */
  languageHelp: Array<Record<string, any>>;
  lawPanelByStateYear: Map<string, Record<string, any>>;
  lawEvents: Array<Record<string, any>>;
  purcellCases: Array<Record<string, any>>;
  vvInventory: Array<Record<string, any>>;
  vvDreAudit: Array<Record<string, any>>;
  waitMrpByFips: Map<string, Record<string, any>>;
  /** Election year the wait-time table covers, read from its Year column. */
  waitYear: number;
  /** Year of the newest Verified Voting inventory in the catalog. */
  equipmentYear: number;
  /** Years with at least one reported value, per measure. Filled on first use. */
  measureYears: Map<string, number[]>;
  errataRows: Array<Record<string, string>>;
  errataByState: Map<string, Array<Record<string, string>>>;
  ericTimeline: Array<Record<string, string>>;
  findings: FindingDetail[];
  findingsById: Map<string, FindingDetail>;
  latestYear: number;
  availableYears: number[];
}

export function str(v: unknown): string {
  return v === null || v === undefined ? '' : String(v).trim();
}

export function boolVal(v: unknown): boolean | null {
  if (typeof v === 'boolean') return v;
  if (v === 'true' || v === 'True' || v === 1) return true;
  if (v === 'false' || v === 'False' || v === 0) return false;
  return null;
}

export function normalizeFips(raw: unknown): string {
  const s = str(raw).replace(/\.0$/, '');
  if (!s) return '';
  return s.padStart(5, '0');
}

export function is50StateOrDc(store: CoreStore, stateAbbr: string): boolean {
  const st = store.statesByAbbr.get(stateAbbr.trim().toUpperCase());
  return Boolean(st && !st.isTerritory);
}

/**
 * Canonical 50-state + D.C. county/borough count (excludes 91 U.S. territory subdivisions).
 */
export function getNonTerritoryCountyCount(store: CoreStore): number {
  let count = 0;
  for (const c of store.countiesByFips.values()) {
    if (is50StateOrDc(store, c.stateAbbr)) count += 1;
  }
  return count;
}

/**
 * Canonical county universe for a given year & measure across 50 states + D.C.
 * For county datasets outside the survey like wait_minutes (polling-wait-times-mrp-county),
 * unions in Alaska's 30 boroughs so Explore, StatePage, Places, and WaitTimes share
 * the exact same 3,144-county universe.
 */
export function getCountyUniverseForMeasure(
  store: CoreStore,
  year: number,
  measureKey: string,
): CountyYearRecord[] {
  const base = (store.countiesByYear.get(year) ?? []).filter((c) => is50StateOrDc(store, c.stateAbbr));
  if (year === store.waitYear && measureKey === 'wait_minutes') {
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

export interface DreAuditRow {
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
 * Canonical EAVS vs Verified Voting paperless DRE audit builder (50 states + D.C.).
 * Keeps standalone paperless DREs strictly separated from hybrid optical-scan/assistive DREs
 * (which are NOT counted as discrepancies in the upstream audit) and exposes the two-way
 * EAVS-only vs Verified-Voting-only breakdown plus states with missing EAVS equipment items.
 */
export function buildDreAuditSummary(store: CoreStore) {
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
export function buildStateReportingSummary(store: CoreStore, year: number) {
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
  const above90 = states.filter((s) => s.reported >= HIGH_REPORTING_THRESHOLD);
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

export function getMetricFromCounty(r: CountyYearRecord, key: string): {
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
      return { value: r.votersPerPollworker, numerator: null, denominator: null };
    case 'voters_per_polling_place':
      return {
        value: r.electionDayVoters && r.pollingPlaces ? r.electionDayVoters / r.pollingPlaces : null,
        numerator: r.electionDayVoters,
        denominator: r.pollingPlaces,
      };
    case 'dropboxes_per_100k':
      return { value: r.dropboxesPer100k, numerator: r.dropboxes, denominator: r.registActv };
    case 'spending_per_voter':
      return { value: r.spendingPerVoter, numerator: null, denominator: null };
    case 'reporting_score':
      return { value: r.reportingPct, numerator: null, denominator: null };
    default:
      return { value: null, numerator: null, denominator: null };
  }
}

interface MetricValue {
  value: number | null;
  numerator: number | null;
  denominator: number | null;
}

/** Measures that come as one number per state, or as an estimate for every county. The rest are added up from counties. */
const WHOLE_STATE_MEASURES = new Set([
  'uocava_rejection_rate',
  'turnout_rate',
  'no_president_vote_rate',
  'disability_turnout_gap',
  'reporting_score',
  'wait_minutes',
]);

/** A state's number needs counties with at least this share of the state's voters behind it. */
const MIN_STATE_COVERAGE = 0.5;

/** The share of a state's voters who live in counties that have this measure. */
function stateCoverage(counties: CountyYearRecord[], key: string): number {
  const size = counties.some((c) => c.turnoutTot) ? 'turnoutTot' : 'registTot';
  const voters = (list: CountyYearRecord[]) => list.reduce((sum, c) => sum + (c[size] ?? 0), 0);
  const all = voters(counties);
  return all > 0 ? voters(counties.filter((c) => getMetricFromCounty(c, key).value !== null)) / all : 1;
}

/** A state's number for one measure, with the share of its voters it covers. Null when it covers too few. */
export function computeStateMetric(
  store: CoreStore,
  stateAbbr: string,
  year: number,
  key: string,
): MetricValue & { coverage: number } {
  const metric = computeWithoutCoverage(store, stateAbbr, year, key);
  if (metric.value === null || WHOLE_STATE_MEASURES.has(key)) return { ...metric, coverage: 1 };
  const counties = (store.countiesByYear.get(year) ?? []).filter((c) => c.stateAbbr === stateAbbr);
  const coverage = stateCoverage(counties, key);
  return coverage < MIN_STATE_COVERAGE
    ? { value: null, numerator: null, denominator: null, coverage }
    : { ...metric, coverage };
}

function computeWithoutCoverage(store: CoreStore, stateAbbr: string, year: number, key: string): MetricValue {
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
  if (key === 'no_president_vote_rate') {
    const lost = cleanNumeric(m1?.medsl_pres_residual_votes);
    const votes = cleanNumeric(m1?.medsl_pres_total_votes);
    return {
      value: cleanNumeric(m1?.medsl_pres_residual_vote_rate, { maxRate: 1 }),
      numerator: lost,
      denominator: lost !== null ? votes : null,
    };
  }
  if (key === 'disability_turnout_gap') {
    return { value: store.disabilityByStateYear.get(`${year}:${stateAbbr}`)?.gap ?? null, numerator: null, denominator: null };
  }
  if (key === 'reporting_score') {
    const rate = cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 });
    return {
      value: rate,
      numerator: cleanNumeric(sc?.reported),
      denominator: cleanNumeric(sc?.applicable_cells),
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

  // Aggregate county rows for this state & year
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
  if (key === 'voters_per_polling_place' || key === 'dropboxes_per_100k') {
    let num = 0;
    let den = 0;
    for (const c of counties) {
      const m = getMetricFromCounty(c, key);
      if (m.value === null || m.numerator === null || !m.denominator) continue;
      num += m.numerator;
      den += m.denominator;
    }
    const scale = key === 'dropboxes_per_100k' ? 100_000 : 1;
    return den > 0
      ? { value: (num / den) * scale, numerator: num, denominator: den }
      : { value: null, numerator: null, denominator: null };
  }
  if (key === 'spending_per_voter') {
    const q = computeQuantiles(counties.map((c) => c.spendingPerVoter));
    return { value: q?.median ?? null, numerator: null, denominator: null };
  }
  if (key === 'voters_per_pollworker') {
    const vals = counties.map((c) => c.votersPerPollworker).filter((v): v is number => v !== null);
    const q = computeQuantiles(vals);
    return { value: q?.median ?? null, numerator: null, denominator: null };
  }
  return { value: null, numerator: null, denominator: null };
}

export function buildSyntheticCountyRecord(
  store: CoreStore,
  meta: { fips: string; name: string; stateAbbr: string },
  year: number,
): CountyYearRecord {
  const mrpRow = year === store.waitYear ? store.waitMrpByFips.get(meta.fips) : undefined;
  const waitEst = mrpRow ? resolveWaitTimeEstimate(mrpRow) : null;
  return {
    year,
    stateAbbr: meta.stateAbbr,
    fips: meta.fips,
    countyName: meta.name,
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
    reportingPct: null,
    reportingTier: null,
    ...NO_LOCAL_DETAIL,
  };
}


/** Years, newest first, with at least one reported value for the measure in the 50 states and D.C. */
export function getAvailableYearsForMeasure(store: CoreStore, measureKey: string): number[] {
  const cached = store.measureYears.get(measureKey);
  if (cached) return cached;
  const states = Array.from(store.statesByAbbr.values()).filter((s) => !s.isTerritory);
  const years =
    measureKey === 'wait_minutes'
      ? [store.waitYear]
      : store.availableYears.filter((yr) => states.some((s) => computeStateMetric(store, s.abbr, yr, measureKey).value !== null));
  store.measureYears.set(measureKey, years);
  return years;
}

/** The measures a page offers, with the years each one covers. */
export function buildMeasureOptions(store: CoreStore, keys: string[] = Object.keys(MEASURE_SPECS)): MeasureOption[] {
  return keys.map((key) => {
    const spec = MEASURE_SPECS[key]!;
    return {
      key,
      label: spec.label,
      description: spec.description,
      unit: spec.unit,
      topicSlug: spec.topicSlug,
      levelSupport: spec.levelSupport,
      years: getAvailableYearsForMeasure(store, key),
    };
  });
}
