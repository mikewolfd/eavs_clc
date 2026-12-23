export type PeerStatus = 'higher' | 'lower' | 'typical' | 'not_reported';

export interface QuantileSummary {
  count: number;
  median: number;
  p25: number;
  p75: number;
  p10: number;
  p90: number;
  mean: number;
  sd: number;
  iqr: number;
}

export interface PeerComparison {
  status: PeerStatus;
  label: string;
  value: number | null;
  peerMedian: number | null;
  peerP25: number | null;
  peerP75: number | null;
  peerCount: number;
  ratio: number | null;
  zScore: number | null;
  diff: number | null;
}

export interface WilsonCI {
  rate: number;
  low: number;
  high: number;
  n: number;
}

export interface CheckItem {
  id: string;
  source: string;
  agrees: boolean;
  plainSummary: string;
  technicalDetail: string;
}

export interface TimeSeriesPoint {
  year: number;
  value: number | null;
  peerMedian: number | null;
  peerP25: number | null;
  peerP75: number | null;
  numerator?: number | null;
  denominator?: number | null;
}

export interface FindingCardSummary {
  id: string;
  kind: 'place' | 'pattern';
  kindLabel: string;
  questionSlug: string;
  questionTitle: string;
  title: string;
  plainSentence: string;
  placeName: string;
  stateAbbr: string | null;
  countyFips: string | null;
  year: number;
  checksAgree: number;
  checksTotal: number;
  status: PeerStatus;
  statusLabel: string;
  headlineNumber: string;
  technicalStat: string;
}

export interface StateMultipleItem {
  stateAbbr: string;
  stateName: string;
  eventYear: number | null;
  tag: string;
  tone: 'orange' | 'blue' | 'neutral';
  beforeValue: number | null;
  afterValue: number | null;
  formattedBefore: string;
  formattedAfter: string;
  points: Array<{ year: number; value: number | null }>;
}

export interface StateMultiplesSection {
  heading: string;
  description: string;
  unit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score';
  initialVisibleCount: number;
  items: StateMultipleItem[];
}

export interface FindingDetail extends FindingCardSummary {
  subtitle: string;
  measureKey: string;
  measureLabel: string;
  measureUnit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score';
  value: number | null;
  peerMedian: number | null;
  peerP25: number | null;
  peerP75: number | null;
  peerGroupLabel: string;
  peerCount: number;
  wilsonCI: WilsonCI | null;
  formattedWilsonCI?: string | null;
  zScore: number | null;
  numerator: number | null;
  denominator: number | null;
  reportingScore: number | null;
  series: TimeSeriesPoint[];
  seriesLabel?: string;
  seriesDescription?: string;
  csvExportUrl?: string;
  groupComparison?: {
    groupALabel: string;
    groupBLabel: string;
    eventYear: number;
    eventLabel: string;
    points: Array<{
      year: number;
      groupA: number | null;
      groupB: number | null;
      groupACount: number;
      groupBCount: number;
    }>;
  };
  stateMultiples?: StateMultiplesSection;
  checks: CheckItem[];
  unknowns: string[];
  whatCanIDo: Array<{ label: string; detail: string; href?: string }>;
  glossary: Array<{ term: string; plain: string; officialCode?: string }>;
  nextLinks: Array<{ label: string; description: string; to: string }>;
}

export interface StateReportingBar {
  stateAbbr: string;
  stateName: string;
  reportedPct: number;
  notAvailablePct: number;
  blankPct: number;
  tier: string;
  jurisdictions: number;
}

export interface QuestionOverview {
  slug: string;
  title: string;
  shortDesc: string;
  yearSpan: string;
  findingCount: number;
  headlineStat: string;
  sourceLabel: string;
}

export interface HomeSummaryResponse {
  catalogVersion: string;
  activeReleaseId: string;
  datasetCount: number;
  latestYear: number;
  yearSpan: string;
  jurisdictionCount: number;
  stateCount: number;
  findings: FindingCardSummary[];
  questions: QuestionOverview[];
  reportingBars: StateReportingBar[];
  reportingSummary: {
    medianPct: number;
    statesAbove90: number;
    statesBelow80: number;
    year: number;
  };
  liveWaitStatus: {
    activeElection: boolean;
    electionName: string | null;
    electionDate: string | null;
    feedCount: number;
  };
}

export interface StateTileDatum {
  stateAbbr: string;
  stateName: string;
  value: number | null;
  formattedValue: string;
  level: 0 | 1 | 2 | 3 | 4;
  statusLabel: string;
  numerator?: number | null;
  denominator?: number | null;
  reportingPct?: number | null;
}

export interface QuestionDetailResponse {
  slug: string;
  title: string;
  plainIntro: string;
  yearSpan: string;
  latestYear: number;
  kpis: Array<{
    label: string;
    value: string;
    detail: string;
    technical: string;
  }>;
  findings: FindingCardSummary[];
  tileMap: {
    measureLabel: string;
    unit: string;
    legend: Array<{ level: number; label: string }>;
    states: StateTileDatum[];
  };
  measures: Array<{
    key: string;
    plainName: string;
    description: string;
    formula: string;
    coveragePct: number;
    source: string;
    eavsItems: string;
    exploreKey?: string;
  }>;
  lawsAndCourts: {
    lawEvents: Array<{
      id: string;
      stateAbbr: string;
      stateName: string;
      policy: string;
      value: string;
      direction: string;
      effectiveDate: string;
      isJudicialOverride: boolean;
      citation: string;
      notes: string;
    }>;
    courtCases: Array<{
      id: string;
      stateAbbr: string;
      caseName: string;
      courtName: string;
      year: number;
      dateFiled: string;
      status: string;
      topics: string;
      purcellMentioned: boolean;
      emergencyRelief: boolean;
      summary: string;
    }>;
  };
  equipmentBreakdown?: {
    year: number;
    totalJurisdictions: number;
    markingMethods: Array<{ label: string; count: number; sharePct: number }>;
    manufacturers: Array<{ label: string; count: number; sharePct: number }>;
    auditStatesCount: number;
    rlaStatesCount: number;
    paperlessDiscrepancies: Array<{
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
    }>;
  };
  about: {
    sources: string[];
    limitations: string[];
    methodNote: string;
  };
}

export interface StateMeasureCompare {
  key: string;
  label: string;
  unit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score';
  value: number | null;
  formattedValue: string;
  peerMedian: number | null;
  peerP25: number | null;
  peerP75: number | null;
  formattedPeerMedian: string;
  status: PeerStatus;
  statusLabel: string;
  plainSentence: string;
  numerator: number | null;
  denominator: number | null;
  wilsonCI: WilsonCI | null;
  zScore: number | null;
}

export interface CountyGridTile {
  fips: string;
  countyName: string;
  value: number | null;
  formattedValue: string;
  status: PeerStatus;
  statusLabel: string;
  registeredVoters: number | null;
  reportingPct: number | null;
  hasErrata: boolean;
}

export interface VcuJurisdictionRow {
  year: number;
  stateAbbr: string;
  canonicalGeoId: string;
  jurisdictionName: string;
  countyFips: string | null;
  primaryCountyFips?: string | null;
  vcuAdminGrain: string | null;
  isMultiCountyVcu: boolean;
  registeredVoters: number | null;
  turnoutTotal: number | null;
  mailTrans: number | null;
  mailRet: number | null;
  mailRej: number | null;
  removTot?: number | null;
  removA12e?: number | null;
  mailRejectionRate: number | null;
  mailReturnRate: number | null;
  purgeRate: number | null;
  nonvotingRemovalRate: number | null;
  votersPerPollworker: number | null;
  provRej: number | null;
  provRejPer1k: number | null;
  reportingPct?: number | null;
  reportingTier?: string | null;
  hasUpstreamErrataFlag?: boolean;
  vtShiftQuarantineFlag: boolean;
  smallNSuppressedFlag: boolean;
  pworkerStatutoryFloorFlag: boolean;
}

export interface VcuListResponse {
  stateAbbr?: string;
  stateName?: string;
  year: number;
  availableYears: number[];
  townLevelAvailable: boolean;
  totalCount: number;
  rows: VcuJurisdictionRow[];
}

export interface AllStatesSummaryResponse {
  year: number;
  availableYears: number[];
  measureKey: string;
  tileMap: {
    measureLabel: string;
    unit: string;
    legend: Array<{ level: number; label: string }>;
    states: StateTileDatum[];
  };
  states: Array<{
    stateAbbr: string;
    stateName: string;
    registeredVoters: number | null;
    turnoutTotal: number | null;
    turnoutRate: number | null;
    mailRejectionRate: number | null;
    purgeRate: number | null;
    reportingPct: number | null;
    countyCount: number;
    eavsReportingGrain?: string;
    adminAuthorityGrain?: string;
    hasCountyElectionAdmin?: boolean;
    isStatisticalCountyRollupState?: boolean;
  }>;
}

export interface StateDetailResponse {
  stateAbbr: string;
  stateName: string;
  stateFips: string;
  year: number;
  availableYears: number[];
  measureKey: string;
  measureLabel: string;
  summarySentence: string;
  eavsReportingGrain?: string;
  adminAuthorityGrain?: string;
  hasCountyElectionAdmin?: boolean;
  isStatisticalCountyRollupState?: boolean;
  governanceBanner?: string | null;
  vcuAvailable?: boolean;
  vcuCount?: number;
  kpis: {
    registeredVoters: number | null;
    turnoutTotal: number | null;
    turnoutRateCvap: number | null;
    countyCount: number;
    reportingPct: number | null;
    reportingTier: string;
  };
  measures: StateMeasureCompare[];
  findings: FindingCardSummary[];
  countyGrid: CountyGridTile[];
  furthestCounties: CountyGridTile[];
  rules: Array<{ label: string; value: string; source: string }>;
  changeLog: Array<{
    date: string;
    category: 'law' | 'eric' | 'court';
    title: string;
    detail: string;
  }>;
  errata: Array<{
    year: string;
    item: string;
    issue: string;
    source: string;
  }>;
}

export interface CountyDetailResponse {
  fips: string;
  countyName: string;
  stateAbbr: string;
  stateName: string;
  year: number;
  availableYears: number[];
  peerGroupLabel: string;
  peerCount: number;
  registeredVoters: number | null;
  turnoutTotal: number | null;
  ruralPct: number | null;
  formattedRuralPct: string;
  statewideEavsOnly?: boolean;
  geoReportingGrain?: string | null;
  isStatisticalCountyRollup?: boolean;
  droppedMuniVoterShare?: number | null;
  countyRollupCompletenessTier?: string | null;
  eavsJurisdictionCount?: number | null;
  alfinHasCountyGov?: boolean | null;
  alfinUnitScope?: string | null;
  registryIsPartialCountyFeed?: boolean;
  registryCoveredJurisdictionName?: string | null;
  pworkerStatutoryFloorFlag?: boolean;
  vtShiftQuarantineFlag?: boolean;
  unknowns?: string[];
  constituentVcus?: VcuJurisdictionRow[];
  reportingPct: number | null;
  reportingTier: string;
  hasLiveWaitFeed: boolean;
  liveWaitFeedId: string | null;
  summarySentence: string;
  measures: StateMeasureCompare[];
  history: Array<{
    year: number;
    mailRejectionRate: number | null;
    purgeRate: number | null;
    mailReturnRate: number | null;
    turnoutTotal: number | null;
  }>;
  findings: FindingCardSummary[];
  rules: Array<{ label: string; value: string; source: string }>;
  changeLog: Array<{
    date: string;
    category: 'law' | 'eric' | 'court';
    title: string;
    detail: string;
  }>;
  errata: Array<{
    year: string;
    item: string;
    issue: string;
    source: string;
  }>;
}

export interface ExploreQueryParams {
  measure?: string;
  compareWith?: string;
  level?: 'county' | 'state' | 'town';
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

export interface ExploreRow {
  id: string;
  name: string;
  stateAbbr: string;
  stateName: string;
  countyFips: string | null;
  primaryCountyFips?: string | null;
  year: number;
  value: number | null;
  formattedValue: string;
  compareValue: number | null;
  formattedCompareValue: string | null;
  peerMedian: number | null;
  zScore: number | null;
  wilsonLow: number | null;
  wilsonHigh: number | null;
  numerator: number | null;
  denominator: number | null;
  registeredVoters: number | null;
  reportingPct: number | null;
  status: PeerStatus;
  statusLabel: string;
  hasErrata: boolean;
  isStatisticalCountyRollup?: boolean;
  isMultiCountyVcu?: boolean;
  vcuAdminGrain?: string | null;
}

export interface ExploreResponse {
  measureKey: string;
  measureLabel: string;
  measureUnit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score';
  compareWithKey: string | null;
  compareWithLabel: string | null;
  compareWithUnit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score' | null;
  level: 'county' | 'state' | 'town';
  townLevelAvailable?: boolean;
  year: number;
  availableYears: number[];
  totalMatched: number;
  reportedCount: number;
  notReportedCount: number;
  page: number;
  pageSize: number;
  sortBy: string;
  sortDir: 'asc' | 'desc';
  summary: {
    median: number | null;
    p25: number | null;
    p75: number | null;
    coveragePct: number;
  };
  rows: ExploreRow[];
  scatterPoints: Array<{
    id: string;
    name: string;
    stateAbbr: string;
    countyFips: string | null;
    x: number;
    y: number;
    status: PeerStatus;
    size: number;
  }>;
  stateMap: StateTileDatum[];
}

export interface SearchResponse {
  query: string;
  jargonNote: string | null;
  bestMatch: {
    kind: string;
    title: string;
    subtitle: string;
    to: string;
    badge: string;
  } | null;
  groups: {
    places: Array<{ title: string; subtitle: string; to: string; badge: string }>;
    findings: FindingCardSummary[];
    questions: QuestionOverview[];
    measures: Array<{ key: string; title: string; subtitle: string; to: string; officialCode: string }>;
    datasets: Array<{ alias: string; title: string; layer: string; rows: number; description: string }>;
  };
  totalCount: number;
}
