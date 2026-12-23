import type { HeldBack, HeldCount } from './held-back.js';

/** How a measure's value is written. `points` is a gap between two shares. */
export type MeasureUnit =
  | 'percent'
  | 'per1k'
  | 'per100k'
  | 'minutes'
  | 'ratio'
  | 'score'
  | 'dollars'
  | 'points';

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

export type CheckVerdict = 'agrees' | 'differs' | 'no_data';

/** One comparison with a separate record. Only these are counted in "N of M checks agree". */
export interface CheckItem {
  id: string;
  source: string;
  verdict: CheckVerdict;
  agrees: boolean;
  plainSummary: string;
  technicalDetail: string;
}

/** Background that helps a reader but neither supports nor weakens a finding. Never counted. */
export interface ContextNote {
  id: string;
  source: string;
  plainSummary: string;
  technicalDetail: string;
}

export interface FindingAction {
  heading: string;
  body: string;
  links: Array<{ label: string; href: string }>;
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
  topicSlug: string;
  topicName: string;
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
  /** Word before the year on the dashed line, e.g. "Left". */
  eventWord?: string;
  description: string;
  unit: MeasureUnit;
  initialVisibleCount: number;
  items: StateMultipleItem[];
}

export interface FindingDetail extends FindingCardSummary {
  subtitle: string;
  measureKey: string;
  measureLabel: string;
  measureUnit: MeasureUnit;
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
  context: ContextNote[];
  unknowns: string[];
  action: FindingAction;
  glossary: Array<{ term: string; plain: string; officialCode?: string }>;
  nextLinks: Array<{ label: string; description: string; to: string }>;
}

/** A measure the reader can pick, with the years the data covers. */
export interface MeasureOption {
  key: string;
  label: string;
  /** What the measure counts, in a sentence or two. */
  description: string;
  unit: MeasureUnit;
  topicSlug: string;
  levelSupport: 'both' | 'state';
  years: number[];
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
  topic: string;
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
  /** Tables that hold one publisher's records, before anything is combined. */
  sourceCount: number;
  topics: TopicCardData[];
  dataLayers: DataLibraryResponse['layers'];
  questions: QuestionOverview[];
  reportingBars: StateReportingBar[];
  reportingSummary: {
    lowThresholdPct: number;
    highThresholdPct: number;
    /** Share of questions that counts as "left out" below the low threshold, in words. */
    lowShareWords: string;
    lowestState: string | null;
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
  /** Share of the state's voters behind the number, when some counties are missing from it. */
  partialCoverage?: number | null;
}

export interface StateTileMapData {
  measureKey: string;
  measureLabel: string;
  year: number;
  unit: string;
  legend: Array<{ level: number; label: string }>;
  states: StateTileDatum[];
}

/** One extra look at a topic: a short text with bars, a table, or both. */
export interface DataPanel {
  id: string;
  /** Who published the numbers, and for when. */
  eyebrow: string;
  heading: string;
  text: string;
  bars?: Array<{ label: string; value: number; formatted: string; to?: string }>;
  /** `sort` is the number behind a cell's text. `missing` marks a cell that says there is no value, so it sorts last. */
  table?: { columns: string[]; rows: Array<Array<{ text: string; to?: string; sort?: number | null; missing?: true }>> };
  /** What the numbers leave out. */
  note?: string;
  link?: { label: string; to: string };
}

export interface TopicCardData {
  slug: string;
  name: string;
  title: string;
  shortDesc: string;
  sources: string;
  findingCount: number;
  /** What is waiting on the topic's page, e.g. "3 places stand out". */
  leadsLine: string;
}

export interface TableSummary {
  alias: string;
  name: string;
  layer: string;
  layerName: string;
  description: string;
  topics: Array<{ slug: string; name: string }>;
  rows: number;
  sizeBytes: number;
  columnCount: number;
}

export interface DataLibraryResponse {
  releaseId: string;
  layers: Array<{ layer: string; name: string; plain: string; count: number; examples: string[] }>;
  topics: Array<{ slug: string; name: string; count: number }>;
  tables: TableSummary[];
}

export interface TableDetailResponse extends TableSummary {
  releaseId: string;
  limitations: string;
  origin: string;
  columns: Array<{ name: string; type: string; description: string }>;
  /** True when a column in the table states the license of each row. */
  hasLicenseColumn: boolean;
  files: Array<{ name: string; url: string; rows: number; sizeBytes: number }>;
}

export interface TopicDetailResponse extends QuestionDetailResponse {
  name: string;
  sources: string;
  panels: DataPanel[];
  narrower: QuestionOverview[];
  tables: TableSummary[];
  reportingBars: StateReportingBar[];
  showElectionResults: boolean;
}

export interface DistrictSummary {
  geoid: string;
  stateAbbr: string;
  stateName: string;
  name: string;
  /** The part of the address after /districts/. */
  code: string;
}

export interface ZipPlace {
  zip: string;
  /** The post office's name for the area, which may not be the town the reader lives in. */
  city: string;
  stateAbbr: string;
  /** Counties with homes in this ZIP code, largest share of its homes first. */
  counties: Array<{
    fips: string;
    name: string;
    stateAbbr: string;
    share: number;
    /** Congressional districts in this county's part of the ZIP code, main one first. Empty when we can't tell. */
    districts: Array<{ name: string; code: string }>;
    /** Whether the site has pages for this state's districts. */
    hasDistricts: boolean;
  }>;
  /** Where the area's letters are sorted. */
  mail: { city: string; stateAbbr: string; miles: number | null } | null;
}

/** ZIP codes are answered in groups that share their first three digits. */
export interface ZipAreaResponse {
  prefix: string;
  /** Lowest and highest weekly share of election mail delivered on time, in percent. */
  electionMail: { from: string; to: string; weeks: number; lowPct: number; highPct: number } | null;
  zips: Record<string, ZipPlace>;
}

export interface DistrictMeasure {
  key: string;
  topicSlug: string;
  label: string;
  /** The estimate, or null when only a range can be given. */
  formattedValue: string | null;
  formattedRange: string | null;
  isExact: boolean;
  status: PeerStatus;
  statusLabel: string;
  formattedMedian: string;
  value: number | null;
  low: number | null;
  high: number | null;
  median: number | null;
  p25: number | null;
  p75: number | null;
  plainSentence: string;
}

export interface DistrictDetailResponse extends DistrictSummary {
  congress: number;
  year: number;
  availableYears: number[];
  /** True when the election was held under older district lines. */
  usesLaterLines: boolean;
  /** The offices whose reports make up the numbers. `whole` is a state with one district. */
  offices: { kind: 'county' | 'town' | 'whole'; count: number | null; splitCount: number | null };
  /** Counties with adults in the district, most adults first. Rates are for the whole county. */
  counties: Array<{
    fips: string;
    name: string;
    /** The share of the district's adults who live in this county. */
    shareOfDistrict: number;
    /** The share of the county's adults who live in this district. */
    shareOfCounty: number;
    mailRejectionRate: number | null;
    purgeRate: number | null;
  }>;
  measures: DistrictMeasure[];
  neighbors: DistrictSummary[];
}

export interface ElectionResultsResponse {
  years: number[];
  year: number;
  state: { abbr: string; name: string } | null;
  rows: Array<{ name: string; to: string | null; democrat: number; republican: number; other: number; total: number }>;
  states: Array<{ abbr: string; name: string }>;
}

export interface QuestionDetailResponse {
  slug: string;
  title: string;
  topic: string;
  plainIntro: string;
  whyItMatters: string[];
  yearSpan: string;
  latestYear: number;
  kpis: Array<{
    label: string;
    value: string;
    detail: string;
    technical: string;
  }>;
  findings: FindingCardSummary[];
  /** Null where no single rate sums up the page. */
  tileMap: StateTileMapData | null;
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
    /** How many are on record; the lists hold the newest. */
    lawEventTotal: number;
    courtCaseTotal: number;
    lawEvents: Array<{
      id: string;
      stateAbbr: string;
      stateName: string;
      policy: string;
      value: string;
      direction: string;
      effectiveDate: string;
      isJudicialOverride: boolean;
      /** When and how the rule stopped, or empty while it is in force. */
      ended: string;
      citation: string;
      notes: string;
    }>;
    courtCases: Array<{
      id: string;
      stateAbbr: string;
      caseName: string;
      courtName: string;
      year: number | null;
      dateFiled: string;
      status: string;
      topics: string;
      purcellMentioned: boolean;
      emergencyRelief: boolean;
      summary: string;
      /** Who wrote the summary, and their page about the case. Both empty when there is none. */
      summaryBy: string;
      summaryUrl: string;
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
  topicSlug: string;
  label: string;
  /** Who collected the numbers. */
  source: string;
  unit: MeasureUnit;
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
  /** Set when the federal file's numbers for this office are wrong and left out. */
  heldBack: HeldBack | null;
  smallNSuppressedFlag: boolean;
  pworkerStatutoryFloorFlag: boolean;
}

/** One city, town or other local election office that reports to the federal survey on its own. */
export interface TownDetailResponse {
  id: string;
  name: string;
  kind: string;
  stateAbbr: string;
  stateName: string;
  /** The county it is in, or the main one when it crosses county lines. */
  county: { fips: string; name: string; crossesCountyLines: boolean } | null;
  year: number;
  availableYears: number[];
  /** Set when the reader asked for a year this place has no record for. */
  missingYear: number | null;
  /** Offices in the state with a record that year, this one included. */
  officeCount: number;
  canCompare: boolean;
  registeredVoters: number | null;
  turnoutTotal: number | null;
  mailReturned: number | null;
  reportingPct: number | null;
  summarySentence: string;
  heldBack: HeldBack | null;
  measures: StateMeasureCompare[];
  history: Array<{
    year: number;
    registeredVoters: number | null;
    turnoutTotal: number | null;
    mailRejectionRate: number | null;
    purgeRate: number | null;
    /** Counts left out that year because the federal file has them wrong. */
    heldBack: HeldCount[];
  }>;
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

export interface StateDetailResponse {
  stateAbbr: string;
  stateName: string;
  stateFips: string;
  year: number;
  availableYears: number[];
  measureKey: string;
  measureLabel: string;
  measureOptions: MeasureOption[];
  /** Year of the rules shown, or null when we have none. */
  rulesYear: number | null;
  /** What was found for the chosen measure, against similar counties. */
  gridSentence: string;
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
  /** The totals that are left out, and why. */
  heldBack: { counts: HeldCount[]; note: string } | null;
  districts: DistrictSummary[];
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
    /** True for a rule set by a court. */
    byCourt?: boolean;
    /** When and how the rule stopped. Missing while it is in force. */
    ended?: string;
  }>;
  /** Court cases on record. The change list has only the newest. */
  courtCaseTotal: number;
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
  /** The similar counties nearest in number of voters, nearest first. */
  similarCounties: Array<{ fips: string; name: string; stateAbbr: string }>;
  /** Congressional districts with adults in this county, and the share of its adults in each, largest first. */
  districts: Array<{ name: string; code: string; share: number }>;
  /** The Congress those districts elect. */
  districtCongress: number;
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
  heldBack: HeldBack | null;
  unknowns?: string[];
  /** The largest place whose voters the county's numbers miss, because it crosses county lines. */
  leftOut: { id: string; name: string; registeredVoters: number; others: number } | null;
  constituentVcus?: VcuJurisdictionRow[];
  /** Set when the reader asked for a year this county has no data for. */
  missingYear: number | null;
  rulesYear: number | null;
  waitYear: number;
  reportingPct: number | null;
  reportingTier: string;
  hasLiveWaitFeed: boolean;
  liveWaitFeedId: string | null;
  summarySentence: string;
  /** Facts about the place, shown as background and never ranked. */
  localContext: Array<{ label: string; value: string; detail: string }>;
  measures: StateMeasureCompare[];
  history: Array<{
    year: number;
    mailRejectionRate: number | null;
    purgeRate: number | null;
    mailReturnRate: number | null;
    turnoutTotal: number | null;
    /** Counts left out that year because the federal file has them wrong. */
    heldBack: HeldCount[];
  }>;
  findings: FindingCardSummary[];
  rules: Array<{ label: string; value: string; source: string }>;
  changeLog: Array<{
    date: string;
    category: 'law' | 'eric' | 'court';
    title: string;
    detail: string;
    /** True for a rule set by a court. */
    byCourt?: boolean;
    /** When and how the rule stopped. Missing while it is in force. */
    ended?: string;
  }>;
  /** Court cases on record. The change list has only the newest. */
  courtCaseTotal: number;
  errata: Array<{
    year: string;
    item: string;
    issue: string;
    source: string;
  }>;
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

export type ExploreLevel = 'county' | 'state' | 'town';

export interface ExploreResponse {
  measureKey: string;
  measureLabel: string;
  measureUnit: MeasureUnit;
  compareWithKey: string | null;
  compareWithLabel: string | null;
  compareWithUnit: MeasureUnit | null;
  level: ExploreLevel;
  /** When no place at this level has a number: the levels where the same year and filters do find some. */
  otherLevels: Array<{ level: ExploreLevel; reportedCount: number }>;
  townLevelAvailable?: boolean;
  year: number;
  availableYears: number[];
  measureOptions: MeasureOption[];
  minCoveragePct: number;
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
