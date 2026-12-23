import type {
  CountyDetailResponse,
  DataLibraryResponse,
  DistrictDetailResponse,
  DistrictSummary,
  ElectionResultsResponse,
  ExploreResponse,
  FindingCardSummary,
  FindingDetail,
  HomeSummaryResponse,
  MeasureOption,
  MeasureUnit,
  QuestionDetailResponse,
  SearchResponse,
  StateDetailResponse,
  StateTileDatum,
  TableDetailResponse,
  TopicDetailResponse,
  ZipAreaResponse,
  ZipPlace,
  TownDetailResponse,
  VcuListResponse,
} from '../server/types';
import { fetchJson } from './transport';

export interface AllStatesSummaryResponse {
  year: number;
  availableYears: number[];
  measureKey: string;
  measureOptions: MeasureOption[];
  yearSpan: string;
  countyCount: number;
  tileMap: {
    measureKey: string;
    measureLabel: string;
    year: number;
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

export interface WaitTimesPayload {
  checkedUtc: string;
  activeElection: boolean;
  activeWindow: {
    election_id: string;
    is_active: boolean;
    window_start_utc: string;
    window_end_utc: string;
    notes: string | null;
  } | null;
  feedCount: number;
  feeds: Array<{
    feedId: string;
    countyName: string;
    displayName: string;
    stateAbbr: string;
    stateName: string;
    countyFips: string;
    adapter: string;
    pollSchedule: string;
    mrpWaitMeanMinutes: number | null;
    mrpOver30Prob: number | null;
    baselineSource: string;
    baselineSourceLabel: string;
    sampleN: number | null;
    lastStatus: string;
    lastSuccessUtc: string | null;
  }>;
  mrpSummary: {
    year: number;
    minResponses: number;
    countiesEstimated: number;
    directSpaeCounties: number;
    countyMrpSuppressed: boolean;
    medianMinutes: number | null;
    longestCounties: Array<{
      fips: string;
      countyName: string;
      stateAbbr: string;
      stateName: string;
      waitMinutes: number | null;
      over30Prob: number | null;
      siteLoadSpikePct: number | null;
      source: string;
      sourceLabel: string;
      sampleN: number | null;
    }>;
  };
}

export interface MethodPayload {
  catalogVersion: string;
  activeReleaseId: string;
  releaseManifestUrl: string;
  datasetCount: number;
  layerCounts: Array<{ layer: string; count: number }>;
  datasets: Array<{
    alias: string;
    name: string;
    layer: string;
    description: string;
    rows: number;
    sizeKb: number;
    columnCount: number;
  }>;
  errata: Array<Record<string, string>>;
  ericTimeline: Array<Record<string, string>>;
  measures: Array<{
    key: string;
    label: string;
    shortLabel: string;
    unit: MeasureUnit;
    source: string;
    eavsItems: string;
    formula: string;
    topicSlug: string;
    description: string;
    levelSupport: 'both' | 'state';
  }>;
  yearSpan: string;
  latestYear: number;
  equipmentYear: number;
  waitYear: number;
  rules: {
    historyElections: number;
    minYearCoverage: number;
    minPatternChecks: number;
    placeMinimums: { mailBallots: number; registeredVoters: number; votesCast: number; pollingPlaces: number };
    lowReportingPct: number;
    minWaitResponses: number;
    placesNow: number;
    patternsNow: number;
  };
}

export interface CountyOption {
  fips: string;
  name: string;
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

export type ZipLookup = ZipPlace & Pick<ZipAreaResponse, 'electionMail'>;

export const api = {
  getHomeSummary(): Promise<HomeSummaryResponse> {
    return fetchJson<HomeSummaryResponse>('/api/ddk/summary');
  },

  getFindings(topic?: string): Promise<{ findings: FindingCardSummary[] }> {
    const qs = topic ? `?topic=${encodeURIComponent(topic)}` : '';
    return fetchJson<{ findings: FindingCardSummary[] }>(`/api/findings${qs}`);
  },

  getFinding(id: string): Promise<FindingDetail> {
    return fetchJson<FindingDetail>(`/api/findings/${encodeURIComponent(id)}`);
  },

  getQuestion(slug: string): Promise<QuestionDetailResponse> {
    return fetchJson<QuestionDetailResponse>(`/api/questions/${encodeURIComponent(slug)}`);
  },

  getTopic(slug: string): Promise<TopicDetailResponse> {
    return fetchJson<TopicDetailResponse>(`/api/topics/${encodeURIComponent(slug)}`);
  },

  getDataLibrary(): Promise<DataLibraryResponse> {
    return fetchJson<DataLibraryResponse>('/api/data');
  },

  getDataTable(alias: string): Promise<TableDetailResponse> {
    return fetchJson<TableDetailResponse>(`/api/data/${encodeURIComponent(alias)}`);
  },

  getElectionResults(year?: number, state?: string): Promise<ElectionResultsResponse> {
    const sp = new URLSearchParams();
    if (year !== undefined) sp.set('year', String(year));
    if (state) sp.set('state', state);
    const qs = sp.toString();
    return fetchJson<ElectionResultsResponse>(`/api/background/president${qs ? `?${qs}` : ''}`);
  },

  async getDistricts(): Promise<DistrictSummary[]> {
    return (await fetchJson<{ districts: DistrictSummary[] }>('/api/places/districts')).districts;
  },

  getDistrict(state: string, code: string, year?: number): Promise<DistrictDetailResponse> {
    const qs = year !== undefined ? `?year=${year}` : '';
    return fetchJson<DistrictDetailResponse>(
      `/api/places/district/${encodeURIComponent(state)}/${encodeURIComponent(code)}${qs}`,
    );
  },

  /** A state's counties, for a menu. */
  async getCounties(stateAbbr: string): Promise<CountyOption[]> {
    const state = await api.getStateDetail(stateAbbr);
    return state.countyGrid
      .map((c) => ({ fips: c.fips, name: c.countyName }))
      .sort((a, b) => a.name.localeCompare(b.name));
  },

  getAllStates(year?: number, measure?: string): Promise<AllStatesSummaryResponse> {
    const sp = new URLSearchParams();
    if (year !== undefined) sp.set('year', String(year));
    if (measure) sp.set('measure', measure);
    const qs = sp.toString();
    return fetchJson<AllStatesSummaryResponse>(`/api/places/states${qs ? `?${qs}` : ''}`);
  },

  getStateDetail(
    stateAbbr: string,
    year?: number,
    measure?: string,
  ): Promise<StateDetailResponse> {
    const sp = new URLSearchParams();
    if (year !== undefined) sp.set('year', String(year));
    if (measure) sp.set('measure', measure);
    const qs = sp.toString();
    return fetchJson<StateDetailResponse>(
      `/api/places/state/${encodeURIComponent(stateAbbr)}${qs ? `?${qs}` : ''}`,
    );
  },

  /** Null for a number that isn't a ZIP code we know. */
  async getZip(zip: string): Promise<ZipLookup | null> {
    const area = await fetchJson<ZipAreaResponse>(`/api/places/zips/${zip.slice(0, 3)}`);
    const place = area.zips[zip];
    return place ? { ...place, electionMail: area.electionMail } : null;
  },

  getCountyDetail(fips: string, year?: number): Promise<CountyDetailResponse> {
    const qs = year !== undefined ? `?year=${encodeURIComponent(String(year))}` : '';
    return fetchJson<CountyDetailResponse>(`/api/places/county/${encodeURIComponent(fips)}${qs}`);
  },

  getTown: (id: string, year?: number) =>
    fetchJson<TownDetailResponse>(`/api/places/town/${encodeURIComponent(id)}${year ? `?year=${year}` : ''}`),
  getStateVcus(stateAbbr: string, year?: number, county?: string): Promise<VcuListResponse> {
    const sp = new URLSearchParams();
    if (year !== undefined) sp.set('year', String(year));
    if (county) sp.set('county', county);
    const qs = sp.toString();
    return fetchJson<VcuListResponse>(`/api/places/state/${encodeURIComponent(stateAbbr)}/vcus${qs ? `?${qs}` : ''}`);
  },

  getVcus(params: { state?: string; county?: string; year?: number } = {}): Promise<VcuListResponse> {
    const sp = new URLSearchParams();
    if (params.state) sp.set('state', params.state);
    if (params.county) sp.set('county', params.county);
    if (params.year !== undefined) sp.set('year', String(params.year));
    const qs = sp.toString();
    return fetchJson<VcuListResponse>(`/api/vcu${qs ? `?${qs}` : ''}`);
  },

  getExplore(params: ExploreQueryParams): Promise<ExploreResponse> {
    const sp = new URLSearchParams();
    if (params.measure) sp.set('measure', params.measure);
    if (params.compareWith) sp.set('compareWith', params.compareWith);
    if (params.level) sp.set('level', params.level);
    if (params.year !== undefined) sp.set('year', String(params.year));
    if (params.state) sp.set('state', params.state);
    if (params.q) sp.set('q', params.q);
    if (params.hideErrata) sp.set('hideErrata', '1');
    if (params.minCoverage80) sp.set('minCoverage80', '1');
    if (params.sortBy) sp.set('sortBy', params.sortBy);
    if (params.sortDir) sp.set('sortDir', params.sortDir);
    if (params.page !== undefined) sp.set('page', String(params.page));
    if (params.pageSize !== undefined) sp.set('pageSize', String(params.pageSize));
    const qs = sp.toString();
    return fetchJson<ExploreResponse>(`/api/explore${qs ? `?${qs}` : ''}`);
  },

  getWaitTimes(): Promise<WaitTimesPayload> {
    return fetchJson<WaitTimesPayload>('/api/wait-times');
  },

  getMethod(): Promise<MethodPayload> {
    return fetchJson<MethodPayload>('/api/method');
  },

  search(q: string): Promise<SearchResponse> {
    return fetchJson<SearchResponse>(`/api/search?q=${encodeURIComponent(q)}`);
  },
};
