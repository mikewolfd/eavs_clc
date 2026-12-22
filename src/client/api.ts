import type {
  CountyDetailResponse,
  ExploreResponse,
  FindingCardSummary,
  FindingDetail,
  HomeSummaryResponse,
  MeasureOption,
  QuestionDetailResponse,
  SearchResponse,
  StateDetailResponse,
  StateTileDatum,
} from '../server/types';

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
    license: string;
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
    unit: 'percent' | 'per1k' | 'minutes' | 'ratio' | 'score';
    source: string;
    eavsItems: string;
    formula: string;
    questionSlug: string;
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
    placeMinimums: { mailBallots: number; registeredVoters: number; votesCast: number };
    lowReportingPct: number;
    minWaitResponses: number;
    placesNow: number;
    patternsNow: number;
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

async function fetchJson<T>(url: string): Promise<T> {
  const res = await fetch(url, {
    headers: { Accept: 'application/json' },
  });
  if (!res.ok) {
    let message = `Request failed (${res.status})`;
    try {
      const body = (await res.json()) as { error?: string };
      if (body?.error) message = body.error;
    } catch {
      // ignore non-JSON error bodies
    }
    throw new Error(message);
  }
  return (await res.json()) as T;
}

export const api = {
  getHomeSummary(): Promise<HomeSummaryResponse> {
    return fetchJson<HomeSummaryResponse>('/api/ddk/summary');
  },

  getFindings(question?: string): Promise<{ findings: FindingCardSummary[] }> {
    const qs = question ? `?question=${encodeURIComponent(question)}` : '';
    return fetchJson<{ findings: FindingCardSummary[] }>(`/api/findings${qs}`);
  },

  getFinding(id: string): Promise<FindingDetail> {
    return fetchJson<FindingDetail>(`/api/findings/${encodeURIComponent(id)}`);
  },

  getQuestion(slug: string): Promise<QuestionDetailResponse> {
    return fetchJson<QuestionDetailResponse>(`/api/questions/${encodeURIComponent(slug)}`);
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

  getCountyDetail(fips: string, year?: number): Promise<CountyDetailResponse> {
    const qs = year !== undefined ? `?year=${encodeURIComponent(String(year))}` : '';
    return fetchJson<CountyDetailResponse>(`/api/places/county/${encodeURIComponent(fips)}${qs}`);
  },

  getExplore(params: ExploreQueryParams): Promise<ExploreResponse> {
    const sp = new URLSearchParams();
    if (params.measure) sp.set('measure', params.measure);
    if (params.compareWith) sp.set('compareWith', params.compareWith);
    if (params.level) sp.set('level', params.level);
    if (params.year !== undefined) sp.set('year', String(params.year));
    if (params.state) sp.set('state', params.state);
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
