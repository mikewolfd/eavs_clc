/**
 * Congressional districts. Election offices report by county, and most districts split at least one
 * county, so most district numbers are estimates with a range. The page always says which.
 */
import { cleanNumeric, computeQuantiles, formatMeasureValue } from './analytics.js';
import { boolVal, getMetricFromCounty, is50StateOrDc, MEASURE_SPECS, str, type CoreStore } from './core-store.js';
import { heldBackForState, listOf, type HeldCount } from './held-back.js';
import { loadCountyDistricts, loadParquetTable } from './sources.js';
import { capitalize } from './narrative.js';
import type { DistrictDetailResponse, DistrictMeasure, DistrictSummary, MeasureUnit, PeerStatus } from './types.js';

/** The Congress whose lines the ZIP code and county lists use. Another Congress's districts can't be matched to them. */
export const MATCHED_CONGRESS = 120;

const ROLLUP_TABLE = 'mart-8-cd-rollups-cvr-forensics';

/** The rollup's rates. Two of them divide by something other than the site's county measures do. */
const DISTRICT_MEASURES: Array<{ metric: string; key: string; topicSlug: string; label: string; said: string; unit: MeasureUnit; counts: HeldCount[] }> = [
  { metric: 'mail_rejection_rate', key: 'mail_rejection_rate', topicSlug: 'mail-voting', label: MEASURE_SPECS.mail_rejection_rate!.label, said: 'mail ballots sent back were rejected', unit: 'percent', counts: ['mail'] },
  { metric: 'purge_rate', key: 'purge_rate', topicSlug: 'voter-rolls', label: MEASURE_SPECS.purge_rate!.label, said: 'registered voters were taken off the list', unit: 'percent', counts: ['removed', 'registered'] },
  { metric: 'provisional_rejection_rate', key: 'provisional_share_rejected', topicSlug: 'votes', label: 'Provisional ballots rejected', said: 'provisional ballots were rejected', unit: 'percent', counts: ['polling'] },
  { metric: 'turnout_rate_registered', key: 'turnout_of_registered', topicSlug: 'votes', label: 'Turnout of registered voters', said: 'registered voters cast a ballot', unit: 'percent', counts: ['ballots', 'registered'] },
];

/** A range of 30 points or more tells a reader nothing, however much districts differ. */
const MAX_RANGE = 0.3;

/** A county with less of the district's adults than this can't move the district's numbers much. */
const SMALL_PART = 0.01;

interface RollupRow {
  year: number;
  geoid: string;
  metric: string;
  estimate: number | null;
  low: number | null;
  high: number | null;
  exact: number | null;
  rangeOnly: boolean;
  counties: number | null;
  splitCounties: number | null;
  laterLines: boolean;
}

interface DistrictStore {
  congress: number;
  byGeoid: Map<string, DistrictSummary>;
  rollups: RollupRow[];
  /** One entry for each county's part of each district. */
  parts: CountyPart[];
  partsByGeoid: Map<string, CountyPart[]>;
}

interface CountyPart {
  fips: string;
  geoid: string;
  shareOfDistrict: number;
  shareOfCounty: number;
}

async function loadCountyParts(): Promise<CountyPart[]> {
  const rows = (await loadCountyDistricts()).map((r) => ({ fips: str(r.county), geoid: str(r.district), adults: Number(r.adults) }));
  const inCounty = new Map<string, number>();
  const inDistrict = new Map<string, number>();
  for (const { fips, geoid, adults } of rows) {
    inCounty.set(fips, (inCounty.get(fips) ?? 0) + adults);
    inDistrict.set(geoid, (inDistrict.get(geoid) ?? 0) + adults);
  }
  return rows
    .sort((a, b) => b.adults - a.adults)
    .map(({ fips, geoid, adults }) => ({
      fips,
      geoid,
      shareOfDistrict: adults / inDistrict.get(geoid)!,
      shareOfCounty: adults / inCounty.get(fips)!,
    }));
}

/** District addresses use the number, or "at-large" where a state has one seat. */
function districtCode(cd: string): string {
  return Number(cd) > 0 && Number(cd) < 98 ? String(Number(cd)) : 'at-large';
}

async function loadDistricts(store: CoreStore): Promise<DistrictStore> {
  // Use the newest district lines in the catalog.
  const congressNums = store.catalog.datasets.flatMap((d) => {
    const m = /^dim-cd-(\d+)$/.exec(d.alias);
    return m ? [Number(m[1])] : [];
  });
  if (congressNums.length === 0) {
    return { congress: 0, byGeoid: new Map(), rollups: [], parts: [], partsByGeoid: new Map() };
  }
  const congress = Math.max(...congressNums);
  const [names, rollup] = await Promise.all([
    loadParquetTable(`dim-cd-${congress}`),
    loadParquetTable(ROLLUP_TABLE, [
      'Year', 'congress', 'cd_geoid', 'metric_name', 'n_counties_total', 'n_split_counties',
      'requires_manski_bounds', 'cd_metric_lower', 'cd_metric_weighted_est', 'cd_metric_upper',
      'cd_metric_point_safe', 'is_retrojected_boundary',
    ]),
  ]);
  const byGeoid = new Map<string, DistrictSummary>();
  for (const r of names) {
    const abbr = str(r.State_Abbr).toUpperCase();
    if (!is50StateOrDc(store, abbr)) continue;
    const geoid = str(r[`cd_geoid_${congress}`]).padStart(4, '0');
    const stateName = store.statesByAbbr.get(abbr)?.name ?? abbr;
    // The Census uses letters for water and other areas that belong to no district.
    if (!/^\d+$/.test(str(r.cd_code))) continue;
    const code = districtCode(str(r.cd_code));
    byGeoid.set(geoid, {
      geoid,
      stateAbbr: abbr,
      stateName,
      code,
      name: code === 'at-large' ? `${stateName}, at large` : `${stateName} District ${code}`,
    });
  }
  const rate = (v: unknown) => cleanNumeric(v, { maxRate: 1 });
  const rollups = rollup
    .filter((r) => Number(r.congress) === congress && byGeoid.has(str(r.cd_geoid).padStart(4, '0')))
    .map((r) => ({
      year: Number(r.Year),
      geoid: str(r.cd_geoid).padStart(4, '0'),
      metric: str(r.metric_name),
      estimate: rate(r.cd_metric_weighted_est),
      low: rate(r.cd_metric_lower),
      high: rate(r.cd_metric_upper),
      exact: rate(r.cd_metric_point_safe),
      rangeOnly: boolVal(r.requires_manski_bounds) === true,
      counties: cleanNumeric(r.n_counties_total),
      splitCounties: cleanNumeric(r.n_split_counties),
      laterLines: boolVal(r.is_retrojected_boundary) === true,
    }));
  const parts = congress === MATCHED_CONGRESS ? await loadCountyParts() : [];
  const partsByGeoid = new Map<string, CountyPart[]>();
  for (const part of parts) partsByGeoid.set(part.geoid, [...(partsByGeoid.get(part.geoid) ?? []), part]);
  return { congress, byGeoid, rollups, parts, partsByGeoid };
}

const cache = new WeakMap<CoreStore, Promise<DistrictStore>>();

function districtStore(store: CoreStore): Promise<DistrictStore> {
  let pending = cache.get(store);
  if (!pending) {
    pending = loadDistricts(store);
    pending.catch(() => cache.delete(store));
    cache.set(store, pending);
  }
  return pending;
}

const byNumber = (a: DistrictSummary, b: DistrictSummary) => a.geoid.localeCompare(b.geoid);

/** The Congress whose lines the site's districts use. */
export async function newestCongress(store: CoreStore): Promise<number> {
  return (await districtStore(store)).congress;
}

export async function districtsInState(store: CoreStore, stateAbbr: string): Promise<DistrictSummary[]> {
  const { byGeoid } = await districtStore(store);
  return [...byGeoid.values()].filter((d) => d.stateAbbr === stateAbbr.toUpperCase()).sort(byNumber);
}

export async function allDistricts(store: CoreStore): Promise<DistrictSummary[]> {
  const { byGeoid } = await districtStore(store);
  return [...byGeoid.values()].sort((a, b) => a.stateName.localeCompare(b.stateName) || byNumber(a, b));
}

/** The districts a county is in, the one with most of its adults first. */
export async function districtsInCounty(store: CoreStore, fips: string): Promise<Array<{ name: string; code: string; share: number }>> {
  const { parts, byGeoid } = await districtStore(store);
  return parts
    .filter((p) => p.fips === fips)
    .flatMap((p) => {
      const d = byGeoid.get(p.geoid);
      return d ? [{ name: d.name, code: d.code, share: p.shareOfCounty }] : [];
    });
}

/**
 * The rollups add up every county's numbers, including those the site leaves out. Returns the names of the
 * counties, or of the state for a district that is the whole state, whose wrong counts are in this measure.
 */
function wrongCountsIn(store: CoreStore, ds: DistrictStore, geoid: string, year: number, needs: HeldCount[]): string[] {
  const district = ds.byGeoid.get(geoid)!;
  if (district.code === 'at-large') {
    const held = heldBackForState(year, district.stateAbbr, district.stateName);
    return held?.counts.some((c) => needs.includes(c)) ? [district.stateName] : [];
  }
  return (ds.partsByGeoid.get(geoid) ?? [])
    .filter((p) => p.shareOfDistrict >= SMALL_PART)
    .filter((p) => store.countyYearMap.get(`${year}:${p.fips}`)?.heldBack?.counts.some((c) => needs.includes(c)))
    .map((p) => store.countiesByFips.get(p.fips)?.name ?? p.fips);
}

/**
 * An office that wrote 0 for its ballots left the question blank, but the rollups count it as nobody voting.
 * True when a real part of the district did that and the rollup still gives one figure for it.
 */
function blankBallotsIn(store: CoreStore, ds: DistrictStore, row: RollupRow): boolean {
  if (row.metric !== 'turnout_rate_registered' || row.rangeOnly) return false;
  return (ds.partsByGeoid.get(row.geoid) ?? []).some((p) => {
    const county = store.countyYearMap.get(`${row.year}:${p.fips}`);
    return p.shareOfDistrict >= SMALL_PART && Boolean(county?.registTot) && !county!.turnoutTot;
  });
}

export async function buildDistrictDetail(
  store: CoreStore,
  stateAbbr: string,
  code: string,
  yearParam?: number,
): Promise<DistrictDetailResponse | null> {
  const ds = await districtStore(store);
  const neighbors = await districtsInState(store, stateAbbr);
  const district = neighbors.find((d) => d.code === code.toLowerCase());
  if (!district) return null;

  const own = ds.rollups.filter((r) => r.geoid === district.geoid && (r.exact ?? r.estimate) !== null);
  const availableYears = [...new Set(own.map((r) => r.year))].sort((a, b) => b - a);
  const year = yearParam && availableYears.includes(yearParam) ? yearParam : (availableYears[0] ?? store.latestYear);
  const now = own.filter((r) => r.year === year);
  const pct = (v: number | null) => formatMeasureValue(v, 'percent');

  const counties = ds.parts
    .filter((p) => p.geoid === district.geoid)
    .map(({ fips, shareOfDistrict, shareOfCounty }) => {
      const rec = store.countyYearMap.get(`${year}:${fips}`);
      return {
        fips,
        name: store.countiesByFips.get(fips)?.name ?? fips,
        shareOfDistrict,
        shareOfCounty,
        mailRejectionRate: rec ? getMetricFromCounty(rec, 'mail_rejection_rate').value : null,
        purgeRate: rec ? getMetricFromCounty(rec, 'purge_rate').value : null,
      };
    });
  // In some states the offices are cities and towns, and the counties here are groups of them.
  const byTown = counties.some((c) => store.countyYearMap.get(`${year}:${c.fips}`)?.isStatisticalCountyRollup);
  const kind = district.code === 'at-large' ? 'whole' : byTown ? 'town' : 'county';
  const [place, places] = byTown ? ['city or town', 'cities and towns'] : ['county', 'counties'];

  const measures: DistrictMeasure[] = DISTRICT_MEASURES.map((m) => {
    const wrong = wrongCountsIn(store, ds, district.geoid, year, m.counts);
    const row = wrong.length ? undefined : now.find((r) => r.metric === m.metric && !blankBallotsIn(store, ds, r));
    const everyone = computeQuantiles(
      ds.rollups
        .filter((r) => r.year === year && r.metric === m.metric && !wrongCountsIn(store, ds, r.geoid, year, m.counts).length)
        .filter((r) => !blankBallotsIn(store, ds, r))
        .map((r) => r.exact ?? r.estimate),
    );
    const isExact = row?.exact !== null && row?.exact !== undefined;
    const width = !isExact && row && row.low !== null && row.high !== null ? row.high - row.low : 0;
    // A range wider than the spread between most districts says nothing about this one.
    const tooWide = width > MAX_RANGE || (row?.rangeOnly === true && everyone !== null && width > 2 * everyone.iqr);
    const noSplits = row?.splitCounties === 0;
    const low = isExact ? row.exact : tooWide ? null : (row?.low ?? null);
    const high = isExact ? row.exact : tooWide ? null : (row?.high ?? null);
    const value = isExact ? row.exact : tooWide || row?.rangeOnly ? null : (row?.estimate ?? null);
    const known = value !== null || (low !== null && high !== null);

    // Only call a district high or low when its whole range is.
    let status: PeerStatus = 'typical';
    if (!known) status = 'not_reported';
    else if (everyone && low !== null && low > everyone.p75) status = 'higher';
    else if (everyone && high !== null && high < everyone.p25) status = 'lower';
    const unclear =
      status === 'typical' && everyone !== null && low !== null && high !== null && (low < everyone.p25 || high > everyone.p75);

    const hasRange = !isExact && low !== null && high !== null;
    const range = hasRange ? `${pct(low)} to ${pct(high)}` : null;
    const between = `between ${pct(low)} and ${pct(high)}`;
    return {
      key: m.key,
      topicSlug: m.topicSlug,
      label: m.label,
      formattedValue: value !== null ? pct(value) : null,
      formattedRange: range,
      isExact,
      status,
      statusLabel:
        status === 'higher'
          ? 'Higher than most'
          : status === 'lower'
            ? 'Lower than most'
            : status === 'not_reported'
              ? wrong.length
                ? 'Left out'
                : tooWide
                ? "Can't tell"
                : 'Not reported'
              : unclear
                ? 'Too wide to tell'
                : 'Typical',
      formattedMedian: pct(everyone?.median ?? null),
      value,
      low,
      high,
      median: everyone?.median ?? null,
      p25: everyone?.p25 ?? null,
      p75: everyone?.p75 ?? null,
      plainSentence: wrong.length
        ? `The federal survey file has numbers for ${wrong.length > 3 ? `${wrong.length} counties here` : listOf(wrong)} in ${year} that can't be right, so we left this out.`
        : tooWide
        ? noSplits
          ? `Too many ${places} here left this out of their reports for us to say.`
          : `This district shares its ${places} with others, and offices report by ${place}. The records can't say what happened in just this part.`
        : !known
        ? `Some or all of the ${places} here did not report this for ${year}.`
        : isExact
          ? `${pct(value)} of ${m.said}. ${kind === 'whole' ? 'The district is the whole state' : `No ${place} here is split`}, so this is a count, not an estimate.`
          : value !== null
            ? `About ${pct(value)} of ${m.said}. The true figure is ${between}.`
            : `${capitalize(between)} of ${m.said}. ${noSplits ? `Some ${places} here did not report this in full` : `Some ${places} here are split between districts`}, so we can't say it more closely.`,
    };
  });

  return {
    ...district,
    congress: ds.congress,
    year,
    availableYears,
    usesLaterLines: now.some((r) => r.laterLines),
    offices: { kind, count: now[0]?.counties ?? null, splitCount: now[0]?.splitCounties ?? null },
    counties,
    measures,
    neighbors: neighbors.filter((d) => d.geoid !== district.geoid),
  };
}
