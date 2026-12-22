/**
 * Presidential results, shown as background in one topic. Everything about results lives in this
 * file and in ElectionResultsBox on the client. Set SHOW_ELECTION_RESULTS to false to remove both.
 */
import { cleanNumeric } from './analytics.js';
import { is50StateOrDc, str, type CoreStore } from './core-store.js';
import { loadParquetTable } from './ddk-client.js';
import { SHOW_ELECTION_RESULTS } from './topics.js';
import type { ElectionResultsResponse } from './types.js';

const RESULTS_TABLE = 'medsl-countypres-clean';

/** Places we can't match to a county arrive in capitals. */
const properName = (name: string) => name.toLowerCase().replace(/(^|[\s-])[a-z]/g, (c) => c.toUpperCase());

/** Without a state, one row per state. With one, one row per county. */
export async function buildElectionResults(
  store: CoreStore,
  yearParam?: number,
  stateParam?: string,
): Promise<ElectionResultsResponse | null> {
  if (!SHOW_ELECTION_RESULTS) return null;
  const abbr = stateParam?.trim().toUpperCase() ?? '';
  if (abbr && !is50StateOrDc(store, abbr)) return null;

  const all = (await loadParquetTable(RESULTS_TABLE)).filter((r) => is50StateOrDc(store, str(r.state_po)));
  const years = [...new Set(all.map((r) => Number(r.year)))].sort((a, b) => b - a);
  const year = yearParam && years.includes(yearParam) ? yearParam : years[0]!;
  const nameOf = (a: string) => store.statesByAbbr.get(a)?.name ?? a;

  const rows = new Map<string, ElectionResultsResponse['rows'][number]>();
  for (const r of all) {
    const st = str(r.state_po);
    if (Number(r.year) !== year || (abbr && st !== abbr)) continue;
    const county = abbr ? store.countiesByFips.get(str(r.medsl_join_fips)) : undefined;
    const key = abbr ? str(r.medsl_join_fips) : st;
    const row = rows.get(key) ?? {
      name: abbr ? (county?.name ?? (st === 'AK' ? 'All of Alaska' : properName(str(r.county_name)))) : nameOf(st),
      to: abbr ? (county ? `/places/${st.toLowerCase()}/${county.fips}` : null) : `/places/${st.toLowerCase()}`,
      democrat: 0,
      republican: 0,
      other: 0,
      total: 0,
    };
    row.democrat += cleanNumeric(r.dem_votes) ?? 0;
    row.republican += cleanNumeric(r.rep_votes) ?? 0;
    row.other += cleanNumeric(r.other_votes) ?? 0;
    row.total += cleanNumeric(r.total_pres_votes) ?? 0;
    rows.set(key, row);
  }
  return {
    years,
    year,
    state: abbr ? { abbr, name: nameOf(abbr) } : null,
    rows: [...rows.values()].sort((a, b) => a.name.localeCompare(b.name)),
    states: [...new Set(all.map((r) => str(r.state_po)))].map((a) => ({ abbr: a, name: nameOf(a) })).sort((a, b) => a.name.localeCompare(b.name)),
  };
}
