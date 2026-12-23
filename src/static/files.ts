// Which answers the static site has as files, and what each file is called. The build and the browser
// both use these names.

/** Explore's own settings when nothing is chosen. Leaving them out gives the same answer. */
const EXPLORE_DEFAULTS: Record<string, string> = {
  level: 'county',
  sortBy: 'value',
  sortDir: 'desc',
  page: '1',
  pageSize: '50',
};

/** Addresses saved once for every mix of these settings. */
const SAVED_SETTINGS: Record<string, string[]> = {
  '/api/places/states': ['year', 'measure'],
  '/api/background/president': ['year', 'state'],
  '/api/findings': ['topic'],
  '/api/explore': ['measure', 'level'],
};

export interface SavedAnswer {
  file: string;
  /** What the answer must say about itself to fit the request. Otherwise it is for another year or measure. */
  mustMatch: Record<string, string>;
}

function cleanQuery(path: string, query: URLSearchParams): Array<[string, string]> {
  return Array.from(query.entries())
    .filter(([k, v]) => v !== '' && !(path === '/api/explore' && EXPLORE_DEFAULTS[k] === v))
    .map(([k, v]): [string, string] => [k, k === 'state' ? v.toUpperCase() : v])
    .sort(([a], [b]) => a.localeCompare(b));
}

/** The file for an address, when the answer may have been saved. */
export function savedAnswer(path: string, query: URLSearchParams): SavedAnswer | null {
  if (path === '/api/search' || path === '/api/vcu') return null;
  const saved = SAVED_SETTINGS[path] ?? [];
  const settings = cleanQuery(path, query);
  const inName = settings.filter(([k]) => saved.includes(k));
  const rest = settings.filter(([k]) => !saved.includes(k));
  if (rest.some(([k]) => k !== 'year' && k !== 'measure')) return null;
  // County codes work with or without their first zero, as on the server.
  const place = path.toLowerCase().replace(/^(\/api\/places\/county\/)(\d{4})$/, (_, start, code) => `${start}0${code}`);
  const name = [place, ...inName.map(([k, v]) => `${k}=${v}`)].join('~');
  return { file: `${name}.json`, mustMatch: Object.fromEntries(rest) };
}

/** Checks a saved answer against the year and measure asked for. */
export function fits(answer: unknown, mustMatch: Record<string, string>): boolean {
  const a = answer as { year?: number; measureKey?: string };
  return Object.entries(mustMatch).every(([k, v]) => String(k === 'year' ? a.year : a.measureKey) === v);
}

/** Tables are saved column by column, which is much smaller than row by row. */
export interface SavedTable {
  rowCount: number;
  columns: Record<string, unknown[]>;
}

export const catalogFile = (buildId: string) => `/engine/${buildId}/catalog.json`;

export function tableFile(buildId: string, key: string): string {
  let hash = 5381;
  for (const ch of key) hash = ((hash * 33) ^ ch.charCodeAt(0)) >>> 0;
  return `/engine/${buildId}/${key.split('::')[0]}-${hash.toString(36)}.json`;
}
