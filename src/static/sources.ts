// Where the data code gets its inputs on the static site: files saved when the site was built.
// Replaces src/server/sources.ts and has the same exports.

import correctionsCsv from '../data/corrections.csv?raw';
import countyDistrictsCsv from '../data/county_districts.csv?raw';
import ericCsv from '../data/eric_membership_timeline.csv?raw';
import errataCsv from '../data/upstream_errata.csv?raw';
import feeds from '../data/feeds.json';
import { parseCsv } from '../csv-parse';
import type { FeedRegistry } from '../normalize';
import { tableKey, type DdkCatalogState } from '../server/catalog';
import type { LoadParquetOptions } from '../server/ddk-client';
import { catalogFile, tableFile, type SavedTable } from './files';
import { loadNewVersion } from './new-version';

declare const __BUILD_ID__: string;

export { mockStore } from '../mock-storage';
export const FEED_REGISTRY = feeds as unknown as FeedRegistry;
export const loadErrata = () => parseCsv(errataCsv);
export const loadCorrections = () => parseCsv(correctionsCsv);
/** The browser never needs the whole list: every group of ZIP codes has a saved answer. */
export const loadZipPlaces = async (): Promise<Array<Record<string, string>>> => {
  throw new Error('ZIP codes are answered from saved files');
};
export const loadCountyDistricts = () => parseCsv(countyDistrictsCsv);
export const loadEricTimeline = () => parseCsv(ericCsv);

type Row = Record<string, unknown>;

async function getJson<T>(url: string): Promise<T> {
  const res = await fetch(url);
  // A newer build replaced these tables while the page was open.
  if (res.status === 404) loadNewVersion();
  if (!res.ok) throw new Error(`Could not load the data (${res.status})`);
  return (await res.json()) as T;
}

/** Keeps each download, and forgets a failed one so that "Try again" works. */
const downloads = new Map<string, Promise<unknown>>();
function once<T>(key: string, load: () => Promise<T>): Promise<T> {
  let p = downloads.get(key) as Promise<T> | undefined;
  if (!p) {
    p = load();
    downloads.set(key, p);
    p.catch(() => downloads.delete(key));
  }
  return p;
}

export function getDdkCatalog(): Promise<DdkCatalogState> {
  const file = catalogFile(__BUILD_ID__);
  return once(file, async () => {
    const saved = await getJson<Omit<DdkCatalogState, 'tableMap'>>(file);
    // Table names are enough here. The tables themselves come from saved files.
    const tableMap = new Map(
      saved.datasets.map((d) => [d.alias, { url: d.url ?? '', rows: d.rows, sizeBytes: d.sizeBytes, sha256: null }]),
    );
    return { ...saved, tableMap };
  });
}

export function loadParquetTable<T extends Row = Row>(
  tableName: string,
  columns?: string[],
  options?: LoadParquetOptions,
): Promise<T[]> {
  const file = tableFile(__BUILD_ID__, tableKey(tableName, columns, options?.year));
  return once(file, async () => {
    const saved = await getJson<SavedTable>(file);
    if (columns && columns.length > 0) {
      const available = new Set(Object.keys(saved.columns));
      const optional = new Set(options?.optionalColumns ?? []);
      const missing = columns.filter((c) => !available.has(c) && !optional.has(c));
      if (missing.length > 0) {
        throw new Error(
          `Parquet table "${tableName}" is missing required column(s): ${missing.join(', ')}`,
        );
      }
    }
    const cols = Object.entries(saved.columns);
    return Array.from({ length: saved.rowCount }, (_, i) => {
      const row: Row = {};
      for (const [name, values] of cols) row[name] = values[i];
      return row as T;
    });
  });
}

export async function loadOptionalParquetTable<T extends Row = Row>(
  tableName: string,
  columns?: string[],
  options?: LoadParquetOptions,
): Promise<T[]> {
  const catalog = await getDdkCatalog();
  if (!catalog.tableMap.has(tableName)) {
    return [];
  }
  return loadParquetTable<T>(tableName, columns, options);
}
