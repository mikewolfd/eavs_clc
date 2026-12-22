// Where the data code gets its inputs on the static site: files saved when the site was built.
// Replaces src/server/sources.ts and has the same exports.

import ericCsv from '../data/eric_membership_timeline.csv?raw';
import errataCsv from '../data/upstream_errata.csv?raw';
import feeds from '../data/feeds.json';
import { parseCsv } from '../csv-parse';
import type { FeedRegistry } from '../normalize';
import { tableKey, type DdkCatalogState } from '../server/catalog';
import { CATALOG_FILE, tableFile, type SavedTable } from './files';

export { mockStore } from '../mock-storage';
export const FEED_REGISTRY = feeds as unknown as FeedRegistry;
export const loadErrata = () => parseCsv(errataCsv);
export const loadEricTimeline = () => parseCsv(ericCsv);

type Row = Record<string, unknown>;

async function getJson<T>(url: string): Promise<T> {
  const res = await fetch(url);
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
  return once(CATALOG_FILE, async () => {
    const saved = await getJson<Omit<DdkCatalogState, 'tableMap'>>(CATALOG_FILE);
    // Table names are enough here. The tables themselves come from saved files.
    const tableMap = new Map(
      saved.datasets.map((d) => [d.alias, { url: d.url ?? '', rows: d.rows, sizeBytes: d.sizeBytes, sha256: null }]),
    );
    return { ...saved, tableMap };
  });
}

export function loadParquetTable<T extends Row = Row>(tableName: string, columns?: string[]): Promise<T[]> {
  const file = tableFile(tableKey(tableName, columns));
  return once(file, async () => {
    const saved = await getJson<SavedTable>(file);
    const cols = Object.entries(saved.columns);
    return Array.from({ length: saved.rowCount }, (_, i) => {
      const row: Row = {};
      for (const [name, values] of cols) row[name] = values[i];
      return row as T;
    });
  });
}
