import { parquetMetadata, parquetReadObjects } from 'hyparquet';
import { compressors } from 'hyparquet-compressors';
import { datasetLayer, tableKey, type CatalogDatasetMeta, type DdkCatalogState } from './catalog.js';

const CURRENT_POINTER_URL = 'https://dad.spicygov.ai/ddk-catalogs/eavs-clc/current.json';
const DAD_BASE_URL = 'https://dad.spicygov.ai/';
const CACHE_TTL_MS = 60 * 60 * 1000; // 1 hour

export interface LoadParquetOptions {
  optionalColumns?: string[];
  /** Keep only this year's rows. The columns must include `Year`. */
  year?: number;
}

type RawRow = Record<string, unknown>;

let catalogCache: DdkCatalogState | null = null;
let catalogPromise: Promise<DdkCatalogState> | null = null;
const tableCache = new Map<string, { fetchedAt: number; rows: RawRow[]; columns: string[] }>();
const tableInFlight = new Map<string, Promise<RawRow[]>>();

function sanitizeValue(v: unknown): unknown {
  if (typeof v === 'bigint') return Number(v);
  return v;
}

function sanitizeRows(rows: RawRow[]): RawRow[] {
  return rows.map((row) => {
    const out: RawRow = {};
    for (const [k, v] of Object.entries(row)) {
      out[k] = sanitizeValue(v);
    }
    return out;
  });
}

async function fetchJson<T>(url: string, timeoutMs = 20_000): Promise<T> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      signal: controller.signal,
      headers: { Accept: 'application/json', 'User-Agent': 'DataAndDemocracy-EAVS/1.0' },
    });
    if (!res.ok) {
      throw new Error(`HTTP ${res.status} fetching ${url}`);
    }
    return (await res.json()) as T;
  } finally {
    clearTimeout(timer);
  }
}

export async function getDdkCatalog(): Promise<DdkCatalogState> {
  if (catalogCache && Date.now() - catalogCache.fetchedAt < CACHE_TTL_MS) {
    return catalogCache;
  }
  if (catalogPromise) return catalogPromise;

  catalogPromise = (async () => {
    const currentPtr = await fetchJson<Record<string, any>>(CURRENT_POINTER_URL);

    const manifestKey: string | undefined = currentPtr?.release_manifest?.remote_key;
    if (!manifestKey) {
      throw new Error('Missing release_manifest.remote_key in current.json');
    }
    const releaseManifestUrl = manifestKey.startsWith('http')
      ? manifestKey
      : `${DAD_BASE_URL}${manifestKey.replace(/^\/+/, '')}`;
    // The catalog in the same release as the files, so names and columns always match the numbers.
    const [manifest, catalog] = await Promise.all([
      fetchJson<Record<string, any>>(releaseManifestUrl),
      fetchJson<Record<string, any>>(new URL('catalog.ddk.json', releaseManifestUrl).href),
    ]);

    const tableMap = new Map<string, { url: string; rows: number; sizeBytes: number; sha256: string | null }>();
    const filesByTable = new Map<string, CatalogDatasetMeta['files']>();
    const logicalTables: Array<Record<string, any>> = Array.isArray(manifest?.logical_tables)
      ? manifest.logical_tables
      : [];

    for (const lt of logicalTables) {
      const name = String(lt.table_name ?? '');
      const members: Array<Record<string, any>> = Array.isArray(lt.members) ? lt.members : [];
      if (!name || members.length === 0) continue;
      const firstUrl = String(members[0]?.url ?? '');
      const totalRows = members.reduce((sum, m) => sum + Number(m.row_count ?? m.rows ?? 0), 0);
      const totalBytes = members.reduce((sum, m) => sum + Number(m.size_bytes ?? m.size ?? 0), 0);
      const sha256 = members[0]?.sha256 ? String(members[0].sha256) : null;
      filesByTable.set(
        name,
        members
          .filter((m) => m.url)
          .map((m) => ({
            name: decodeURIComponent(String(m.url).split('/').pop() ?? ''),
            url: String(m.url),
            rows: Number(m.row_count ?? m.rows ?? 0),
            sizeBytes: Number(m.size_bytes ?? m.size ?? 0),
          })),
      );
      tableMap.set(name, { url: firstUrl, rows: totalRows, sizeBytes: totalBytes, sha256 });
    }

    const defs: Record<string, any> =
      catalog?.extensions?.['urn:ddk:catalog:assembly']?.datasetDefinitions ?? {};
    const metaByAlias = new Map<string, Record<string, any>>(
      (catalog?.datasets ?? []).map((ds: Record<string, any>) => [String(ds.alias), ds]),
    );

    const datasets: CatalogDatasetMeta[] = [];
    for (const [alias, entry] of tableMap.entries()) {
      const meta = metaByAlias.get(alias);
      const rawProps = defs[alias]?.properties;
      const columnDetails = (Array.isArray(rawProps) ? rawProps : Object.values(rawProps ?? {}))
        .map((p: any) => ({
          name: String(p?.name ?? ''),
          type: String(p?.logicalType ?? ''),
          description: String(p?.description ?? ''),
        }))
        .filter((p) => p.name);
      datasets.push({
        alias,
        name: String(meta?.title ?? alias),
        layer: datasetLayer(meta),
        // Newer releases state the description once, in the table's contract.
        description: String(meta?.description ?? meta?.contract?.description?.purpose ?? ''),
        rows: entry.rows,
        sizeBytes: entry.sizeBytes,
        columns: columnDetails.map((c) => c.name),
        columnDetails,
        limitations: String(meta?.contract?.description?.limitations ?? ''),
        origin: String(meta?.origin ?? ''),
        subjects: Array.isArray(meta?.contract?.tags) ? meta.contract.tags.map(String) : [],
        files: filesByTable.get(alias) ?? [],
        url: entry.url || null,
      });
    }

    datasets.sort((a, b) => a.alias.localeCompare(b.alias));

    const state: DdkCatalogState = {
      fetchedAt: Date.now(),
      // Short enough to cite, and it changes with every release.
      catalogVersion: String(manifest?.release_id ?? 'unknown').slice(0, 12),
      activeReleaseId: String(manifest?.release_id ?? 'unknown'),
      releaseManifestUrl,
      datasets,
      tableMap,
    };
    catalogCache = state;
    return state;
  })();

  try {
    return await catalogPromise;
  } finally {
    catalogPromise = null;
  }
}

/** Every table read so far, by the name and columns it was asked for. The static build saves these. */
export function loadedTables(): Array<{ key: string; rows: RawRow[]; columns: string[] }> {
  return Array.from(tableCache, ([key, { rows, columns }]) => ({ key, rows, columns }));
}

/** Clears cached catalog and Parquet tables (for isolated unit tests). */
export function clearDdkCacheForTest(): void {
  catalogCache = null;
  catalogPromise = null;
  tableCache.clear();
  tableInFlight.clear();
}

/**
 * Validates requested Parquet column projections against the schema, failing closed
 * when any required column (not listed in `options?.optionalColumns`) is missing.
 */
export function validateParquetColumns(
  tableName: string,
  availableColumns: Iterable<string>,
  requestedColumns?: string[],
  options?: LoadParquetOptions,
): string[] | undefined {
  if (!requestedColumns || requestedColumns.length === 0) return undefined;
  const available = new Set(availableColumns);
  const optional = new Set(options?.optionalColumns ?? []);
  const missing = requestedColumns.filter((c) => !available.has(c) && !optional.has(c));
  if (missing.length > 0) {
    throw new Error(
      `Parquet table "${tableName}" is missing required column(s): ${missing.join(', ')}`,
    );
  }
  return requestedColumns.filter((c) => available.has(c));
}

/**
 * Downloads and decodes a Parquet table from the active DDK release with optional
 * column projection and in-memory caching. Fails closed when any required column
 * is missing from the Parquet schema.
 */
export async function loadParquetTable<T extends RawRow = RawRow>(
  tableName: string,
  columns?: string[],
  options?: LoadParquetOptions,
): Promise<T[]> {
  const cacheKey = tableKey(tableName, columns, options?.year);
  const cached = tableCache.get(cacheKey);
  if (cached && Date.now() - cached.fetchedAt < CACHE_TTL_MS) {
    return cached.rows as T[];
  }
  const existing = tableInFlight.get(cacheKey);
  if (existing) {
    return (await existing) as T[];
  }

  const promise = (async () => {
    const catalog = await getDdkCatalog();
    const info = catalog.tableMap.get(tableName);
    if (!info || !info.url) {
      throw new Error(`Table "${tableName}" not found in active DDK release manifest`);
    }
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 30_000);
    try {
      const res = await fetch(info.url, {
        signal: controller.signal,
        headers: { 'User-Agent': 'DataAndDemocracy-EAVS/1.0' },
      });
      if (!res.ok) {
        throw new Error(`HTTP ${res.status} downloading ${tableName}`);
      }
      const buffer = await res.arrayBuffer();
      const meta = parquetMetadata(buffer);
      const schemaColumns = meta.schema.map((s) => s.name);
      const safeColumns = validateParquetColumns(tableName, schemaColumns, columns, options);
      if (columns && columns.length > 0 && safeColumns && safeColumns.length === 0) {
        const emptyRows = Array.from({ length: Number(meta.num_rows) }, () => ({}));
        tableCache.set(cacheKey, { fetchedAt: Date.now(), rows: emptyRows, columns: [] });
        return emptyRows;
      }
      const rawRows = (await parquetReadObjects({
        file: buffer,
        compressors,
        ...(safeColumns && safeColumns.length > 0 ? { columns: safeColumns } : {}),
      })) as RawRow[];
      const allRows = sanitizeRows(rawRows);
      const clean = options?.year === undefined ? allRows : allRows.filter((r) => Number(r.Year) === options.year);
      const savedColumns =
        safeColumns && safeColumns.length > 0
          ? safeColumns
          : Object.keys(clean[0] ?? {});
      tableCache.set(cacheKey, { fetchedAt: Date.now(), rows: clean, columns: savedColumns });
      return clean;
    } finally {
      clearTimeout(timer);
    }
  })();

  tableInFlight.set(cacheKey, promise);
  try {
    return (await promise) as T[];
  } finally {
    tableInFlight.delete(cacheKey);
  }
}

/**
 * Loads an optional Parquet table from the active DDK release, returning `[]` cleanly
 * if the table is absent from the release manifest while still validating required columns
 * whenever the table is present.
 */
export async function loadOptionalParquetTable<T extends RawRow = RawRow>(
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
