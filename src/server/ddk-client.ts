import { parquetMetadata, parquetReadObjects } from 'hyparquet';
import { compressors } from 'hyparquet-compressors';

const CATALOG_URL = 'https://ddk.spicygov.ai/api/catalogs/eavs-clc?compact=1';
const CURRENT_POINTER_URL = 'https://dad.spicygov.ai/ddk-catalogs/eavs-clc/current.json';
const DAD_BASE_URL = 'https://dad.spicygov.ai/';
const CACHE_TTL_MS = 60 * 60 * 1000; // 1 hour

export interface CatalogDatasetMeta {
  alias: string;
  name: string;
  layer: string;
  description: string;
  license: string;
  rows: number;
  sizeBytes: number;
  columns: string[];
  url: string | null;
}

export interface DdkCatalogState {
  fetchedAt: number;
  catalogVersion: string;
  activeReleaseId: string;
  releaseManifestUrl: string;
  datasets: CatalogDatasetMeta[];
  tableMap: Map<string, { url: string; rows: number; sizeBytes: number; sha256: string | null }>;
}

type RawRow = Record<string, unknown>;

let catalogCache: DdkCatalogState | null = null;
let catalogPromise: Promise<DdkCatalogState> | null = null;
const tableCache = new Map<string, { fetchedAt: number; rows: RawRow[] }>();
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
    const [compact, currentPtr] = await Promise.all([
      fetchJson<Record<string, any>>(CATALOG_URL),
      fetchJson<Record<string, any>>(CURRENT_POINTER_URL),
    ]);

    const manifestKey: string | undefined = currentPtr?.release_manifest?.remote_key;
    if (!manifestKey) {
      throw new Error('Missing release_manifest.remote_key in current.json');
    }
    const releaseManifestUrl = manifestKey.startsWith('http')
      ? manifestKey
      : `${DAD_BASE_URL}${manifestKey.replace(/^\/+/, '')}`;
    const manifest = await fetchJson<Record<string, any>>(releaseManifestUrl);

    const tableMap = new Map<string, { url: string; rows: number; sizeBytes: number; sha256: string | null }>();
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
      tableMap.set(name, { url: firstUrl, rows: totalRows, sizeBytes: totalBytes, sha256 });
    }

    const assembly = compact?.catalog?.extensions?.['urn:ddk:catalog:assembly'] ?? {};
    const defsObj: Record<string, any> = assembly?.datasetDefinitions ?? {};
    const catalogDatasets: Array<Record<string, any>> = Array.isArray(compact?.catalog?.datasets)
      ? compact.catalog.datasets
      : [];

    const metaByAlias = new Map<string, Record<string, any>>();
    for (const ds of catalogDatasets) {
      const alias = String(ds.alias ?? ds.name ?? ds.id ?? '');
      if (alias) metaByAlias.set(alias, ds);
    }

    const datasets: CatalogDatasetMeta[] = [];
    const seen = new Set<string>();
    for (const [alias, def] of Object.entries(defsObj)) {
      seen.add(alias);
      const entry = tableMap.get(alias);
      const dsMeta = metaByAlias.get(alias);
      const props = Array.isArray(def?.properties)
        ? def.properties
        : Object.values(def?.properties ?? {});
      const columns = props
        .map((p: any) => String(p?.name ?? ''))
        .filter((c: string) => c.length > 0);
      const layer = String(
        dsMeta?.category ??
          dsMeta?.layer ??
          (alias.startsWith('mart-')
            ? 'application'
            : alias.startsWith('dim-') || alias.startsWith('bridge-')
              ? 'dimension'
              : 'derived'),
      );
      const description = String(
        dsMeta?.description ??
          def?.description ??
          `Public election administration table (${alias}) in the EAVS-CLC release.`,
      );
      const license = String(dsMeta?.license ?? 'Public / Open Research');
      datasets.push({
        alias,
        name: String(dsMeta?.title ?? def?.name ?? alias),
        layer,
        description,
        license,
        rows: entry?.rows ?? 0,
        sizeBytes: entry?.sizeBytes ?? 0,
        columns,
        url: entry?.url ?? null,
      });
    }

    // Ensure any logical_tables not in defsObj are still listed
    for (const [alias, entry] of tableMap.entries()) {
      if (seen.has(alias)) continue;
      datasets.push({
        alias,
        name: alias,
        layer: alias.startsWith('mart-') ? 'application' : 'derived',
        description: `Public Parquet dataset (${alias}).`,
        license: 'Public / Open Research',
        rows: entry.rows,
        sizeBytes: entry.sizeBytes,
        columns: [],
        url: entry.url,
      });
    }

    datasets.sort((a, b) => a.alias.localeCompare(b.alias));

    const state: DdkCatalogState = {
      fetchedAt: Date.now(),
      catalogVersion: String(compact?.catalogVersion ?? compact?.version ?? '0.3.2'),
      activeReleaseId: String(compact?.activeReleaseId ?? manifest?.release_id ?? 'live'),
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

/**
 * Downloads and decodes a Parquet table from the active DDK release with optional
 * column projection and in-memory caching.
 */
export async function loadParquetTable<T extends RawRow = RawRow>(
  tableName: string,
  columns?: string[],
): Promise<T[]> {
  const cacheKey = columns && columns.length > 0 ? `${tableName}::${columns.join(',')}` : tableName;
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
      let safeColumns: string[] | undefined;
      if (columns && columns.length > 0) {
        const meta = parquetMetadata(buffer);
        const available = new Set(meta.schema.map((s) => s.name));
        safeColumns = columns.filter((c) => available.has(c));
      }
      const rawRows = (await parquetReadObjects({
        file: buffer,
        compressors,
        ...(safeColumns && safeColumns.length > 0 ? { columns: safeColumns } : {}),
      })) as RawRow[];
      const clean = sanitizeRows(rawRows);
      tableCache.set(cacheKey, { fetchedAt: Date.now(), rows: clean });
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
 * Loads an optional Parquet table from the active DDK release, returning an empty
 * array when the table is absent from an older catalog manifest or fails to fetch.
 */
export async function loadOptionalParquetTable<T extends RawRow = RawRow>(
  tableName: string,
  columns?: string[],
): Promise<T[]> {
  try {
    const catalog = await getDdkCatalog();
    if (!catalog.tableMap.has(tableName)) {
      return [];
    }
    return await loadParquetTable<T>(tableName, columns);
  } catch {
    return [];
  }
}
