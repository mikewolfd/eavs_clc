import { parquetMetadata, parquetReadObjects } from 'hyparquet';
import { compressors } from 'hyparquet-compressors';

// The full catalog, because the compact one leaves out column definitions.
const CATALOG_URL = 'https://ddk.spicygov.ai/api/catalogs/eavs-clc';
const CURRENT_POINTER_URL = 'https://dad.spicygov.ai/ddk-catalogs/eavs-clc/current.json';
const DAD_BASE_URL = 'https://dad.spicygov.ai/';
const CACHE_TTL_MS = 60 * 60 * 1000; // 1 hour

/** Each layer is built from the one before it. The catalog says which one a table is in. */
export const CATALOG_LAYERS = ['source', 'linked', 'answers'] as const;
export type CatalogLayer = (typeof CATALOG_LAYERS)[number] | 'unlabeled';

/** Reads the catalog's own `layer:...` tag. Never guesses from the table's name. */
export function layerFromTags(tags: unknown): CatalogLayer {
  const tag = Array.isArray(tags) ? tags.find((t) => String(t).startsWith('layer:')) : undefined;
  const layer = String(tag ?? '').slice('layer:'.length);
  return CATALOG_LAYERS.find((l) => l === layer) ?? 'unlabeled';
}

export interface CatalogDatasetMeta {
  alias: string;
  name: string;
  layer: CatalogLayer;
  description: string;
  rows: number;
  sizeBytes: number;
  columns: string[];
  columnDetails: Array<{ name: string; type: string; description: string }>;
  /** What the publisher or the pipeline warns about, in the catalog's own words. */
  limitations: string;
  /** Who made the table: a publisher, a third party, a rule or a model. */
  origin: string;
  /** The catalog's subject tags. */
  subjects: string[];
  /** Most tables are one file. A few are split by state. */
  files: Array<{ name: string; url: string; rows: number; sizeBytes: number }>;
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
    const [catalog, currentPtr] = await Promise.all([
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
      catalog?.catalog?.extensions?.['urn:ddk:catalog:assembly']?.datasetDefinitions ?? {};
    const metaByAlias = new Map<string, Record<string, any>>(
      (catalog?.catalog?.datasets ?? []).map((ds: Record<string, any>) => [String(ds.alias), ds]),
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
        layer: layerFromTags(meta?.tags),
        description: String(meta?.description ?? ''),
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
      catalogVersion: String(catalog?.catalogVersion ?? 'unknown'),
      activeReleaseId: String(catalog?.activeReleaseId ?? manifest?.release_id ?? 'unknown'),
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
