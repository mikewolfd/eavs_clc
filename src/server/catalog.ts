// What the catalog says about each table. No network or file access, so any part of the site can use it.

/** Each layer is built from the one before it. The catalog says which one a table is in. */
export const CATALOG_LAYERS = ['source', 'linked', 'answers'] as const;
export type CatalogLayer = (typeof CATALOG_LAYERS)[number] | 'unlabeled';

/** Reads the catalog's own `layer`, or the `layer:...` tag that older releases have. Never guesses from the table's name. */
export function datasetLayer(dataset: { layer?: unknown; tags?: unknown } | undefined): CatalogLayer {
  const tags = Array.isArray(dataset?.tags) ? dataset.tags.map(String) : [];
  const layer = dataset?.layer ?? tags.find((t) => t.startsWith('layer:'))?.slice('layer:'.length);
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

/** Names one read of a table: the table, the columns and, if only one was asked for, the year. */
export function tableKey(tableName: string, columns?: string[], year?: number): string {
  const key = columns && columns.length > 0 ? `${tableName}::${columns.join(',')}` : tableName;
  return year === undefined ? key : `${key}::${year}`;
}
