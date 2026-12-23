/** The data library: every table in the live catalog, grouped by layer and topic. */
import { CATALOG_LAYERS, type CatalogDatasetMeta, type DdkCatalogState } from './catalog.js';
import { LAYER_LABELS, PLACE_TABLES, TOPIC_BY_SLUG, TOPICS, topicsOfTable } from './topics.js';
import type { DataLibraryResponse, TableDetailResponse, TableSummary } from './types.js';

/** Ready-made tables first, the way a reader would want them. */
const LAYER_ORDER = [...CATALOG_LAYERS].reverse();

const ORIGIN_LABELS: Record<string, string> = {
  publisher: 'Released by the publisher',
  third_party: 'Released by someone other than the original publisher',
  rule: 'Worked out from other tables by fixed rules',
  model: 'Estimated by a statistical model',
};

function topicName(slug: string): string {
  return slug === PLACE_TABLES.slug ? PLACE_TABLES.name : TOPIC_BY_SLUG[slug]!.name;
}

function summarize(d: CatalogDatasetMeta): TableSummary {
  return {
    alias: d.alias,
    name: d.name,
    layer: d.layer,
    layerName: LAYER_LABELS[d.layer].name,
    description: d.description,
    topics: topicsOfTable(d.alias, d.subjects).map((slug) => ({ slug, name: topicName(slug) })),
    rows: d.rows,
    sizeBytes: d.sizeBytes,
    columnCount: d.columns.length,
  };
}

function byLayer(a: TableSummary, b: TableSummary): number {
  const rank = (t: TableSummary) => {
    const i = LAYER_ORDER.findIndex((l) => l === t.layer);
    return i < 0 ? LAYER_ORDER.length : i;
  };
  return rank(a) - rank(b) || a.alias.localeCompare(b.alias);
}

/** A layer's most-described tables by size, so the examples follow the catalog. */
function examplesFor(tables: TableSummary[]): string[] {
  const seen = new Set<string>();
  const names: string[] = [];
  for (const t of [...tables].sort((a, b) => b.rows - a.rows)) {
    const topic = t.topics[0]!.name;
    if (seen.has(topic)) continue;
    seen.add(topic);
    names.push(topic.toLowerCase());
    if (names.length === 3) break;
  }
  return names;
}

export function buildDataLibrary(catalog: DdkCatalogState): DataLibraryResponse {
  const tables = catalog.datasets.map(summarize).sort(byLayer);
  const layers = [...LAYER_ORDER, 'unlabeled' as const].flatMap((layer) => {
    const own = tables.filter((t) => t.layer === layer);
    return own.length > 0 ? [{ layer, ...LAYER_LABELS[layer], count: own.length, examples: examplesFor(own) }] : [];
  });
  const topics = [...TOPICS.map((t) => t.slug), PLACE_TABLES.slug]
    .map((slug) => ({
      slug,
      name: topicName(slug),
      count: tables.filter((t) => t.topics.some((x) => x.slug === slug)).length,
    }))
    .filter((t) => t.count > 0);
  return { releaseId: catalog.activeReleaseId, layers, topics, tables };
}

export function tablesForTopic(catalog: DdkCatalogState, slug: string): TableSummary[] {
  return catalog.datasets
    .map(summarize)
    .filter((t) => t.topics.some((x) => x.slug === slug))
    .sort(byLayer);
}

export function buildTableDetail(catalog: DdkCatalogState, alias: string): TableDetailResponse | null {
  const d = catalog.datasets.find((x) => x.alias === alias);
  if (!d) return null;
  return {
    ...summarize(d),
    releaseId: catalog.activeReleaseId,
    limitations: d.limitations,
    origin: ORIGIN_LABELS[d.origin] ?? '',
    columns: d.columnDetails,
    hasLicenseColumn: d.columns.some((c) => /^(data|(\w+_)?source)_license$/.test(c)),
    files: d.files,
  };
}
