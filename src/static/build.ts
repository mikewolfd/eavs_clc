/**
 * Builds the site as plain files, so any web host can serve it without a server of ours.
 *
 *   1. Works out the answer for every page and saves it as JSON.
 *   2. Saves the tables behind those answers, so the browser can work out the rest.
 *   3. Bundles the site and writes one HTML file for each page, so links straight to a page work.
 *
 * Run with `npm run build:static`. The result is in dist/site.
 */
import { createHash } from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { build } from 'vite';
import { handleApi } from '../server/api-routes.js';
import type { HomeSummaryResponse, StateDetailResponse, DataLibraryResponse, DistrictSummary } from '../server/types.js';
import { townPath } from '../places.js';
import { getDdkCatalog, loadedTables } from '../server/ddk-client.js';
import type { SearchIndex } from '../server/search.js';
import { catalogFile, savedAnswer, tableFile, type SavedTable } from './files.js';

const OUT = path.resolve('dist/site');
const SITE_NAME = 'Data and Democracy';
const SITE_URL = (process.env.SITE_URL ?? '').replace(/\/+$/, '');

async function write(file: string, body: string | Buffer): Promise<void> {
  const target = path.join(OUT, file);
  await fs.mkdir(path.dirname(target), { recursive: true });
  await fs.writeFile(target, body);
}

/** Asks the site's own code for an answer and saves it under the name the browser will look for. */
async function save<T>(address: string): Promise<T> {
  const url = new URL(address, 'http://localhost');
  const [result, saved] = [await handleApi(url.pathname, url.searchParams), savedAnswer(url.pathname, url.searchParams)];
  if (!result || !('json' in result)) throw new Error(`No answer for ${address}`);
  if (!saved || Object.keys(saved.mustMatch).length > 0) throw new Error(`The browser would not look for ${address}`);
  await write(saved.file, JSON.stringify(result.json));
  return result.json as T;
}

interface Page {
  path: string;
  title: string;
  description?: string;
}

const escapeHtml = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');

/** Fills in the page's own title and description, for search engines and link previews. */
function pageHtml(shell: string, page: Page): string {
  let html = shell;
  if (page.title) {
    html = html
      .replace(/<title>[^<]*<\/title>/, () => `<title>${escapeHtml(`${page.title} · ${SITE_NAME}`)}</title>`)
      .replace(/(property="og:title"\s+content=")[^"]*/, (_, start) => start + escapeHtml(page.title));
  }
  if (page.description) {
    const text = escapeHtml(page.description);
    html = html
      .replace(/(name="description"\s+content=")[^"]*/, (_, start) => start + text)
      .replace(/(property="og:description"\s+content=")[^"]*/, (_, start) => start + text);
  }
  return html;
}

async function saveAnswers(): Promise<Page[]> {
  const pages: Page[] = [];
  const home = await save<HomeSummaryResponse>('/api/ddk/summary');
  await save('/api/findings');
  await save('/api/method');
  await save('/api/wait-times');
  await save('/api/background/president');
  pages.push(
    { path: '/', title: '' },
    { path: '/findings', title: 'Findings' },
    { path: '/topics', title: 'Topics' },
    { path: '/places', title: 'Places' },
    { path: '/places/zip', title: 'Find your ZIP code' },
    { path: '/places/compare', title: 'Compare places' },
    { path: '/data', title: 'Data library' },
    { path: '/explore', title: 'Chart and compare' },
    { path: '/wait-times', title: 'Live wait times' },
    { path: '/how-we-know', title: 'How we know' },
    { path: '/search', title: 'Search' },
  );

  for (const f of home.findings) {
    await save(`/api/findings/${f.id}`);
    pages.push({ path: `/findings/${f.id}`, title: f.title, description: f.plainSentence });
  }
  for (const t of home.topics) {
    await save(`/api/findings?topic=${t.slug}`);
    const detail = await save<{ plainIntro: string }>(`/api/topics/${t.slug}`);
    pages.push({ path: `/topics/${t.slug}`, title: t.title, description: detail.plainIntro });
  }
  for (const q of home.questions) {
    await save(`/api/questions/${q.slug}`);
    pages.push({ path: `/questions/${q.slug}`, title: q.title, description: q.shortDesc });
  }

  const library = await save<DataLibraryResponse>('/api/data');
  for (const t of library.tables) {
    await save(`/api/data/${t.alias}`);
    pages.push({ path: `/data/${t.alias}`, title: t.alias, description: t.description.slice(0, 200) });
  }

  // Every year and measure of the national map, and the first view of each measure in Explore.
  const map = await save<{ availableYears: number[]; measureOptions: Array<{ key: string }>; states: Array<{ stateAbbr: string }> }>(
    '/api/places/states',
  );
  for (const year of map.availableYears) {
    await save(`/api/places/states?year=${year}`);
    for (const m of map.measureOptions) await save(`/api/places/states?year=${year}&measure=${m.key}`);
  }
  const explore = await save<{ measureOptions: Array<{ key: string; levelSupport?: 'both' | 'state' }> }>('/api/explore');
  await save('/api/explore?level=town');
  const uniqueMeasures = new Map<string, { key: string; levelSupport?: 'both' | 'state' }>();
  for (const m of [...(map.measureOptions as Array<{ key: string; levelSupport?: 'both' | 'state' }>), ...explore.measureOptions]) {
    uniqueMeasures.set(m.key, m);
  }
  for (const m of uniqueMeasures.values()) {
    await save(`/api/places/states?measure=${m.key}`);
    await save(`/api/explore?measure=${m.key}`);
    await save(`/api/explore?measure=${m.key}&level=state`);
    await save(`/api/explore?measure=${m.key}&level=town`);
  }

  const results = await save<{ years: number[]; states: Array<{ abbr: string }> }>('/api/background/president');
  for (const { abbr } of results.states) {
    await save(`/api/background/president?state=${abbr}`);
    for (const year of results.years) await save(`/api/background/president?state=${abbr}&year=${year}`);
  }
  for (const year of results.years) await save(`/api/background/president?year=${year}`);

  const { districts } = await save<{ districts: DistrictSummary[] }>('/api/places/districts');
  for (const d of districts) {
    const place = `${d.stateAbbr.toLowerCase()}/${d.code}`;
    await save(`/api/places/district/${place}`);
    pages.push({ path: `/places/${place.replace('/', '/districts/')}`, title: d.name });
  }
  // One small file for each first three digits, so looking up a ZIP code downloads only its neighbors.
  for (let n = 0; n < 1000; n++) await save(`/api/places/zips/${String(n).padStart(3, '0')}`);

  // The map shows the 50 states and D.C. Search also finds places in the territories, so they need pages too.
  const index = await save<SearchIndex>('/api/search-index');
  const allStates = [...new Set([...map.states.map((s) => s.stateAbbr), ...index.counties.map((c) => c.stateAbbr)])];
  for (const stateAbbr of allStates) {
    const abbr = stateAbbr.toLowerCase();
    const state = await save<StateDetailResponse>(`/api/places/state/${abbr}`);
    await save(`/api/places/state/${abbr}/vcus`);
    pages.push({ path: `/places/${abbr}`, title: state.stateName, description: state.summarySentence });
    for (const c of state.countyGrid) {
      const county = await save<{ summarySentence: string }>(`/api/places/county/${c.fips}`);
      pages.push({ path: `/places/${abbr}/${c.fips}`, title: `${c.countyName}, ${stateAbbr}`, description: county.summarySentence });
    }
  }
  for (const t of index.vcus ?? []) {
    const town = await save<{ summarySentence: string }>(`/api/places/town/${t.geoId}`);
    pages.push({ path: townPath(t.stateAbbr, t.geoId), title: `${t.name}, ${t.stateAbbr}`, description: town.summarySentence });
  }
  return pages;
}

async function saveTables(buildId: string): Promise<void> {
  for (const { key, rows, columns } of loadedTables()) {
    const names = rows.length > 0 ? Object.keys(rows[0] ?? {}) : columns;
    const table: SavedTable = { rowCount: rows.length, columns: Object.fromEntries(names.map((c) => [c, rows.map((r) => r[c] ?? null)])) };
    await write(tableFile(buildId, key), JSON.stringify(table));
  }
  // Pages about single tables are already saved, so the browser needs no column descriptions or download links.
  const { tableMap: _, ...catalog } = await getDdkCatalog();
  await write(
    catalogFile(buildId),
    JSON.stringify({ ...catalog, datasets: catalog.datasets.map((d) => ({ ...d, columnDetails: [], files: [] })) }),
  );
}

async function savePages(pages: Page[]): Promise<void> {
  const shell = await fs.readFile(path.join(OUT, 'index.html'), 'utf-8');
  const parents = new Set(pages.map((p) => p.path.slice(0, p.path.lastIndexOf('/'))));
  for (const page of pages) {
    // A page with others under it needs its own folder. The rest are single files.
    const file = page.path === '/' ? '/index.html' : parents.has(page.path) ? `${page.path}/index.html` : `${page.path}.html`;
    await write(file, pageHtml(shell, page));
  }
  // The host sends this for any other address. The site then finds the page, or says there isn't one.
  await write('/404.html', shell);
  await write('/.nojekyll', '');
  // The rest of public/ isn't for visitors, so only the icons are copied.
  for (const icon of ['favicon.svg', 'favicon.ico', 'apple-touch-icon.png']) await write(`/${icon}`, await fs.readFile(path.join('public', icon)));
  if (SITE_URL) {
    await write('/CNAME', `${new URL(SITE_URL).host}\n`);
    await write('/robots.txt', `User-agent: *\nAllow: /\nSitemap: ${SITE_URL}/sitemap.xml\n`);
    const urls = pages
      .filter((p) => p.path !== '/search')
      .map((p) => `<url><loc>${SITE_URL}${p.path === '/' ? '/' : parents.has(p.path) ? `${p.path}/` : p.path}</loc></url>`);
    await write('/sitemap.xml', `<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n${urls.join('\n')}\n</urlset>\n`);
  }
}

/**
 * A browser may hold a page from the last build for a few minutes, and that page asks for the last
 * build's scripts. This keeps them in place for one more build.
 */
async function keepLastScripts(current: string[]): Promise<void> {
  if (!SITE_URL) return;
  try {
    const last = (await (await fetch(`${SITE_URL}/version.json`)).json()) as { assets?: string[] };
    for (const name of last.assets ?? []) {
      if (current.includes(name) || !/^[\w.-]+$/.test(name)) continue;
      const res = await fetch(`${SITE_URL}/assets/${name}`);
      if (res.ok) await write(`/assets/${name}`, Buffer.from(await res.arrayBuffer()));
    }
  } catch {
    console.log('No earlier build to keep scripts from');
  }
}

const started = Date.now();
const { catalogVersion, activeReleaseId } = await getDdkCatalog();
const source = process.env.SOURCE_COMMIT ?? null;
// Tables from different builds must never mix, so each build's tables have their own folder.
const buildId = createHash('sha256').update(`${activeReleaseId} ${source ?? started}`).digest('hex').slice(0, 12);
await build({
  mode: 'static',
  logLevel: 'warn',
  publicDir: false,
  define: { __BUILD_ID__: JSON.stringify(buildId) },
  build: { outDir: OUT, emptyOutDir: true },
});
const assets = await fs.readdir(path.join(OUT, 'assets'));
await keepLastScripts(assets);
const pages = await saveAnswers();
await saveTables(buildId);
await savePages(pages);
await write(
  '/version.json',
  JSON.stringify({ release: activeReleaseId, catalogVersion, source, builtUtc: new Date().toISOString(), assets }),
);
console.log(`Saved ${pages.length} pages to ${OUT} in ${Math.round((Date.now() - started) / 1000)} seconds`);
