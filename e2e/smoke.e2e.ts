/**
 * A short check that holds for any data release: each kind of page opens, shows something and logs no
 * errors. The daily build runs it before publishing. The fuller checks in app.e2e.ts expect known numbers.
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import type { SearchIndex } from '../src/server/search.js';
import { BASE_URL, IS_STATIC, withCleanPage } from './browser.js';

const PAGES = [
  '/',
  '/findings',
  '/topics',
  '/topics/votes',
  '/topics/laws',
  '/places',
  '/places/ga',
  '/places/ma',
  '/places/ma/25017',
  '/places/tx/48201',
  '/places/wi/55079',
  '/places/vt/50007',
  '/places/ma/towns/2501711000',
  '/places/wi/towns/WI_53000',
  '/places/vt/towns/5000710675',
  '/places/pr',
  '/places/pr/72001',
  '/places/ca/districts/1',
  '/places/compare?p=PA,06037',
  '/places/zip?code=75287',
  '/places/dc/11001?zip=20001',
  '/data',
  '/explore',
  '/wait-times',
  '/how-we-know',
  '/search?q=mail',
];

/** These have no saved answer, so the static site works them out in the browser. */
const WORKED_OUT = ['/places/tx/48201?year=2016', '/places/ga?year=2020&measure=purge_rate', '/explore?measure=purge_rate&state=TX&page=2', '/explore?level=town&state=MA', '/places/ma/towns/2501711000?year=2020'];

for (const address of [...PAGES, ...WORKED_OUT]) {
  test(`${address} opens`, async () => {
    await withCleanPage(async (page) => {
      await page.goto(`${BASE_URL}${address}`, { waitUntil: 'domcontentloaded' });
      await page.waitForSelector('main h1', { timeout: 20_000 });
      await page.waitForSelector('main a[href^="/"], main table', { timeout: 20_000 });
      const text = await page.locator('main').innerText();
      assert.ok(text.length > 200, 'the page is nearly empty');
      assert.doesNotMatch(text, /couldn't load|\bNaN\b|\bundefined\b|\[object/i);
    });
  });
}

test('The browser tab shows the site icon, on inner pages too', async () => {
  const html = await (await fetch(`${BASE_URL}/places/ma/25017`)).text();
  const icons = [...html.matchAll(/<link rel="(?:icon|apple-touch-icon)" href="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(icons.length, 3);
  for (const icon of icons) {
    const res = await fetch(new URL(icon, `${BASE_URL}/places/ma/25017`));
    assert.equal(res.status, 200, `${icon} is missing`);
    assert.match(res.headers.get('content-type') ?? '', /^image\//, `${icon} is not an image`);
  }
});

/** Tables where a place that has its own page must be a link. */
const TABLE_PAGES = [
  '/places',
  '/places/ma/25017',
  '/places/wi/55079',
  '/places/ca/districts/1',
  '/explore',
  '/explore?level=state',
  '/explore?level=town',
  '/wait-times',
  '/how-we-know',
  '/topics/polling-places',
  '/topics/machines',
  '/topics/money',
  '/topics/laws',
];

test('A table cell that names a place with a page is a link', async () => {
  const res = await fetch(`${BASE_URL}/api/search-index${IS_STATIC ? '.json' : ''}`);
  const index = (await res.json()) as SearchIndex;
  const names = [
    ...index.states.flatMap((s) => [s.name, s.abbr, `${s.name} (${s.abbr})`]),
    ...index.counties.flatMap((c) => [c.name, `${c.name}, ${c.stateAbbr}`]),
    ...(index.vcus ?? []).flatMap((v) => [v.name, `${v.name}, ${v.stateAbbr}`]),
  ];
  await withCleanPage(async (page) => {
    for (const address of TABLE_PAGES) {
      await page.goto(`${BASE_URL}${address}`, { waitUntil: 'domcontentloaded' });
      await page.waitForSelector('main table tbody td', { timeout: 20_000, state: 'attached' });
      const unlinked = await page.locator('main table tbody td').evaluateAll((cells, known) => {
        const places = new Set(known);
        return cells
          .filter((td) => !td.querySelector('a') && places.has((td.textContent ?? '').trim()))
          .map((td) => (td.textContent ?? '').trim());
      }, names);
      assert.deepEqual([...new Set(unlinked)], [], `${address} names places without linking them`);
    }
  });
});

/** Every kind of page with a table. Add new ones here. */
const SORT_PAGES = [
  ...TABLE_PAGES,
  '/places/ma/towns/2501711000',
  '/places/ca/districts/1',
  '/places/compare?p=PA,06037',
  '/data/dim-county-2022',
];

test('Every table sorts by every column', async () => {
  await withCleanPage(async (page) => {
    for (const address of SORT_PAGES) {
      await page.goto(`${BASE_URL}${address}`, { waitUntil: 'domcontentloaded' });
      await page.waitForSelector('main table tbody td', { timeout: 20_000, state: 'attached' });
      // No named functions in here: the test runner's compiler breaks them inside the browser.
      const problems = await page.locator('main table').evaluateAll(async (tables) => {
        const found: string[] = [];
        for (const table of tables) {
          const rowCount = table.querySelectorAll('tbody tr').length;
          if (rowCount < 2) continue;
          const columnCount = table.querySelectorAll('thead th').length;
          for (let i = 0; i < columnCount; i++) {
            const seen: string[] = [];
            for (let click = 0; click < 2; click++) {
              const before = table.querySelectorAll('thead th')[i]!.getAttribute('aria-sort');
              table.querySelectorAll('thead th')[i]!.querySelector<HTMLButtonElement>('button.sort-btn')?.click();
              // Explore works its rows out again, so give each click a moment.
              for (let t = 0; t < 400 && table.querySelectorAll('thead th')[i]!.getAttribute('aria-sort') === before; t++) {
                await new Promise((r) => setTimeout(r, 25));
              }
              seen.push(table.querySelectorAll('thead th')[i]!.getAttribute('aria-sort') ?? 'not sorted');
            }
            const name = (table.querySelectorAll('thead th')[i]!.textContent ?? '').trim();
            if (!(seen.includes('ascending') && seen.includes('descending'))) found.push(`${name}: ${seen.join(', then ')}`);
            if (table.querySelectorAll('thead th[aria-sort]').length !== 1) found.push(`${name}: not the only sorted column`);
          }
          // Compare drops its topic headings once it is sorted.
          if (!table.querySelector('th[scope="row"]') && table.querySelectorAll('tbody tr').length !== rowCount) {
            found.push('sorting changed the number of rows');
          }
        }
        return found;
      });
      assert.deepEqual(problems, [], address);
    }
  });
});

test('Sorting puts numbers in order and places without one last', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/places`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('main table tbody td', { timeout: 20_000 });
    for (const way of ['descending', 'ascending']) {
      await page.getByRole('button', { name: 'Sort by Mail ballots rejected' }).click();
      await page.waitForSelector(`main th[aria-sort="${way}"]`, { timeout: 5_000 });
      const cells = await page.locator('main table tbody td:nth-child(4)').evaluateAll((tds) => tds.map((td) => td.textContent ?? ''));
      const numbers = cells.filter((c) => c.endsWith('%')).map(parseFloat);
      assert.ok(numbers.length > 10);
      assert.ok(cells.slice(0, numbers.length).every((c) => c.endsWith('%')), 'places without a number come last');
      assert.deepEqual(numbers, [...numbers].sort((a, b) => (way === 'ascending' ? a - b : b - a)));
    }
  });
});
