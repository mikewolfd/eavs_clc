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
  '/data/eavs-county',
];

test('Every table sorts by every column', async () => {
  await withCleanPage(async (page) => {
    for (const address of SORT_PAGES) {
      await page.goto(`${BASE_URL}${address}`, { waitUntil: 'domcontentloaded' });
      await page.waitForSelector('main table tbody td', { timeout: 20_000, state: 'attached' });
      const problems = await page.locator('main table').evaluateAll(async (tables) => {
        const found: string[] = [];
        // Explore asks for its rows again, so give each click a moment.
        const settled = async (ok: () => boolean) => {
          for (let i = 0; i < 100 && !ok(); i++) await new Promise((r) => setTimeout(r, 50));
          return ok();
        };
        for (const table of tables) {
          if (table.querySelectorAll('tbody tr').length < 2) continue;
          const headings = () => [...table.querySelectorAll('thead th')];
          const rowCount = table.querySelectorAll('tbody tr td:first-child').length;
          for (const [i, th] of headings().entries()) {
            const name = (th.textContent ?? '').trim();
            const seen = new Set<string>();
            for (let click = 0; click < 2; click++) {
              const before = headings()[i]!.getAttribute('aria-sort');
              const button = headings()[i]!.querySelector<HTMLButtonElement>('button.sort-btn');
              if (!button) break;
              button.click();
              await settled(() => (headings()[i]?.getAttribute('aria-sort') ?? null) !== before);
              seen.add(headings()[i]?.getAttribute('aria-sort') ?? 'none');
              if (headings().filter((h) => h.hasAttribute('aria-sort')).length !== 1) found.push(`${name}: not the only sorted column`);
            }
            if (!(seen.has('ascending') && seen.has('descending'))) found.push(`${name}: does not sort both ways`);
          }
          if (table.querySelectorAll('tbody tr td:first-child').length !== rowCount) found.push('sorting changed the number of rows');
        }
        return found;
      });
      assert.deepEqual(problems, [], address);
    }
  });
});
