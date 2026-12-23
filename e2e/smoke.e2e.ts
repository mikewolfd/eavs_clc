/**
 * A short check that holds for any data release: each kind of page opens, shows something and logs no
 * errors. The daily build runs it before publishing. The fuller checks in app.e2e.ts expect known numbers.
 */
import assert from 'node:assert/strict';
import test from 'node:test';
import { BASE_URL, withCleanPage } from './browser.js';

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
const WORKED_OUT = ['/places/tx/48201?year=2016', '/places/ga?year=2020&measure=purge_rate', '/explore?measure=purge_rate&state=TX&page=2', '/explore?level=town&state=MA'];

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
