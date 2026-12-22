import assert from 'node:assert/strict';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import test, { after, before } from 'node:test';

interface PwLocator {
  waitFor(opts?: { timeout?: number; state?: string }): Promise<void>;
  click(): Promise<void>;
  fill(value: string): Promise<void>;
  selectOption(value: string): Promise<string[]>;
  count(): Promise<number>;
  textContent(): Promise<string | null>;
  innerText(): Promise<string>;
  getAttribute(name: string): Promise<string | null>;
  isDisabled(): Promise<boolean>;
  first(): PwLocator;
  nth(index: number): PwLocator;
  locator(selector: string, opts?: { hasText?: string | RegExp }): PwLocator;
  evaluateAll<R>(fn: (elements: Element[]) => R): Promise<R>;
}

interface PwPage {
  setViewportSize(size: { width: number; height: number }): Promise<void>;
  goto(url: string, opts?: { waitUntil?: string; timeout?: number }): Promise<unknown>;
  url(): string;
  locator(selector: string, opts?: { hasText?: string | RegExp }): PwLocator;
  getByRole(role: string, opts?: { name?: string | RegExp }): PwLocator;
  waitForSelector(selector: string, opts?: { timeout?: number }): Promise<unknown>;
  waitForTimeout(ms: number): Promise<void>;
  on(event: string, listener: (...args: any[]) => void): void;
  close(): Promise<void>;
}

interface PwBrowser {
  newContext(opts?: { viewport?: { width: number; height: number } }): Promise<{
    newPage(): Promise<PwPage>;
    close(): Promise<void>;
  }>;
  close(): Promise<void>;
}

interface PwModule {
  chromium: {
    launch(opts?: { headless?: boolean }): Promise<PwBrowser>;
  };
}

const BASE_URL = (process.env.E2E_BASE_URL || 'http://localhost:3000').replace(/\/+$/, '');

async function loadPlaywright(): Promise<PwModule> {
  const candidates = [
    process.env.PLAYWRIGHT_MODULE_PATH,
    'playwright',
    '/usr/local/share/bun-global/node_modules/playwright/index.mjs',
    '/usr/local/share/bun-global/node_modules/playwright-core/index.mjs',
  ].filter((c): c is string => Boolean(c));

  const require = createRequire(import.meta.url);
  for (const mod of candidates) {
    if (mod.startsWith('/') && !fs.existsSync(mod)) continue;
    try {
      const loaded = (await import(mod)) as PwModule & { default?: PwModule };
      if (loaded?.chromium) return loaded;
      if (loaded?.default?.chromium) return loaded.default;
    } catch {
      try {
        const cjs = require(mod) as PwModule;
        if (cjs?.chromium) return cjs;
      } catch {
        // try next candidate
      }
    }
  }
  throw new Error(
    'Playwright runtime not found. Install playwright or set PLAYWRIGHT_MODULE_PATH.',
  );
}

async function waitForServerReady(timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${BASE_URL}/health`);
      if (res.ok) return;
    } catch {
      // retry until server is ready
    }
    await new Promise((r) => setTimeout(r, 400));
  }
  throw new Error(`App server at ${BASE_URL} did not become ready within ${timeoutMs}ms`);
}

let browser: PwBrowser;

before(async () => {
  await waitForServerReady();
  const pw = await loadPlaywright();
  browser = await pw.chromium.launch({ headless: true });
});

after(async () => {
  if (browser) {
    await browser.close();
  }
});

/**
 * Opens an isolated browser context, runs the journey, and enforces a strict
 * zero-console-error, zero-pageerror, and zero-failed-API-request gate.
 */
async function withCleanPage(fn: (page: PwPage) => Promise<void>): Promise<void> {
  const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 } });
  const page = await ctx.newPage();
  const consoleErrors: string[] = [];
  const pageErrors: string[] = [];
  const failedApiCalls: string[] = [];

  page.on('console', (msg: { type(): string; text(): string }) => {
    if (msg.type() === 'error') {
      const text = msg.text();
      if (/WebSocket|HMR/i.test(text)) return;
      consoleErrors.push(text);
    }
  });
  page.on('pageerror', (err: Error) => {
    pageErrors.push(err.message || String(err));
  });
  page.on('response', (res: { url(): string; status(): number }) => {
    const url = res.url();
    if (url.startsWith(`${BASE_URL}/api/`) && res.status() >= 400) {
      failedApiCalls.push(`${res.status()} ${url}`);
    }
  });

  try {
    await fn(page);
    assert.deepEqual(pageErrors, [], `Uncaught page errors detected: ${pageErrors.join(' | ')}`);
    assert.deepEqual(consoleErrors, [], `Console errors detected: ${consoleErrors.join(' | ')}`);
    assert.deepEqual(failedApiCalls, [], `Failed API requests detected: ${failedApiCalls.join(' | ')}`);
  } finally {
    await ctx.close();
  }
}

test('E2E 1: Home page shows nine topics and the data layers, and the records topic has the reporting scorecard', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#topics-heading', { timeout: 15_000 });

    const bodyText = await page.locator('body').innerText();
    assert.equal(await page.locator('main a[href^="/topics/"] h3').count(), 9, 'Home must show nine topic cards');
    assert.ok(bodyText.includes('All 88 tables'), 'Home must count the data library');

    await page.goto(`${BASE_URL}/places`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#places-map-measure', { timeout: 15_000 });
    assert.match(await page.locator('body').innerText(), /50 states, D\.C\. and 3,144 counties/i);

    await page.goto(`${BASE_URL}/topics/records`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#reporting-heading', { timeout: 15_000 });
    assert.ok((await page.locator('body').innerText()).includes('17 states'), 'Records must show canonical 17 states below 80%');

    // Toggle "Show the numbers" and verify reporting scorecard table expands
    await page.getByRole('button', { name: /Show the numbers/i }).first().click();
    await page.waitForSelector('div[aria-label="Reporting score by state"] tbody tr', { timeout: 10_000 });
    const rowCount = await page.locator('div[aria-label="Reporting score by state"] tbody tr').count();
    assert.equal(rowCount, 51, 'Scorecard table must list all 50 states + D.C.');
  });
});

test('E2E 2: Voting Equipment question renders self-reconciling DRE audit table, poll worker map, and tabs', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/questions/equipment`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('div[aria-label="Machines without paper, by source"] tbody tr', { timeout: 15_000 });

    const tableText = await page.locator('div[aria-label="Machines without paper, by source"]').innerText();
    assert.ok(tableText.includes('Texas (TX)') && tableText.includes('1 survey only · 4 list only'), 'TX must show two-way mismatch');
    assert.ok(tableText.includes('Oklahoma (OK)') && tableText.includes('77') && tableText.includes('100.0%'), 'OK must separate hybrid 77 from standalone 0');
    assert.ok(tableText.includes('Alabama (AL)') && tableText.includes('67 left blank') && tableText.includes('Not comparable'), 'AL must be shown honestly as unreported');

    // The map shows voters per poll worker: a reporting state has a number, and an all-mail
    // state with no Election Day voters is "not reported", never 0.
    const txTileText = await page.locator('a', { hasText: /^TX/ }).first().innerText();
    assert.match(txTileText, /\d+/, `Expected TX tile to show a number, got "${txTileText}"`);
    const hiTileText = await page.locator('a', { hasText: /^HI/ }).first().innerText();
    assert.doesNotMatch(hiTileText, /\d/, `Expected HI tile to have no number, got "${hiTileText}"`);

    // Switch to Measures and Laws tabs cleanly
    await page.getByRole('tab', { name: /Measures/i }).click();
    await page.waitForSelector('#panel-measures h2', { timeout: 5_000 });
    await page.getByRole('tab', { name: /Laws and court cases/i }).click();
    await page.waitForSelector('#laws-filter-input', { timeout: 5_000 });
  });
});

test('E2E 3: Pattern findings expand per-state small multiples with zero duplicate-key errors and clean Left labels', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/findings/pattern-eric-removals-2024`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#state-multiples-heading', { timeout: 15_000 });

    // Confirm Left 2023 label renders cleanly above the dashed vertical line
    const section = page.locator('section[aria-labelledby="state-multiples-heading"]');
    const initialCards = await section.locator('a').count();
    assert.equal(initialCards, 8);
    assert.ok((await section.innerText()).includes('Left 2023'));

    // Expand all ERIC states — must show 33 unique cards (VA once, no duplicate key console error)
    await section.locator('button').click();
    await page.waitForTimeout(150);
    const expandedCards = await section.locator('a').count();
    assert.equal(expandedCards, 33, `Expected 33 ERIC-history states, got ${expandedCards}`);
    const vaCards = await section.locator('a[href="/places/va"]').count();
    assert.equal(vaCards, 1, 'Virginia (/places/va) must appear exactly once');
    const wvCards = await section.locator('a[href="/places/wv"]').count();
    assert.equal(wvCards, 1, 'West Virginia (/places/wv) must appear exactly once');
    const hrefs = await section.locator('a').evaluateAll((els) => els.map((e) => e.getAttribute('href')));
    assert.equal(new Set(hrefs).size, 33, 'All 33 ERIC state cards must have unique state hrefs');

    // Missing data finding expands to 17 below-80% states
    await page.goto(`${BASE_URL}/findings/pattern-missing-reporting-2024`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#state-multiples-heading', { timeout: 15_000 });
    const missSection = page.locator('section[aria-labelledby="state-multiples-heading"]');
    await missSection.locator('button').click();
    await page.waitForTimeout(150);
    assert.equal(await missSection.locator('a').count(), 17);
  });
});

test('E2E 4: Places directory displays 51-state national map, switches measures, and filters state table', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/places`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('table.dd-table tbody tr', { timeout: 15_000 });

    assert.equal(await page.locator('table.dd-table tbody tr').count(), 51);

    // Switch national map measure to Mail ballots rejected
    await page.locator('#places-map-measure').selectOption('mail_rejection_rate');
    await page.waitForTimeout(300);
    const headingText = await page.locator('body').innerText();
    assert.ok(headingText.includes('Mail ballots rejected (2024)'), 'Map title should update to Mail ballots rejected');

    // Search filter narrows state table
    await page.locator('#places-filter').fill('Georgia');
    await page.waitForTimeout(150);
    assert.equal(await page.locator('table.dd-table tbody tr').count(), 1);
  });
});

test('E2E 5: State & County profiles handle year switching, changelog expand, full 2004-2024 history, errata, and Alaska boroughs', async () => {
  await withCleanPage(async (page) => {
    // State year-mismatch notice + 1-click Switch to 2024
    await page.goto(`${BASE_URL}/places/ga?year=2016&measure=wait_minutes`, { waitUntil: 'domcontentloaded' });
    const switchBtn = page.getByRole('button', { name: /Switch to 2024/i });
    await switchBtn.waitFor({ timeout: 15_000 });
    await switchBtn.click();
    await page.waitForTimeout(350);
    assert.ok(page.url().includes('year=2024'), `Expected URL to switch to year=2024, got ${page.url()}`);

    // Fulton County full 2004-2024 history + state rule log
    await page.goto(`${BASE_URL}/places/ga/13121`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('table.dd-table tbody tr', { timeout: 15_000 });
    const fultonText = await page.locator('body').innerText();
    assert.ok(fultonText.includes('2004') && fultonText.includes('2024'), 'County profile must include 2004–2024 cycles');
    assert.ok(fultonText.includes('What changed here?'), 'County profile must render state rule & court log');

    // Harris County TX scoped EAVS errata
    await page.goto(`${BASE_URL}/places/tx/48201`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('h1', { timeout: 15_000 });
    assert.ok((await page.locator('body').innerText()).includes('Known reporting errors'), 'Harris County must render county-scoped EAVS errata');

    // Alaska shows all 30 boroughs
    await page.goto(`${BASE_URL}/places/ak`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('h1', { timeout: 15_000 });
    assert.ok((await page.locator('body').innerText()).includes('Matanuska-Susitna'), 'AK state page must display boroughs');
  });
});

test('E2E 6: Explore workbench displays all 30 Alaska wait-time boroughs, guards state-only measures, and serves CSV export', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/explore?measure=wait_minutes&level=county&state=AK`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('table.dd-table tbody tr', { timeout: 15_000 });

    const akRows = await page.locator('table.dd-table tbody tr').count();
    assert.equal(akRows, 30, `Expected 30 AK borough rows in Explore wait_minutes, got ${akRows}`);

    // Verify Download CSV link works over HTTP
    const csvHref = await page.getByRole('link', { name: /Download CSV/i }).getAttribute('href');
    assert.ok(csvHref && csvHref.startsWith('/api/explore/export.csv'));
    const csvRes = await fetch(`${BASE_URL}${csvHref}`);
    assert.equal(csvRes.status, 200);
    assert.match(csvRes.headers.get('content-type') ?? '', /text\/csv/);

    // Switch to state-only turnout_rate — County button disables & notice appears
    await page.locator('#ex-measure').selectOption('turnout_rate');
    await page.waitForTimeout(300);
    const countyBtn = page.locator('div[aria-label="Level"] button', { hasText: 'Counties' });
    assert.equal(await countyBtn.isDisabled(), true, 'County toggle must be disabled for state-only turnout_rate');
    assert.ok((await page.locator('body').innerText()).includes('We have this for whole states only.'));
  });
});

test('E2E 7: Question legal tab filters court cases by Purcell pill and keyword search', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/questions/mail`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('h1', { timeout: 15_000 });

    await page.getByRole('tab', { name: /Laws and court cases/i }).click();
    await page.waitForSelector('#laws-filter-input', { timeout: 10_000 });
    await page.getByRole('button', { name: /Cites the Purcell rule/i }).click();
    await page.waitForTimeout(150);

    const bodyText = await page.locator('body').innerText();
    assert.ok(bodyText.includes('Cites the Purcell rule'), 'Purcell filter should remain active');

    await page.locator('#laws-filter-input').fill('Pennsylvania');
    await page.waitForTimeout(150);
    const filteredHeading = await page.locator('#courts-sub-heading').innerText();
    assert.match(filteredHeading, /Court cases \(\d+\)/);
  });
});

test('E2E 8: Wait Times, the 88-table data library, and Search acronym lookup work end to end', async () => {
  await withCleanPage(async (page) => {
    // Wait Times
    await page.goto(`${BASE_URL}/wait-times`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('h1', { timeout: 15_000 });
    assert.ok((await page.locator('body').innerText()).includes('3,144'), 'Wait times page must show 3,144 counties');

    // The data library lists every table and narrows by layer
    await page.goto(`${BASE_URL}/data`, { waitUntil: 'domcontentloaded' });
    const tables = page.locator('main li a[href^="/data/"]');
    await page.waitForSelector('main li a[href^="/data/"]', { timeout: 15_000 });
    assert.equal(await tables.count(), 88);
    await page.getByRole('button', { name: /Ready to use/i }).click();
    await page.waitForTimeout(150);
    assert.equal(await tables.count(), 8);

    // Search acronym lookup
    await page.goto(`${BASE_URL}/search?q=DRE`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('section[aria-label="Best match"]', { timeout: 15_000 });
    const searchText = await page.locator('body').innerText();
    assert.ok(/paper trails \(VVPAT\)/i.test(searchText), 'Search for DRE must surface jargon translation note');
    const bestMatchText = await page.locator('section[aria-label="Best match"]').innerText();
    assert.ok(/poll workers and machines/i.test(bestMatchText), 'Best match for DRE must be the machines question, not Drew County');
  });
});

test('E2E 9: Unknown addresses say so, #links reach their section, and a county can be found from Places', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/no-such-page`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('h1', { timeout: 15_000 });
    assert.match(await page.locator('h1').innerText(), /can't find that page/i);

    for (const id of ['mistakes', 'errata', 'measures', 'api', 'cite', 'about']) {
      await page.goto(`${BASE_URL}/how-we-know#${id}`, { waitUntil: 'domcontentloaded' });
      await page.waitForSelector(`#${id}`, { timeout: 15_000 });
    }

    await page.goto(`${BASE_URL}/places#states`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#states', { timeout: 15_000 });
    await page.locator('#county-search').fill('Fulton County');
    await page.getByRole('button', { name: /Find county/i }).click();
    await page.waitForSelector('a[href^="/places/ga/13121"]', { timeout: 15_000 });
  });
});

test('E2E 10: Old question addresses lead to topics, and districts, comparisons and results work', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/questions/removals`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#panel-stands-out', { timeout: 15_000 });
    assert.match(page.url(), /\/topics\/voter-rolls$/);
    await page.goto(`${BASE_URL}/questions/provisional`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#panel-stands-out', { timeout: 15_000 });
    assert.match(page.url(), /\/questions\/provisional$/);

    await page.goto(`${BASE_URL}/places/ca/districts/1`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#district-compare-heading', { timeout: 15_000 });
    assert.match(await page.locator('body').innerText(), /The true figure is between/);

    await page.goto(`${BASE_URL}/places/compare?p=TX`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('div[aria-label="Places side by side"]', { timeout: 15_000 });
    await page.locator('#pick-state').selectOption('CA');
    await page.waitForSelector('#pick-county option[value="06037"]', { state: 'attached', timeout: 10_000 });
    await page.locator('#pick-county').selectOption('06037');
    await page.waitForSelector('a:has-text("Los Angeles County, CA")', { timeout: 10_000 });

    // One bad code in a link does not stop the others, and capitals in old addresses still work
    await page.goto(`${BASE_URL}/places/compare?p=PA,ZZ`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('text=We could not find ZZ', { timeout: 15_000 });
    await page.waitForSelector('main a:has-text("Pennsylvania")', { timeout: 10_000 });
    await page.goto(`${BASE_URL}/questions/MAIL`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#panel-stands-out', { timeout: 15_000 });
    assert.match(page.url(), /\/topics\/mail-voting$/);

    // Results stay closed until asked for
    await page.goto(`${BASE_URL}/topics/votes`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#results-heading', { timeout: 15_000 });
    assert.equal(await page.locator('#results-body table').count(), 0);
    await page.getByRole('button', { name: /Show the results/i }).click();
    await page.waitForSelector('#results-body tbody tr', { timeout: 10_000 });
    assert.equal(await page.locator('#results-body tbody tr').count(), 51);
  });
});
