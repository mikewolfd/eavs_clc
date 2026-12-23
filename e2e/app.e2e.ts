import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import { BASE_URL, IS_STATIC, withCleanPage } from './browser.js';

test('E2E 1: Home page shows nine topics and the data layers, and the records topic has the reporting scorecard', async () => {
  await withCleanPage(async (page) => {
    await page.goto(`${BASE_URL}/`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#topics-heading', { timeout: 15_000 });

    const bodyText = await page.locator('body').innerText();
    assert.equal(await page.locator('main a[href^="/topics/"] h3').count(), 9, 'Home must show nine topic cards');
    const homeTableMatch = bodyText.match(/All (\d+) tables/);
    assert.ok(
      homeTableMatch && Number(homeTableMatch[1]) >= 91,
      `Home must count the data library (>= 91 tables), got: ${homeTableMatch?.[0] ?? 'missing'}`,
    );

    // The map shows one measure at a time. A state without a number is marked, not colored as low.
    const alaska = page.locator('main a.state-tile[href="/places/ak"]');
    await alaska.waitFor({ timeout: 10_000 });
    assert.equal(await page.locator('main a.state-tile').count(), 51, 'The map must link 50 states and D.C.');
    assert.equal(await alaska.getAttribute('aria-label'), 'Alaska: No usable number');
    const [hatched, plain] = await page
      .locator('main a.state-tile[href="/places/ak"], main a.state-tile[href="/places/vt"]')
      .evaluateAll((tiles) => tiles.map((t) => getComputedStyle(t).backgroundImage));
    assert.ok(hatched!.includes('gradient') && plain === 'none', 'Only a state without a number is hatched');
    const rejected = await page.locator('main a.state-tile[href="/places/tx"]').getAttribute('aria-label');
    await page.locator('#home-map-measure').selectOption('turnout_rate');
    await page.locator('main a.state-tile[href="/places/ak"]:not([aria-label*="No usable number"])').waitFor({ timeout: 10_000 });
    assert.notEqual(await page.locator('main a.state-tile[href="/places/tx"]').getAttribute('aria-label'), rejected);

    await page.getByRole('button', { name: 'Show as a list' }).click();
    assert.equal(await page.locator('div[aria-label^="State list for Voter turnout"] tbody tr').count(), 51);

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
    // state with no Election Day voters (Oregon) is "not reported", never 0.
    const txTileText = await page.locator('a', { hasText: /^TX/ }).first().innerText();
    assert.match(txTileText, /\d+/, `Expected TX tile to show a number, got "${txTileText}"`);
    const orTileText = await page.locator('a', { hasText: /^OR/ }).first().innerText();
    assert.doesNotMatch(orTileText, /\d/, `Expected OR tile to have no number, got "${orTileText}"`);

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
    await page.getByText('Mail ballots rejected (2024)').first().waitFor({ timeout: 15_000 });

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

    // The CSV has a header and one row per borough, from the server or made in the browser
    let csv: string;
    if (IS_STATIC) {
      const download = page.waitForEvent('download', { timeout: 15_000 });
      await page.getByRole('button', { name: /Download CSV/i }).click();
      csv = fs.readFileSync(await (await download).path(), 'utf-8');
    } else {
      const csvHref = await page.getByRole('link', { name: /Download CSV/i }).getAttribute('href');
      assert.ok(csvHref && csvHref.startsWith('/api/explore/export.csv'));
      const csvRes = await fetch(`${BASE_URL}${csvHref}`);
      assert.equal(csvRes.status, 200);
      assert.match(csvRes.headers.get('content-type') ?? '', /text\/csv/);
      csv = await csvRes.text();
    }
    assert.equal(csv.trim().split('\n').length, 31, 'CSV must have a header and 30 borough rows');

    // A state-only measure keeps the chosen level: an empty table leads to the level that has the numbers
    await page.locator('#ex-measure').selectOption('turnout_rate');
    const toStates = page.getByRole('button', { name: /^Switch to states/ });
    await toStates.waitFor({ timeout: 15_000 });
    assert.equal(await page.locator('table.dd-table tbody tr').count(), 1, 'Only the message may be in the table');
    assert.match(await page.locator('table.dd-table tbody').innerText(), /no county numbers for “Voter turnout” in AK in 2024/);
    await toStates.click();
    await page.locator('table.dd-table tbody a', { hasText: 'Alaska' }).waitFor({ timeout: 15_000 });

    // Texas counties run its elections, so its towns have no numbers
    await page.goto(`${BASE_URL}/explore?level=town&state=TX`, { waitUntil: 'domcontentloaded' });
    await page.getByRole('button', { name: /^Switch to counties/ }).click();
    await page.locator('table.dd-table tbody a', { hasText: 'County, TX' }).first().waitFor({ timeout: 15_000 });

    // A link that names no level opens on one with numbers
    await page.goto(`${BASE_URL}/explore?measure=turnout_rate`, { waitUntil: 'domcontentloaded' });
    await page.locator('table.dd-table tbody a', { hasText: 'Minnesota' }).waitFor({ timeout: 15_000 });

    // Back returns to the counties the page opened on, not to the level of the last empty answer
    await page.goto(`${BASE_URL}/explore`, { waitUntil: 'domcontentloaded' });
    const counties = page.locator('table.dd-table tbody a', { hasText: 'County, ' }).first();
    await counties.waitFor({ timeout: 15_000 });
    await page.locator('#ex-measure').selectOption('turnout_rate');
    await toStates.waitFor({ timeout: 15_000 });
    await page.goBack();
    await counties.waitFor({ timeout: 15_000 });
    assert.equal(await page.locator('#ex-measure').inputValue(), 'mail_rejection_rate');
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

test('E2E 8: Wait Times, the data library, and Search acronym lookup work end to end', async () => {
  await withCleanPage(async (page) => {
    // Wait Times
    await page.goto(`${BASE_URL}/wait-times`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('h1', { timeout: 15_000 });
    assert.ok((await page.locator('body').innerText()).includes('3,144'), 'Wait times page must show 3,144 counties');

    // The data library lists every table and narrows by layer
    await page.goto(`${BASE_URL}/data`, { waitUntil: 'domcontentloaded' });
    const tables = page.locator('main li a[href^="/data/"]');
    await page.waitForSelector('main li a[href^="/data/"]', { timeout: 15_000 });
    const headerMatch = (await page.locator('main header').innerText()).match(/All (\d+) tables/);
    assert.ok(headerMatch, 'Data library header must show total table count');
    const totalTables = Number(headerMatch[1]);
    assert.ok(totalTables >= 91, `Expected at least 91 catalog tables, got ${totalTables}`);
    assert.equal(await tables.count(), totalTables);

    const readyButton = page.getByRole('button', { name: /Ready to use/i });
    const readyMatch = (await readyButton.innerText()).match(/(\d+) tables/);
    assert.ok(readyMatch, 'Ready to use layer card must show table count');
    const readyTables = Number(readyMatch[1]);
    assert.ok(readyTables >= 9, `Expected at least 9 Ready to use tables, got ${readyTables}`);
    await readyButton.click();
    await page
      .locator('main p[role="status"]', { hasText: `${readyTables} of ${totalTables} tables` })
      .waitFor({ timeout: 5_000 });
    assert.equal(await tables.count(), readyTables);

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
    // The district lists its counties, and each county leads back to it
    await page.locator('main table tbody a').first().click();
    await page.waitForSelector('#county-districts-heading', { timeout: 15_000 });
    await page.locator('#districts a', { hasText: /^California District 1$/ }).click();
    await page.waitForSelector('#district-counties-heading', { timeout: 15_000 });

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

test('E2E 11: The header credits the makers, links the catalog, and copies a prompt for AI assistants', async () => {
  await withCleanPage(async (page) => {
    for (const width of [1280, 320]) {
      await page.setViewportSize({ width, height: 800 });
      await page.goto(`${BASE_URL}/topics/votes`, { waitUntil: 'domcontentloaded' });
      await page.waitForSelector('main h1', { timeout: 15_000 });
      for (const [name, url] of [
        ['Civic Tech DC', 'https://www.civictechdc.org/projects/data-and-democracy.html'],
        ['TealWolf Consulting', 'https://tealwolf.consulting/'],
        ['DDK data catalog', 'https://ddk.spicygov.ai/?catalog=eavs-clc'],
      ]) {
        assert.equal(await page.locator(`header a[href="${url}"]:visible`, { hasText: name }).count(), 1, `${name} at ${width}px`);
      }
      const logos = await page
        .locator('header a img:visible')
        .evaluateAll((imgs) => Promise.all(imgs.map((i) => (i as HTMLImageElement).decode().then(() => true, () => false))));
      assert.deepEqual(logos, [true, true], 'Both logos must load');

      // Stand in for the clipboard: it works on the wide screen and is blocked on the narrow one.
      await page.locator('html').evaluateAll((_, blocked) => {
        // The function goes in as an argument because tsx breaks named functions inside a page.
        Reflect.set(navigator.clipboard, 'writeText', async (text: string) => {
          if (blocked) throw new Error('blocked');
          document.documentElement.dataset.copied = text;
        });
      }, width === 320);
      const useWithAi = page.locator('header button:visible', { hasText: 'Use with AI' });
      await useWithAi.click();
      const expected = width === 320 ? /^Your browser blocked copying/ : /^Prompt copied/;
      await page.locator('header p:visible', { hasText: expected }).waitFor({ timeout: 5_000 });
      const [box] = await page.locator('header textarea:visible').evaluateAll((boxes) =>
        boxes.map((b) => {
          const t = b as HTMLTextAreaElement;
          return { text: t.value, copied: document.documentElement.dataset.copied, selected: t.selectionEnd - t.selectionStart };
        }),
      );
      assert.ok(box.text.includes('https://ddk.spicygov.ai/api/catalogs/eavs-clc?compact=1'));
      if (width === 320) assert.equal(box.selected, box.text.length, 'A blocked copy must leave the prompt selected');
      else assert.equal(box.copied, box.text, 'One click must copy the whole prompt');

      // The page clips anything too wide, so measure the header's own links and buttons.
      const cutOff = await page.locator('header :is(a, button, textarea):visible').evaluateAll((els) =>
        els
          .filter((e) => e.getBoundingClientRect().right > window.innerWidth || e.getBoundingClientRect().left < 0)
          .map((e) => e.textContent),
      );
      assert.deepEqual(cutOff, [], `Nothing in the header may be cut off at ${width}px`);

      // Moving on to the page closes the panel.
      await page.locator('main a:visible').first().evaluateAll((links) => (links[0] as HTMLElement).focus());
      await page.locator('header textarea').first().waitFor({ state: 'detached', timeout: 5_000 });
    }
  });
});

test('E2E 12: The phone menu and search open over the page and close again', async () => {
  await withCleanPage(async (page) => {
    for (const width of [320, 360, 412]) {
      await page.setViewportSize({ width, height: 800 });
      await page.goto(`${BASE_URL}/topics/votes`, { waitUntil: 'domcontentloaded' });
      const heading = page.locator('main h1');
      await heading.waitFor({ timeout: 15_000 });

      const name = await page.locator('header a:visible span', { hasText: 'Data and Democracy' }).boundingBox();
      assert.ok(name && name.height < 32, `The site's name must fit on one line at ${width}px`);

      for (const [button, drawer] of [
        ['Open menu', '#mobile-nav-drawer'],
        ['Search', '#header-search-bar'],
      ]) {
        const opener = page.locator('header').getByRole('button', { name: button, exact: true });
        // Text moves a little when the site's fonts arrive, so measure after that.
        await page.evaluate(() => document.fonts.ready.then(() => undefined));
        const before = await heading.boundingBox();
        await opener.click();
        await page.locator(drawer).waitFor({ timeout: 5_000 });
        assert.deepEqual(await heading.boundingBox(), before, `${button} must not push the page down`);
        await page.keyboard.press('Escape');
        await page.locator(drawer).waitFor({ state: 'detached', timeout: 5_000 });
        assert.ok(await opener.evaluate((b) => b === document.activeElement), 'Escape must return to the button');
      }

      await page.getByRole('button', { name: 'Open menu' }).click();
      assert.equal(await page.locator('#mobile-nav-drawer a[aria-current="page"]').textContent(), 'Topics');
      await page.locator('#mobile-nav-drawer a', { hasText: 'Places' }).click();
      await page.waitForURL('**/places');
      await page.locator('#mobile-nav-drawer').waitFor({ state: 'detached', timeout: 5_000 });
    }
  });
});

test('E2E 13: Statistical-county rollups, Milwaukee multi-county VCU caveats, Explore cities and towns, and town search work end to end', async () => {
  await withCleanPage(async (page) => {
    // Middlesex County MA: statistical county rollup note, UnknownsBox caveats, and Cities & towns table
    await page.goto(`${BASE_URL}/places/ma/25017`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('div[aria-label="Statistical county rollup note"]', { timeout: 15_000 });
    await page.waitForSelector('#county-vcus-heading', { timeout: 15_000 });
    const middlesexText = await page.locator('main').innerText();
    assert.match(middlesexText, /grouped from town reports/i);
    assert.match(middlesexText, /Cities and towns in Middlesex County/i);
    assert.match(middlesexText, /Cambridge/i);

    // Milwaukee County WI: surfaces multi-county City of Milwaukee and UnknownsBox share caveat
    await page.goto(`${BASE_URL}/places/wi/55079`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#county-vcus-heading', { timeout: 15_000 });
    const mkeText = await page.locator('main').innerText();
    assert.match(mkeText, /City of Milwaukee/i);
    assert.match(mkeText, /Multi-county city/i);

    // Explore -> Cities and towns filters by place name & state
    await page.goto(`${BASE_URL}/explore?level=town&measure=mail_rejection_rate&state=MA&q=Boston`, {
      waitUntil: 'domcontentloaded',
    });
    await page.waitForSelector('table.dd-table tbody tr', { timeout: 20_000 });
    const bostonRow = await page.locator('table.dd-table tbody').innerText();
    assert.match(bostonRow, /Boston/i);

    // A town's name leads to its own page, and that page back to its county
    await page.locator('table.dd-table tbody a', { hasText: /Boston/ }).first().click();
    await page.waitForSelector('#town-compare-heading', { timeout: 20_000 });
    assert.match(page.url(), /\/places\/ma\/towns\/2502507000\?year=\d{4}$/);
    await page.locator('nav[aria-label="Breadcrumb"] a[href^="/places/ma/25025"]').click();
    await page.waitForSelector('#county-vcus-heading', { timeout: 20_000 });
    assert.ok((await page.locator('a[href^="/places/ma/towns/2502507000"]').count()) > 0, 'the county page links to the town');

    // Search -> Boston finds its city election office
    await page.goto(`${BASE_URL}/search?q=Boston`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('section[aria-label="Best match"]', { timeout: 15_000 });
    assert.match(await page.locator('section[aria-label="Best match"]').innerText(), /City or town/i);
  });
});

test('E2E 14: A ZIP code leads to its county, and one that crosses county lines asks which county first', async () => {
  await withCleanPage(async (page) => {
    // One county: straight to its page, with what we know about the ZIP code itself.
    await page.goto(`${BASE_URL}/`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#home-search-input', { timeout: 15_000 });
    await page.locator('#home-search-input').fill('20001-1234');
    await page.locator('main form button[type="submit"]').first().click();
    await page.waitForSelector('#zip-heading', { timeout: 15_000 });
    assert.match(page.url(), /\/places\/dc\/11001\?zip=20001$/);
    assert.match(await page.locator('main').innerText(), /District of Columbia, at large/);

    // Several counties: the reader picks, and can change their mind.
    await page.goto(`${BASE_URL}/places`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#county-search', { timeout: 15_000 });
    await page.locator('#county-search').fill('75287');
    await page.getByRole('button', { name: /Find county/i }).click();
    await page.waitForSelector('a[href="/places/tx/48113?zip=75287"]', { timeout: 15_000 });
    assert.match(await page.locator('h1').innerText(), /Which county do you live in/);
    await page.locator('a[href="/places/tx/48113?zip=75287"]').click();
    await page.waitForSelector('#zip-heading', { timeout: 15_000 });
    assert.match(await page.locator('main').innerText(), /Texas District \d+/);
    await page.locator('#county-year').selectOption('2020');
    await page.waitForSelector('main h1', { timeout: 15_000 });
    assert.match(page.url(), /zip=75287/, 'changing the year keeps the ZIP code');
    await page.locator('a[href="/places/zip?code=75287"]').click();
    await page.waitForSelector('a[href="/places/tx/48085?zip=75287"]', { timeout: 15_000 });

    await page.goto(`${BASE_URL}/places/zip?code=00000`, { waitUntil: 'domcontentloaded' });
    await page.waitForSelector('#zip-input', { timeout: 15_000 });
    assert.match(await page.locator('h1').innerText(), /don't know the ZIP code 00000/);
  });
});
