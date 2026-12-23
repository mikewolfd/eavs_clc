/**
 * Checks the built files in dist/site: that each address finds the right saved answer, and that every
 * page and answer the site links to is there.
 * Run `npm run build:static` first.
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { fits, savedAnswer } from './files.js';

const SITE = path.resolve('dist/site');
const read = (file: string) => JSON.parse(fs.readFileSync(path.join(SITE, file), 'utf-8'));
const file = (address: string) => {
  const url = new URL(address, 'http://localhost');
  return savedAnswer(url.pathname, url.searchParams);
};

test('Addresses that mean the same thing share one saved answer', () => {
  const plain = file('/api/explore?measure=purge_rate')!.file;
  assert.equal(file('/api/explore?measure=purge_rate&level=county&sortBy=value&sortDir=desc&page=1&pageSize=50')!.file, plain);
  assert.equal(file('/api/places/county/1001')!.file, file('/api/places/county/01001')!.file);
  assert.equal(file('/api/places/state/TX')!.file, file('/api/places/state/tx')!.file);
  assert.equal(file('/api/background/president?state=tx&year=2020')!.file, file('/api/background/president?year=2020&state=TX')!.file);
});

test('An answer for another year or measure is never shown in place of the one asked for', () => {
  const asked = file('/api/places/county/48157?year=2016')!;
  assert.equal(fits(read(asked.file), asked.mustMatch), false);
  const latest = file(`/api/places/county/48157?year=${read(asked.file).year}`)!;
  assert.equal(fits(read(latest.file), latest.mustMatch), true);
  assert.equal(file('/api/explore?measure=purge_rate&state=TX'), null);
  assert.equal(file('/api/explore?measure=purge_rate&page=2'), null);
});

test('Every place, topic, finding and table has a page and an answer', () => {
  const home = read('/api/ddk/summary.json');
  const has = (f: string) => assert.ok(fs.existsSync(path.join(SITE, f)), `${f} is missing`);
  for (const f of home.findings) [`/findings/${f.id}.html`, `/api/findings/${f.id}.json`].forEach(has);
  for (const t of home.topics) [`/topics/${t.slug}.html`, `/api/topics/${t.slug}.json`].forEach(has);
  for (const t of read('/api/data.json').tables) [`/data/${t.alias}.html`, `/api/data/${t.alias}.json`].forEach(has);
  const states = read('/api/places/states.json').states;
  assert.equal(states.length, 51);
  // Search reaches the territories too, which the map leaves out.
  for (const c of read('/api/search-index.json').counties) {
    [`/places/${c.stateAbbr.toLowerCase()}/${c.fips}.html`, `/places/${c.stateAbbr.toLowerCase()}/index.html`, `/api/places/county/${c.fips}.json`].forEach(has);
  }
  let counties = 0;
  for (const s of states) {
    const abbr = s.stateAbbr.toLowerCase();
    [`/places/${abbr}/index.html`, `/api/places/state/${abbr}.json`].forEach(has);
    for (const c of read(`/api/places/state/${abbr}.json`).countyGrid) {
      counties++;
      [`/places/${abbr}/${c.fips}.html`, `/api/places/county/${c.fips}.json`].forEach(has);
    }
  }
  assert.equal(counties, home.jurisdictionCount);
  has('/404.html');
  has('/.nojekyll');
});
