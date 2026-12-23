/**
 * Checks the built files in dist/site: that each address finds the right saved answer, and that every
 * page and answer the site links to is there.
 * Run `npm run build:static` first.
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { townPath } from '../places.js';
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
  assert.equal(file('/api/explore?measure=mail_rejection_rate&level=town')!.file, '/api/explore~level=town~measure=mail_rejection_rate.json');
  assert.equal(file('/api/places/state/MA/vcus')!.file, '/api/places/state/ma/vcus.json');
  assert.equal(file('/api/vcu?state=MA'), null);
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
  for (const t of read('/api/search-index.json').vcus) {
    [`${townPath(t.stateAbbr, t.geoId)}.html`, file(`/api/places/town/${t.geoId}`)!.file].forEach(has);
  }
  let counties = 0;
  for (const s of states) {
    const abbr = s.stateAbbr.toLowerCase();
    [`/places/${abbr}/index.html`, `/api/places/state/${abbr}.json`, `/api/places/state/${abbr}/vcus.json`].forEach(has);
    for (const c of read(`/api/places/state/${abbr}.json`).countyGrid) {
      counties++;
      [`/places/${abbr}/${c.fips}.html`, `/api/places/county/${c.fips}.json`].forEach(has);
    }
  }
  assert.equal(counties, home.jurisdictionCount);
  has('/api/explore~level=town.json');
  has('/api/explore~level=town~measure=mail_rejection_rate.json');
  const idx = read('/api/search-index.json');
  assert.ok(Array.isArray(idx.vcus) && idx.vcus.length > 3000, 'search index must include > 3,000 VCUs');
  assert.ok(idx.vcus.some((v: any) => v.stateAbbr === 'MA' && /Boston/i.test(v.name)), 'search index must include Boston');

  const middlesex = read('/api/places/county/25017.json');
  assert.equal(middlesex.isStatisticalCountyRollup, true);
  assert.ok(middlesex.peerCount < 50, `expected Middlesex peerCount < 50, got ${middlesex.peerCount}`);

  const milwaukee = read('/api/places/county/55079.json');
  assert.ok(milwaukee.constituentVcus?.some((v: any) => v.canonicalGeoId === 'WI_53000'));

  const vt = read('/api/places/state/vt.json');
  const vtMail = vt.measures.find((m: any) => m.key === 'mail_rejection_rate');
  assert.ok(vtMail && vtMail.value !== null, 'VT state JSON must carry intact mail_rejection_rate');
  has('/404.html');
  has('/.nojekyll');
});
