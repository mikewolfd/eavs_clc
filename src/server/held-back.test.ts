import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import { computeStateMetric } from './core-store.js';
import { getAllStatesSummary, getCoreStore, getCountyDetail, getDistrictDetail, getExploreData, getStateDetail, getTownDetail } from './data-service.js';
import { HELD_BACK } from './held-back.js';
import { loadErrata } from './sources.js';

test('The site reads the same lists of errors and corrections as the table build', () => {
  for (const file of ['upstream_errata.csv', 'corrections.csv']) {
    assert.equal(
      fs.readFileSync(`src/data/${file}`, 'utf-8'),
      fs.readFileSync(`eavs/assets/${file}`, 'utf-8'),
      `copy eavs/assets/${file} to src/data/${file}`,
    );
  }
});

test('Every group of held-back numbers has a line in the known-error list, and points at real places', async () => {
  const errata = new Map(loadErrata().map((e) => [e.erratum_id, e]));
  const store = await getCoreStore();
  for (const rule of HELD_BACK) {
    const line = errata.get(rule.erratumId);
    assert.ok(line, `${rule.erratumId} is not in the known-error list`);
    assert.equal(line.state_abbr, rule.stateAbbr);
    assert.ok(line.years!.split(';').includes(String(rule.year)), rule.erratumId);
    const isCounty = (id: string) => /^\d{5}$/.test(id);
    for (const fips of [...rule.countyTotals, ...rule.places.filter(isCounty)]) {
      assert.ok(store.countyYearMap.get(`${rule.year}:${fips}`)?.heldBack, `${rule.erratumId}: no county ${fips}`);
    }
    for (const id of rule.places) {
      if (isCounty(id)) continue;
      const town = store.vcuByStateYear.get(`${rule.year}:${rule.stateAbbr}`)?.find((v) => v.canonicalGeoId === id);
      // A row that the survey gives no code has no page on the site.
      if (!town && id.includes('_NAME_')) continue;
      assert.ok(town?.heldBack, `${rule.erratumId}: no town ${id}`);
    }
  }
});

test('Caribou, Maine shows no 2012 registered voters, says why, and keeps its other years', async () => {
  const town = await getTownDetail('2300310565', 2012);
  assert.equal(town?.registeredVoters, null);
  assert.ok(town?.turnoutTotal);
  assert.match(town!.heldBack!.note, /another town's numbers on Caribou's row/);
  assert.equal(town!.measures.find((m) => m.key === 'purge_rate')?.value, null);
  assert.ok(town!.measures.find((m) => m.key === 'mail_rejection_rate')?.value !== null, 'mail ballots were on the right row');
  assert.ok(town!.history.find((h) => h.year === 2014)?.registeredVoters);
});

test('Towns above the row shift keep their 2012 numbers', async () => {
  const auburn = await getTownDetail('2300102060', 2012);
  assert.ok(auburn?.registeredVoters);
  assert.equal(auburn!.heldBack, null);
  assert.ok((await getCountyDetail('23001', 2012))?.registeredVoters);
  assert.equal((await getCountyDetail('23003', 2012))?.registeredVoters, null);
});

test('A state keeps its totals when numbers only traded rows, and loses them when they are wrong', async () => {
  const store = await getCoreStore();
  assert.ok((await getStateDetail('ME', 2012))?.kpis.registeredVoters);
  for (const abbr of ['ME', 'NH']) assert.ok(computeStateMetric(store, abbr, 2012, 'purge_rate').value !== null, abbr);
  const ny = await getStateDetail('NY', 2016);
  assert.equal(ny?.kpis.registeredVoters, null);
  assert.match(ny!.heldBack!.note, /New York's total of registered voters/);
  const summary = await getAllStatesSummary(2016);
  assert.equal(summary.states.find((s) => s.stateAbbr === 'NY')?.registeredVoters, null);
});

test('St. Louis City and County are compared with places their real size in 2010, and list the error', async () => {
  const city = await getCountyDetail('29510', 2010);
  assert.equal(city?.registeredVoters, null);
  assert.ok(city!.similarCounties.length > 0);
  assert.ok(city!.errata.some((e) => /St\. Louis County/.test(e.issue)));
});

test('Explore never shows a held-back count', async () => {
  const rows = (await getExploreData({ level: 'town', state: 'ME', year: 2012, measure: 'purge_rate', pageSize: 1000 })).rows;
  assert.equal(rows.find((r) => r.id === '2300310565')?.registeredVoters ?? null, null);
  assert.ok(rows.some((r) => r.registeredVoters !== null));
});

test('No county count is left that is far from the elections on both sides', async () => {
  const store = await getCoreStore();
  const near = (list: Array<{ year: number; registTot: number | null }>, year: number, step: number) =>
    list.find((r) => r.year === year + step && r.registTot)?.registTot ?? list.find((r) => r.year === year + 2 * step && r.registTot)?.registTot;
  const off: string[] = [];
  for (const list of store.countyHistoryByFips.values()) {
    for (const r of list) {
      const [before, after] = [near(list, r.year, -2), near(list, r.year, 2)];
      if (!r.registTot || !before || !after || Math.max(before, after) / Math.min(before, after) > 1.35) continue;
      const ratio = Math.min(...[before, after].map((v) => Math.max(v / r.registTot!, r.registTot! / v)));
      if (ratio > 1.6) off.push(`${r.countyName}, ${r.stateAbbr} ${r.year}: ${before}, ${r.registTot}, ${after}`);
    }
  }
  assert.deepEqual(off, [], 'check these and add them to corrections.csv and the known-error list');
});

test('Ballot counts that cannot be right are left out, and the numbers next to them stay', async () => {
  const faulkner = await getCountyDetail('05045', 2008);
  assert.equal(faulkner?.turnoutTotal, null);
  assert.ok(faulkner!.registeredVoters);
  assert.equal((await getTownDetail('4400377720', 2020))?.turnoutTotal, null);
  assert.equal((await getCountyDetail('01003', 2014))?.turnoutTotal, null);
  const alabama = await getStateDetail('AL', 2014);
  assert.equal(alabama?.kpis.turnoutTotal, null);
  assert.ok(alabama!.kpis.registeredVoters);
  assert.match(alabama!.heldBack!.note, /Alabama's total of ballots cast/);
  assert.ok((await getStateDetail('RI', 2020))?.kpis.turnoutTotal, 'towns that traded rows still add up');
});

test('A place with two errors in one year leaves out both numbers', async () => {
  const region = await getCountyDetail('09110', 2024);
  assert.equal(region?.registeredVoters, null);
  assert.equal(region!.turnoutTotal, null);
  assert.match(region!.heldBack!.note, /registered voters.*ballots cast/);
});

test('No county ballot count is left that is far from the same kind of election on both sides', async () => {
  const store = await getCoreStore();
  const off: string[] = [];
  for (const list of store.countyHistoryByFips.values()) {
    const ballots = new Map(list.map((r) => [r.year, r.turnoutTot]));
    for (const r of list) {
      const [before, after] = [ballots.get(r.year - 4), ballots.get(r.year + 4)];
      if (!r.turnoutTot || !before || !after || Math.max(before, after, r.turnoutTot) < 1000) continue;
      const ratio = Math.min(...[before, after].map((v) => Math.max(v / r.turnoutTot!, r.turnoutTot! / v)));
      if (ratio > 3) off.push(`${r.countyName}, ${r.stateAbbr} ${r.year}: ${before}, ${r.turnoutTot}, ${after}`);
    }
  }
  assert.deepEqual(off, [], 'check these and add them to corrections.csv and the known-error list');
});

test('Old Town and Old Orchard Beach are in their own counties, and both county totals follow', async () => {
  for (const [id, name, fips, registered, ballots, mailBack, removedShare] of [
    ['2301955225', 'Old Town', '23019', 131_212, 88_276, 21_234, 17_697 / 131_212],
    ['2303155085', 'Old Orchard Beach', '23031', 192_731, 134_563, 42_767, 17_821 / 192_731],
  ] as const) {
    const town = await getTownDetail(id, 2024);
    assert.equal(town?.name, name);
    assert.equal(town!.county?.fips, fips);
    const county = await getCountyDetail(fips, 2024);
    assert.equal(county?.registeredVoters, registered);
    assert.equal(county!.turnoutTotal, ballots);
    assert.equal(county!.measures.find((m) => m.key === 'mail_rejection_rate')?.denominator, mailBack);
    assert.ok(Math.abs(county!.measures.find((m) => m.key === 'purge_rate')!.value! - removedShare) < 1e-9);
    const towns = county!.constituentVcus!;
    assert.ok(towns.some((v) => v.canonicalGeoId === id));
    assert.equal(towns.reduce((sum, v) => sum + (v.registeredVoters ?? 0), 0), registered);
  }
});

test('District pages leave out rates built on a county count that the site leaves out', async () => {
  const ny3 = await getDistrictDetail('NY', '3', 2016);
  const turnout = ny3!.measures.find((m) => m.key === 'turnout_of_registered')!;
  assert.equal(turnout.value, null);
  assert.equal(turnout.statusLabel, 'Left out');
  assert.match(turnout.plainSentence, /Nassau County.*in 2016/);
  const later = await getDistrictDetail('NY', '3', 2022);
  assert.notEqual(later!.measures.find((m) => m.key === 'turnout_of_registered')!.statusLabel, 'Left out');
});

test('A district whose counties left ballots blank does not show 0% turnout', async () => {
  const wi2 = await getDistrictDetail('WI', '2', 2006);
  const turnout = wi2!.measures.find((m) => m.key === 'turnout_of_registered')!;
  assert.equal(turnout.value, null);
  assert.equal(turnout.statusLabel, 'Not reported');
});
