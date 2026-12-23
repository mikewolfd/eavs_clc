// Mistakes that people testing the site found. Each test keeps one of them from coming back.

import test from 'node:test';
import assert from 'node:assert/strict';
import { withoutSideLabels } from './case-summaries.js';
import {
  getCountyDetail,
  getExploreData,
  getFindingsList,
  getFindingById,
  getStateDetail,
  getTopicDetail,
  getTownDetail,
} from './data-service.js';
import { rulesNoLongerInForce } from './law-status.js';
import { mailReasonsByCounty } from './mail-reasons.js';
import { TOPICS } from './topics.js';
import type { ExploreLevel, ExploreResponse } from './types.js';

const TODAY = '2026-01-01';
const rule = (id: string, over: Record<string, unknown>) => ({
  event_id: id,
  State_Abbr: 'NC',
  policy: 'voter_id',
  value: 'strict',
  effective_date: '2020-01-01',
  end_date: null,
  ends_kind: null,
  is_temporary: false,
  ...over,
});

test('a rule that a court ended says when and how', () => {
  const ended = rulesNoLongerInForce(
    [
      rule('reversed', { end_date: '2023-04-28', ends_kind: 'reversed' }),
      rule('running', { State_Abbr: 'GA' }),
      rule('ends-later', { State_Abbr: 'TX', end_date: '2030-01-01', ends_kind: 'expired' }),
      rule('not-started', { State_Abbr: 'OH', effective_date: '2027-01-01' }),
    ],
    TODAY,
  );
  assert.deepEqual([...ended], [['reversed', 'Reversed by a court on April 28, 2023']]);
});

test('a later rule replaces an earlier one, and a temporary order only pauses it', () => {
  const ended = rulesNoLongerInForce(
    [
      rule('old', {}),
      rule('restated', { State_Abbr: 'GA' }),
      rule('same-rule-later', { State_Abbr: 'GA', effective_date: '2024-01-01' }),
      rule('new', { effective_date: '2024-07-05', value: 'none' }),
      rule('paused', { policy: 'drop_boxes' }),
      rule('order', { policy: 'drop_boxes', effective_date: '2025-01-01', value: 'none', is_temporary: true }),
    ],
    TODAY,
  );
  assert.equal(ended.get('old'), 'Replaced by a later rule or ruling on July 5, 2024');
  assert.equal(ended.get('paused'), 'On hold since January 1, 2025 under a temporary order');
  assert.equal(ended.size, 2);
});

test('state and county pages mark overturned rulings', async () => {
  const nc = (await getStateDetail('NC'))!.changeLog;
  assert.ok(nc.some((e) => e.byCourt && e.ended === 'Reversed by a court on April 28, 2023'));
  const ga = (await getCountyDetail('13121'))!.changeLog;
  assert.ok(ga.some((e) => e.byCourt && e.ended === 'Put on hold by a court on October 2, 2020'));
  const wi = (await getStateDetail('WI'))!.changeLog;
  assert.ok(wi.some((e) => e.byCourt && e.date.startsWith('2022') && e.ended?.startsWith('Replaced by a later rule or ruling on')));
  const laws = (await getTopicDetail('laws'))!.lawsAndCourts.lawEvents;
  assert.ok(laws.some((e) => e.ended) && laws.some((e) => !e.ended));
});

test('reasons a county wrote in count toward its most common reason', () => {
  const offices = [
    { county_fips: '48157', mail_rej_tot: 500, mail_rej_late: 322, mail_rej_oth1: 353, mail_rej_oth1_str: 'MISSING OR INCORRECT VOTER ID' },
    { county_fips: '48157', mail_rej_tot: 10, mail_rej_late: 8, mail_rej_oth1: 2, mail_rej_oth1_str: 'Other' },
  ];
  const { total, reasons } = mailReasonsByCounty(offices).get('48157')!;
  assert.equal(total, 510);
  assert.deepEqual(reasons.map((r) => [r.key, r.count, r.specific]), [
    ['own:missing or incorrect voter ID', 353, true],
    ['late', 330, true],
    ['other', 2, false],
  ]);
});

test('Fort Bend County names voter ID, not lateness, as its most common reason', async () => {
  const finding = await getFindingById('mail-48157-2024');
  assert.ok(finding);
  const text = JSON.stringify(finding);
  assert.match(text, /most common reason the county gave: [^.]*voter ID/);
  assert.match(text, /fill in every ID number/);
});

test('one tracker’s side labels are removed and the grammar still works', () => {
  assert.equal(withoutSideLabels('An anti-voting lawsuit filed by a pro-voting organization.'), 'A lawsuit filed by an organization.');
  assert.equal(withoutSideLabels('Pro-voting groups intervened.').toLowerCase(), 'groups intervened.');
  assert.equal(withoutSideLabels('A pro-voting rights group sued.'), 'A voting rights group sued.');
});

test('no topic page repeats those labels, and every summary says who wrote it', async () => {
  for (const { slug } of TOPICS) {
    const topic = await getTopicDetail(slug);
    if (!topic) continue;
    assert.doesNotMatch(JSON.stringify(topic), /\b(pro|anti)-vot/i, slug);
    for (const c of topic.lawsAndCourts.courtCases) assert.equal(Boolean(c.summary), Boolean(c.summaryBy), c.caseName);
  }
});

test('survey question numbers are the 2024 ones', async () => {
  const mail = JSON.stringify(await getTopicDetail('mail-voting'));
  assert.match(mail, /C9a ÷ C1b/);
  // In 2024, C4a counts ballots left in drop boxes. It was the 2020 number for rejected ballots.
  assert.doesNotMatch(mail, /C4a|C4b/);
  const findings = await getFindingsList();
  for (const f of findings.slice(0, 20)) assert.doesNotMatch(JSON.stringify(await getFindingById(f.id)), /EAVS[^"]*C4[ab]/);
});

test('a place gets the same label in Explore as on its own page', async () => {
  let compared = 0;
  const check = async (level: ExploreLevel, state: string | undefined, id: string, year: number, measures: Array<{ key: string; value: number | null; statusLabel: string }>) => {
    for (const m of measures) {
      if (m.value === null) continue;
      // The table is split into pages of 200, and Texas has 254 counties.
      const pages: ExploreResponse[] = await Promise.all(
        [1, 2].map((page) => getExploreData({ level, state, measure: m.key, year, page, pageSize: 200 })),
      );
      const row = pages.flatMap((p) => p.rows).find((r) => r.id === id);
      if (!row || row.year !== year) continue;
      assert.equal(row.statusLabel, m.statusLabel, `${level} ${id} ${m.key}`);
      compared += 1;
    }
  };
  for (const fips of ['05051', '42133', '48157', '13121', '06037', '37183']) {
    const county = (await getCountyDetail(fips))!;
    await check('county', county.stateAbbr, fips, county.year, county.measures);
  }
  for (const abbr of ['PA', 'AR', 'TX']) {
    const state = (await getStateDetail(abbr))!;
    await check('state', undefined, abbr, state.year, state.measures);
  }
  for (const abbr of ['WI', 'MA', 'NH', 'MI']) {
    const row = (await getExploreData({ level: 'town', state: abbr, pageSize: 1 })).rows[0];
    if (!row) continue;
    const town = (await getTownDetail(row.id))!;
    await check('town', abbr, row.id, town.year, town.measures);
  }
  assert.ok(compared > 40, `only ${compared} labels compared`);
});
