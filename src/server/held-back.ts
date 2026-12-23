// Survey counts that sit on the wrong place's row in the federal file, or that can't be right next to the elections
// before and after. The site leaves them out, with every rate worked out from them, and says why.
// The list is eavs/assets/corrections.csv. Each error has a line in
// eavs/assets/upstream_errata.csv with the evidence.

import { loadCorrections } from './sources.js';

/** "polling" covers polling places, poll workers, drop boxes and provisional ballots. */
export type HeldCount = 'registered' | 'removed' | 'ballots' | 'mail' | 'polling';

export interface HeldBack {
  /** The line in the known-error list that holds the evidence. */
  erratumId: string;
  counts: HeldCount[];
  /** Why the numbers are missing, in a sentence or two for the reader. */
  note: string;
}

interface HeldBackRule {
  erratumId: string;
  stateAbbr: string;
  year: number;
  /** "rows": numbers sit on another place's row, so they still add up for the state. "size": the number itself is wrong. */
  cause: 'rows' | 'size';
  counts: HeldCount[];
  /** Towns, and counties that report as one place, by id. */
  places: string[];
  /** Counties by 5-digit code whose total is wrong because of the towns above. */
  countyTotals: string[];
  /** Set when the errors move the state's totals of these counts by about 1% or more. */
  stateTotalWrong: boolean;
}

/** The survey columns that each count comes from, as the corrections table names them. */
const COUNT_COLUMNS: Array<[HeldCount, string]> = [
  ['registered', 'regist_*'],
  ['removed', 'remov_*'],
  ['ballots', 'turnout_*'],
  ['mail', 'mail_*'],
  ['polling', 'pollplace_*'],
];

/** The table has one line per place. Lines for one error that hold back the same counts belong together. */
function readRules(): HeldBackRule[] {
  const rules = new Map<string, HeldBackRule>();
  for (const line of loadCorrections()) {
    if (line.action !== 'blank') continue;
    const key = `${line.erratum_id}:${line.columns}`;
    let rule = rules.get(key);
    if (!rule) {
      const columns = line.columns!.split(';');
      rule = {
        erratumId: line.erratum_id!,
        stateAbbr: line.State_Abbr!,
        year: Number(line.Year),
        cause: line.cause as HeldBackRule['cause'],
        counts: COUNT_COLUMNS.filter(([, column]) => columns.includes(column)).map(([count]) => count),
        places: [],
        countyTotals: [],
        stateTotalWrong: false,
      };
      rules.set(key, rule);
    }
    if (line.level === 'row') rule.places.push(line.canonical_geo_id!);
    else if (line.level === 'county_total') rule.countyTotals.push(line.canonical_geo_id!);
    else rule.stateTotalWrong = true;
  }
  return [...rules.values()];
}

export const HELD_BACK: HeldBackRule[] = readRules();

const COUNT_WORDS: Record<HeldCount, string> = {
  registered: 'registered voters',
  removed: 'people taken off the voter list',
  ballots: 'ballots cast',
  mail: 'mail ballots',
  polling: 'polling places',
};

export function listOf(words: string[]): string {
  return words.length < 2 ? (words[0] ?? '') : `${words.slice(0, -1).join(', ')} and ${words[words.length - 1]!}`;
}

function leftOut(counts: HeldCount[]): string {
  const what = listOf(counts.map((c) => COUNT_WORDS[c]));
  return counts.length === 1
    ? `We left out its count of ${what}, and every rate that uses it.`
    : `We left out its counts of ${what}, and every rate that uses them.`;
}

const HELD_BY_YEAR = new Map<string, HeldBackRule[]>();
const HELD_BY_PLACE = new Map<string, HeldBackRule[]>();
const HELD_BY_COUNTY_TOTAL = new Map<string, HeldBackRule[]>();
const add = (map: Map<string, HeldBackRule[]>, key: string, rule: HeldBackRule) => map.set(key, [...(map.get(key) ?? []), rule]);
for (const rule of HELD_BACK) {
  const key = `${rule.year}:${rule.stateAbbr}`;
  add(HELD_BY_YEAR, key, rule);
  for (const id of new Set(rule.places)) add(HELD_BY_PLACE, `${key}:${id}`, rule);
  for (const fips of rule.countyTotals) add(HELD_BY_COUNTY_TOTAL, `${key}:${fips}`, rule);
}

function rulesFor(year: number, stateAbbr: string): HeldBackRule[] {
  return HELD_BY_YEAR.get(`${year}:${stateAbbr}`) ?? [];
}

/** One place can have several errors in a year, such as wrong registered voters and wrong ballots. */
function combine(errors: Array<{ rule: HeldBackRule; problem: string }>): HeldBack | null {
  if (!errors.length) return null;
  return {
    erratumId: errors[0]!.rule.erratumId,
    counts: [...new Set(errors.flatMap((e) => e.rule.counts))],
    note: errors.map((e) => `${e.problem} ${leftOut(e.rule.counts)}`).join(' '),
  };
}

function rowProblem(rule: HeldBackRule, kind: 'town' | 'county', name: string): string {
  return rule.cause === 'rows'
    ? `The federal survey file for ${rule.year} puts another ${kind}'s numbers on ${name}'s row.`
    : `The federal survey file's numbers for ${name} in ${rule.year} can't be right next to its other elections.`;
}

/** The numbers to leave out for one town, or null when there are none. */
export function heldBackForTown(year: number, stateAbbr: string, id: string, name: string): HeldBack | null {
  const rules = HELD_BY_PLACE.get(`${year}:${stateAbbr}:${id}`) ?? [];
  return combine(rules.map((rule) => ({ rule, problem: rowProblem(rule, 'town', name) })));
}

/** The numbers to leave out for one county, or null when there are none. */
export function heldBackForCounty(year: number, stateAbbr: string, fips: string, name: string): HeldBack | null {
  const key = `${year}:${stateAbbr}:${fips}`;
  const fromTowns = (HELD_BY_COUNTY_TOTAL.get(key) ?? []).map((rule) => ({
    rule,
    problem:
      rule.cause === 'rows'
        ? `The federal survey file for ${year} has some towns' numbers on the wrong rows, so the totals for ${name} are wrong.`
        : `The federal survey file has numbers for ${year} that can't be right for at least one town in ${name}, so its totals are wrong.`,
  }));
  const own = (HELD_BY_PLACE.get(key) ?? []).map((rule) => ({ rule, problem: rowProblem(rule, 'county', name) }));
  return combine([...fromTowns, ...own]);
}

/** The state totals that local errors throw off, with the reason, or null when they all stand. */
export function heldBackForState(year: number, stateAbbr: string, stateName: string): Omit<HeldBack, 'erratumId'> | null {
  const wrong = new Set(rulesFor(year, stateAbbr).filter((r) => r.stateTotalWrong).flatMap((r) => r.counts));
  const counts = (['registered', 'ballots'] as const).filter((count) => wrong.has(count));
  if (!counts.length) return null;
  const totals = `total${counts.length > 1 ? 's' : ''} of ${listOf(counts.map((c) => COUNT_WORDS[c]))}`;
  return {
    counts,
    note: `Some local numbers in the federal survey file for ${year} are missing or so far off that they change ${stateName}'s ${totals}. We left the total${counts.length > 1 ? 's' : ''} out.`,
  };
}

/** True when registration numbers only traded rows inside the state that year, so its own total and rates still hold. */
export function onlyTradedRows(year: number, stateAbbr: string): boolean {
  const rules = rulesFor(year, stateAbbr).filter((r) => r.counts.includes('registered') || r.counts.includes('removed'));
  return rules.length > 0 && rules.every((r) => r.cause === 'rows' && !r.stateTotalWrong);
}
