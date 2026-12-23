// Towns the federal survey lists under another town's code, in every year that lists towns. The site puts each one
// back under its own code and county, and moves its counts between the two county totals. Nothing here applies once
// the source tables carry the right codes (eavs/assets/historical_geo_overrides.csv).

import type { CountyYearRecord } from './core-store.js';
import type { VcuJurisdictionRow } from './types.js';

interface TownCode {
  id: string;
  countyFips: string;
}

/** By state and name as the survey writes it. Codes from the Census Bureau's 2020 list of county subdivisions. */
const OWN_CODE = new Map<string, TownCode>([
  ['ME:OLD TOWN', { id: '2301955225', countyFips: '23019' }],
  ['ME:OLD ORCHARD BEACH', { id: '2303155085', countyFips: '23031' }],
]);

export interface MovedTown {
  town: VcuJurisdictionRow;
  /** The county whose published total counts this town by mistake. */
  fromCounty: string;
}

/** The town's own code and county, when the survey lists it under another town's. */
export function ownCode(stateAbbr: string, reportedName: string, reportedId: string): TownCode | null {
  const own = OWN_CODE.get(`${stateAbbr}:${reportedName.trim().toUpperCase()}`);
  return own && own.id !== reportedId ? own : null;
}

const add = (total: number | null, n: number | null | undefined, sign: 1 | -1): number | null =>
  total === null ? null : total + sign * (n ?? 0);

function moveCounts(c: CountyYearRecord, t: VcuJurisdictionRow, sign: 1 | -1): void {
  c.registTot = add(c.registTot, t.registeredVoters, sign);
  c.removTot = add(c.removTot, t.removTot, sign);
  c.removA12e = add(c.removA12e, t.removA12e, sign);
  c.turnoutTot = add(c.turnoutTot, t.turnoutTotal, sign);
  c.mailTrans = add(c.mailTrans, t.mailTrans, sign);
  c.mailRet = add(c.mailRet, t.mailRet, sign);
  c.mailRej = add(c.mailRej, t.mailRej, sign);
  c.provRej = add(c.provRej, t.provRej, sign);
}

const share = (n: number | null, of: number | null): number | null => (n !== null && of ? Math.min(1, n / of) : null);

/** Moves the towns between their counties' totals and works the rates out again. */
export function moveTownsToOwnCounty(moved: MovedTown[], counties: Map<string, CountyYearRecord>): void {
  const changed = new Set<CountyYearRecord>();
  for (const { town, fromCounty } of moved) {
    const from = counties.get(`${town.year}:${fromCounty}`);
    const to = counties.get(`${town.year}:${town.countyFips}`);
    if (!from || !to) continue;
    moveCounts(from, town, -1);
    moveCounts(to, town, 1);
    changed.add(from).add(to);
  }
  for (const c of changed) {
    const purgeBefore = c.purgeRate;
    // A rate the tables leave out stays out.
    if (c.purgeRate !== null) c.purgeRate = share(c.removTot, c.registTot);
    if (c.a12eRate !== null) c.a12eRate = share(c.removA12e, c.registTot);
    if (c.mailRejRate !== null) c.mailRejRate = share(c.mailRej, c.mailRet);
    if (c.mailReturnRate !== null) c.mailReturnRate = share(c.mailRet, c.mailTrans);
    if (c.provRejPer1k !== null) c.provRejPer1k = c.provRej !== null && c.turnoutTot ? (c.provRej / c.turnoutTot) * 1000 : null;
    if (c.purgeChurnRatio !== null && purgeBefore && c.purgeRate !== null) c.purgeChurnRatio *= c.purgeRate / purgeBefore;
    // The town rows don't carry these counts, so the county's can't be put right here.
    c.registActv = c.removMoved = c.removDeath = c.confNotcTot = null;
    c.mailRejLate = c.mailRejNoSig = c.mailRejMismatch = c.mailRejReasons = null;
    c.electionDayVoters = c.votersPerPollworker = c.pollingPlaces = c.siteLoadSpikePct = null;
    c.dropboxes = c.dropboxesPer100k = null;
    c.townsMovedNote =
      "The federal survey lists Old Town and Old Orchard Beach under each other's codes. We put each town back in its own county. Until the source tables do the same, we leave out this county's numbers on polling places, poll workers, drop boxes and why mail ballots were rejected.";
  }
}
