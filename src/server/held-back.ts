// Survey counts that sit on the wrong place's row in the federal file, or that can't be right next to the elections
// before and after. The site leaves them out, with every rate worked out from them, and says why.
// Each group has a line in eavs/assets/upstream_errata.csv with the evidence. Remove a group once the file is fixed.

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
  /** Counties by 5-digit code. In states where towns report, the ones the wrong towns move by 1% or more. */
  counties?: string[];
  /** Towns by id. */
  towns?: string[];
  /** Every town and county from this 10-digit code to the end of the state. */
  fromCode?: string;
  /** Set when the errors move the state's registered voters by about 1% or more. */
  stateTotalWrong?: true;
}

export const HELD_BACK: HeldBackRule[] = [
  // Every Maine row from Bridgewater on, and every New Hampshire row from Cambridge on, holds another town's voter list numbers.
  { erratumId: 'ME_2012_VOTER_LIST_ROW_SHIFT', stateAbbr: 'ME', year: 2012, cause: 'rows', counts: ['registered', 'removed'], fromCode: '2300307065' },
  { erratumId: 'NH_2012_VOTER_LIST_ROW_SHIFT', stateAbbr: 'NH', year: 2012, cause: 'rows', counts: ['registered', 'removed'], fromCode: '3300708420' },

  // One list sorted by name, the other by code: "Mc", "St.", "La Salle" and "El Paso" land in different places.
  { erratumId: 'FL_2008_REGIST_ROW_SWAP', stateAbbr: 'FL', year: 2008, cause: 'rows', counts: ['registered'], counties: ['12109', '12111', '12113', '12115', '12117'] },
  { erratumId: 'GA_2008_REGIST_ROW_SWAP', stateAbbr: 'GA', year: 2008, cause: 'rows', counts: ['registered'], counties: ['13189', '13191', '13193', '13195', '13197'] },
  { erratumId: 'GA_2014_ROW_SWAP', stateAbbr: 'GA', year: 2014, cause: 'rows', counts: ['registered', 'removed', 'ballots', 'mail', 'polling'], counties: ['13189', '13191', '13193', '13195', '13197'] },
  { erratumId: 'MN_2006_TURNOUT_ROW_SWAP', stateAbbr: 'MN', year: 2006, cause: 'rows', counts: ['ballots'], counties: ['27085', '27087', '27089', '27091'] },
  { erratumId: 'MO_2010_ST_LOUIS_REGIST_SWAP', stateAbbr: 'MO', year: 2010, cause: 'rows', counts: ['registered'], counties: ['29189', '29510'] },
  { erratumId: 'NC_2008_REGIST_ROW_SWAP', stateAbbr: 'NC', year: 2008, cause: 'rows', counts: ['registered'], counties: ['37111', '37113', '37115', '37117'] },
  { erratumId: 'NE_2008_MADISON_MCPHERSON_REGIST_SWAP', stateAbbr: 'NE', year: 2008, cause: 'rows', counts: ['registered'], counties: ['31117', '31119'] },
  { erratumId: 'NE_2012_MADISON_MCPHERSON_VOTER_LIST_SWAP', stateAbbr: 'NE', year: 2012, cause: 'rows', counts: ['registered', 'removed'], counties: ['31117', '31119'] },
  { erratumId: 'NH_2010_HAMPTON_REGIST_SWAP', stateAbbr: 'NH', year: 2010, cause: 'rows', counts: ['registered'], towns: ['3301533060', '3301533460'] },
  { erratumId: 'CT_2016_REGIST_ROW_SWAP', stateAbbr: 'CT', year: 2016, cause: 'rows', counts: ['registered'], towns: ['0900382590', '0900982870', '0900781680', '0900370550', '0900969640', '0900371390'], counties: ['09110', '09130', '09140', '09170'] },
  { erratumId: 'TX_2010_LA_SALLE_VOTER_LIST_ROW_SWAP', stateAbbr: 'TX', year: 2010, cause: 'rows', counts: ['registered', 'removed'], counties: ['48277', '48279', '48281', '48283'] },
  { erratumId: 'TX_2012_LA_SALLE_ROW_SWAP', stateAbbr: 'TX', year: 2012, cause: 'rows', counts: ['registered', 'ballots'], counties: ['48277', '48279', '48281', '48283'] },
  { erratumId: 'TX_2012_ELLIS_EL_PASO_REGIST_SWAP', stateAbbr: 'TX', year: 2012, cause: 'rows', counts: ['registered'], counties: ['48139', '48141'] },
  { erratumId: 'TX_2020_REMOVALS_ROW_SWAP', stateAbbr: 'TX', year: 2020, cause: 'rows', counts: ['removed'], counties: ['48139', '48141', '48277', '48279', '48281', '48283'] },
  { erratumId: 'SD_2018_MCCOOK_MCPHERSON_ROW_ERROR', stateAbbr: 'SD', year: 2018, cause: 'rows', counts: ['registered', 'removed', 'ballots'], counties: ['46087'], stateTotalWrong: true },
  { erratumId: 'SD_2018_MCCOOK_MCPHERSON_ROW_ERROR', stateAbbr: 'SD', year: 2018, cause: 'rows', counts: ['registered', 'removed'], counties: ['46089'] },
  { erratumId: 'IL_2020_ST_CLAIR_SECTION_A_SWAP', stateAbbr: 'IL', year: 2020, cause: 'rows', counts: ['registered', 'removed', 'mail', 'polling'], counties: ['17163'] },
  { erratumId: 'IL_2020_STARK_SECTION_A_SWAP', stateAbbr: 'IL', year: 2020, cause: 'rows', counts: ['registered', 'removed', 'mail', 'polling'], counties: ['17175'] },

  // Numbers that can't be right: far from the elections on both sides, or below the ballots cast.
  { erratumId: 'IA_2004_CRAWFORD_REGIST_TOO_HIGH', stateAbbr: 'IA', year: 2004, cause: 'size', counts: ['registered'], counties: ['19047'], stateTotalWrong: true },
  { erratumId: 'MS_2004_FORREST_REGIST_TOO_LOW', stateAbbr: 'MS', year: 2004, cause: 'size', counts: ['registered'], counties: ['28035'], stateTotalWrong: true },
  { erratumId: 'MS_2006_DESOTO_PEARL_RIVER_REGIST', stateAbbr: 'MS', year: 2006, cause: 'size', counts: ['registered'], counties: ['28033', '28109'], stateTotalWrong: true },
  { erratumId: 'MO_2006_MILLER_REGIST_TOO_LOW', stateAbbr: 'MO', year: 2006, cause: 'size', counts: ['registered'], counties: ['29131'] },
  { erratumId: 'NJ_2006_UNION_WARREN_REGIST_DOUBLED', stateAbbr: 'NJ', year: 2006, cause: 'size', counts: ['registered'], counties: ['34039', '34041'], stateTotalWrong: true },
  { erratumId: 'PA_2006_HUNTINGDON_REGIST_TOO_LOW', stateAbbr: 'PA', year: 2006, cause: 'size', counts: ['registered'], counties: ['42061'] },
  { erratumId: 'WV_2006_PRESTON_REGIST_TOO_LOW', stateAbbr: 'WV', year: 2006, cause: 'size', counts: ['registered'], counties: ['54077'], stateTotalWrong: true },
  { erratumId: 'VT_2008_WINHALL_REGIST_TOO_LOW', stateAbbr: 'VT', year: 2008, cause: 'size', counts: ['registered'], towns: ['5000385075'], counties: ['50003'] },
  { erratumId: 'IN_2010_SHELBY_REGIST_TOO_LOW', stateAbbr: 'IN', year: 2010, cause: 'size', counts: ['registered'], counties: ['18145'] },
  { erratumId: 'ME_2010_NEW_CANADA_REGIST_TOO_LOW', stateAbbr: 'ME', year: 2010, cause: 'size', counts: ['registered'], towns: ['2300348575'] },
  { erratumId: 'AR_2012_NEVADA_REGIST_TOO_HIGH', stateAbbr: 'AR', year: 2012, cause: 'size', counts: ['registered'], counties: ['05099'] },
  { erratumId: 'CA_2012_SAN_BERNARDINO_YOLO_REGIST', stateAbbr: 'CA', year: 2012, cause: 'size', counts: ['registered'], counties: ['06071', '06113'], stateTotalWrong: true },
  { erratumId: 'NY_2012_NEW_YORK_CITY_TOTAL', stateAbbr: 'NY', year: 2012, cause: 'size', counts: ['registered', 'removed'], counties: ['36061'] },
  { erratumId: 'IL_2014_REGIST_TOO_HIGH', stateAbbr: 'IL', year: 2014, cause: 'size', counts: ['registered'], counties: ['17055', '17071', '17161', '17189'], stateTotalWrong: true },
  { erratumId: 'WI_2014_TOWN_REGIST_ERRORS', stateAbbr: 'WI', year: 2014, cause: 'size', counts: ['registered'], towns: ['WI_02350', 'WI_33475', 'WI_37975', 'WI_57325', 'WI_73150', 'WI_73575', 'WI_82525', 'WI_82950'], counties: ['55025', '55075', '55081', '55095', '55113', '55123'], stateTotalWrong: true },
  { erratumId: 'LA_2016_TENSAS_REGIST_TOO_HIGH', stateAbbr: 'LA', year: 2016, cause: 'size', counts: ['registered'], counties: ['22107'], stateTotalWrong: true },
  { erratumId: 'IL_2016_DEKALB_REGIST_TOO_HIGH', stateAbbr: 'IL', year: 2016, cause: 'size', counts: ['registered'], counties: ['17037'] },
  { erratumId: 'WA_2016_CLARK_REGIST_TOO_HIGH', stateAbbr: 'WA', year: 2016, cause: 'size', counts: ['registered'], counties: ['53011'], stateTotalWrong: true },
  { erratumId: 'NY_2016_NEW_YORK_CITY_REGIST_DOUBLED', stateAbbr: 'NY', year: 2016, cause: 'size', counts: ['registered'], counties: ['36005', '36047', '36061', '36081', '36085'], stateTotalWrong: true },
  { erratumId: 'TX_2016_CORYELL_REGIST_EQUALS_BALLOTS', stateAbbr: 'TX', year: 2016, cause: 'size', counts: ['registered'], counties: ['48099'] },
  { erratumId: 'SD_2018_OGLALA_LAKOTA_REGIST_TOO_LOW', stateAbbr: 'SD', year: 2018, cause: 'size', counts: ['registered'], counties: ['46102'] },
  { erratumId: 'TX_2018_DUVAL_REGIST_TOO_LOW', stateAbbr: 'TX', year: 2018, cause: 'size', counts: ['registered'], counties: ['48131'] },
  { erratumId: 'IL_2020_KENDALL_SCHUYLER_REGIST_DROP', stateAbbr: 'IL', year: 2020, cause: 'size', counts: ['registered'], counties: ['17093', '17169'], stateTotalWrong: true },
  { erratumId: 'IL_2020_REGIST_TOO_HIGH', stateAbbr: 'IL', year: 2020, cause: 'size', counts: ['registered'], counties: ['17021', '17057', '17145', '17179'], stateTotalWrong: true },
  { erratumId: 'IL_2022_PERRY_SECTION_AC_ANOMALY', stateAbbr: 'IL', year: 2022, cause: 'size', counts: ['registered'], counties: ['17145'] },
  { erratumId: 'IL_2022_SCOTT_REGIST_TOO_HIGH', stateAbbr: 'IL', year: 2022, cause: 'size', counts: ['registered'], counties: ['17171'] },
  { erratumId: 'CT_2022_SALISBURY_DEEP_RIVER_TOO_HIGH', stateAbbr: 'CT', year: 2022, cause: 'size', counts: ['registered', 'ballots'], towns: ['0900566420', '0900719130'], counties: ['09130', '09160'] },
  { erratumId: 'CT_2024_WINDSOR_STRATFORD_REGIST_DROP', stateAbbr: 'CT', year: 2024, cause: 'size', counts: ['registered'], towns: ['0900387000', '0900174190'], counties: ['09110', '09120'] },
];

const COUNT_WORDS: Record<HeldCount, string> = {
  registered: 'registered voters',
  removed: 'people taken off the voter list',
  ballots: 'ballots cast',
  mail: 'mail ballots',
  polling: 'polling places',
};

function listOf(words: string[]): string {
  return words.length < 2 ? (words[0] ?? '') : `${words.slice(0, -1).join(', ')} and ${words[words.length - 1]!}`;
}

function leftOut(counts: HeldCount[]): string {
  const what = listOf(counts.map((c) => COUNT_WORDS[c]));
  return counts.length === 1
    ? `We left out its count of ${what}, and every rate that uses it.`
    : `We left out its counts of ${what}, and every rate that uses them.`;
}

const HELD_BY_YEAR = new Map<string, HeldBackRule[]>();
for (const rule of HELD_BACK) {
  const key = `${rule.year}:${rule.stateAbbr}`;
  HELD_BY_YEAR.set(key, [...(HELD_BY_YEAR.get(key) ?? []), rule]);
}

function rulesFor(year: number, stateAbbr: string): HeldBackRule[] {
  return HELD_BY_YEAR.get(`${year}:${stateAbbr}`) ?? [];
}

/** The numbers to leave out for one town, or null when there are none. */
export function heldBackForTown(year: number, stateAbbr: string, id: string, name: string): HeldBack | null {
  const rule = rulesFor(year, stateAbbr).find((r) => r.towns?.includes(id) || (r.fromCode && id >= r.fromCode));
  if (!rule) return null;
  return {
    erratumId: rule.erratumId,
    counts: rule.counts,
    note:
      rule.cause === 'rows'
        ? `The federal survey file for ${year} puts another town's numbers on ${name}'s row. ${leftOut(rule.counts)}`
        : `The federal survey file's numbers for ${name} in ${year} can't be right next to its other elections. ${leftOut(rule.counts)}`,
  };
}

/** The numbers to leave out for one county, or null when there are none. */
export function heldBackForCounty(year: number, stateAbbr: string, fips: string, name: string): HeldBack | null {
  const rule = rulesFor(year, stateAbbr).find(
    (r) => r.counties?.includes(fips) || (r.fromCode && fips >= r.fromCode.slice(0, 5)),
  );
  if (!rule) return null;
  const fromTowns = Boolean(rule.towns || rule.fromCode);
  const problem = fromTowns
    ? rule.cause === 'rows'
      ? `The federal survey file for ${year} has some towns' numbers on the wrong rows, so the totals for ${name} are wrong.`
      : `The federal survey file has numbers for ${year} that can't be right for at least one town in ${name}, so its totals are wrong.`
    : rule.cause === 'rows'
      ? `The federal survey file for ${year} puts another county's numbers on ${name}'s row.`
      : `The federal survey file's numbers for ${name} in ${year} can't be right next to its other elections.`;
  return { erratumId: rule.erratumId, counts: rule.counts, note: `${problem} ${leftOut(rule.counts)}` };
}

/** Why a state's registered voter total is left out, or null when it can stand. */
export function heldBackForState(year: number, stateAbbr: string, stateName: string): string | null {
  return rulesFor(year, stateAbbr).some((r) => r.stateTotalWrong)
    ? `Some local numbers in the federal survey file for ${year} are so far off that they change ${stateName}'s total of registered voters. We left the total out.`
    : null;
}

/** True when numbers only traded rows inside the state that year, so its own total and rates still hold. */
export function onlyTradedRows(year: number, stateAbbr: string): boolean {
  const rules = rulesFor(year, stateAbbr);
  return rules.length > 0 && rules.every((r) => r.cause === 'rows' && !r.stateTotalWrong);
}
