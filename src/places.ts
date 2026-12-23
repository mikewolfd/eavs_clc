// Addresses of place pages, and the names of the states. Shared by the server and the pages.

export const statePath = (stateAbbr: string) => `/places/${stateAbbr.toLowerCase()}`;
export const countyPath = (stateAbbr: string, fips: string) => `${statePath(stateAbbr)}/${fips}`;
export const districtPath = (stateAbbr: string, code: string) => `${statePath(stateAbbr)}/districts/${code}`;
/** A city, town or other local election office. The id is the one its records carry in every year. */
export const townPath = (stateAbbr: string, id: string) => `${statePath(stateAbbr)}/towns/${encodeURIComponent(id)}`;

export const STATE_ABBR_BY_NAME: Readonly<Record<string, string>> = {
  Alabama: 'AL', Alaska: 'AK', Arizona: 'AZ', Arkansas: 'AR', California: 'CA', Colorado: 'CO',
  Connecticut: 'CT', Delaware: 'DE', 'District of Columbia': 'DC', Florida: 'FL', Georgia: 'GA',
  Hawaii: 'HI', Idaho: 'ID', Illinois: 'IL', Indiana: 'IN', Iowa: 'IA', Kansas: 'KS', Kentucky: 'KY',
  Louisiana: 'LA', Maine: 'ME', Maryland: 'MD', Massachusetts: 'MA', Michigan: 'MI', Minnesota: 'MN',
  Mississippi: 'MS', Missouri: 'MO', Montana: 'MT', Nebraska: 'NE', Nevada: 'NV', 'New Hampshire': 'NH',
  'New Jersey': 'NJ', 'New Mexico': 'NM', 'New York': 'NY', 'North Carolina': 'NC', 'North Dakota': 'ND',
  Ohio: 'OH', Oklahoma: 'OK', Oregon: 'OR', Pennsylvania: 'PA', 'Rhode Island': 'RI',
  'South Carolina': 'SC', 'South Dakota': 'SD', Tennessee: 'TN', Texas: 'TX', Utah: 'UT', Vermont: 'VT',
  Virginia: 'VA', Washington: 'WA', 'West Virginia': 'WV', Wisconsin: 'WI', Wyoming: 'WY',
};

const NAMES = Object.keys(STATE_ABBR_BY_NAME).sort((a, b) => b.length - a.length);
// "Washington County", "Kansas City" and "Virginia Beach" are not the states.
const STATE_IN_TEXT = new RegExp(
  `\\b(${NAMES.join('|')})\\b(?!,? (?:County|Parish|City|Town|Township|Beach|D\\.?C)\\b)`,
  'g',
);

/** Splits a sentence where it names a state. Each state is marked once, the first time it comes up. */
export function findStates(text: string, except?: string | null): Array<{ text: string; stateAbbr?: string }> {
  const seen = new Set(except ? [except.toUpperCase()] : []);
  const parts: Array<{ text: string; stateAbbr?: string }> = [];
  let from = 0;
  for (const m of text.matchAll(STATE_IN_TEXT)) {
    const stateAbbr = STATE_ABBR_BY_NAME[m[1]!]!;
    if (seen.has(stateAbbr)) continue;
    seen.add(stateAbbr);
    if (m.index > from) parts.push({ text: text.slice(from, m.index) });
    parts.push({ text: m[1]!, stateAbbr });
    from = m.index + m[1]!.length;
  }
  if (from < text.length) parts.push({ text: text.slice(from) });
  return parts;
}

export const STATE_NAME_BY_ABBR = new Map(Object.entries(STATE_ABBR_BY_NAME).map(([name, abbr]) => [abbr, name]));
