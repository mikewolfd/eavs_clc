/**
 * The nine topic pages. Topics that took over an older question page start from that page and add
 * to it. The others are described here. As on the question pages, fixed text explains a term or a
 * method, and anything that states a fact about elections is read from the live tables.
 */
import {
  cleanNumeric,
  computeQuantiles,
  formatCompactNumber,
  formatMeasureValue,
  hasBallotCuring,
  hasSameDayRegistration,
  sumPairedRatio,
} from './analytics.js';
import {
  boolVal,
  buildStateReportingSummary,
  computeStateMetric,
  is50StateOrDc,
  MIN_WAIT_RESPONSES,
  POLLING_PLACE_YEARS,
  str,
  type CoreStore,
  type CountyYearRecord,
  SURVEY_ITEM_YEAR,
} from './core-store.js';
import { MAIL_REASONS, type MailReason } from './mail-reasons.js';
import { tablesForTopic } from './data-library.js';
import { loadParquetTable } from './sources.js';
import { capitalize, countOf, joinWords, perHundred, yearSpan } from './narrative.js';
import { buildPage, buildQuestionOverviews, nationalTotals, questionPageSpec, type Kpis, type PageConfig, type PageSpec } from './question-pages.js';
import { ELECTION_RESULTS_TOPIC, SHOW_ELECTION_RESULTS, TOPIC_BY_SLUG, TOPICS } from './topics.js';
import type { DataPanel, StateReportingBar, TopicCardData, TopicDetailResponse } from './types.js';

type Row = Record<string, any>;
type Totals = ReturnType<typeof nationalTotals>;

const n = (v: number) => Math.round(v).toLocaleString('en-US');
const usd = (v: number) => (v >= 1_000_000 ? `$${(v / 1_000_000).toFixed(1)} million` : `$${n(v)}`);
const pct = (v: number | null) => formatMeasureValue(v, 'percent');
const MAX_ROWS = 10;

/** Rule changes that have taken effect, and those with a date still to come. */
function ruleChanges(store: CoreStore): { past: number; coming: number; years: number[] } {
  const today = new Date().toISOString().slice(0, 10);
  const past = store.lawEvents.filter((e) => str(e.effective_date) && str(e.effective_date) <= today);
  const coming = store.lawEvents.filter((e) => str(e.effective_date) > today);
  return { past: past.length, coming: coming.length, years: past.map((e) => Number(str(e.effective_date).slice(0, 4))) };
}

/** The words under a topic's description: how much is waiting on its page. */
function leadsLine(store: CoreStore, slug: string): string {
  if (slug === 'laws') {
    const { past, years } = ruleChanges(store);
    return `${countOf(past, 'rule change')} since ${Math.min(...years)}`;
  }
  const own = store.findings.filter((f) => f.topicSlug === slug);
  const places = own.filter((f) => f.kind === 'place').length;
  const patterns = own.length - places;
  const parts = [
    places > 0 ? `${countOf(places, 'place')} ${places === 1 ? 'stands' : 'stand'} out` : '',
    patterns > 0 ? `${countOf(patterns, 'pattern')} across states` : '',
  ].filter(Boolean);
  return parts.join(', ') || 'No single place stands out';
}

export function buildTopicCards(store: CoreStore): TopicCardData[] {
  return TOPICS.map((t) => ({
    slug: t.slug,
    name: t.name,
    title: t.title,
    shortDesc: t.shortDesc,
    sources: t.sources,
    findingCount: store.findings.filter((f) => f.topicSlug === t.slug).length,
    leadsLine: leadsLine(store, t.slug),
  }));
}

export function reportingBars(store: CoreStore): StateReportingBar[] {
  return buildStateReportingSummary(store, store.latestYear).states.map((s) => ({
    stateAbbr: s.stateAbbr,
    stateName: s.stateName,
    reportedPct: s.reportedPct,
    notAvailablePct: s.notAvailablePct,
    blankPct: s.blankPct,
    tier: s.tier,
    jurisdictions: s.jurisdictions,
  }));
}

// ---------------------------------------------------------------------------------------------
// Topics that did not have a question page
// ---------------------------------------------------------------------------------------------

const NEVER = /^$/;

const CONFIGS: Record<string, PageConfig> = {
  'polling-places': {
    tileMeasure: 'voters_per_polling_place',
    measureKeys: ['voters_per_polling_place', 'dropboxes_per_100k', 'wait_minutes'],
    lawPattern: /^(early_voting|drop_boxes|no_excuse|weekend|vote_center|polling)/i,
    courtPattern: /polling|precinct|drop.?box|early.?vot|poll hours|wait/i,
    sources: (years, store) => [
      `Federal election survey (EAVS), Sections D and F, ${years}`,
      `Survey of the Performance of American Elections (MIT), ${store.waitYear}`,
      'Wait times that counties post on election days',
    ],
    limitations: [
      'Polling places come in different sizes. A big one with many check-in tables can serve more voters without a line.',
      'We do not know how far each voter traveled. The records say how many places opened, not who went where.',
      'Wait times are averages. They do not show how long the line was at one place at a busy hour.',
    ],
    methodNote:
      'We divide the people who voted in person on Election Day by the polling places open that day. Then we compare each county with similar counties, its own state and its own past.',
  },
  votes: {
    tileMeasure: 'turnout_rate',
    measureKeys: ['turnout_rate', 'provisional_rejection_per_1k', 'uocava_rejection_rate', 'no_president_vote_rate'],
    lawPattern: /^(voter_id|student_id|same_day_registration|provisional|early_voting|felony)/i,
    courtPattern: /provisional|voter id|turnout|overseas|military|count/i,
    sources: (years) => [
      `Federal election survey (EAVS), Sections B, E and F, ${years}`,
      'UF Election Lab estimates of eligible voters',
      'Certified results, from MIT Election Lab',
    ],
    limitations: [
      'Few states publish how many ballots had no countable vote for president, so that measure covers only them.',
      'A blank vote can be a choice. The records do not say who skipped a race on purpose.',
    ],
    methodNote:
      'We divide the ballots counted by the people eligible to vote. That leaves out people who live here but can\'t vote, such as noncitizens.',
  },
  money: {
    tileMeasure: 'spending_per_voter',
    measureKeys: ['spending_per_voter'],
    lawPattern: /private_fund|grant/i,
    courtPattern: /fund(ing|ed) election|private (grant|fund)|zuckerberg|ctcl/i,
    sources: (years) => [
      `State-published county budgets, ${years}`,
      'Open checkbooks of states, counties and cities',
      'Tax filings of the groups that gave grants (IRS Form 990)',
    ],
    limitations: [
      'Only some states publish county election budgets that can be compared. The rest are left blank.',
      'Payments to vendors come only from places with a public checkbook. They are not a national total.',
      'Counties pay for elections in different ways. Some costs sit in another office\'s budget.',
    ],
    methodNote:
      'We average four years of spending, because buying new machines makes one year look high. We use only budgets that cover elections alone.',
  },
  'equal-access': {
    tileMeasure: 'disability_turnout_gap',
    measureKeys: ['disability_turnout_gap'],
    lawPattern: /^(ballot_return_assistance|curbside|language|disab)/i,
    courtPattern: /disab|language|tribal|native|reservation|section 203|\bada\b/i,
    sources: (years) => [
      `Census voting survey, adjusted to official turnout, ${years}`,
      'Census list of places that must offer help in another language',
      'Census maps of tribal land',
    ],
    limitations: [
      'Turnout by disability is an estimate from a survey. In small states it can move a lot from one election to the next.',
      'No national record says which polling places a wheelchair user can enter.',
      'A gap shows that something differs between groups. It does not show the cause.',
    ],
    methodNote:
      'We take the turnout of people without a disability and subtract the turnout of people with one, state by state.',
  },
  laws: {
    tileMeasure: null,
    measureKeys: [],
    lawPattern: /./,
    courtPattern: /./,
    sources: () => [
      'State voting rules, year by year',
      'Lawsuits over voting rules',
      'Supreme Court orders in election cases',
      'Verified Voting audit laws',
    ],
    limitations: [
      'We track the rules most likely to change how people vote. We do not track every election law.',
      'A court case is listed because of its subject. That does not mean it changed a rule.',
      'A change near an odd number is a clue, not a cause.',
    ],
    methodNote: 'We list each rule with the date it took effect, then mark which rules were in force on each election day.',
  },
};

/** A county where almost nobody on the voter list voted has a mistake in its row, so its counts can't be trusted. */
const MIN_BELIEVABLE_TURNOUT = 0.1;
function believable(c: CountyYearRecord): boolean {
  return !c.registTot || c.turnoutTot === null || c.turnoutTot / c.registTot >= MIN_BELIEVABLE_TURNOUT;
}

/** Counties that opened a different number of polling places than the election before. */
function pollingChanges(store: CoreStore) {
  const [before, after] = POLLING_PLACE_YEARS;
  return (store.countiesByYear.get(after) ?? []).flatMap((now) => {
    const then = store.countyYearMap.get(`${before}:${now.fips}`);
    if (!is50StateOrDc(store, now.stateAbbr) || !then?.pollingPlaces || !now.pollingPlaces) return [];
    if (!believable(then) || !believable(now)) return [];
    return [{ c: now, before: then.pollingPlaces, after: now.pollingPlaces, change: now.pollingPlaces - then.pollingPlaces }];
  });
}

function stateRules(t: Totals) {
  const count = (f: (r: Row) => boolean) => t.laws.filter(f).length;
  return {
    fix: count((r) => hasBallotCuring(r.tpm_mail_cure)),
    sameDay: count((r) => hasSameDayRegistration(r.tpm_same_day_registration)),
    audit: count((r) => Boolean(r.vv_audit_statute_required_flag)),
  };
}

function stateValues(store: CoreStore, key: string, year = store.latestYear) {
  return [...store.statesByAbbr.values()]
    .filter((s) => !s.isTerritory)
    .flatMap((s) => {
      const { value } = computeStateMetric(store, s.abbr, year, key);
      return value === null ? [] : [{ abbr: s.abbr, name: s.name, value }];
    })
    .sort((a, b) => b.value - a.value);
}

const statePath = (abbr: string) => `/places/${abbr.toLowerCase()}`;
const countyPath = (c: CountyYearRecord) => `${statePath(c.stateAbbr)}/${c.fips}`;
/** The page for the place whose office this is: a state, a county, or a city that is its own county. */
function officePath(store: CoreStore, office: string, stateAbbr: string): string | undefined {
  if (/^state of /i.test(office)) return statePath(stateAbbr);
  const bare = (s: string) => s.toLowerCase().replace(/^(city and county|city|county) of /, '').replace(/ (county|city)$/, '');
  const same = [...store.countiesByFips.values()].filter((c) => c.stateAbbr === stateAbbr && bare(c.name) === bare(office));
  // "Fairfax" could be the city or the county. Without a clear match there is no link.
  const [county] = same.length === 1 ? same : same.filter((c) => c.name.toLowerCase() === office.toLowerCase());
  return county && `${statePath(stateAbbr)}/${county.fips}`;
}
const nameOf = (store: CoreStore, abbr: string) => store.statesByAbbr.get(abbr)?.name ?? abbr;

interface MoneyTables {
  payments: Row[];
  grants: Row[];
}

async function loadMoney(): Promise<MoneyTables> {
  const [vendor, grants] = await Promise.all([
    loadParquetTable<Row>('election-vendor-checkbooks', [
      'Year', 'State_Abbr', 'jurisdiction_name', 'vendor_parent_lineage', 'award_or_paid_basis', 'award_or_paid_usd',
    ]),
    loadParquetTable<Row>('irs-990-election-grants-2021-2025', [
      'funder_name', 'recipient_ein', 'recipient_name', 'tax_year', 'total_grant_usd', 'is_government_grantee',
    ]),
  ]);
  return {
    // A contract's ceiling is not money spent, so only payments are added up.
    payments: vendor.filter((r) => r.award_or_paid_basis === 'cash_disbursement'),
    grants: grants.filter((r) => boolVal(r.is_government_grantee) === true),
  };
}

/** An office can get more than one grant in a year. */
const officesGranted = (rows: Row[]) => new Set(rows.map((r) => str(r.recipient_ein) || str(r.recipient_name))).size;

function groupSum<T>(rows: T[], key: (r: T) => string, value: (r: T) => number | null): Array<{ key: string; sum: number; rows: T[] }> {
  const groups = new Map<string, { key: string; sum: number; rows: T[] }>();
  for (const r of rows) {
    const k = key(r);
    if (!k) continue;
    const g = groups.get(k) ?? { key: k, sum: 0, rows: [] };
    g.sum += value(r) ?? 0;
    g.rows.push(r);
    groups.set(k, g);
  }
  return [...groups.values()].sort((a, b) => b.sum - a.sum);
}

/** How far an office's ways of voting may add up from its total before we leave the office out. */
const WAYS_TOLERANCE = 0.05;

/**
 * Ballots by how they were cast. The county tables leave out all-mail places, so this reads the
 * survey itself. Some offices skip a way of voting or count a ballot twice, so only offices whose
 * ways add up to their total are used, and `covered` says what share of ballots that is.
 */
async function waysPeopleVoted(store: CoreStore, year: number) {
  const rows = (
    await loadParquetTable<Row>('timeseries', [
      'Year', 'State_Abbr', 'turnout_tot', 'turnout_ed', 'turnout_ev', 'turnout_mail', 'turnout_allmail', 'turnout_prov', 'turnout_uocava',
    ])
  ).filter((r) => Number(r.Year) === year && is50StateOrDc(store, str(r.State_Abbr)));
  const count = (r: Row, ...keys: string[]) => keys.reduce((total, k) => total + Math.max(0, cleanNumeric(r[k]) ?? 0), 0);
  const all = rows.reduce((total, r) => total + count(r, 'turnout_tot'), 0);

  const ways = [
    { label: 'In person on Election Day', keys: ['turnout_ed'] },
    { label: 'In person before Election Day', keys: ['turnout_ev'] },
    { label: 'By mail', keys: ['turnout_mail', 'turnout_allmail'] },
    { label: 'Backup, military and overseas ballots', keys: ['turnout_prov', 'turnout_uocava'] },
  ];
  const everyWay = ways.flatMap((w) => w.keys);
  const complete = rows.filter((r) => {
    const total = count(r, 'turnout_tot');
    return total > 0 && Math.abs(count(r, ...everyWay) / total - 1) <= WAYS_TOLERANCE;
  });
  const counted = complete.reduce((total, r) => total + count(r, ...everyWay), 0);
  const inStates = new Set(complete.map((r) => str(r.State_Abbr)));
  const bars = ways
    .map((w) => ({ label: w.label, value: counted > 0 ? complete.reduce((total, r) => total + count(r, ...w.keys), 0) / counted : 0 }))
    .sort((a, b) => b.value - a.value)
    .map((w) => ({ ...w, formatted: `${Math.round(w.value * 100)}%` }));
  return {
    bars: counted > 0 ? bars : [],
    covered: all > 0 ? complete.reduce((total, r) => total + count(r, 'turnout_tot'), 0) / all : 0,
    leftOut: [...new Set(rows.map((r) => str(r.State_Abbr)))].filter((s) => !inStates.has(s)).map((s) => store.statesByAbbr.get(s)?.name ?? s).sort(),
  };
}

/** The Census names language groups in legal terms. This keeps the name a reader would use. */
export function plainLanguage(label: string): string {
  return label
    .replace(/ alone or in combination/gi, '')
    .replace(/^Hispanic$/i, 'Spanish')
    .replace(/^All other American Indian tribes$/i, 'Other American Indian languages');
}

const loadSupremeCourt = () => loadParquetTable<Row>('scotus-shadow-docket-elections');
const askedUrgently = (r: Row) => boolVal(r.emergency_application) === true;
/** "Granted/Denied" means the Court gave part of what was asked. */
const outcome = (r: Row) => {
  const relief = str(r.relief);
  const granted = /granted/i.test(relief) || boolVal(r.relief_granted) === true;
  return granted && /denied/i.test(relief) ? 'Granted in part' : granted ? 'Granted' : /denied/i.test(relief) ? 'Denied' : relief || 'Not recorded';
};

async function newTopicSpec(store: CoreStore, slug: string, t: Totals): Promise<PageSpec> {
  const meta = TOPIC_BY_SLUG[slug]!;
  const base = {
    slug,
    title: meta.title,
    topic: meta.name,
    whyItMatters: meta.whyItMatters,
    config: CONFIGS[slug]!,
    findings: store.findings.filter((f) => f.topicSlug === slug),
  };
  const none = 'Not reported';

  switch (slug) {
    case 'polling-places': {
      const [y0, y1] = POLLING_PLACE_YEARS;
      const changes = pollingChanges(store);
      const fewer = changes.filter((x) => x.change < 0).length;
      const more = changes.filter((x) => x.change > 0).length;
      const total = t.counties.reduce((sum, c) => sum + (c.pollingPlaces ?? 0), 0);
      const reported = t.counties.filter((c) => c.pollingPlaces !== null).length;
      const load = computeQuantiles(t.counties.map((c) => c.electionDayVoters && c.pollingPlaces ? c.electionDayVoters / c.pollingPlaces : null))?.median ?? null;
      const boxes = t.counties.reduce((sum, c) => sum + (c.dropboxes ?? 0), 0);
      const boxCounties = t.counties.filter((c) => (c.dropboxes ?? 0) > 0).length;
      const wait = computeQuantiles((store.countiesByYear.get(store.waitYear) ?? []).map((c) => c.waitMinutes))?.median ?? null;
      const kpis: Kpis = [
        {
          label: 'Polling places open',
          value: n(total),
          detail: `On Election Day ${t.yr}, in ${n(reported)} counties that reported`,
          technical: `Sum of eavs_pollplace_ed_${t.yr}`,
        },
        {
          label: 'Voters for each one',
          value: load !== null ? n(load) : none,
          detail: `In the typical county, on Election Day ${t.yr}`,
          technical: 'Median of eavs_turnout_ed ÷ eavs_pollplace_ed',
        },
        {
          label: 'Drop boxes',
          value: n(boxes),
          detail: `In ${countOf(boxCounties, 'county', 'counties')}, ${t.yr}`,
          technical: 'Sum of eavs_dropbox_tot',
        },
        {
          label: 'Typical wait to vote',
          value: wait !== null ? `${wait.toFixed(1)} min` : none,
          detail: `Estimate for the typical county, ${store.waitYear}`,
          technical: `County survey mean where n ≥ ${MIN_WAIT_RESPONSES}, else state estimate`,
        },
      ];
      return {
        ...base,
        kpis,
        intro:
          load !== null && changes.length > 0
            ? `On Election Day ${t.yr}, the typical county had one polling place for every ${n(load)} people who voted in person. Since ${y0}, ${countOf(fewer, 'county', 'counties')} opened fewer polling places and ${n(more)} opened more.`
            : `See how many polling places each county opened in ${y1}.`,
      };
    }

    case 'votes': {
      const national = stateValues(store, 'turnout_rate');
      const typical = computeQuantiles(national.map((s) => s.value))?.median ?? null;
      const skipped = stateValues(store, 'no_president_vote_rate');
      const skippedMedian = computeQuantiles(skipped.map((s) => s.value))?.median ?? null;
      const cast = t.counties.reduce((sum, c) => sum + (c.turnoutTot ?? 0), 0);
      return {
        ...base,
        intro:
          typical !== null
            ? `In ${t.yr}, ${perHundred(typical)} eligible people voted in the typical state.` +
              (t.provisional.rate !== null ? ` For every 1,000 votes cast, ${(t.provisional.rate * 1000).toFixed(1)} provisional ballots were rejected.` : '')
            : 'See how many people voted, and which ballots were not counted.',
        kpis: [
          {
            label: 'Ballots cast',
            value: formatCompactNumber(cast),
            detail: `In ${n(t.counties.filter((c) => c.turnoutTot !== null).length)} counties that reported, ${t.yr}`,
            technical: `${n(cast)} (EAVS ${SURVEY_ITEM_YEAR} F1a)`,
          },
          {
            label: 'Typical turnout',
            value: pct(typical),
            detail: 'Of people eligible to vote, in the typical state',
            technical: `Median of ${national.length}, counting D.C. as a state; votes ÷ voting-eligible population`,
          },
          {
            label: 'Provisional ballots rejected',
            value: formatCompactNumber(t.provisional.numerator),
            detail: `Backup ballots cast at the polls, ${t.yr}`,
            technical: `${n(t.provisional.numerator)} (EAVS ${SURVEY_ITEM_YEAR} E1d)`,
          },
          {
            label: 'No countable vote for president',
            value: skippedMedian !== null ? pct(skippedMedian) : none,
            detail: `Of ballots, in the typical one of ${skipped.length} places that publish it`,
            technical: `MEDSL residual votes ÷ total votes; ${skipped.map((s) => s.abbr).sort().join(', ')}`,
          },
        ],
      };
    }

    case 'money': {
      const { payments, grants } = await loadMoney();
      const spends = t.counties.flatMap((c) => (c.spendingPerVoter !== null ? [c] : []));
      const typical = computeQuantiles(spends.map((c) => c.spendingPerVoter))?.median ?? null;
      const states = [...new Set(spends.map((c) => nameOf(store, c.stateAbbr)))].sort();
      const paid = payments.reduce((sum, r) => sum + (cleanNumeric(r.award_or_paid_usd) ?? 0), 0);
      const payers = new Set(payments.map((r) => str(r.jurisdiction_name))).size;
      const byYear = groupSum(grants, (r) => str(r.tax_year), (r) => cleanNumeric(r.total_grant_usd));
      const top = byYear[0];
      return {
        ...base,
        intro:
          typical !== null
            ? `In ${t.yr}, the typical county we can compare spent about ${formatMeasureValue(typical, 'dollars')} a year on elections for each voter. We can compare ${countOf(spends.length, 'county', 'counties')}, all in ${joinWords(states)}.`
            : 'See what local offices spend on elections, where budgets are public.',
        kpis: [
          {
            label: 'Typical yearly spending',
            value: formatMeasureValue(typical, 'dollars'),
            detail: `For each active registered voter, over the four years to ${t.yr}`,
            technical: 'Median of cycle4_total_spend_per_active_voter where is_headline_comparable',
          },
          {
            label: 'Counties we can compare',
            value: n(spends.length),
            detail: `In ${countOf(states.length, 'state')} that publish election budgets`,
            technical: states.join(', '),
          },
          {
            label: 'Paid to election vendors',
            value: usd(paid),
            detail: `By ${countOf(payers, 'office')} with a public checkbook, budget years ${yearSpan(payments.map((r) => Number(r.Year)))}`,
            technical: 'award_or_paid_basis = cash_disbursement; contract ceilings left out',
          },
          {
            label: 'Private grants',
            value: top ? usd(top.sum) : none,
            detail: top ? `To ${n(officesGranted(top.rows))} public offices in ${top.key}, the biggest year` : none,
            technical: 'IRS Form 990 Schedule I, is_government_grantee = true',
          },
        ],
      };
    }

    case 'equal-access': {
      const gaps = stateValues(store, 'disability_turnout_gap');
      const typical = computeQuantiles(gaps.map((s) => s.value))?.median ?? null;
      const lower = gaps.filter((s) => s.value > 0).length;
      const help = store.languageHelp;
      const places = new Set(help.map((r) => `${r.LEVEL}|${r.ST}|${r.NAMELSAD}`)).size;
      const tribal = t.counties.filter((c) => c.hasTribalLand).length;
      return {
        ...base,
        intro:
          typical !== null
            ? `In ${t.yr}, turnout was lower for people with disabilities in ${lower} of the ${gaps.length} states we can compare, counting D.C. In the typical state, the gap was ${formatMeasureValue(typical, 'points')}.`
            : 'See where some groups of voters had a harder time than others.',
        kpis: [
          {
            label: 'Turnout gap, disability',
            value: formatMeasureValue(typical, 'points'),
            detail: `Lower for people with disabilities, in the typical state, ${t.yr}`,
            technical: `Median of ${gaps.length}, counting D.C. as a state; CPS raked to official turnout`,
          },
          {
            label: 'Places that must offer language help',
            value: n(places),
            detail: `Counties, towns and states on the Census list from ${yearSpan(help.map((r) => Number(r.determination_year)))}`,
            technical: 'Voting Rights Act Section 203 determinations',
          },
          {
            label: 'Languages covered',
            value: n(new Set(help.map((r) => str(r.LANGUAGE))).size),
            detail: 'On the same Census list',
            technical: 'Distinct LANGUAGE values',
          },
          {
            label: 'Counties with tribal land',
            value: n(tribal),
            detail: `Of the ${n(t.counties.length)} counties in the ${t.yr} records`,
            technical: 'has_aiannh_overlap = true',
          },
        ],
      };
    }

    default: {
      const supreme = await loadSupremeCourt();
      const urgent = supreme.filter(askedUrgently);
      const rules = stateRules(t);
      const changes = ruleChanges(store);
      const purcell = store.purcellCases.filter((c) => boolVal(c.purcell_mentioned_flag)).length;
      const thisCycle = store.lawEvents.filter((e) => {
        const y = Number(str(e.effective_date).slice(0, 4));
        return y > t.yr - 2 && y <= t.yr;
      });
      return {
        ...base,
        caseLimit: 60,
        intro: `In the two years up to the ${t.yr} election, ${countOf(thisCycle.length, 'voting rule')} changed in ${countOf(new Set(thisCycle.map((e) => str(e.State_Abbr))).size, 'state')}. On Election Day, ${countOf(rules.fix, 'state')} had to let voters fix a mail ballot problem, and ${countOf(rules.sameDay, 'state')} let people register and vote the same day.`,
        kpis: [
          {
            label: 'Rule changes on record',
            value: n(changes.past),
            detail: `Took effect ${yearSpan(changes.years)}.${changes.coming > 0 ? ` ${n(changes.coming)} more have a later date.` : ''}`,
            technical: 'law-in-force-events, without the rules already in force when the table starts',
          },
          {
            label: 'Voting lawsuits',
            value: n(store.purcellCases.length),
            detail: 'Cases about voting rules',
            technical: 'purcell-litigation-cases',
          },
          {
            label: 'Cases on timing',
            value: n(purcell),
            detail: 'Mention the idea that courts should not change rules right before a vote',
            technical: 'purcell_mentioned_flag = true',
          },
          {
            label: 'Urgent Supreme Court requests',
            value: n(urgent.length),
            detail: `In election cases, ${yearSpan(urgent.map((r) => Number(r.Year)))}`,
            technical: 'scotus-shadow-docket-elections, emergency_application = true',
          },
        ],
      };
    }
  }
}

// ---------------------------------------------------------------------------------------------
// Panels: one extra look at each topic
// ---------------------------------------------------------------------------------------------

/** Every survey reason, plus what offices wrote in, as shares of all rejected ballots in counties with a breakdown. */
function mailReasonShares(counties: CountyYearRecord[]): Array<{ label: string; value: number; formatted: string }> {
  const answered = counties.filter((c) => c.mailRej && c.mailRejReasons?.length);
  const rejected = answered.reduce((sum, c) => sum + c.mailRej!, 0);
  if (rejected === 0) return [];
  const total = (matches: (r: MailReason) => boolean) =>
    answered.reduce((sum, c) => sum + c.mailRejReasons!.filter(matches).reduce((s, r) => s + r.count, 0), 0);
  const known = new Set(MAIL_REASONS.map((r) => r.key));
  return [
    ...MAIL_REASONS.map((r) => ({ label: r.label, value: total((x) => x.key === r.key) / rejected })),
    { label: 'Another reason the office wrote in', value: total((x) => !known.has(x.key)) / rejected },
  ]
    .filter((r) => r.value >= 0.005)
    .sort((a, b) => b.value - a.value)
    .map((r) => ({ ...r, formatted: `${Math.round(r.value * 100)}%` }));
}

async function panelsFor(store: CoreStore, slug: string, t: Totals): Promise<DataPanel[]> {
  const shares = (items: Array<{ label: string; of: (c: CountyYearRecord) => number | null }>, whole: (c: CountyYearRecord) => number | null) =>
    items
      .map((i) => ({ label: i.label, ...sumPairedRatio(t.counties, i.of, whole) }))
      .flatMap((r) => (r.rate === null ? [] : [{ label: r.label, value: r.rate, formatted: `${Math.round(r.rate * 100)}%` }]))
      .sort((a, b) => b.value - a.value);

  switch (slug) {
    case 'mail-voting': {
      const onTime = [...store.statesByAbbr.values()]
        .filter((s) => !s.isTerritory)
        .flatMap((s) => {
          const own = t.counties.filter((c) => c.stateAbbr === s.abbr);
          const days = computeQuantiles(own.map((c) => c.uspsAvgDays))?.median ?? null;
          return days === null ? [] : [{ ...s, days }];
        })
        .sort((a, b) => b.days - a.days)
        .slice(0, MAX_ROWS);
      return [
        {
          id: 'reasons',
          eyebrow: `Federal election survey, ${t.yr}`,
          heading: 'Why were mail ballots rejected?',
          text: 'Of the mail ballots rejected, the share turned down for each reason.',
          bars: mailReasonShares(t.counties).slice(0, MAX_ROWS),
          note: 'Covers counties that broke down their rejections. Offices can add reasons of their own, such as a missing or wrong voter ID number.',
        },
        {
          id: 'mail-speed',
          eyebrow: `Postal Service, matched to ${t.yr}`,
          heading: 'Where did the mail take longest?',
          text: 'Average days to deliver first-class mail, in the typical county of each state.',
          bars: onTime.map((s) => ({ label: s.name, value: s.days, formatted: `${s.days.toFixed(1)} days`, to: statePath(s.abbr) })),
          note: 'This is all first-class mail, not only ballots.',
        },
      ];
    }

    case 'voter-rolls':
      return [
        {
          id: 'reasons',
          eyebrow: `Federal election survey, ${t.yr}`,
          heading: 'Why were people taken off the list?',
          text: 'Of the people taken off the list, the share removed for each reason.',
          bars: shares(
            [
              { label: 'Did not answer an address check, then did not vote', of: (c) => c.removA12e },
              { label: 'Moved away', of: (c) => c.removMoved },
              { label: 'Died', of: (c) => c.removDeath },
            ],
            (c) => c.removTot,
          ),
          note: 'Each share covers only counties that reported that reason. Other reasons, such as asking to be removed, are not shown.',
        },
      ];

    case 'polling-places': {
      const [y0, y1] = POLLING_PLACE_YEARS;
      const drops = pollingChanges(store).filter((x) => x.change < 0).sort((a, b) => a.change - b.change).slice(0, MAX_ROWS);
      return [
        {
          id: 'fewer-places',
          eyebrow: `Federal election survey, ${y0} and ${y1}`,
          heading: 'Where did the number of polling places drop most?',
          text: `Counties with the biggest drop in Election Day polling places from ${y0} to ${y1}.`,
          table: {
            columns: ['County', String(y0), String(y1), 'Change', 'Vote centers'],
            rows: drops.map((x) => [
              { text: `${x.c.countyName}, ${x.c.stateAbbr}`, to: countyPath(x.c) },
              { text: n(x.before), sort: x.before },
              { text: n(x.after), sort: x.after },
              { text: `−${n(-x.change)}`, sort: x.change },
              { text: x.c.voteCenters ? 'Likely' : x.c.voteCenters === null ? 'Not known' : 'No sign' },
            ]),
          },
          note: `Many places opened extra sites or moved voters to mail in ${y0}, because of COVID-19. At a vote center, any voter in the county can vote, so a county may need fewer sites.`,
          link: { label: 'How long are the lines right now?', to: '/wait-times' },
        },
      ];
    }

    case 'votes': {
      const ways = await waysPeopleVoted(store, t.yr);
      return [
        {
          id: 'how-people-voted',
          eyebrow: `Federal election survey, ${t.yr}`,
          heading: 'How did people vote?',
          text: 'The share of ballots cast each way.',
          bars: ways.bars,
          note:
            `This covers ${Math.round(ways.covered * 100)}% of ballots, from offices whose numbers add up.` +
            (ways.leftOut.length > 0 ? ` It leaves out ${joinWords(ways.leftOut)}, which did not count every way or counted some ballots twice.` : '') +
            ' Mail includes places that send every voter a ballot.',
        },
      ];
    }

    case 'money': {
      const { payments, grants } = await loadMoney();
      const byState = groupSum(
        t.counties.filter((c) => c.spendingPerVoter !== null),
        (c) => c.stateAbbr,
        () => 1,
      )
        .map((g) => ({ abbr: g.key, count: g.rows.length, median: computeQuantiles(g.rows.map((c) => c.spendingPerVoter))!.median }))
        .sort((a, b) => b.median - a.median);
      const payers = groupSum(payments, (r) => `${str(r.jurisdiction_name)}, ${str(r.State_Abbr)}`, (r) => cleanNumeric(r.award_or_paid_usd)).slice(0, MAX_ROWS);
      const years = groupSum(grants, (r) => str(r.tax_year), (r) => cleanNumeric(r.total_grant_usd)).sort((a, b) => a.key.localeCompare(b.key));
      return [
        {
          id: 'state-spending',
          eyebrow: `State-published county budgets, four years to ${t.yr}`,
          heading: 'How much do counties spend on elections?',
          text: 'Yearly spending for each active registered voter, in the typical county of each state.',
          bars: byState.map((s) => ({
            label: `${nameOf(store, s.abbr)} (${countOf(s.count, 'county', 'counties')})`,
            value: s.median,
            formatted: formatMeasureValue(s.median, 'dollars'),
            to: statePath(s.abbr),
          })),
          note: 'States keep budgets in different ways, so small gaps between them mean little.',
        },
        {
          id: 'vendors',
          eyebrow: 'Public checkbooks',
          heading: 'Who gets paid?',
          text: 'What offices with a public checkbook paid to election equipment and service companies.',
          table: {
            columns: ['Office', 'Budget years', 'Total paid', 'Paid the most to'],
            rows: payers.map((p) => [
              { text: p.key, to: officePath(store, str(p.rows[0]!.jurisdiction_name), str(p.rows[0]!.State_Abbr)) },
              { text: yearSpan(p.rows.map((r) => Number(r.Year))) },
              { text: usd(p.sum), sort: p.sum },
              { text: groupSum(p.rows, (r) => str(r.vendor_parent_lineage), (r) => cleanNumeric(r.award_or_paid_usd))[0]?.key ?? 'Not recorded' },
            ]),
          },
          note: 'Few offices post a checkbook, and each covers different years. Do not add these up or rank companies by them.',
        },
        {
          id: 'grants',
          eyebrow: 'Tax filings of the groups that gave grants',
          heading: 'How much came from private grants?',
          text: 'Grants from private groups to public offices for running elections, by the year of the tax filing.',
          table: {
            columns: ['Year', 'Offices that got one', 'Total', 'Groups that gave'],
            rows: years.map((y) => [
              { text: y.key },
              { text: n(officesGranted(y.rows)), sort: officesGranted(y.rows) },
              { text: usd(y.sum), sort: y.sum },
              { text: joinWords([...new Set(y.rows.map((r) => str(r.funder_name)))].sort()) },
            ]),
          },
          note: 'Many states have since banned or limited private grants for elections.',
        },
      ];
    }

    case 'equal-access': {
      const gaps = stateValues(store, 'disability_turnout_gap').slice(0, MAX_ROWS);
      const languages = groupSum(store.languageHelp, (r) => str(r.LANGUAGE), () => 1).slice(0, MAX_ROWS);
      const tribal = groupSum(t.counties.filter((c) => c.hasTribalLand), (c) => c.stateAbbr, () => 1).slice(0, MAX_ROWS);
      return [
        {
          id: 'disability-gap',
          eyebrow: `Census voting survey, ${t.yr}`,
          heading: 'Where is the turnout gap widest?',
          text: 'How much lower turnout was for people with disabilities than for people without one.',
          table: {
            columns: ['State', 'With a disability', 'Without one', 'Gap'],
            rows: gaps.map((s) => {
              const d = store.disabilityByStateYear.get(`${t.yr}:${s.abbr}`)!;
              return [
                { text: s.name, to: statePath(s.abbr) },
                { text: pct(d.withDisability), sort: d.withDisability },
                { text: pct(d.without), sort: d.without },
                { text: formatMeasureValue(s.value, 'points'), sort: s.value },
              ];
            }),
          },
          note: 'These are survey estimates. In a small state few people were asked, so the gap can be off by a lot.',
        },
        {
          id: 'languages',
          eyebrow: `Census list, ${yearSpan(store.languageHelp.map((r) => Number(r.determination_year)))}`,
          heading: 'Where must voters get help in another language?',
          text: 'Federal law makes some places offer ballots and help in a second language. This is how many places must do so for each one.',
          bars: languages.map((l) => ({ label: plainLanguage(l.key), value: l.sum, formatted: countOf(l.sum, 'place') })),
        },
        {
          id: 'tribal-land',
          eyebrow: 'Census maps',
          heading: 'Which states have the most counties with tribal land?',
          text: 'Voters on tribal land can face long drives and homes without a street address.',
          bars: tribal.map((s) => ({ label: nameOf(store, s.key), value: s.sum, formatted: countOf(s.sum, 'county', 'counties'), to: statePath(s.key) })),
        },
      ];
    }

    case 'laws': {
      const rules = stateRules(t);
      const urgent = (await loadSupremeCourt()).filter(askedUrgently).sort((a, b) => str(b.date).localeCompare(str(a.date))).slice(0, MAX_ROWS);
      return [
        {
          id: 'in-force',
          eyebrow: `State voting rules on Election Day ${t.yr}`,
          heading: 'How many states had each rule?',
          text: 'Counting the 50 states and D.C.',
          bars: [
            { label: 'Must let voters fix a mail ballot problem', value: rules.fix },
            { label: 'Let people register and vote the same day', value: rules.sameDay },
            { label: 'Must check results with an audit', value: rules.audit },
          ].map((r) => ({ ...r, formatted: countOf(r.value, 'state') })).sort((a, b) => b.value - a.value),
          link: { label: 'See the rules in your state', to: '/places#states' },
        },
        {
          id: 'supreme-court',
          eyebrow: 'Supreme Court orders',
          heading: 'What did the Supreme Court decide in a hurry?',
          text: `The ${urgent.length} most recent urgent requests in election cases. The Court often answers these in a few lines, without a hearing.`,
          table: {
            columns: ['Date', 'State', 'Who asked', 'Against', 'Answer'],
            rows: urgent.map((r) => [
              { text: str(r.date) },
              is50StateOrDc(store, str(r.State_Abbr))
                ? { text: nameOf(store, str(r.State_Abbr)), to: statePath(str(r.State_Abbr)) }
                : { text: 'Not recorded', missing: true as const },
              { text: str(r.petitioner) },
              { text: str(r.respondent) },
              { text: outcome(r) },
            ]),
          },
        },
      ];
    }

    default:
      return [];
  }
}

export async function buildTopicDetail(store: CoreStore, slug: string): Promise<TopicDetailResponse | null> {
  const meta = TOPIC_BY_SLUG[slug];
  if (!meta) return null;
  const totals = nationalTotals(store);
  const lead = meta.leadQuestion ? questionPageSpec(store, meta.leadQuestion) : null;
  const [spec, panels] = await Promise.all([
    lead
      ? { ...lead, title: meta.title, topic: meta.name, findings: store.findings.filter((f) => f.topicSlug === slug) }
      : newTopicSpec(store, slug, totals),
    panelsFor(store, slug, totals),
  ]);
  const page = buildPage(store, spec);
  return {
    ...page,
    slug,
    name: meta.name,
    sources: meta.sources,
    // The laws page has no rate of its own, so its years come from the rules themselves.
    yearSpan: page.measures.length > 0 ? page.yearSpan : yearSpan(ruleChanges(store).years),
    panels: panels.filter((p) => (p.bars?.length ?? 0) > 0 || (p.table?.rows.length ?? 0) > 0),
    narrower: buildQuestionOverviews(store).filter((q) => meta.narrower.includes(q.slug)),
    tables: tablesForTopic(store.catalog, slug),
    reportingBars: slug === 'records' ? reportingBars(store) : [],
    showElectionResults: SHOW_ELECTION_RESULTS && slug === ELECTION_RESULTS_TOPIC,
  };
}
