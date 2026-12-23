/**
 * The six question pages. Fixed text here explains a term or a method. Anything that states a
 * fact about elections (a rate, a count, a year) is read from the live tables.
 */
import {
  cleanNumeric,
  computeQuantiles,
  formatCompactNumber,
  formatCourtDetail,
  formatMeasureValue,
  formatPolicyName,
  formatPolicyRuleValue,
  hasBallotCuring,
  hasSameDayRegistration,
  sumPairedRatio,
} from './analytics.js';
import {
  boolVal,
  buildDreAuditSummary,
  buildStateReportingSummary,
  computeStateMetric,
  getAvailableYearsForMeasure,
  getCountyUniverseForMeasure,
  getMetricFromCounty,
  HIGH_REPORTING_THRESHOLD,
  is50StateOrDc,
  LOW_REPORTING_THRESHOLD,
  MEASURE_SPECS,
  MIN_WAIT_RESPONSES,
  str,
  type CoreStore,
  SURVEY_ITEM_YEAR,
} from './core-store.js';
import { caseSummary } from './case-summaries.js';
import { capitalize, countOf, fractionWords, joinWithLimit, perHundred, perHundredShort, yearSpan } from './narrative.js';
import { QUESTION_BY_SLUG, QUESTIONS } from './questions.js';
import type { FindingDetail, QuestionDetailResponse, QuestionOverview } from './types.js';
import { buildStateTileMap, toCardSummary } from './views.js';

export type Kpis = QuestionDetailResponse['kpis'];

export interface PageConfig {
  /** Drawn on the map of states. Null where no single rate sums up the page. */
  tileMeasure: string | null;
  measureKeys: string[];
  lawPattern: RegExp;
  courtPattern: RegExp;
  sources: (years: string, store: CoreStore) => string[];
  limitations: string[];
  methodNote: string;
}

const CONFIGS: Record<string, PageConfig> = {
  mail: {
    tileMeasure: 'mail_rejection_rate',
    measureKeys: ['mail_rejection_rate', 'mail_return_rate'],
    lawPattern: /^(mail_|permanent_mail_list|drop_boxes|no_witness|ballot_return_assistance)/i,
    courtPattern: /mail|absentee|drop.?box|signature|cure|ballot/i,
    sources: (years) => [
      `Federal election survey (EAVS), Section C, ${years}`,
      'U.S. Postal Service delivery times',
      'State voting rules, year by year',
      'Voting lawsuits',
    ],
    limitations: [
      'States that mail a ballot to every voter get a smaller share back than states where voters ask for one.',
      'Not every county says how many ballots were fixed after a problem.',
    ],
    methodNote:
      'We compare each county with similar counties, meaning about as many voters and about as rural or urban. Then we look at the same state, the county\'s own past, mail delivery times, and the state\'s own files.',
  },
  removals: {
    tileMeasure: 'purge_rate',
    measureKeys: ['purge_rate', 'nonvoting_removal_rate'],
    lawPattern: /^(automatic_registration|same_day_registration|online_registration|no_dpoc|felony_restoration|eric)/i,
    courtPattern: /regist|purge|remov|nvra|list|voter.?roll/i,
    sources: (years) => [
      `Federal election survey (EAVS), Section A, ${years}`,
      'ERIC membership records',
      'Census moves and CDC death records',
      'State voting rules, year by year',
    ],
    limitations: [
      'Federal law makes offices wait two federal elections before removing someone who did not answer an address check. That makes removals come in waves.',
      'States differ in when they mark a voter inactive before taking them off the list.',
    ],
    methodNote:
      'We divide everyone taken off the list by everyone registered. Then we compare that with how many people we would expect to move or die, using Census and CDC records.',
  },
  provisional: {
    tileMeasure: 'provisional_rejection_per_1k',
    measureKeys: ['provisional_rejection_per_1k'],
    lawPattern: /^(voter_id|student_id|same_day_registration|automatic_registration|provisional)/i,
    courtPattern: /provisional|voter id|precinct|same.?day/i,
    sources: (years) => [`Federal election survey (EAVS), Sections E and F, ${years}`, 'State voting rules, year by year'],
    limitations: [
      'Where people can register and vote on the same day, fewer voters need a provisional ballot.',
      'If you vote in the wrong precinct, some states count part of your ballot. Others reject all of it.',
    ],
    methodNote:
      'We divide rejected provisional ballots by all votes cast, for every 1,000 votes, so that places of different sizes can be compared.',
  },
  uocava: {
    tileMeasure: 'uocava_rejection_rate',
    measureKeys: ['uocava_rejection_rate'],
    lawPattern: /^(mail_receipt_deadline|mail_eligibility|uocava)/i,
    courtPattern: /uocava|overseas|military|absentee|deadline/i,
    sources: (years) => [`Federal election survey (EAVS), Section B, ${years}`, 'State voting rules, year by year'],
    limitations: [
      'Many counties get only a few of these ballots, so one or two can change the rate a lot. We show states only.',
      'The survey does not say why a ballot sent out never came back.',
    ],
    methodNote: 'We divide rejected military and overseas ballots by all such ballots sent back, state by state.',
  },
  equipment: {
    tileMeasure: 'voters_per_pollworker',
    measureKeys: ['voters_per_pollworker'],
    lawPattern: /^(audit|recount|equip|machine|rla)/i,
    courtPattern: /machine|equip|audit|recount|hand.?count|tabulat/i,
    sources: (years, store) => [
      `Verified Voting machine inventory, ${store.equipmentYear}`,
      'Verified Voting audit laws',
      `Federal election survey (EAVS), Sections D and F, ${years}`,
      `Survey of the Performance of American Elections (MIT), ${store.waitYear}`,
    ],
    limitations: [
      'Some places keep a machine without a paper record only for voters with disabilities. Most people there use paper.',
      'Wait times are averages. They do not show how long the line was at one polling place at a busy hour.',
    ],
    methodNote:
      'We compare what election offices told the federal survey about their machines with a separate inventory by Verified Voting.',
  },
  missing: {
    tileMeasure: 'reporting_score',
    measureKeys: ['reporting_score'],
    lawPattern: /^$/,
    courtPattern: /certif|record|audit|transparency/i,
    sources: (years) => [
      `Our reporting scorecard, from the federal election survey (EAVS), ${years}`,
      'Our list of known reporting errors',
    ],
    limitations: [
      'A blank in the federal survey does not mean the number does not exist. The state may publish it somewhere else.',
      'The score shows whether a question was answered, not whether the answer was right.',
    ],
    methodNote:
      'We count the survey questions that apply to an office, then the share it answered with a number. Blanks and "not available" lower the score. Questions that don\'t apply are left out.',
  },
};

/** Everything that differs from one page to the next. */
export interface PageSpec {
  slug: string;
  title: string;
  topic: string;
  whyItMatters: string[];
  intro: string;
  kpis: Kpis;
  config: PageConfig;
  findings: FindingDetail[];
  /** How many of the newest rule changes and court cases to list. */
  /** Court cases sent to the page. Every rule change is. */
  caseLimit?: number;
}

/** The national totals each page starts from, over places that reported both numbers. */
export function nationalTotals(store: CoreStore) {
  const yr = store.latestYear;
  const counties = (store.countiesByYear.get(yr) ?? []).filter((c) => is50StateOrDc(store, c.stateAbbr));
  const forStates = (rows: Map<string, Record<string, any>>, year = yr) =>
    Array.from(rows.entries())
      .filter(([k]) => k.startsWith(`${year}:`) && is50StateOrDc(store, k.split(':')[1] ?? ''))
      .map(([, r]) => r);
  const abroad = forStates(store.mart1ByStateYear);
  return {
    yr,
    counties,
    laws: forStates(store.lawPanelByStateYear),
    mail: sumPairedRatio(counties, (c) => c.mailRej, (c) => c.mailRet),
    late: sumPairedRatio(counties, (c) => c.mailRejLate, (c) => c.mailRej),
    removed: sumPairedRatio(counties, (c) => c.removTot, (c) => c.registTot),
    movedOrDied: sumPairedRatio(
      counties,
      (c) => (c.removMoved === null || c.removDeath === null ? null : c.removMoved + c.removDeath),
      (c) => c.removTot,
    ),
    notVoting: sumPairedRatio(counties, (c) => c.removA12e, (c) => c.removTot),
    provisional: sumPairedRatio(counties, (c) => c.provRej, (c) => c.turnoutTot),
    abroadReturned: sumPairedRatio(
      abroad,
      (r) => cleanNumeric(r.eavs_uocava_retrn_tot),
      (r) => cleanNumeric(r.eavs_uocava_trans_tot),
    ),
    abroadRejected: sumPairedRatio(
      abroad,
      (r) => cleanNumeric(r.eavs_uocava_rej_tot),
      (r) => cleanNumeric(r.eavs_uocava_retrn_tot),
    ),
    abroadLate: computeQuantiles(abroad.map((r) => cleanNumeric(r.eavs_uocava_late_rejection_share, { maxRate: 1 })))?.median ?? null,
    dre: buildDreAuditSummary(store),
    reporting: buildStateReportingSummary(store, yr),
  };
}

export type Totals = ReturnType<typeof nationalTotals>;

/** One or two sentences that open a page, built from the national totals. */
function introFor(slug: string, t: Totals, store: CoreStore): string {
  switch (slug) {
    case 'mail':
      return t.mail.rate === null
        ? 'See where voters were more likely to have a mail ballot rejected.'
        : `In ${t.yr}, ${perHundred(t.mail.rate)} mail ballots sent back were not counted. See where voters were more likely to have a ballot rejected, and whether they could fix a problem in time.`;
    case 'removals':
      return t.removed.rate === null
        ? 'See how many people were taken off the voter list, and where.'
        : `In the two years before the ${t.yr} election, ${perHundred(t.removed.rate)} registered voters were taken off the list.` +
            (t.movedOrDied.rate !== null ? ` Of those, ${perHundredShort(t.movedOrDied.rate)} had moved or died.` : '');
    case 'provisional':
      return t.provisional.rate === null
        ? 'See where backup ballots at the polls were not counted.'
        : `In ${t.yr}, ${(t.provisional.rate * 1000).toFixed(1)} provisional ballots were rejected for every 1,000 votes cast. In some places it was many more.`;
    case 'uocava':
      return t.abroadRejected.rate === null
        ? 'See how many ballots from military and overseas voters were counted.'
        : `In ${t.yr}, ${perHundred(t.abroadRejected.rate)} ballots sent back by military and overseas voters were not counted.` +
            (t.abroadLate !== null
              ? ` In the typical state, ${perHundredShort(t.abroadLate)} rejected ballots had arrived too late.`
              : '');
    case 'equipment': {
      const load = computeQuantiles(t.counties.map((c) => c.votersPerPollworker))?.median ?? null;
      const names = t.dre.standaloneStates.map((s) => s.stateName);
      return [
        load !== null ? `In ${t.yr}, the typical county had one poll worker for every ${Math.round(load)} people who voted in person.` : '',
        t.dre.standaloneTotal > 0
          ? `In ${store.equipmentYear}, ${countOf(t.dre.standaloneTotal, 'place')} in ${joinWithLimit(names, 3)} still used machines that keep no paper record.`
          : `In ${store.equipmentYear}, no place relied on machines that keep no paper record.`,
      ]
        .filter(Boolean)
        .join(' ');
    }
    default:
      return (
        (t.reporting.median !== null
          ? `In ${t.yr}, the typical state answered ${Math.round(t.reporting.median * 100)} in every 100 survey questions that apply to it. `
          : '') + 'We never count a blank as zero.'
      );
  }
}

function headlineFor(slug: string, t: Totals): string {
  const none = 'Not reported';
  switch (slug) {
    case 'mail':
      return t.mail.rate !== null ? `${formatMeasureValue(t.mail.rate, 'percent')} rejected in ${t.yr}` : none;
    case 'removals':
      return t.removed.rate !== null ? `${formatMeasureValue(t.removed.rate, 'percent')} taken off, ${t.yr}` : none;
    case 'provisional':
      return t.provisional.rate !== null ? `${(t.provisional.rate * 1000).toFixed(1)} rejected per 1,000 votes in ${t.yr}` : none;
    case 'uocava':
      return t.abroadRejected.rate !== null ? `${formatMeasureValue(t.abroadRejected.rate, 'percent')} rejected in ${t.yr}` : none;
    case 'equipment':
      return `${countOf(t.dre.standaloneTotal, 'place')} without a paper record`;
    default:
      return t.reporting.median !== null ? `Typical state answered ${Math.round(t.reporting.median * 100)}%` : none;
  }
}

/** Every year covered by a question's measures. */
function yearsFor(store: CoreStore, slug: string): string {
  return yearSpan(CONFIGS[slug]!.measureKeys.flatMap((k) => getAvailableYearsForMeasure(store, k)));
}

export function buildQuestionOverviews(store: CoreStore): QuestionOverview[] {
  const totals = nationalTotals(store);
  return QUESTIONS.map((q) => {
    const years = yearsFor(store, q.slug);
    return {
      slug: q.slug,
      title: q.title,
      topic: q.topic,
      shortDesc: q.shortDesc,
      yearSpan: years,
      findingCount: store.findings.filter((f) => f.questionSlug === q.slug).length,
      headlineStat: headlineFor(q.slug, totals),
      sourceLabel: CONFIGS[q.slug]!.sources(years, store)[0]!,
    };
  });
}

function buildKpis(slug: string, t: Totals, store: CoreStore): Kpis {
  const n = (v: number) => v.toLocaleString('en-US');
  const pct = (v: number | null) => (v !== null ? `${Math.round(v * 100)}%` : 'Not reported');
  const states = (count: number) => countOf(count, 'state');

  if (slug === 'mail') {
    return [
      {
        label: 'Mail ballots sent back',
        value: formatCompactNumber(t.mail.denominator),
        detail: `In ${n(t.mail.matchedCount)} counties that reported, ${t.yr}`,
        technical: `${n(t.mail.denominator)} returned (EAVS ${SURVEY_ITEM_YEAR} C1b, where C9a was also reported)`,
      },
      {
        label: 'Mail ballots rejected',
        value: formatCompactNumber(t.mail.numerator),
        detail: t.mail.rate !== null ? `${capitalize(perHundred(t.mail.rate))} sent back` : 'Not reported',
        technical: `${n(t.mail.numerator)} rejected, ${t.mail.rate !== null ? (t.mail.rate * 100).toFixed(2) : 'n/a'}% (EAVS ${SURVEY_ITEM_YEAR} C9a ÷ C1b)`,
      },
      {
        label: 'Arrived too late',
        value: pct(t.late.rate),
        detail: `Of rejected ballots, in ${n(t.late.matchedCount)} counties that gave reasons`,
        technical: `${n(t.late.numerator)} of ${n(t.late.denominator)} (EAVS ${SURVEY_ITEM_YEAR} C9b ÷ C9a)`,
      },
      {
        label: 'States that let voters fix a problem',
        value: states(t.laws.filter((r) => hasBallotCuring(r.tpm_mail_cure)).length),
        detail: `Statewide rule to tell voters and let them fix it, ${t.yr}`,
        technical: 'tpm_mail_cure = notice_and_cure',
      },
    ];
  }
  if (slug === 'removals') {
    const cutoff = `${t.yr}-12-31`;
    const exits = store.ericTimeline
      .map((r) => (r.exit_effective_date ?? '').trim())
      .filter((d) => d && d <= cutoff)
      .map((d) => Number(d.slice(0, 4)));
    const flagged = t.counties.filter((c) => c.excessPurgeFlag).length;
    return [
      {
        label: 'People taken off the list',
        value: formatCompactNumber(t.removed.numerator),
        detail: t.removed.rate !== null ? `${capitalize(perHundred(t.removed.rate))} registered voters` : 'Not reported',
        technical: `${n(t.removed.numerator)} of ${n(t.removed.denominator)} registered (EAVS ${SURVEY_ITEM_YEAR} A12a ÷ A1a)`,
      },
      {
        label: 'Removed for not voting',
        value: formatCompactNumber(t.notVoting.numerator),
        detail: t.notVoting.rate !== null ? `${capitalize(perHundredShort(t.notVoting.rate))} people taken off` : 'Not reported',
        technical: `${n(t.notVoting.numerator)} of ${n(t.notVoting.denominator)} removals (EAVS ${SURVEY_ITEM_YEAR} A12e ÷ A12a)`,
      },
      {
        label: 'States that left ERIC',
        value: states(exits.length),
        detail: exits.length > 0 ? `Stopped sharing voter lists with other states, ${yearSpan(exits)}` : `By the end of ${t.yr}`,
        technical: `Effective exit dates to the end of ${t.yr}, eric_membership_timeline.csv`,
      },
      {
        label: 'Far above expected',
        value: countOf(flagged, 'county', 'counties'),
        detail: 'Removed many more people than we would expect from moves and deaths',
        technical: 'excess_purge_anomaly_flag = true',
      },
    ];
  }
  if (slug === 'provisional') {
    const reporting = t.counties.filter((c) => c.provRej !== null).length;
    return [
      {
        label: 'Provisional ballots rejected',
        value: formatCompactNumber(t.provisional.numerator),
        detail: `In ${n(t.provisional.matchedCount)} counties that reported, ${t.yr}`,
        technical: `${n(t.provisional.numerator)} rejected (EAVS ${SURVEY_ITEM_YEAR} E1d)`,
      },
      {
        label: 'Rejected per 1,000 votes',
        value: t.provisional.rate !== null ? (t.provisional.rate * 1000).toFixed(1) : 'Not reported',
        detail: 'Across the country',
        technical: `${n(t.provisional.numerator)} ÷ ${n(t.provisional.denominator)} votes (EAVS ${SURVEY_ITEM_YEAR} E1d ÷ F1a)`,
      },
      {
        label: 'States with same-day registration',
        value: states(t.laws.filter((r) => hasSameDayRegistration(r.tpm_same_day_registration)).length),
        detail: `People could register and vote on the same day in ${t.yr}`,
        technical: 'tpm_same_day_registration = yes or early_voting_only',
      },
      {
        label: 'Counties that answered',
        value: pct(reporting / Math.max(1, t.counties.length)),
        detail: `${n(reporting)} of ${n(t.counties.length)} counties`,
        technical: 'Share with a value for eavs_prov_rej',
      },
    ];
  }
  if (slug === 'uocava') {
    return [
      {
        label: 'Ballots sent out',
        value: formatCompactNumber(t.abroadReturned.denominator),
        detail: `To military and overseas voters, ${t.yr}`,
        technical: `${n(t.abroadReturned.denominator)} sent, ${t.abroadReturned.matchedCount} of 51 states and D.C. reported (EAVS ${SURVEY_ITEM_YEAR} B5a)`,
      },
      {
        label: 'Ballots sent back',
        value: formatCompactNumber(t.abroadReturned.numerator),
        detail: t.abroadReturned.rate !== null ? `${capitalize(perHundred(t.abroadReturned.rate))} sent out` : 'Not reported',
        technical: `${n(t.abroadReturned.numerator)} returned (EAVS ${SURVEY_ITEM_YEAR} B11a)`,
      },
      {
        label: 'Rejected',
        value: formatMeasureValue(t.abroadRejected.rate, 'percent'),
        detail: `${formatCompactNumber(t.abroadRejected.numerator)} ballots not counted`,
        technical: `${n(t.abroadRejected.numerator)} of ${n(t.abroadRejected.denominator)} returned (EAVS ${SURVEY_ITEM_YEAR} B24a ÷ B11a)`,
      },
      {
        label: 'Arrived too late',
        value: pct(t.abroadLate),
        detail: 'Of rejected ballots, in the typical state',
        technical: 'Median of eavs_uocava_late_rejection_share, 50 states and D.C.',
      },
    ];
  }
  if (slug === 'equipment') {
    const universe = getCountyUniverseForMeasure(store, store.waitYear, 'wait_minutes');
    const wait = computeQuantiles(universe.map((c) => c.waitMinutes))?.median ?? null;
    const list = (rows: Array<{ stateAbbr: string }>) => rows.map((s) => s.stateAbbr).join(', ');
    return [
      {
        label: 'Places without a paper record',
        value: String(t.dre.standaloneTotal),
        detail: `In ${joinWithLimit(t.dre.standaloneStates.map((s) => s.stateName), 3)}, ${store.equipmentYear}`,
        technical: `Verified Voting ${store.equipmentYear}: ${t.dre.standaloneTotal} standalone paperless DRE (${list(t.dre.standaloneStates)}); ${t.dre.hybridTotal} hybrid assistive counted separately (${list(t.dre.hybridStates)})`,
      },
      {
        label: 'States that require an audit',
        value: states(t.laws.filter((r) => Boolean(r.vv_audit_statute_required_flag)).length),
        detail: 'A law requires checking results after the election',
        technical: 'vv_audit_statute_required_flag = true',
      },
      {
        label: 'States that allow or require the strongest audits',
        value: states(t.laws.filter((r) => Boolean(r.vv_rla_authorized_or_required_flag)).length),
        detail: 'Officials call these “risk-limiting audits”',
        technical: 'vv_rla_authorized_or_required_flag = true',
      },
      {
        label: 'Typical wait to vote',
        value: wait !== null ? `${wait.toFixed(1)} min` : 'Not reported',
        detail: `Estimate for the typical county, ${store.waitYear}`,
        technical: `County survey mean where n ≥ ${MIN_WAIT_RESPONSES}, else state estimate; ${n(universe.length)} counties`,
      },
    ];
  }
  const rep = t.reporting;
  const lowPct = Math.round(LOW_REPORTING_THRESHOLD * 100);
  const highPct = Math.round(HIGH_REPORTING_THRESHOLD * 100);
  return [
    {
      label: 'Typical reporting score',
      value: pct(rep.median),
      detail: `Of the survey questions that apply, the share a state answered in ${t.yr}`,
      technical: `Median of 50 states and D.C.; middle half ${pct(rep.p25)}–${pct(rep.p75)}`,
    },
    {
      label: `States at ${highPct}% or higher`,
      value: states(rep.above90Count),
      detail: 'Answered nearly everything',
      technical: `reported_of_applicable_share >= ${HIGH_REPORTING_THRESHOLD}`,
    },
    {
      label: `States below ${lowPct}%`,
      value: states(rep.below80Count),
      detail: `Left more than ${fractionWords(1 - LOW_REPORTING_THRESHOLD)} of the questions unanswered`,
      technical: `reported_of_applicable_share < ${LOW_REPORTING_THRESHOLD}`,
    },
    {
      label: 'Known reporting errors',
      value: String(store.errataRows.length),
      detail: 'Problems we found in the survey, all years',
      technical: 'eavs/assets/upstream_errata.csv',
    },
  ];
}

/** Turns Verified Voting's marking-method labels into plain words. Unknown labels pass through. */
function plainMarkingMethod(label: string): string {
  if (!label) return 'Not recorded';
  return label
    .replace(/Direct recording assistive interface without VVPAT for accessibility/i, 'touchscreens without a paper record for voters with disabilities')
    .replace(/DREs with VVPAT/i, 'Touchscreens with a paper record')
    .replace(/DREs without VVPAT/i, 'Touchscreens without a paper record')
    .replace(/Ballot Marking Devices|BMDs/i, 'Machines that print a ballot')
    .replace(/Hand marked paper ballots/i, 'Paper ballots marked by hand')
    .replace(/; /g, ', plus ')
    .replace(/ and (Machines|Touchscreens)/, (_, w: string) => `, plus ${w.toLowerCase()}`);
}

export function questionPageSpec(store: CoreStore, slug: string): PageSpec | null {
  const config = CONFIGS[slug];
  const meta = QUESTION_BY_SLUG[slug];
  if (!config || !meta) return null;
  const totals = nationalTotals(store);
  return {
    slug,
    title: meta.title,
    topic: meta.topic,
    whyItMatters: meta.whyItMatters,
    intro: introFor(slug, totals, store),
    kpis: buildKpis(slug, totals, store),
    config,
    findings: store.findings.filter((f) => f.questionSlug === slug),
  };
}

export function buildQuestionDetail(store: CoreStore, slug: string): QuestionDetailResponse | null {
  const spec = questionPageSpec(store, slug);
  return spec ? buildPage(store, spec) : null;
}

export function buildPage(store: CoreStore, page: PageSpec): QuestionDetailResponse {
  const { slug, config: cfg } = page;
  const yr = store.latestYear;
  const is50PlusDcKey = (k: string) => k.startsWith(`${yr}:`) && is50StateOrDc(store, k.split(':')[1] ?? '');

  // Measures list with real coverage
  const measures = cfg.measureKeys.map((mk) => {
    const spec = MEASURE_SPECS[mk]!;
    let cov = 0;
    if (spec.levelSupport === 'state') {
      const states = Array.from(store.statesByAbbr.values()).filter((s) => !s.isTerritory);
      const valid = states.filter((s) => computeStateMetric(store, s.abbr, yr, mk).value !== null).length;
      cov = Math.round((valid / Math.max(1, states.length)) * 100);
    } else {
      const universe = getCountyUniverseForMeasure(store, yr, mk);
      const valid = universe.filter((c) => getMetricFromCounty(c, mk).value !== null).length;
      cov = Math.round((valid / Math.max(1, universe.length)) * 100);
    }
    return {
      key: mk,
      plainName: spec.label,
      description: spec.description,
      formula: spec.formula,
      coveragePct: cov,
      source: spec.source,
      eavsItems: spec.eavsItems,
      exploreKey: mk,
    };
  });

  // Laws & court cases filtered from pre-sorted (newest-first) Parquet tables
  const allLawEvents = store.lawEvents.filter((e) => cfg.lawPattern.test(str(e.policy)));
  const lawEvents = allLawEvents
    .map((e) => {
      const abbr = str(e.State_Abbr).toUpperCase();
      const policyKey = str(e.policy);
      return {
        id: str(e.event_id) || `${abbr}-${policyKey}-${str(e.effective_date)}`,
        stateAbbr: abbr,
        stateName: store.statesByAbbr.get(abbr)?.name ?? abbr,
        policy: formatPolicyName(policyKey),
        value: formatPolicyRuleValue(e.value, undefined, policyKey),
        direction: str(e.direction),
        effectiveDate: str(e.effective_date),
        isJudicialOverride: Boolean(e.is_judicial_override),
        ended: store.endedRules.get(str(e.event_id)) ?? '',
        citation: str(e.citation_normalized) || str(e.citation_raw),
        notes: str(e.notes),
      };
    });

  const allCourtCases = store.purcellCases.filter((c) =>
    cfg.courtPattern.test(`${str(c.topics)} ${str(c.case_name)} ${str(c.summary_excerpt)}`),
  );
  const courtCases = allCourtCases
    .slice(0, page.caseLimit ?? 14)
    .map((c) => ({
      id: str(c.case_uid),
      stateAbbr: str(c.State_Abbr).toUpperCase(),
      caseName: str(c.case_name),
      courtName: str(c.court_name),
      year: cleanNumeric(c.Year),
      dateFiled: str(c.date_filed),
      status: formatCourtDetail(null, c.status),
      topics: str(c.topics),
      purcellMentioned: Boolean(c.purcell_mentioned_flag),
      emergencyRelief: Boolean(c.emergency_relief_flag),
      ...caseSummary(c),
    }));

  // Equipment breakdown if slug === 'equipment' (50 states & D.C. only)
  let equipmentBreakdown: QuestionDetailResponse['equipmentBreakdown'];
  if (slug === 'equipment') {
    const methodCounts = new Map<string, number>();
    const mfgCounts = new Map<string, number>();
    const vvStates = store.vvInventory.filter((r) => is50StateOrDc(store, str(r.State_Abbr)));
    const totalJ = vvStates.length;
    for (const r of vvStates) {
      const isAllMail =
        boolVal(r.verifier_all_mail_ballot) === true ||
        /^yes$/i.test(str(r.verifier_all_mail_ballot));
      const method = isAllMail
        ? 'Everyone votes by mail'
        : plainMarkingMethod(str(r.verifier_ed_marking_method));
      methodCounts.set(method, (methodCounts.get(method) ?? 0) + 1);
      const mfg = str(r.verifier_primary_manufacturer) || 'Not recorded or several';
      mfgCounts.set(mfg, (mfgCounts.get(mfg) ?? 0) + 1);
    }
    const markingMethods = Array.from(methodCounts.entries())
      .map(([label, count]) => ({ label, count, sharePct: Math.round((count / Math.max(1, totalJ)) * 1000) / 10 }))
      .sort((a, b) => b.count - a.count)
      .slice(0, 6);
    const manufacturers = Array.from(mfgCounts.entries())
      .map(([label, count]) => ({ label, count, sharePct: Math.round((count / Math.max(1, totalJ)) * 1000) / 10 }))
      .sort((a, b) => b.count - a.count)
      .slice(0, 6);
    const paperlessDiscrepancies = buildDreAuditSummary(store).notableRows.slice(0, 12);

    const auditStatesCount = Array.from(store.lawPanelByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && Boolean(r.vv_audit_statute_required_flag),
    ).length;
    const rlaStatesCount = Array.from(store.lawPanelByStateYear.entries()).filter(
      ([k, r]) => is50PlusDcKey(k) && Boolean(r.vv_rla_authorized_or_required_flag),
    ).length;

    equipmentBreakdown = {
      year: store.equipmentYear,
      totalJurisdictions: totalJ,
      markingMethods,
      manufacturers,
      auditStatesCount,
      rlaStatesCount,
      paperlessDiscrepancies,
    };
  }

  const years = yearSpan(cfg.measureKeys.flatMap((k) => getAvailableYearsForMeasure(store, k)));
  return {
    slug,
    title: page.title,
    topic: page.topic,
    plainIntro: page.intro,
    whyItMatters: page.whyItMatters,
    yearSpan: years,
    latestYear: yr,
    kpis: page.kpis,
    findings: page.findings.map(toCardSummary),
    tileMap: cfg.tileMeasure ? buildStateTileMap(store, yr, cfg.tileMeasure) : null,
    measures,
    lawsAndCourts: {
      lawEventTotal: allLawEvents.length,
      courtCaseTotal: allCourtCases.length,
      lawEvents,
      courtCases,
    },
    equipmentBreakdown,
    about: {
      sources: cfg.sources(years, store),
      limitations: cfg.limitations,
      methodNote: cfg.methodNote,
    },
  };
}
