/**
 * Builds the findings from the live tables.
 *
 * A check is a comparison with a separate record or another place, and it can come out either
 * way. How completely an office answered, what state law says and how the machines work are not
 * checks: they are listed as context and never raise the count.
 */
import {
  classifyStateTrajectory,
  classifyVsPeers,
  cleanNumeric,
  computePeerBucket,
  computeQuantiles,
  erratumMatchesPlace,
  formatCompactNumber,
  formatMeasureValue,
  formatWilsonCI,
  hasBallotCuring,
  hasSameDayRegistration,
  isMaterialPartialCounty,
  resolveWaitTimeEstimate,
  wilsonInterval,
} from './analytics.js';
import {
  buildDreAuditSummary,
  buildStateReportingSummary,
  computeStateMetric,
  getMetricFromCounty,
  is50StateOrDc,
  LOW_REPORTING_THRESHOLD,
  MEASURE_SPECS,
  SURVEY_ITEM_YEAR,
  type CoreStore,
  type CountyYearRecord,
} from './core-store.js';
import type { MailReason } from './mail-reasons.js';
import {
  capitalize,
  changeDirection,
  countOf,
  fractionWords,
  joinWithLimit,
  joinWords,
  makeCheck,
  perHundred,
  perHundredShort,
  timesAsOften,
  yearSpan,
} from './narrative.js';
import { QUESTION_BY_SLUG } from './questions.js';
import { questionPath, TOPIC_BY_SLUG, topicOfQuestion, type TopicMeta } from './topics.js';
import type {
  CheckItem,
  ContextNote,
  FindingAction,
  FindingDetail,
  PeerComparison,
  StateMultipleItem,
  TimeSeriesPoint,
} from './types.js';

/**
 * The method's cut-offs, in one place. Sentences that mention a cut-off read it from here.
 */
export const FINDING_RULES = {
  /** Earlier elections used as a place's own past. */
  historyElections: 4,
  /** Elections drawn on a pattern chart. */
  patternElections: 5,
  /** How far above similar counties a place must be, in robust standard deviations. */
  unusualSpread: 1.5,
  /** A change smaller than this share of the earlier value counts as "about the same". */
  sameAsBefore: 0.15,
  /** A median gap between two groups of states smaller than this counts as no gap. */
  groupTolerance: 0.0025,
  /** A year is charted only if at least this share of places reported the measure. */
  minYearCoverage: 0.5,
  /** Offices that answered less than this share of the survey can't have a finding. */
  minReportingScore: 0.75,
  /** Most places named per question, from different states. */
  maxPlacesPerQuestion: 2,
  /** A pattern is shown only when at least this many checks agree. */
  minPatternChecks: 2,
  /** Overlap needed before two machine inventories count as naming the same places. */
  inventoryOverlap: 0.8,
} as const;

/** How big a county's numbers must be before it can be a finding, and what counts as unusual. */
export const PLACE_LIMITS = {
  /** Counts are mail ballots sent back. */
  mail_rejection_rate: { minBase: 5000, minEvents: 250, minBaseForPeers: 500, maxPlausible: 0.35, minGap: 0.01 },
  /** Counts are registered voters. */
  purge_rate: { minBase: 25_000, minEvents: 1500, minBaseForPeers: 5000, maxPlausible: 0.45, minGap: 0.02 },
  /** Counts are votes cast. The rate is per 1,000 votes. */
  provisional_rejection_per_1k: { minBase: 20_000, minEvents: 100, minBaseForPeers: 5000, maxPlausible: 150, minGap: 1.5 },
  /** Counts are Election Day polling places. Events are people who voted at them that day. */
  voters_per_polling_place: { minBase: 10, minEvents: 20_000, minBaseForPeers: 3, maxPlausible: 10_000, minGap: 200 },
} as const;

export const KIND_LABEL = { place: 'One place stands out', pattern: 'Seen across states' } as const;

const ELECTION_OFFICE_LINK = {
  label: 'Find your election office',
  href: 'https://www.usa.gov/state-election-office',
};

/** The page a finding belongs to: one of the older question pages, or a topic. */
function pageOf(slug: string): { slug: string; title: string; shortDesc: string; path: string; topic: TopicMeta } {
  const question = QUESTION_BY_SLUG[slug];
  if (question) return { ...question, path: questionPath(slug), topic: topicOfQuestion(slug) };
  const topic = TOPIC_BY_SLUG[slug];
  if (!topic) throw new Error(`No page called "${slug}"`);
  return { slug, title: topic.title, shortDesc: topic.shortDesc, path: `/topics/${slug}`, topic };
}

type Metric = keyof typeof PLACE_LIMITS;

const valueOf = (c: CountyYearRecord, key: string): number | null => getMetricFromCounty(c, key).value;
const bucketOf = (c: CountyYearRecord) =>
  computePeerBucket(c.groupVoters, c.ruralPct, { isStatisticalCountyRollup: c.isStatisticalCountyRollup });
const stateNameOf = (store: CoreStore, abbr: string) => store.statesByAbbr.get(abbr)?.name ?? abbr;
const isPresent = (v: number | null): v is number => v !== null;
const median = (vals: Array<number | null>): number | null => computeQuantiles(vals)?.median ?? null;

/** Years, oldest first, in which enough counties reported the measure to draw a fair band. */
function chartYears(store: CoreStore, key: string): number[] {
  return [...store.availableYears]
    .filter((yr) => {
      const rows = store.countiesByYear.get(yr) ?? [];
      const reported = rows.filter((r) => valueOf(r, key) !== null).length;
      return rows.length > 0 && reported / rows.length >= FINDING_RULES.minYearCoverage;
    })
    .sort((a, b) => a - b);
}

interface PlaceContext {
  c: CountyYearRecord;
  value: number;
  bucketLabel: string;
  cmp: PeerComparison;
  stateName: string;
  peersNow: CountyYearRecord[];
  priorYear: number | null;
}

interface PlaceRule {
  questionSlug: string;
  idPrefix: string;
  measure: Metric;
  /** Smallest volume that gives a steady rate. */
  minBase: number;
  minEvents: number;
  minBaseForPeers: number;
  /** Rates above this are almost always reporting mistakes, so they are left out. */
  maxPlausible: number;
  minGap: number;
  title: (p: PlaceContext) => string;
  sentence: (p: PlaceContext) => string;
  detail: (p: PlaceContext) => string;
  /** Opens the first check, e.g. "Mail ballots were rejected more often than". */
  higherThan: string;
  extraChecks: (p: PlaceContext) => CheckItem[];
  context: (p: PlaceContext) => ContextNote[];
  unknowns: string[];
  advice: (p: PlaceContext) => FindingAction;
  glossary: Array<{ term: string; plain: string; officialCode?: string }>;
}

/** Says a value of the measure in words, for a sentence that compares two of them. */
function sayRate(value: number, key: Metric): string {
  switch (key) {
    case 'provisional_rejection_per_1k':
      return `${value.toFixed(1)} in every 1,000 votes`;
    case 'voters_per_polling_place':
      return `${Math.round(value).toLocaleString('en-US')} voters for each polling place`;
    default:
      return perHundredShort(value);
  }
}

/** Checks every place finding gets: similar counties, the same state, and its own past. */
function commonChecks(store: CoreStore, rule: PlaceRule, p: PlaceContext): CheckItem[] {
  const { c, value, cmp } = p;
  const unit = MEASURE_SPECS[rule.measure]!.unit;
  const fmt = (v: number | null) => formatMeasureValue(v, unit);

  const sameState = (store.countiesByYear.get(c.year) ?? [])
    .filter((o) => o.stateAbbr === c.stateAbbr && o.fips !== c.fips)
    .map((o) => valueOf(o, rule.measure))
    .filter(isPresent);
  const stateQ = sameState.length >= 5 ? computeQuantiles(sameState) : null;

  const past = (store.countyHistoryByFips.get(c.fips) ?? [])
    .filter((h) => h.year < c.year && valueOf(h, rule.measure) !== null)
    .sort((a, b) => b.year - a.year)
    .slice(0, FINDING_RULES.historyElections);
  const pastMedian = median(past.map((h) => valueOf(h, rule.measure)));
  const pastSpan = yearSpan(past.map((h) => h.year));
  const change = pastMedian === null ? null : changeDirection(pastMedian, value, FINDING_RULES.sameAsBefore);

  return [
    makeCheck(
      'similar-counties',
      'Federal election survey, similar counties',
      cmp.status === 'higher',
      cmp.peerMedian === null
        ? 'Too few similar counties answered to compare.'
        : `${rule.higherThan} in similar counties. The typical one had ${sayRate(cmp.peerMedian, rule.measure)}.`,
      `${fmt(value)} vs median ${fmt(cmp.peerMedian)} (middle half ${fmt(cmp.peerP25)}–${fmt(cmp.peerP75)}, n=${cmp.peerCount}, z=${cmp.zScore?.toFixed(2) ?? 'n/a'}).`,
    ),
    makeCheck(
      'same-state',
      `Other ${p.stateName} counties, under the same state rules`,
      stateQ === null ? null : value > stateQ.p75,
      stateQ === null
        ? `Too few other ${p.stateName} counties answered to compare.`
        : value > stateQ.p75
          ? `Higher than at least three in four other ${p.stateName} counties, which follow the same state rules.`
          : `Not unusual for ${p.stateName}. The typical county there had ${sayRate(stateQ.median, rule.measure)}.`,
      stateQ === null
        ? `n=${sameState.length} other counties reported.`
        : `${fmt(value)} vs state median ${fmt(stateQ.median)}, 75th percentile ${fmt(stateQ.p75)} (n=${stateQ.count}).`,
    ),
    makeCheck(
      'own-past',
      past.length > 0 ? `This county's own past, ${pastSpan}` : "This county's own past",
      change === null ? null : change === 'rose',
      pastMedian === null || change === null
        ? 'No earlier election was reported, so we cannot compare with the past.'
        : `${change === 'rose' ? 'It rose' : change === 'fell' ? 'It fell' : 'It stayed about the same'} compared with ${pastSpan}, when it was typically ${sayRate(pastMedian, rule.measure)}.`,
      `Median of ${countOf(past.length, 'earlier election')}: ${fmt(pastMedian)}.`,
    ),
  ];
}

function reportingNote(c: CountyYearRecord): ContextNote[] {
  if (c.reportingPct === null) return [];
  return [
    {
      id: 'reporting',
      source: 'Reporting score',
      plainSummary: `This office answered ${Math.round(c.reportingPct * 100)} in every 100 survey questions that apply to it.`,
      technicalDetail: `reported_of_applicable_share=${formatMeasureValue(c.reportingPct, 'score')}, tier=${c.reportingTier ?? 'n/a'}.`,
    },
  ];
}

/** Rejection reasons the county itself gave, largest first, each as a share of its rejected ballots. */
function mailReasons(c: CountyYearRecord): Array<MailReason & { share: number }> {
  if (!c.mailRej || !c.mailRejReasons) return [];
  return c.mailRejReasons.filter((r) => r.count > 0).map((r) => ({ ...r, share: Math.min(1, r.count / c.mailRej!) }));
}

/** Names the largest reason. When that is a catch-all, says so and gives the largest one that explains something. */
function topReasonSentence(c: CountyYearRecord): string {
  const reasons = mailReasons(c);
  const top = reasons[0];
  if (!top) return '';
  if (top.specific) return `The most common reason the county gave: ${perHundred(top.share)} rejected ballots ${top.clause}.`;
  const named = reasons.find((r) => r.specific);
  return (
    `${capitalize(perHundred(top.share))} rejected ballots ${top.clause}.` +
    (named ? ` The most common single reason: ${perHundred(named.share)} ${named.clause}.` : '')
  );
}

/** What a voter can do about the county's largest reason. */
function mailTip(c: CountyYearRecord): string {
  const top = mailReasons(c).find((r) => r.specific);
  if (top?.key === 'late') return 'send it back early, or return it in person';
  if (top?.key === 'no-document' || /\b(id|identification)\b/i.test(top?.key ?? '')) {
    return 'fill in every ID number and enclose every document the envelope asks for';
  }
  if (!top || top.key === 'unsigned' || top.key === 'mismatch' || /signature/.test(top.key)) {
    return 'sign the envelope the way you signed your registration';
  }
  return 'follow every step on the envelope, and sign it the way you signed your registration';
}

/** How many reasons a finding lists in a sentence. The numbers below it list them all. */
const REASONS_LISTED = 4;

function mailRule(store: CoreStore): PlaceRule {
  const latest = store.countiesByYear.get(store.latestYear) ?? [];
  const postal = computeQuantiles(latest.map((c) => c.uspsOnTimePct));
  const lawFor = (abbr: string) => store.lawPanelByStateYear.get(`${store.latestYear}:${abbr}`);

  return {
    questionSlug: 'mail',
    idPrefix: 'mail',
    measure: 'mail_rejection_rate',
    ...PLACE_LIMITS.mail_rejection_rate,
    higherThan: 'Mail ballots were rejected more often than',
    title: (p) => `${p.c.countyName} rejected mail ballots ${timesAsOften(p.value, p.cmp.peerMedian)} similar counties`,
    sentence: (p) =>
      `In ${p.c.year}, ${perHundred(p.value)} mail ballots returned in ${p.c.countyName}, ${p.stateName} were not counted.` +
      (p.cmp.peerMedian !== null ? ` In similar counties, it was ${perHundred(p.cmp.peerMedian)}.` : ''),
    detail: ({ c }) => topReasonSentence(c),
    extraChecks: (p) => {
      const { c } = p;
      const before = (store.countyHistoryByFips.get(c.fips) ?? [])
        .filter((h) => h.year < c.year && h.mailCureSuccess !== null)
        .sort((a, b) => b.year - a.year)[0];
      const peerFix = median(p.peersNow.map((o) => o.mailCureSuccess));
      const fixBase = before?.mailCureSuccess ?? peerFix;
      const fixDir =
        c.mailCureSuccess === null || fixBase === null
          ? null
          : changeDirection(fixBase, c.mailCureSuccess, FINDING_RULES.sameAsBefore);
      const slow = c.uspsOnTimePct === null || !postal ? null : c.uspsOnTimePct < postal.p25;
      const adminMatch =
        c.stateAdminMailRejRate === null || p.cmp.peerMedian === null
          ? null
          : c.stateAdminMailRejRate > p.cmp.peerMedian;
      const than = before ? `in ${before.year}` : 'in similar counties';

      return [
        makeCheck(
          'ballots-fixed',
          'Federal election survey, ballot-fixing questions',
          fixDir === null ? null : fixDir === 'fell',
          c.mailCureSuccess === null || fixBase === null || fixDir === null
            ? 'The county did not report how many voters fixed a problem with their ballot.'
            : `${fixDir === 'fell' ? 'Fewer' : fixDir === 'rose' ? 'More' : 'About as many'} voters with a ballot problem got it fixed ${fixDir === 'steady' ? 'as' : 'than'} ${than}: ${perHundredShort(c.mailCureSuccess)}, compared with ${perHundredShort(fixBase)}.`,
          `eavs_mail_cure_success_rate=${formatMeasureValue(c.mailCureSuccess, 'percent')} vs ${formatMeasureValue(fixBase, 'percent')} (${before ? `same county, ${before.year}` : 'similar-county median'}).`,
        ),
        makeCheck(
          'postal',
          'U.S. Postal Service delivery times',
          slow,
          c.uspsOnTimePct === null || !postal || slow === null
            ? 'No Postal Service delivery score covers this county.'
            : slow
              ? `Mail here was on time less often than in three out of four counties: ${perHundredShort(c.uspsOnTimePct)} pieces.`
              : `Mail delivery here was not unusually slow: ${perHundredShort(c.uspsOnTimePct)} pieces arrived on time.`,
          `usps_spm_on_time_pct=${c.uspsOnTimePct !== null ? `${(c.uspsOnTimePct * 100).toFixed(2)}%` : 'n/a'}; county 25th percentile ${postal ? `${(postal.p25 * 100).toFixed(2)}%` : 'n/a'}.`,
        ),
        makeCheck(
          'state-records',
          'State mail ballot files',
          adminMatch,
          c.stateAdminMailRejRate === null || adminMatch === null
            ? `We have no separate state file of mail ballots for this county.`
            : `${p.stateName}'s own mail ballot file ${adminMatch ? 'also shows a higher rate than similar counties' : 'does not show a higher rate than similar counties'}: ${perHundred(c.stateAdminMailRejRate)}.`,
          `state_admin_mail_rejection_rate=${formatMeasureValue(c.stateAdminMailRejRate, 'percent')}.`,
        ),
      ];
    },
    context: ({ c, stateName }) => {
      const law = lawFor(c.stateAbbr);
      const notes: ContextNote[] = [];
      if (law?.tpm_mail_cure) {
        const days = cleanNumeric(law.tpm_mail_cure_days);
        notes.push({
          id: 'fix-rule',
          source: 'State law',
          plainSummary: hasBallotCuring(law.tpm_mail_cure)
            ? `In ${c.year}, ${stateName} voters could be told about a ballot problem and had ${days ? countOf(Math.round(days), 'day') : 'time'} to fix it.`
            : `In ${c.year}, ${stateName} had no statewide rule giving voters a chance to fix a problem with their ballot.`,
          technicalDetail: `tpm_mail_cure=${String(law.tpm_mail_cure)}, tpm_mail_cure_days=${days ?? 'n/a'}.`,
        });
      }
      const reasons = mailReasons(c);
      if (reasons.length > 0) {
        notes.push({
          id: 'reasons',
          source: 'Reasons the county reported',
          plainSummary: `Of the rejected ballots, ${joinWords(reasons.slice(0, REASONS_LISTED).map((r) => `${perHundredShort(r.share)} ${r.clause}`))}.`,
          technicalDetail: `${reasons.map((r) => `${r.item ? `${r.item} ` : ''}${r.key.replace('own:', '')} ${r.count.toLocaleString('en-US')}`).join(', ')}, of ${c.mailRej?.toLocaleString('en-US')} rejected (C9a). EAVS ${SURVEY_ITEM_YEAR} question numbers.`,
        });
      }
      return notes;
    },
    unknowns: [
      'Why each ballot was rejected, beyond the reasons the county reported.',
      "Every lost vote. Some voters who ask for a mail ballot never send it back, and they aren't counted here.",
      'Whether a voter whose ballot was rejected went on to vote another way.',
    ],
    advice: (p) => {
      const canFix = hasBallotCuring(lawFor(p.c.stateAbbr)?.tpm_mail_cure);
      return {
        heading: 'What can I do?',
        body: `If you vote by mail here: ${mailTip(p.c)}, and track your ballot so you hear about a problem ${canFix ? 'in time to fix it' : 'as soon as you can'}. Your election office can tell you how.`,
        links: [ELECTION_OFFICE_LINK],
      };
    },
    glossary: [
      { term: 'Rejected', plain: 'The ballot came back but was not counted.', officialCode: `EAVS ${SURVEY_ITEM_YEAR}, C9a ÷ C1b` },
      {
        term: 'Fix a ballot problem',
        plain: 'Some states tell you about a problem, like a missing signature, so you can correct it. Officials call this “curing.”',
      },
    ],
  };
}

function removalsRule(store: CoreStore): PlaceRule {
  return {
    questionSlug: 'removals',
    idPrefix: 'removals',
    measure: 'purge_rate',
    ...PLACE_LIMITS.purge_rate,
    higherThan: 'Voters were taken off the list more often than',
    title: (p) => `${p.c.countyName} took voters off its list ${timesAsOften(p.value, p.cmp.peerMedian)} similar counties`,
    sentence: (p) =>
      `In the two years before the ${p.c.year} election, ${p.c.countyName}, ${p.stateName} took ${perHundred(p.value)} registered voters off its list.` +
      (p.cmp.peerMedian !== null ? ` In similar counties, it was ${perHundred(p.cmp.peerMedian)}.` : ''),
    detail: ({ c }) =>
      c.purgeChurnRatio !== null
        ? `That is about ${c.purgeChurnRatio.toFixed(1)} times what we would expect from people moving or dying.`
        : '',
    extraChecks: (p) => {
      const { c } = p;
      const peerNoVote = computeQuantiles(p.peersNow.map((o) => o.a12eRate));
      const ratioQ = computeQuantiles(p.peersNow.map((o) => o.purgeChurnRatio));
      const aboveChurn = c.purgeChurnRatio === null || !ratioQ ? null : c.purgeChurnRatio > Math.max(1, ratioQ.p75);
      const noVoteHigh = c.a12eRate === null || !peerNoVote ? null : c.a12eRate > peerNoVote.p75;
      return [
        makeCheck(
          'expected-moves',
          'Census and death records',
          aboveChurn,
          c.purgeChurnRatio === null || !ratioQ
            ? 'We have no estimate of how many voters here moved or died.'
            : `Removals were about ${c.purgeChurnRatio.toFixed(1)} times what we would expect from people moving or dying. In the typical similar county, it was ${ratioQ.median.toFixed(1)} times.`,
          `purge_vs_expected_churn_ratio=${c.purgeChurnRatio?.toFixed(2) ?? 'n/a'}, expected rate ${formatMeasureValue(c.expectedChurnRate, 'percent')}, similar-county 75th percentile ${ratioQ?.p75.toFixed(2) ?? 'n/a'}.`,
        ),
        makeCheck(
          'not-voting',
          'Federal election survey, removals for not voting',
          noVoteHigh,
          c.a12eRate === null || !peerNoVote
            ? 'The county did not say how many people were removed for not voting.'
            : `${capitalize(perHundred(c.a12eRate))} registered voters were removed for not voting, compared with ${perHundredShort(peerNoVote.median)} in similar counties.`,
          `A12e ÷ A1a = ${formatMeasureValue(c.a12eRate, 'percent')} (${formatCompactNumber(c.removA12e)} people); similar-county 75th percentile ${formatMeasureValue(peerNoVote?.p75 ?? null, 'percent')}.`,
        ),
      ];
    },
    context: () => [],
    unknowns: [
      'Whether anyone was taken off by mistake. The records count removals, not errors.',
      'Whether people who were removed signed up again later.',
      'Whether the office was catching up on work it had put off in an earlier year.',
    ],
    advice: (p) => ({
      heading: 'What can I do?',
      body: `If you live in ${p.c.countyName}: check that you are still registered well before the next election, and answer any address card your election office mails you.`,
      links: [ELECTION_OFFICE_LINK],
    }),
    glossary: [
      {
        term: 'Taken off the voter list',
        plain: 'No longer registered at that address. The usual reasons are a move, a death, or not voting after a mailed address check.',
        officialCode: `EAVS ${SURVEY_ITEM_YEAR}, A12a ÷ A1a`,
      },
      {
        term: 'Removed for not voting',
        plain: 'Taken off after not answering a mailed address check and not voting in two federal elections.',
        officialCode: `EAVS ${SURVEY_ITEM_YEAR}, A12e`,
      },
    ],
  };
}

function provisionalRule(store: CoreStore): PlaceRule {
  return {
    questionSlug: 'provisional',
    idPrefix: 'provisional',
    measure: 'provisional_rejection_per_1k',
    ...PLACE_LIMITS.provisional_rejection_per_1k,
    higherThan: 'Provisional ballots were rejected more often than',
    title: (p) => `${p.c.countyName} rejected provisional ballots ${timesAsOften(p.value, p.cmp.peerMedian)} similar counties`,
    sentence: (p) =>
      `In ${p.c.year}, ${p.c.countyName}, ${p.stateName} rejected about ${Math.max(1, Math.round(p.value))} provisional ballots for every 1,000 votes cast.` +
      (p.cmp.peerMedian !== null ? ` In similar counties, it was ${p.cmp.peerMedian.toFixed(1)}.` : ''),
    detail: ({ c }) => (c.provRej !== null ? `That is ${countOf(Math.round(c.provRej), 'ballot')}.` : ''),
    extraChecks: (p) => {
      const { c, priorYear } = p;
      const before = priorYear === null ? undefined : store.countyYearMap.get(`${priorYear}:${c.fips}`);
      const beforeValue = before?.provRejPer1k ?? null;
      const peersBefore = (store.countiesByYear.get(priorYear ?? -1) ?? []).filter(
        (o) => o.fips !== c.fips && bucketOf(o).label === p.bucketLabel,
      );
      const q = computeQuantiles(peersBefore.map((o) => o.provRejPer1k));
      const agrees = beforeValue === null || !q ? null : beforeValue > q.p75;
      return [
        makeCheck(
          'election-before',
          priorYear === null ? 'The election before' : `Similar counties in ${priorYear}`,
          agrees,
          beforeValue === null || !q || agrees === null
            ? 'The election before was not reported, so this could be a one-time result.'
            : agrees
              ? `It was also higher than at least three in four similar counties in ${priorYear}, so this is not a one-time result.`
              : `In ${priorYear} it was not unusual, so this could be a one-time result.`,
          `${priorYear ?? 'n/a'}: ${formatMeasureValue(beforeValue, 'per1k')} vs similar-county 75th percentile ${formatMeasureValue(q?.p75 ?? null, 'per1k')}.`,
        ),
      ];
    },
    context: ({ c, stateName }) => {
      const law = store.lawPanelByStateYear.get(`${c.year}:${c.stateAbbr}`)?.tpm_same_day_registration;
      if (law === null || law === undefined || law === '') return [];
      return [
        {
          id: 'same-day',
          source: 'State law',
          plainSummary: hasSameDayRegistration(law)
            ? `${stateName} let people register and vote on the same day in ${c.year}, which usually means fewer provisional ballots.`
            : `${stateName} did not let people register and vote on the same day in ${c.year}. Places without that rule often use more provisional ballots.`,
          technicalDetail: `tpm_same_day_registration=${String(law)}.`,
        },
      ];
    },
    unknowns: [
      'Why each ballot was rejected. This page counts them but does not list reasons.',
      'What share of provisional ballots were rejected. This rate compares them with all votes cast.',
      'How poll workers decide to hand one out. States have different rules for that.',
    ],
    advice: (p) => ({
      heading: 'What can I do?',
      body: `If you vote in ${p.c.countyName}: check your registration and your polling place before you go. If you are given a provisional ballot, ask how to find out whether it counted.`,
      links: [ELECTION_OFFICE_LINK],
    }),
    glossary: [
      {
        term: 'Provisional ballot',
        plain: "The ballot you get when your name or eligibility can't be confirmed at the polls. It is checked after Election Day.",
        officialCode: `EAVS ${SURVEY_ITEM_YEAR}, E1d ÷ F1a`,
      },
    ],
  };
}

function pollingRule(store: CoreStore): PlaceRule {
  const typicalWait = median((store.countiesByYear.get(store.waitYear) ?? []).map((c) => c.waitMinutes));
  return {
    questionSlug: 'polling-places',
    idPrefix: 'polling',
    measure: 'voters_per_polling_place',
    ...PLACE_LIMITS.voters_per_polling_place,
    higherThan: 'Each polling place served more voters than',
    title: (p) => {
      const ratio = p.cmp.peerMedian ? p.value / p.cmp.peerMedian : null;
      const times = ratio !== null && ratio >= 1.75 ? `about ${Number(ratio.toFixed(1))} times as many voters as` : 'more voters than';
      return `Each polling place in ${p.c.countyName} served ${times} in similar counties`;
    },
    sentence: (p) =>
      `On Election Day ${p.c.year}, ${p.c.countyName}, ${p.stateName} had ${sayRate(p.value, 'voters_per_polling_place')}.` +
      (p.cmp.peerMedian !== null ? ` In similar counties, it was about ${Math.round(p.cmp.peerMedian).toLocaleString('en-US')}.` : ''),
    detail: ({ c }) => (c.voteCenters ? 'Voters here could go to any polling place in the county.' : ''),
    extraChecks: (p) => {
      const { c } = p;
      const before = (store.countyHistoryByFips.get(c.fips) ?? [])
        .filter((h) => h.year < c.year && h.pollingPlaces !== null)
        .sort((a, b) => b.year - a.year)[0];
      const now = c.pollingPlaces;
      // One or two fewer is ordinary. A tenth fewer is a real cut.
      const cut = !before || before.pollingPlaces === null || now === null ? null : now <= before.pollingPlaces * 0.9;
      const workers = computeQuantiles(p.peersNow.map((o) => o.votersPerPollworker));
      const stretched = c.votersPerPollworker === null || !workers ? null : c.votersPerPollworker > workers.p75;
      const row = c.year === store.waitYear ? store.waitMrpByFips.get(c.fips) : undefined;
      const wait = row ? resolveWaitTimeEstimate(row) : null;
      // The state's estimate says nothing about this county, so only a county's own answers count.
      const ownWait = wait && wait.source === 'spae_direct' ? wait.minutes : null;
      const slow = ownWait === null || typicalWait === null ? null : ownWait > typicalWait;
      return [
        makeCheck(
          'fewer-places',
          'Federal election survey, number of polling places',
          cut,
          cut === null || !before
            ? 'The county did not report how many polling places it had before.'
            : `The county had ${countOf(now ?? 0, 'polling place')}, ${now! < before.pollingPlaces! ? 'down from' : now === before.pollingPlaces ? 'the same as' : 'up from'} ${before.pollingPlaces!.toLocaleString('en-US')} in ${before.year}.`,
          `eavs_pollplace_ed: ${before ? `${before.pollingPlaces} (${before.year})` : 'n/a'}, ${now ?? 'n/a'} (${c.year}).`,
        ),
        makeCheck(
          'poll-workers',
          'Federal election survey, poll workers',
          stretched,
          c.votersPerPollworker === null || !workers
            ? 'The county did not report how many poll workers it had.'
            : `${stretched ? 'Poll workers were stretched too' : 'Poll workers were not unusually stretched'}: one for every ${Math.round(c.votersPerPollworker)} voters, compared with ${Math.round(workers.median)} in the typical similar county.`,
          `eavs_voters_per_pollworker=${c.votersPerPollworker?.toFixed(1) ?? 'n/a'}; similar-county 75th percentile ${workers?.p75.toFixed(1) ?? 'n/a'}.`,
        ),
        makeCheck(
          'waits',
          'National voter survey, wait times',
          slow,
          ownWait === null || typicalWait === null
            ? 'Too few voters here answered the national survey to say how long they waited.'
            : `Voters here said they waited about ${Math.round(ownWait)} minutes. The typical county: ${Math.round(typicalWait)}.`,
          `SPAE county mean ${ownWait?.toFixed(1) ?? 'n/a'} min; county median ${typicalWait?.toFixed(1) ?? 'n/a'} min.`,
        ),
      ];
    },
    context: ({ c }) =>
      c.voteCenters
        ? [
            {
              id: 'vote-centers',
              source: 'Vote centers',
              plainSummary: 'This county appears to use vote centers. Those are larger, and each one is meant to serve more people.',
              technicalDetail: 'vote_center_indicator=true (many precincts for each polling place).',
            },
          ]
        : [],
    unknowns: [
      'Polling places come in different sizes. A large one with many check-in tables can serve more voters without a line.',
      'We do not know how voters spread out over the day or between polling places.',
      'Where there is little early or mail voting, more people have to vote on Election Day itself.',
    ],
    advice: (p) => ({
      heading: 'What can I do?',
      body: 'Polling places can change between elections. Check yours before you go, and ask the election office how places are chosen.',
      links: [ELECTION_OFFICE_LINK, { label: `See other counties in ${p.stateName}`, href: `/places/${p.c.stateAbbr.toLowerCase()}?measure=voters_per_polling_place` }],
    }),
    glossary: [
      { term: 'Vote center', plain: 'A polling place that any voter in the county can use, instead of one tied to a home address.' },
    ],
  };
}

function buildPlaceFindings(store: CoreStore, rule: PlaceRule): FindingDetail[] {
  const year = store.latestYear;
  const spec = MEASURE_SPECS[rule.measure]!;
  const question = pageOf(rule.questionSlug);
  const counties = (store.countiesByYear.get(year) ?? []).filter((c) => is50StateOrDc(store, c.stateAbbr));
  const priorYear = store.availableYears.find((y) => y < year) ?? null;

  const peersByBucket = new Map<string, CountyYearRecord[]>();
  for (const c of counties) {
    const m = getMetricFromCounty(c, rule.measure);
    if (m.value === null || (m.denominator ?? 0) < rule.minBaseForPeers) continue;
    const key = bucketOf(c).bucketKey;
    peersByBucket.set(key, [...(peersByBucket.get(key) ?? []), c]);
  }

  const candidates = counties
    .flatMap((c) => {
      const m = getMetricFromCounty(c, rule.measure);
      if (
        isMaterialPartialCounty(c) ||
        m.value === null ||
        (m.denominator ?? 0) < rule.minBase ||
        (m.numerator ?? 0) < rule.minEvents ||
        m.value > rule.maxPlausible ||
        (c.reportingPct !== null && c.reportingPct < FINDING_RULES.minReportingScore)
      ) {
        return [];
      }
      // Places with a known reporting error in this measure and year are left out.
      const flagged = (store.errataByState.get(c.stateAbbr) ?? []).some((e) =>
        erratumMatchesPlace(e, { stateAbbr: c.stateAbbr, fips: c.fips, year, measureKey: rule.measure }),
      );
      if (flagged) return [];

      const bucket = bucketOf(c);
      const peersNow = (peersByBucket.get(bucket.bucketKey) ?? []).filter((o) => o.fips !== c.fips);
      const cmp = classifyVsPeers(m.value, peersNow.map((o) => valueOf(o, rule.measure)), {
        zThreshold: FINDING_RULES.unusualSpread,
        minAbsoluteDiff: rule.minGap,
      });
      if (cmp.status !== 'higher') return [];
      const p: PlaceContext = {
        c,
        value: m.value,
        bucketLabel: bucket.label,
        cmp,
        stateName: stateNameOf(store, c.stateAbbr),
        peersNow,
        priorYear,
      };
      const checks = [...commonChecks(store, rule, p), ...rule.extraChecks(p)];
      const agree = checks.filter((k) => k.agrees).length;
      // More than half of the checks have to point the same way.
      if (agree * 2 <= checks.length) return [];
      return [{ p, m, checks, agree }];
    })
    .sort((a, b) => b.agree - a.agree || (b.p.cmp.zScore ?? 0) - (a.p.cmp.zScore ?? 0));

  const picked: typeof candidates = [];
  for (const item of candidates) {
    if (picked.length >= FINDING_RULES.maxPlacesPerQuestion) break;
    if (picked.some((x) => x.p.c.stateAbbr === item.p.c.stateAbbr)) continue;
    picked.push(item);
  }

  const years = chartYears(store, rule.measure);
  return picked.map(({ p, m, checks, agree }) => {
    const { c, cmp } = p;
    const id = `${rule.idPrefix}-${c.fips}-${year}`;
    const abbr = c.stateAbbr.toLowerCase();
    const bucketKey = bucketOf(c).bucketKey;
    // A margin of error fits a share of ballots, not a count of voters for each building.
    const isShare = spec.unit === 'percent' || spec.unit === 'per1k';
    const wilson = isShare ? wilsonInterval(m.numerator, m.denominator) : null;
    const series: TimeSeriesPoint[] = years.map((yr) => {
      const own = store.countyYearMap.get(`${yr}:${c.fips}`);
      const ownMetric = own ? getMetricFromCounty(own, rule.measure) : null;
      const q = computeQuantiles(
        (store.countiesByYear.get(yr) ?? [])
          .filter((o) => o.fips !== c.fips && bucketOf(o).bucketKey === bucketKey)
          .map((o) => valueOf(o, rule.measure)),
      );
      return {
        year: yr,
        value: ownMetric?.value ?? null,
        peerMedian: q?.median ?? null,
        peerP25: q?.p25 ?? null,
        peerP75: q?.p75 ?? null,
        numerator: ownMetric?.numerator ?? null,
        denominator: ownMetric?.denominator ?? null,
      };
    });
    const sentence = rule.sentence(p);
    const detail = rule.detail(p);

    return {
      id,
      kind: 'place',
      kindLabel: KIND_LABEL.place,
      questionSlug: question.slug,
      questionTitle: question.title,
      topicSlug: question.topic.slug,
      topicName: question.topic.name,
      title: rule.title(p),
      subtitle: detail ? `${sentence} ${detail}` : sentence,
      plainSentence: sentence,
      placeName: `${c.countyName}, ${c.stateAbbr}`,
      stateAbbr: c.stateAbbr,
      countyFips: c.fips,
      year,
      checksAgree: agree,
      checksTotal: checks.length,
      status: cmp.status,
      statusLabel: cmp.label,
      headlineNumber: formatMeasureValue(p.value, spec.unit),
      technicalStat: !isShare
        ? `${(m.numerator ?? 0).toLocaleString('en-US')} ${spec.nounPlural} ÷ ${(m.denominator ?? 0).toLocaleString('en-US')} ${spec.per ?? 'place'}s = ${formatMeasureValue(p.value, spec.unit)}`
        : `${(m.numerator ?? 0).toLocaleString('en-US')} of ${(m.denominator ?? 0).toLocaleString('en-US')} ${spec.nounPlural} (${formatMeasureValue(p.value, spec.unit)}, 95% CI ${formatWilsonCI(wilson, spec.unit) ?? 'n/a'})`,
      measureKey: rule.measure,
      measureLabel: spec.label,
      measureUnit: spec.unit,
      value: p.value,
      peerMedian: cmp.peerMedian,
      peerP25: cmp.peerP25,
      peerP75: cmp.peerP75,
      peerGroupLabel: p.bucketLabel,
      peerCount: cmp.peerCount,
      wilsonCI: wilson,
      formattedWilsonCI: formatWilsonCI(wilson, spec.unit),
      zScore: cmp.zScore,
      numerator: m.numerator,
      denominator: m.denominator,
      reportingScore: c.reportingPct,
      series,
      seriesDescription: `${yearSpan(series.map((s) => s.year))}, against similar counties: other ${p.bucketLabel}. The band shows where the middle half of them fall.`,
      csvExportUrl: `/api/findings/${id}/export.csv`,
      checks,
      context: [...rule.context(p), ...reportingNote(c)],
      unknowns: rule.unknowns,
      action: rule.advice(p),
      glossary: [
        ...rule.glossary,
        {
          term: 'Similar counties',
          plain: `Counties about as rural or urban, with about as many voters. Here: ${cmp.peerCount.toLocaleString('en-US')} other ${p.bucketLabel} that reported this.`,
        },
        { term: 'Checks agree', plain: 'Comparisons with other places, other years or other records point the same way. Many use the same federal survey, so they cannot rule out a mistake in what an office reported.' },
      ],
      nextLinks: [
        {
          label: `Everything about ${c.countyName}`,
          description: 'Every measure we have for this county, next to similar counties.',
          to: `/places/${abbr}/${c.fips}`,
        },
        {
          label: `Other counties in ${p.stateName}`,
          description: `See the same measure for every county in ${p.stateName}.`,
          to: `/places/${abbr}?measure=${rule.measure}`,
        },
        { label: question.title, description: question.shortDesc, to: question.path },
        {
          label: 'How we rank findings',
          description: 'What a check is, and what it takes to be listed here.',
          to: '/how-we-know',
        },
      ],
    } satisfies FindingDetail;
  });
}

// ---------------------------------------------------------------------------
// Seen across states: leaving ERIC
// ---------------------------------------------------------------------------

function ericGroups(store: CoreStore) {
  const cutoff = `${store.latestYear}-12-31`;
  const field = (r: Record<string, string>, k: string) => (r[k] ?? '').trim();
  const exitYearByState = new Map<string, number>();
  for (const r of store.ericTimeline) {
    const exit = field(r, 'exit_effective_date');
    if (exit && exit <= cutoff) {
      exitYearByState.set(field(r, 'state_abbr').toUpperCase(), Number(exit.slice(0, 4)));
    }
  }
  const stayed = new Set<string>();
  for (const r of store.ericTimeline) {
    const abbr = field(r, 'state_abbr').toUpperCase();
    const join = field(r, 'join_date');
    if (abbr && !exitYearByState.has(abbr) && join && join <= cutoff) stayed.add(abbr);
  }
  return { exitYearByState, left: [...exitYearByState.keys()].sort(), stayed: [...stayed].sort() };
}

/** The year most states left. Ties go to the earlier year. */
function mostCommon(years: number[]): number {
  const counts = new Map<number, number>();
  for (const y of years) counts.set(y, (counts.get(y) ?? 0) + 1);
  return [...counts.entries()].sort((a, b) => b[1] - a[1] || a[0] - b[0])[0]![0];
}

function buildEricFinding(store: CoreStore): FindingDetail | null {
  const year = store.latestYear;
  const question = pageOf('removals');
  const spec = MEASURE_SPECS.purge_rate!;
  const { exitYearByState, left, stayed } = ericGroups(store);
  if (left.length < 3 || stayed.length < 3) return null;

  const exitYears = [...exitYearByState.values()];
  const eventYear = mostCommon(exitYears);
  const beforeYear = store.availableYears.find((y) => y < eventYear);
  if (beforeYear === undefined || beforeYear === year) return null;
  const years = store.availableYears.slice(0, FINDING_RULES.patternElections).sort((a, b) => a - b);

  const rates = (group: string[], yr: number, key: string) =>
    group.map((abbr) => computeStateMetric(store, abbr, yr, key).value).filter(isPresent);
  const points = years.map((yr) => {
    const a = rates(left, yr, 'purge_rate');
    const b = rates(stayed, yr, 'purge_rate');
    return { year: yr, groupA: median(a), groupB: median(b), groupACount: a.length, groupBCount: b.length };
  });
  const now = points.find((p) => p.year === year);
  const before = points.find((p) => p.year === beforeYear);
  if (!now || !before || now.groupA === null || now.groupB === null || before.groupA === null || before.groupB === null) {
    return null;
  }

  const tol = FINDING_RULES.groupTolerance;
  const level = now.groupA - now.groupB > tol ? 'more' : now.groupB - now.groupA > tol ? 'fewer' : 'about as many';
  const changeLeft = now.groupA - before.groupA;
  const changeStayed = now.groupB - before.groupB;
  const gapNow = now.groupA - now.groupB;
  const gapBefore = before.groupA - before.groupB;
  const move = (d: number) => (d > tol ? 'rose' : d < -tol ? 'fell' : 'stayed about the same');

  const pct = (v: number | null) => formatMeasureValue(v, 'percent');
  const pairs = left
    .map((abbr) => ({
      b: computeStateMetric(store, abbr, beforeYear, 'purge_rate').value,
      a: computeStateMetric(store, abbr, year, 'purge_rate').value,
    }))
    .filter((x): x is { b: number; a: number } => x.a !== null && x.b !== null);
  const roseCount = pairs.filter((x) => x.a - x.b > tol * 2).length;

  const notVotingLeft = median(rates(left, year, 'nonvoting_removal_rate'));
  const notVotingStayed = median(rates(stayed, year, 'nonvoting_removal_rate'));
  const churnRatio = (group: string[]) =>
    median((store.countiesByYear.get(year) ?? []).filter((c) => group.includes(c.stateAbbr)).map((c) => c.purgeChurnRatio));
  const churnLeft = churnRatio(left);
  const churnStayed = churnRatio(stayed);
  const higher = (a: number | null, b: number | null) => (a === null || b === null ? null : a > b);

  const checks: CheckItem[] = [
    makeCheck(
      'level',
      `Federal election survey, ${year}`,
      level === 'more',
      `In the typical state that left, ${perHundredShort(now.groupA)} registered voters were taken off the list. In the typical state that stayed, it was ${perHundredShort(now.groupB)}.`,
      `Median A12a ÷ A1a: left ${pct(now.groupA)} (n=${now.groupACount}), stayed ${pct(now.groupB)} (n=${now.groupBCount}).`,
    ),
    makeCheck(
      'change',
      `The election before, ${beforeYear}`,
      changeLeft - changeStayed > tol,
      `Since ${beforeYear}, removals ${move(changeLeft)} in states that left and ${move(changeStayed)} in states that stayed.`,
      `Left ${pct(before.groupA)} → ${pct(now.groupA)}; stayed ${pct(before.groupB)} → ${pct(now.groupB)}; gap ${(gapBefore * 100).toFixed(2)} → ${(gapNow * 100).toFixed(2)} points.`,
    ),
    makeCheck(
      'each-state',
      'Each state that left, one by one',
      pairs.length === 0 ? null : roseCount * 2 > pairs.length,
      `Removals rose in ${roseCount} of the ${pairs.length} states that left and reported both years.`,
      `Counted as a rise when the rate grew by more than ${(tol * 200).toFixed(1)} points from ${beforeYear} to ${year}.`,
    ),
    makeCheck(
      'expected-moves',
      'Census and death records',
      higher(churnLeft, churnStayed),
      churnLeft === null || churnStayed === null
        ? 'We have no estimate of expected moves and deaths for one of the groups.'
        : `Compared with how many people moved or died, the typical county removed ${churnLeft.toFixed(1)} times as many in states that left, and ${churnStayed.toFixed(1)} times as many in states that stayed.`,
      `County median purge_vs_expected_churn_ratio: left ${churnLeft?.toFixed(2) ?? 'n/a'}, stayed ${churnStayed?.toFixed(2) ?? 'n/a'}.`,
    ),
    makeCheck(
      'not-voting',
      'Federal election survey, removals for not voting',
      higher(notVotingLeft, notVotingStayed),
      notVotingLeft === null || notVotingStayed === null
        ? 'Too few states said how many people were removed for not voting.'
        : `Removals for not voting were ${notVotingLeft > notVotingStayed ? 'higher' : 'lower'} in states that left: ${perHundredShort(notVotingLeft)}, compared with ${perHundredShort(notVotingStayed)}.`,
      `Median A12e ÷ A1a: left ${pct(notVotingLeft)}, stayed ${pct(notVotingStayed)}.`,
    ),
  ];
  const agree = checks.filter((c) => c.agrees).length;
  if (agree < FINDING_RULES.minPatternChecks) return null;

  const makeItem = (abbr: string): StateMultipleItem | null => {
    const st = store.statesByAbbr.get(abbr);
    if (!st || st.isTerritory) return null;
    const pts = years.map((yr) => ({ year: yr, value: computeStateMetric(store, abbr, yr, 'purge_rate').value }));
    if (pts.every((p) => p.value === null)) return null;
    const b = pts.find((p) => p.year === beforeYear)?.value ?? null;
    const a = pts.find((p) => p.year === year)?.value ?? null;
    const exitYear = exitYearByState.get(abbr) ?? null;
    const traj = classifyStateTrajectory(b, a, {
      hasPolicyChange: exitYear !== null,
      riseLabel: 'ROSE AFTER LEAVING',
      fallLabel: 'FELL AFTER LEAVING',
      steadyLabel: 'ABOUT THE SAME',
      noChangeLabel: 'STAYED IN ERIC',
      threshold: tol * 2,
    });
    return {
      stateAbbr: abbr,
      stateName: st.name,
      eventYear: exitYear,
      tag: traj.tag,
      tone: traj.tone,
      beforeValue: b,
      afterValue: a,
      formattedBefore: pct(b),
      formattedAfter: pct(a),
      points: pts,
    };
  };
  const byLatest = (x: StateMultipleItem, y: StateMultipleItem) => (y.afterValue ?? -1) - (x.afterValue ?? -1);
  const toneRank = { orange: 0, blue: 1, neutral: 2 } as const;
  const leftItems = left
    .map(makeItem)
    .filter((x): x is StateMultipleItem => x !== null)
    .sort((x, y) => toneRank[x.tone] - toneRank[y.tone] || byLatest(x, y));
  const stayedItems = stayed.map(makeItem).filter((x): x is StateMultipleItem => x !== null).sort(byLatest);

  const gapSentence =
    Math.abs(gapNow - gapBefore) <= tol
      ? `The gap was about the same in ${beforeYear}, before most of them left.`
      : Math.abs(gapNow) > Math.abs(gapBefore)
        ? `The gap was smaller in ${beforeYear}, before most of them left.`
        : `The gap was already there in ${beforeYear}, before most of them left, and it was wider then.`;
  const sentence = `In ${year}, the typical state that left ERIC took ${perHundred(now.groupA)} registered voters off its list. The typical state that stayed took ${perHundredShort(now.groupB)}.`;
  const id = `pattern-eric-removals-${year}`;
  // "More now" would suggest that leaving caused it, so say so when the difference is older than that.
  const olderGap = level === 'more' && gapBefore > tol && gapNow - gapBefore <= tol;
  const title = olderGap
    ? 'States that left a shared voter list program were already taking more people off their lists before most of them left'
    : level === 'about as many'
      ? 'States that left a shared voter list program took about as many people off their lists as states that stayed'
      : `States that left a shared voter list program took ${level} people off their lists than states that stayed`;

  return {
    id,
    kind: 'pattern',
    kindLabel: KIND_LABEL.pattern,
    questionSlug: question.slug,
    questionTitle: question.title,
    topicSlug: question.topic.slug,
    topicName: question.topic.name,
    title,
    subtitle: `${sentence} ${gapSentence}`,
    plainSentence: sentence,
    placeName: countOf(left.length, 'state'),
    stateAbbr: null,
    countyFips: null,
    year,
    checksAgree: agree,
    checksTotal: checks.length,
    status: level === 'more' ? 'higher' : level === 'fewer' ? 'lower' : 'typical',
    statusLabel: level === 'more' ? 'Higher' : level === 'fewer' ? 'Lower' : 'Typical',
    headlineNumber: pct(now.groupA),
    technicalStat: `Median of states: left ERIC ${pct(now.groupA)} (n=${now.groupACount}) vs stayed ${pct(now.groupB)} (n=${now.groupBCount})`,
    measureKey: spec.key,
    measureLabel: spec.label,
    measureUnit: spec.unit,
    value: now.groupA,
    peerMedian: now.groupB,
    peerP25: null,
    peerP75: null,
    peerGroupLabel: 'states that stayed in ERIC',
    peerCount: now.groupBCount,
    wilsonCI: null,
    formattedWilsonCI: null,
    zScore: null,
    numerator: null,
    denominator: null,
    reportingScore: null,
    series: points.map((p) => ({ year: p.year, value: p.groupA, peerMedian: p.groupB, peerP25: null, peerP75: null })),
    seriesDescription: `Removals in the typical state of each group, ${yearSpan(years)}. The dashed line marks ${eventYear}, when most of these states left.`,
    csvExportUrl: `/api/findings/${id}/export.csv`,
    groupComparison: {
      groupALabel: `States that left ERIC (${left.length})`,
      groupBLabel: `States that stayed (${stayed.length})`,
      eventYear,
      eventLabel: `States left ERIC (${yearSpan(exitYears)})`,
      points,
    },
    stateMultiples: {
      heading: 'Did every state follow the pattern?',
      eventWord: 'Left',
      description: `No. Of the ${pairs.length} states that left and reported both years, removals rose in ${roseCount}. States that left come first. States that don't fit the pattern stay in the list.`,
      unit: 'percent',
      initialVisibleCount: 8,
      items: [...leftItems, ...stayedItems],
    },
    checks,
    context: [
      {
        id: 'who-left',
        source: 'ERIC membership records',
        plainSummary: `${left.length} states left in ${yearSpan(exitYears)}: ${joinWords(left.map((a) => stateNameOf(store, a)))}.`,
        technicalDetail: `Effective exit dates on or before the end of ${year}, from eric_membership_timeline.csv.`,
      },
      {
        id: 'other-changes',
        source: 'Still possible',
        plainSummary: 'Some of these states also changed other voter list rules in the same years. We have not ruled that out.',
        technicalDetail: 'No adjustment is made for other list-maintenance laws.',
      },
    ],
    unknowns: [
      'Whether leaving ERIC caused any difference. This shows what happened after states left, not why.',
      'Whether anyone was taken off by mistake. The records count removals, not errors.',
      `What happens next. There ${year - eventYear <= 2 ? 'has been only one federal election' : 'have been only a few federal elections'} since most of these states left.`,
    ],
    action: {
      heading: 'What does this mean for policy?',
      body: `This shows what happened after states left. It does not prove that leaving changed how many people were removed. ${gapSentence}`,
      links: [
        { label: 'Compare these states', href: `/explore?measure=purge_rate&level=state&year=${year}` },
      ],
    },
    glossary: [
      {
        term: 'ERIC',
        plain: 'The Electronic Registration Information Center, a group of states that share voter list records to spot people who moved or died.',
      },
      {
        term: 'Taken off the voter list',
        plain: 'No longer registered at that address. The usual reasons are a move, a death, or not voting after a mailed address check.',
        officialCode: `EAVS ${SURVEY_ITEM_YEAR}, A12a ÷ A1a`,
      },
      { term: 'Checks agree', plain: 'Comparisons with other places, other years or other records point the same way. Many use the same federal survey, so they cannot rule out a mistake in what an office reported.' },
    ],
    nextLinks: [
      { label: question.title, description: question.shortDesc, to: question.path },
      { label: 'Chart and compare', description: 'Compare every state or county on voter list removals.', to: `/explore?measure=purge_rate&year=${year}` },
      { label: 'How we rank findings', description: 'What a check is, and what it takes to be listed here.', to: '/how-we-know' },
    ],
  };
}

// ---------------------------------------------------------------------------
// Seen across states: machines with no paper record
// ---------------------------------------------------------------------------

function buildPaperlessFinding(store: CoreStore): FindingDetail | null {
  const year = store.equipmentYear;
  const question = pageOf('equipment');
  const dre = buildDreAuditSummary(store);
  if (dre.standaloneTotal === 0) return null;

  const years = store.availableYears
    .filter((y) => y <= year)
    .slice(0, FINDING_RULES.patternElections)
    .sort((a, b) => a - b);
  const series: TimeSeriesPoint[] = years.map((yr) => {
    let using = 0;
    let all = 0;
    for (const st of store.statesByAbbr.values()) {
      if (st.isTerritory) continue;
      const row = store.mart5ByStateYear.get(`${yr}:${st.abbr}`);
      const p = cleanNumeric(row?.eavs_paperless_dre_jurisdictions);
      const t = cleanNumeric(row?.eavs_jurisdiction_count);
      if (p !== null && t !== null && t > 0) {
        using += p;
        all += t;
      }
    }
    return {
      year: yr,
      value: all > 0 ? using / all : null,
      peerMedian: null,
      peerP25: null,
      peerP75: null,
      numerator: using,
      denominator: all,
    };
  });
  const last = series[series.length - 1];
  const first = series.find((s) => s.value !== null);
  const states = [...dre.standaloneStates].sort((a, b) => b.verifiedStandalone - a.verifiedStandalone);
  const names = states.map((s) => s.stateName);
  const named = states.map((s) => `${s.verifiedStandalone} in ${s.stateName}`);
  const namedPlaces = states.map((s, i) => `${i === 0 ? countOf(s.verifiedStandalone, 'place') : s.verifiedStandalone} in ${s.stateName}`);

  const both = dre.allRows.reduce((s, r) => s + r.agreePaperless, 0);
  const either = both + dre.totalDiscrepancies;
  const overlap = either > 0 ? both / either : null;
  const priorYear = years[years.length - 2] ?? null;
  const priorReported =
    priorYear === null
      ? []
      : states.filter(
          (s) => (cleanNumeric(store.mart5ByStateYear.get(`${priorYear}:${s.stateAbbr}`)?.eavs_paperless_dre_jurisdictions) ?? 0) > 0,
        );

  const checks: CheckItem[] = [
    makeCheck(
      'inventory',
      `Verified Voting machine inventory, ${year}`,
      dre.standaloneTotal > 0,
      `An independent inventory lists ${countOf(dre.standaloneTotal, 'place')} where voters used these machines: ${joinWords(named)}.`,
      `verifier_standalone_paperless_dre_count: ${states.map((s) => `${s.stateAbbr} ${s.verifiedStandalone}`).join(', ')}.`,
    ),
    makeCheck(
      'survey',
      `Federal election survey, ${year}`,
      overlap === null ? null : overlap >= FINDING_RULES.inventoryOverlap,
      `Election offices told the federal survey about the same machines in ${both} of the ${either} places that either record names. The two records disagree on ${countOf(dre.totalDiscrepancies, 'place')}.`,
      dre.discrepancyStates.map((d) => `${d.stateAbbr}: ${d.eavsOnly} survey only, ${d.verifierOnly} inventory only`).join('; ') || 'No differences.',
    ),
    makeCheck(
      'election-before',
      priorYear === null ? 'The election before' : `Federal election survey, ${priorYear}`,
      priorYear === null ? null : priorReported.length * 2 > states.length,
      priorYear === null
        ? 'No earlier election to compare with.'
        : `${priorReported.length === states.length ? (states.length === 2 ? 'Both states' : 'All of these states') : `${priorReported.length} of these ${states.length} states`} also reported such machines in ${priorYear}.`,
      priorReported.map((s) => s.stateAbbr).join(', ') || 'None.',
    ),
  ];
  const agree = checks.filter((c) => c.agrees).length;
  if (agree < FINDING_RULES.minPatternChecks) return null;

  const lawRows = states.map((s) => store.lawPanelByStateYear.get(`${year}:${s.stateAbbr}`));
  const auditStates = states.filter((_, i) => Boolean(lawRows[i]?.vv_audit_statute_required_flag)).map((s) => s.stateName);
  const missingNames = dre.missingEavsStates.map((s) => s.stateName);
  const id = `pattern-paperless-dre-audit-${year}`;
  const trend =
    first && last && first.value !== null && last.value !== null && first.year !== last.year
      ? changeDirection(first.value, last.value, FINDING_RULES.sameAsBefore)
      : null;

  return {
    id,
    kind: 'pattern',
    kindLabel: KIND_LABEL.pattern,
    questionSlug: question.slug,
    questionTitle: question.title,
    topicSlug: question.topic.slug,
    topicName: question.topic.name,
    title: `${countOf(dre.standaloneTotal, 'place')} in ${joinWithLimit(names, 3)} used voting machines that keep no paper record`,
    subtitle: `In ${year}, voters in ${joinWords(namedPlaces)} cast ballots on machines that store votes without printing them. If a count is questioned, there is no paper to check it against.`,
    plainSentence: `In ${year}, some voters in ${joinWithLimit(names, 3)} used machines that store votes without printing them.`,
    placeName: countOf(states.length, 'state'),
    stateAbbr: null,
    countyFips: null,
    year,
    checksAgree: agree,
    checksTotal: checks.length,
    status: 'higher',
    statusLabel: KIND_LABEL.pattern,
    headlineNumber: countOf(dre.standaloneTotal, 'place'),
    technicalStat: `${dre.standaloneTotal} Verified Voting standalone paperless DRE jurisdictions in ${countOf(states.length, 'state')}; ${dre.totalDiscrepancies} differ from EAVS; ${dre.hybridTotal} hybrid assistive in ${dre.hybridStates.map((s) => s.stateAbbr).join(', ') || 'no state'}`,
    measureKey: 'paperless_dre_share',
    measureLabel: 'Places reporting machines with no paper record',
    measureUnit: 'percent',
    value: last?.value ?? null,
    peerMedian: null,
    peerP25: null,
    peerP75: null,
    peerGroupLabel: 'election offices in 50 states and D.C.',
    peerCount: last?.denominator ?? 0,
    wilsonCI: null,
    formattedWilsonCI: null,
    zScore: null,
    numerator: last?.numerator ?? null,
    denominator: last?.denominator ?? null,
    reportingScore: null,
    series,
    seriesLabel: 'Election offices reporting machines with no paper record',
    seriesDescription: `The share of all election offices that told the federal survey they used these machines, ${yearSpan(years)}.`,
    csvExportUrl: `/api/findings/${id}/export.csv`,
    checks,
    context: [
      ...(trend && first && last && first.value !== null && last.value !== null
        ? [
            {
              id: 'trend',
              source: `Federal election survey, ${yearSpan(years)}`,
              plainSummary: `These machines are ${trend === 'fell' ? 'less common than they were' : trend === 'rose' ? 'more common than they were' : 'about as common as before'}: ${perHundredShort(first.value)} offices reported them in ${first.year}, and ${perHundredShort(last.value)} in ${last.year}.`,
              technicalDetail: 'eavs_paperless_dre_jurisdictions ÷ eavs_jurisdiction_count, 50 states and D.C.',
            },
          ]
        : []),
      {
        id: 'audit-law',
        source: 'State audit laws',
        plainSummary:
          auditStates.length > 0
            ? `${joinWords(auditStates)} ${auditStates.length === 1 ? 'requires' : 'require'} a check of results after elections. Without paper, that check can't compare ballots with the machine count.`
            : `We found no law in ${joinWords(names)} that requires a check of results by hand after elections.`,
        technicalDetail: 'vv_audit_statute_required_flag in the state law panel.',
      },
      ...(dre.hybridTotal > 0
        ? [
            {
              id: 'hybrid',
              source: 'Counted separately',
              plainSummary: `${countOf(dre.hybridTotal, 'place')} in ${joinWords(dre.hybridStates.map((s) => s.stateName))} had one machine that scans paper ballots and also has a paperless option for voters with disabilities. They are not in this count.`,
              technicalDetail: 'verifier_hybrid_paperless_dre_count.',
            },
          ]
        : []),
    ],
    unknowns: [
      'How many people voted on these machines. Some offices keep one for voters with disabilities while most people use paper.',
      'Whether any count was wrong. Having no paper record means it is harder to check, not that something went wrong.',
      ...(missingNames.length > 0 ? [`What offices in ${joinWithLimit(missingNames, 3)} use, according to the federal survey. They left the question blank.`] : []),
    ],
    action: {
      heading: 'What does this mean for policy?',
      body: `Most of the remaining places are in ${names[0]}. A paper record lets officials check the machine count by hand after an election.`,
      links: [{ label: 'See what people vote on', href: question.path }],
    },
    glossary: [
      {
        term: 'Machine with no paper record',
        plain: "Voters pick on a screen and the vote is stored in the machine. Nothing is printed for the voter to check. Officials call it a “paperless DRE.”",
      },
      { term: 'Audit', plain: 'A check of the machine count, often by counting some paper ballots by hand.' },
      { term: 'Checks agree', plain: 'Comparisons with other places, other years or other records point the same way. Many use the same federal survey, so they cannot rule out a mistake in what an office reported.' },
    ],
    nextLinks: [
      { label: question.title, description: question.shortDesc, to: question.path },
      ...states.slice(0, 2).map((s) => ({
        label: `Everything about ${s.stateName}`,
        description: 'Counties, rules and reporting score.',
        to: `/places/${s.stateAbbr.toLowerCase()}`,
      })),
    ],
  };
}

// ---------------------------------------------------------------------------
// Seen across states: unanswered survey questions
// ---------------------------------------------------------------------------

/** Years the state reporting score covers, oldest first. */
export function scoreYears(store: CoreStore): number[] {
  return [...new Set([...store.scoreStateByStateYear.keys()].map((k) => Number(k.split(':')[0])))].sort((a, b) => a - b);
}

function buildMissingFinding(store: CoreStore): FindingDetail | null {
  const years = scoreYears(store);
  const year = store.latestYear;
  if (!years.includes(year)) return null;
  const question = pageOf('missing');
  const spec = MEASURE_SPECS.reporting_score!;
  const rep = buildStateReportingSummary(store, year);
  const low = rep.below80;
  if (low.length === 0) return null;

  const cutPct = Math.round(LOW_REPORTING_THRESHOLD * 100);
  const scoreOf = (abbr: string, yr: number) =>
    cleanNumeric(store.scoreStateByStateYear.get(`${yr}:${abbr}`)?.reported_of_applicable_share, { maxRate: 1 });
  const pct = (v: number | null) => formatMeasureValue(v, 'score');
  const priorYear = [...years].reverse().find((y) => y < year) ?? null;

  const series: TimeSeriesPoint[] = years.map((yr) => {
    const q = computeQuantiles(rep.states.map((s) => scoreOf(s.stateAbbr, yr)));
    return { year: yr, value: q?.median ?? null, peerMedian: null, peerP25: q?.p25 ?? null, peerP75: q?.p75 ?? null };
  });

  const countyMedians = low
    .map((s) => median((store.countiesByYear.get(year) ?? []).filter((c) => c.stateAbbr === s.stateAbbr).map((c) => c.reportingPct)))
    .filter(isPresent);
  const lowCountyStates = countyMedians.filter((m) => m < LOW_REPORTING_THRESHOLD).length;
  const priorScores = priorYear === null ? [] : low.map((s) => scoreOf(s.stateAbbr, priorYear)).filter(isPresent);
  const lowBefore = priorScores.filter((v) => v < LOW_REPORTING_THRESHOLD).length;
  const withErrata = low.filter((s) =>
    (store.errataByState.get(s.stateAbbr) ?? []).some((e) => erratumMatchesPlace(e, { stateAbbr: s.stateAbbr, year })),
  ).length;

  const checks: CheckItem[] = [
    makeCheck(
      'state-score',
      `State reporting scores, ${year}`,
      low.length > 0,
      `${countOf(low.length, 'state')} answered fewer than ${cutPct} in every 100 questions that apply to them. The typical state answered ${rep.median === null ? 'an unknown share' : Math.round(rep.median * 100)}.`,
      `Lowest: ${rep.sortedAsc.slice(0, 5).map((s) => `${s.stateAbbr} ${pct(s.reported)}`).join(', ')}.`,
    ),
    makeCheck(
      'county-scores',
      `County reporting scores, ${year}`,
      countyMedians.length === 0 ? null : lowCountyStates * 2 > countyMedians.length,
      `The typical county was also below ${cutPct} in ${lowCountyStates} of these ${countyMedians.length} states, so the gaps are not from a few large offices.`,
      'Median county reported_of_applicable_share within each listed state.',
    ),
    makeCheck(
      'election-before',
      priorYear === null ? 'The election before' : `State reporting scores, ${priorYear}`,
      priorScores.length === 0 ? null : lowBefore * 2 > priorScores.length,
      priorScores.length === 0
        ? 'There is no earlier score to compare with.'
        : `${lowBefore} of these states were also below ${cutPct} in ${priorYear}.`,
      `n=${priorScores.length} with a ${priorYear ?? 'prior'} score.`,
    ),
    makeCheck(
      'known-errors',
      'Our list of known reporting errors',
      withErrata * 2 > low.length,
      `${withErrata} of these ${low.length} states also have a known reporting error for ${year}.`,
      `${store.errataRows.length} entries in the public list, all years.`,
    ),
  ];
  const agree = checks.filter((c) => c.agrees).length;
  if (agree < FINDING_RULES.minPatternChecks) return null;

  const lowest = rep.lowestState;
  const id = `pattern-missing-reporting-${year}`;
  const sentence =
    `The typical state answered ${rep.median === null ? 'most' : `${Math.round(rep.median * 100)} in every 100`} questions in ${year}.` +
    (lowest ? ` ${lowest.stateName} answered the fewest, at ${Math.round(lowest.reported * 100)}.` : '');

  return {
    id,
    kind: 'pattern',
    kindLabel: KIND_LABEL.pattern,
    questionSlug: question.slug,
    questionTitle: question.title,
    topicSlug: question.topic.slug,
    topicName: question.topic.name,
    title: `${countOf(low.length, 'state')} left more than ${fractionWords(1 - LOW_REPORTING_THRESHOLD)} of the federal election survey unanswered in ${year}`,
    subtitle: `${sentence} Where answers are missing, nobody can tell from this survey how those elections ran.`,
    plainSentence: sentence,
    placeName: countOf(low.length, 'state'),
    stateAbbr: null,
    countyFips: null,
    year,
    checksAgree: agree,
    checksTotal: checks.length,
    status: 'lower',
    statusLabel: 'Lower than most',
    headlineNumber: countOf(low.length, 'state'),
    technicalStat: `${low.length} of ${rep.states.length} below ${cutPct}%; median ${pct(rep.median)}; lowest ${lowest?.stateAbbr ?? 'n/a'} (${pct(lowest?.reported ?? null)})`,
    measureKey: spec.key,
    measureLabel: spec.label,
    measureUnit: spec.unit,
    value: rep.median,
    peerMedian: rep.median,
    peerP25: rep.p25,
    peerP75: rep.p75,
    peerGroupLabel: '50 states and D.C.',
    peerCount: rep.states.length,
    wilsonCI: null,
    formattedWilsonCI: null,
    zScore: null,
    numerator: null,
    denominator: null,
    reportingScore: rep.median,
    series,
    seriesLabel: 'Median state reporting score',
    seriesDescription: `The typical state's reporting score, ${yearSpan(years)}. The band shows where the middle half of states fall.`,
    csvExportUrl: `/api/findings/${id}/export.csv`,
    stateMultiples: {
      heading: 'Which states left the most out?',
      description: `Each state below ${cutPct} in every 100 in ${year}, and how its score moved since ${years[0]}.`,
      unit: 'score',
      initialVisibleCount: 8,
      items: low.map((s) => {
        const pts = years.map((yr) => ({ year: yr, value: scoreOf(s.stateAbbr, yr) }));
        const before = priorYear === null ? null : scoreOf(s.stateAbbr, priorYear);
        const dropped = before !== null && before >= LOW_REPORTING_THRESHOLD;
        const improved = before !== null && !dropped && s.reported - before > 0.02;
        return {
          stateAbbr: s.stateAbbr,
          stateName: s.stateName,
          eventYear: null,
          tag: dropped ? `FELL BELOW ${cutPct}%` : improved ? 'ROSE, STILL LOW' : before === null ? 'NO EARLIER SCORE' : `STAYED BELOW ${cutPct}%`,
          tone: improved ? ('blue' as const) : before === null ? ('neutral' as const) : ('orange' as const),
          beforeValue: before,
          afterValue: s.reported,
          formattedBefore: pct(before),
          formattedAfter: pct(s.reported),
          points: pts,
        };
      }),
    },
    checks,
    context: [
      {
        id: 'blank-not-zero',
        source: 'How we handle blanks',
        plainSummary: 'We never count a blank as zero. A missing answer lowers the reporting score and is left out of every rate.',
        technicalDetail: 'EAVS codes -99 (not available) and -88 (does not apply) are kept apart from zeros.',
      },
    ],
    unknowns: [
      'What the missing answers would have shown.',
      'Why a question was left out. Some state systems do not track the detail the survey asks for.',
      'Whether the state publishes the same number somewhere else.',
    ],
    action: {
      heading: 'What can I do?',
      body: 'If your state is on this list: ask your election office whether it keeps these numbers and will report them next time.',
      links: [ELECTION_OFFICE_LINK],
    },
    glossary: [
      { term: 'Reporting score', plain: 'Of the federal survey questions that apply to an office, the share it answered with a number.' },
      { term: 'Checks agree', plain: 'Comparisons with other places, other years or other records point the same way. Many use the same federal survey, so they cannot rule out a mistake in what an office reported.' },
    ],
    nextLinks: [
      { label: question.title, description: question.shortDesc, to: question.path },
      {
        label: 'Known reporting errors',
        description: `The ${store.errataRows.length} problems we know about, and what we do with each.`,
        to: '/how-we-know#errata',
      },
    ],
  };
}

/** Every finding, ordered by how many checks agree, then by the share that agree. */
export function buildFindings(store: CoreStore): FindingDetail[] {
  const findings = [
    ...[mailRule(store), removalsRule(store), provisionalRule(store), pollingRule(store)].flatMap((rule) => buildPlaceFindings(store, rule)),
    buildEricFinding(store),
    buildPaperlessFinding(store),
    buildMissingFinding(store),
  ].filter((f): f is FindingDetail => f !== null);
  return findings.sort(
    (a, b) =>
      b.checksAgree - a.checksAgree ||
      b.checksAgree / b.checksTotal - a.checksAgree / a.checksTotal ||
      Math.abs(b.zScore ?? 0) - Math.abs(a.zScore ?? 0),
  );
}
