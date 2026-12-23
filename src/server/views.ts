/** Pieces of a response that several pages share. */
import { cleanNumeric, computeQuantiles, formatMeasureValue } from './analytics.js';
import { computeStateMetric, MEASURE_SPECS, type CoreStore } from './core-store.js';
import type { FindingCardSummary, FindingDetail, StateTileDatum } from './types.js';

export function toCardSummary(f: FindingDetail): FindingCardSummary {
  return {
    id: f.id,
    kind: f.kind,
    kindLabel: f.kindLabel,
    questionSlug: f.questionSlug,
    questionTitle: f.questionTitle,
    topicSlug: f.topicSlug,
    topicName: f.topicName,
    title: f.title,
    plainSentence: f.plainSentence,
    placeName: f.placeName,
    stateAbbr: f.stateAbbr,
    countyFips: f.countyFips,
    year: f.year,
    checksAgree: f.checksAgree,
    checksTotal: f.checksTotal,
    status: f.status,
    statusLabel: f.statusLabel,
    headlineNumber: f.headlineNumber,
    technicalStat: f.technicalStat,
  };
}

/** The state left it out, it doesn't apply there, or too few of its counties reported it. */
const NO_NUMBER = 'No usable number';

/** Below this share of a state's voters, the map says how much of the state its number covers. */
const FULL_COVERAGE = 0.95;

export function buildStateTileMap(
  store: CoreStore,
  year: number,
  measureKey: string,
): { measureKey: string; measureLabel: string; year: number; unit: string; legend: Array<{ level: number; label: string }>; states: StateTileDatum[] } {
  const spec = MEASURE_SPECS[measureKey] ?? MEASURE_SPECS.mail_rejection_rate!;
  const nonTerritories = Array.from(store.statesByAbbr.values())
    .filter((s) => !s.isTerritory)
    .sort((a, b) => a.abbr.localeCompare(b.abbr));

  const raw = nonTerritories.map((st) => {
    const m = computeStateMetric(store, st.abbr, year, measureKey);
    const sc = store.scoreStateByStateYear.get(`${year}:${st.abbr}`);
    return {
      st,
      ...m,
      reportingPct: cleanNumeric(sc?.reported_of_applicable_share, { maxRate: 1 }),
    };
  });

  const q = computeQuantiles(raw.map((r) => r.value));
  const states: StateTileDatum[] = raw.map((r) => {
    let level: 0 | 1 | 2 | 3 | 4 = 0;
    let statusLabel = NO_NUMBER;
    if (r.value !== null && q) {
      if (r.value <= q.p25) {
        level = 1;
        statusLabel = 'Lowest quarter of states';
      } else if (r.value <= q.median) {
        level = 2;
        statusLabel = 'Below the middle';
      } else if (r.value <= q.p75) {
        level = 3;
        statusLabel = 'Above the middle';
      } else {
        level = 4;
        statusLabel = 'Highest quarter of states';
      }
    }
    return {
      stateAbbr: r.st.abbr,
      stateName: r.st.name,
      value: r.value,
      formattedValue: r.value === null ? NO_NUMBER : formatMeasureValue(r.value, spec.unit),
      level,
      statusLabel,
      numerator: r.numerator,
      denominator: r.denominator,
      reportingPct: r.reportingPct,
      partialCoverage: r.value !== null && r.coverage < FULL_COVERAGE ? r.coverage : null,
    };
  });

  const legend = q
    ? [
        { level: 1, label: `Up to ${formatMeasureValue(q.p25, spec.unit)}` },
        { level: 2, label: `${formatMeasureValue(q.p25, spec.unit)} – ${formatMeasureValue(q.median, spec.unit)}` },
        { level: 3, label: `${formatMeasureValue(q.median, spec.unit)} – ${formatMeasureValue(q.p75, spec.unit)}` },
        { level: 4, label: `Above ${formatMeasureValue(q.p75, spec.unit)}` },
        { level: 0, label: NO_NUMBER },
      ]
    : [{ level: 0, label: NO_NUMBER }];

  return {
    measureKey: spec.key,
    measureLabel: spec.label,
    year,
    unit: spec.unit,
    legend,
    states,
  };
}
