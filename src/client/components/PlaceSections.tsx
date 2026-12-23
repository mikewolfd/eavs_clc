import React, { useState } from 'react';
import { Link } from 'react-router-dom';
import { TOPICS } from '../../server/topics';
import type { MeasureOption, StateDetailResponse, StateMeasureCompare } from '../../server/types';
import { formatWilsonCI } from '../../server/analytics';
import { MeasureRangeBar } from './Charts';
import { StatusChip } from './UiPrimitives';
import { MeasureLink, type MeasureView } from './PlaceText';

const FIRST_CHANGES = 6;

export const ELECTION_OFFICE_URL = 'https://www.usa.gov/state-election-office';

/** What a voter may want to do next, which this site can't do. */
export function VoterLinks() {
  return (
    <>
      <a href="https://www.usa.gov/confirm-voter-registration" className="dd-btn dd-btn-secondary">
        Check your registration
      </a>
      <a href={ELECTION_OFFICE_URL} className="dd-btn dd-btn-secondary">
        Find your election office
      </a>
    </>
  );
}

const CHANGE_KIND: Record<StateDetailResponse['changeLog'][number]['category'], { label: string; to: string }> = {
  law: { label: 'State rule', to: '/topics/laws' },
  eric: { label: 'Voter list sharing', to: '/topics/voter-rolls' },
  court: { label: 'Court case', to: '/topics/laws' },
};

function todayIso(): string {
  return new Date().toISOString().slice(0, 10);
}

/** True for a full date that has not arrived yet. */
export function isFutureDate(date: string): boolean {
  return /^\d{4}-\d{2}-\d{2}/.test(date) && date.slice(0, 10) > todayIso();
}

/** Says when the chosen measure has no data for the chosen year, and offers the nearest year that does. */
export function YearNotice({
  options,
  measureKey,
  year,
  onSwitch,
}: {
  options: MeasureOption[];
  measureKey: string;
  year: number;
  onSwitch: (year: number) => void;
}) {
  const option = options.find((o) => o.key === measureKey);
  if (!option || option.years.length === 0 || option.years.includes(year)) return null;
  const nearest = option.years.reduce((a, b) => (Math.abs(b - year) < Math.abs(a - year) ? b : a));
  const years = [...option.years].sort((a, b) => a - b);
  return (
    <div className="mb-4 bg-[var(--paper-sunk)] border border-[var(--line-strong)] rounded-[6px] p-3.5 flex flex-wrap items-center justify-between gap-3 text-[14px] text-[var(--ink-soft)]">
      <span>
        We don't have “{option.label}” for {year}. We have it for {years.join(', ')}.
      </span>
      <button type="button" onClick={() => onSwitch(nearest)} className="dd-btn dd-btn-secondary !py-1.5">
        Switch to {nearest}
      </button>
    </div>
  );
}

/** One row per measure: plain sentence, where most places fall, and the value. */
export function MeasureList({
  measures,
  showNumbers,
  typicalLabel,
  view,
}: {
  measures: StateMeasureCompare[];
  showNumbers: boolean;
  typicalLabel: string;
  /** Which places a measure's name leads to. */
  view: MeasureView;
}) {
  const groups = TOPICS.map((t) => ({ topic: t, measures: measures.filter((m) => m.topicSlug === t.slug) })).filter(
    (g) => g.measures.length > 0,
  );
  return (
    <div className="dd-card divide-y divide-[var(--line)]">
      {groups.map((g) => (
        <section key={g.topic.slug} aria-label={g.topic.name} className="divide-y divide-[var(--line)]">
          <div className="px-4 sm:px-5 bg-[var(--paper-sunk)]">
            <Link
              to={`/topics/${g.topic.slug}`}
              className="inline-flex items-center min-h-[44px] font-mono-data text-[13px] font-semibold text-[var(--ink)] hover:underline"
            >
              {g.topic.name}
            </Link>
          </div>
          {g.measures.map((m) => (
        <div
          key={m.key}
          className="p-4 sm:p-5 grid grid-cols-1 md:grid-cols-[1.4fr_1fr_auto] gap-4 items-center"
        >
          <div>
            <div className="flex flex-wrap items-center gap-2 mb-1">
              <h3 className="font-semibold text-[15px] text-[var(--ink)] m-0">
                <MeasureLink measure={m.key} view={view}>{m.label}</MeasureLink>
              </h3>
              <StatusChip status={m.status} label={m.statusLabel} />
            </div>
            <p className="text-[14px] text-[var(--ink-soft)] m-0">{m.plainSentence}</p>
            {showNumbers && (
              <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-1 mb-0">
                {typicalLabel}: {m.formattedPeerMedian}
                {m.wilsonCI ? ` · 95% margin: ${formatWilsonCI(m.wilsonCI, m.unit)}` : ''}
                {m.numerator !== null && m.denominator !== null
                  ? ` · ${m.numerator.toLocaleString('en-US')} of ${m.denominator.toLocaleString('en-US')}`
                  : ''}
              </p>
            )}
          </div>
          <MeasureRangeBar
            value={m.value}
            peerMedian={m.peerMedian}
            peerP25={m.peerP25}
            peerP75={m.peerP75}
            status={m.status}
          />
          <div className="font-mono-data text-[18px] font-semibold text-[var(--ink)] md:text-right min-w-[92px]">
            {m.formattedValue}
          </div>
        </div>
          ))}
        </section>
      ))}
      <p className="px-4 sm:px-5 py-3 m-0 text-[13px] text-[var(--ink-muted)]">
        Sources: {[...new Set(measures.filter((m) => m.value !== null).map((m) => m.source))].join('; ')}.{' '}
        <Link to="/how-we-know#measures" className="text-[var(--blue)] underline">
          How each number is worked out
        </Link>
      </p>
    </div>
  );
}

export function RulesCard({
  stateName,
  rules,
  rulesYear,
}: {
  stateName: string;
  rules: StateDetailResponse['rules'];
  rulesYear: number | null;
}) {
  return (
    <section aria-labelledby="rules-heading" className="dd-card p-6">
      <h2 id="rules-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
        What are the rules here?
      </h2>
      {rules.length === 0 ? (
        <p className="text-[14px] text-[var(--ink-soft)] m-0">We have no voting rules on record for {stateName}.</p>
      ) : (
        <>
          <dl className="divide-y divide-[var(--line)] m-0">
            {rules.map((r) => (
              <div key={r.label} className="py-3 flex flex-col sm:flex-row sm:justify-between gap-1">
                <dt className="text-[14px] font-medium text-[var(--ink-soft)]">{r.label}</dt>
                <dd className="m-0 text-[14px] text-[var(--ink)] sm:text-right sm:max-w-[55%]">{r.value}</dd>
              </div>
            ))}
          </dl>
          <p className="text-[13px] text-[var(--ink-muted)] mt-4 mb-0">
            {stateName} rules in effect for the {rulesYear} general election. Sources:{' '}
            {[...new Set(rules.map((r) => r.source))].join(', ')}.{' '}
            <Link to="/topics/laws" className="text-[var(--blue)] underline">
              Rules and court cases in every state
            </Link>
            . For what counts in your case, such as a reason to vote by mail,{' '}
            <a href={ELECTION_OFFICE_URL} className="text-[var(--blue)] underline">
              ask your election office
            </a>
            .
          </p>
        </>
      )}
    </section>
  );
}

export function ChangesCard({
  stateName,
  changes,
  courtCaseTotal,
}: {
  stateName: string;
  changes: StateDetailResponse['changeLog'];
  courtCaseTotal: number;
}) {
  const [showAll, setShowAll] = useState(false);
  const cases = changes.filter((c) => c.category === 'court').length;
  return (
    <section aria-labelledby="changes-heading" className="dd-card p-6">
      <h2 id="changes-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
        What changed here?
      </h2>
      {changes.length === 0 ? (
        <p className="text-[14px] text-[var(--ink-soft)] m-0">
          We have no rule changes or court cases on record for {stateName}.
        </p>
      ) : (
        <ol className="list-none p-0 m-0 divide-y divide-[var(--line)]">
          {(showAll ? changes : changes.slice(0, FIRST_CHANGES)).map((ev, idx) => (
            <li key={idx} className="py-3">
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                {isFutureDate(ev.date) ? `Takes effect ${ev.date}` : ev.date} ·{' '}
                <Link to={CHANGE_KIND[ev.category].to} className="text-[var(--blue)] hover:underline">
                  {ev.byCourt ? 'Court ruling' : CHANGE_KIND[ev.category].label}
                </Link>
              </div>
              <div className="font-medium text-[15px] text-[var(--ink)]">{ev.title}</div>
              <div className="text-[13px] text-[var(--ink-soft)] break-words">{ev.detail}</div>
              {ev.ended && <div className="text-[13px] font-medium text-[var(--orange-deep)] mt-0.5">{ev.ended}.</div>}
            </li>
          ))}
        </ol>
      )}
      {changes.length > FIRST_CHANGES && (
        <button
          type="button"
          onClick={() => setShowAll((v) => !v)}
          aria-expanded={showAll}
          className="dd-btn dd-btn-secondary mt-3"
        >
          {showAll ? 'Show fewer' : `Show all ${changes.length}`}
        </button>
      )}
      {cases < courtCaseTotal && (
        <p className="text-[13px] text-[var(--ink-muted)] mt-4 mb-0">
          This list has every rule change on record, but only the {cases} newest of {courtCaseTotal.toLocaleString('en-US')} court cases.
        </p>
      )}
    </section>
  );
}

export function KnownErrors({ place, errata }: { place: string; errata: StateDetailResponse['errata'] }) {
  if (errata.length === 0) return null;
  return (
    <section
      aria-labelledby="known-errors-heading"
      className="bg-[var(--paper-sunk)] border-l-4 border-[var(--orange)] p-5 rounded-r-[6px]"
    >
      <h2 id="known-errors-heading" className="font-serif text-[20px] font-semibold m-0 mb-2">
        Known reporting errors for {place}
      </h2>
      <ul className="m-0 pl-5 space-y-2 text-[14px] text-[var(--ink-soft)]">
        {errata.map((e, i) => (
          <li key={i}>
            {e.issue}{' '}
            <span className="font-mono-data text-[12px] break-words">
              ({e.year} · {e.item.replace(/[;,]\s*/g, ', ')})
            </span>
          </li>
        ))}
      </ul>
    </section>
  );
}
