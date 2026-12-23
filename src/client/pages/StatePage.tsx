import React, { useEffect, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { StateDetailResponse } from '../../server/types';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
  StatusChip,
} from '../components/UiPrimitives';
import { MeasureRangeBar } from '../components/Charts';

const COUNTY_GRID_MEASURES = [
  { key: 'mail_rejection_rate', label: 'Mail ballots rejected' },
  { key: 'mail_return_rate', label: 'Mail ballots returned' },
  { key: 'purge_rate', label: 'Voters removed from rolls' },
  { key: 'nonvoting_removal_rate', label: 'Non-voting removals (A12e)' },
  { key: 'provisional_rejection_per_1k', label: 'Provisional rejected / 1,000' },
  { key: 'wait_minutes', label: 'Estimated wait time (2024 only)' },
  { key: 'reporting_score', label: 'Reporting score (2020–2024)' },
];

export function StatePage() {
  const { state = '' } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const yearParam = Number(searchParams.get('year')) || 2024;
  const measureParam = searchParams.get('measure') || 'mail_rejection_rate';

  const [data, setData] = useState<StateDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showNumbers, setShowNumbers] = useState(false);
  const [showAllChanges, setShowAllChanges] = useState(false);

  const load = () => {
    setError(null);
    api
      .getStateDetail(state, yearParam, measureParam)
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, [state, yearParam, measureParam]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message={`Loading ${state.toUpperCase()} election records...`} />;

  const updateQuery = (next: { year?: number; measure?: string }) => {
    const sp = new URLSearchParams(searchParams);
    if (next.year) sp.set('year', String(next.year));
    if (next.measure) sp.set('measure', next.measure);
    setSearchParams(sp);
  };

  return (
    <div>
      {/* State header */}
      <header className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex gap-2">
            <Link to="/places" className="text-[var(--blue)] hover:underline">
              Places
            </Link>
            <span aria-hidden="true">/</span>
            <span>{data.stateName}</span>
          </nav>

          <div className="flex flex-wrap items-start justify-between gap-4 mb-5">
            <div>
              <p className="eyebrow m-0 mb-2">
                {data.isStatisticalCountyRollupState
                  ? `State overview · ${data.kpis.countyCount} county areas (grouped from town reports) · ${data.year}`
                  : `State overview · ${data.kpis.countyCount} county areas · ${data.year}`}
              </p>
              <h1 className="font-serif text-[clamp(32px,4.5vw,46px)] font-semibold m-0 mb-3">
                {data.stateName}
              </h1>
              <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[66ch]">
                {data.summarySentence}
              </p>
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <div>
                <label htmlFor="state-year-select" className="sr-only">
                  Election year
                </label>
                <select
                  id="state-year-select"
                  value={data.year}
                  onChange={(e) => updateQuery({ year: Number(e.target.value) })}
                  className="dd-select font-mono-data"
                >
                  {data.availableYears.map((yr) => (
                    <option key={yr} value={yr}>
                      {yr} election
                    </option>
                  ))}
                </select>
              </div>
              <ShowNumbersToggle open={showNumbers} onToggle={() => setShowNumbers((v) => !v)} />
            </div>
          </div>

          <div className="grid grid-cols-2 lg:grid-cols-4 gap-3 pt-2">
            <div className="dd-card p-4">
              <div className="eyebrow">Reporting score ({data.year})</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.reportingPct !== null ? `${Math.round(data.kpis.reportingPct * 100)}%` : 'Not scored'}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                Tier: {data.kpis.reportingTier}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Registered voters</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.registeredVoters !== null
                  ? data.kpis.registeredVoters.toLocaleString('en-US')
                  : 'Not reported'}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">EAVS A1a</div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Ballots cast</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.turnoutTotal !== null
                  ? data.kpis.turnoutTotal.toLocaleString('en-US')
                  : 'Not reported'}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                {data.kpis.turnoutRateCvap !== null
                  ? `${(data.kpis.turnoutRateCvap * 100).toFixed(1)}% of eligible`
                  : 'EAVS F1a'}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">County areas</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.countyCount}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                FIPS {data.stateFips}
              </div>
            </div>
          </div>

          {data.governanceBanner && (
            <div
              role="note"
              aria-label="How elections are administered"
              className="mt-5 bg-[var(--paper-sunk)] border-l-4 border-[var(--blue)] p-4 rounded-r-[6px] text-[14px] text-[var(--ink-soft)] flex flex-wrap items-center justify-between gap-3"
            >
              <p className="m-0 max-w-[74ch]">{data.governanceBanner}</p>
              {data.vcuAvailable && (
                <Link
                  to={`/explore?level=town&state=${data.stateAbbr}&year=${data.year}`}
                  className="dd-btn dd-btn-secondary !py-1.5 text-[13px] whitespace-nowrap"
                >
                  Explore cities and towns →
                </Link>
              )}
            </div>
          )}
        </div>
      </header>

      <div className="dd-container py-10 space-y-12">
        {/* How this state compares */}
        <section aria-labelledby="state-measures-heading">
          <h2 id="state-measures-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            How {data.stateName} compares with other states ({data.year})
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            Each row plots {data.stateName} against the middle half (shaded bar) and median (vertical
            line) of all reporting states.
          </p>

          <div className="dd-card divide-y divide-[var(--line)]">
            {data.measures.map((m) => (
              <div
                key={m.key}
                className="p-4 sm:p-5 grid grid-cols-1 md:grid-cols-[1.4fr_1fr_auto] gap-4 items-center"
              >
                <div>
                  <div className="flex flex-wrap items-center gap-2 mb-1">
                    <span className="font-semibold text-[15px] text-[var(--ink)]">{m.label}</span>
                    <StatusChip status={m.status} label={m.statusLabel} />
                  </div>
                  <p className="text-[14px] text-[var(--ink-soft)] m-0">{m.plainSentence}</p>
                  {showNumbers && (
                    <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-1 mb-0">
                      State: {m.formattedValue} · Median of states: {m.formattedPeerMedian}
                      {m.numerator !== null && m.denominator !== null
                        ? ` · Counts: ${m.numerator.toLocaleString('en-US')} / ${m.denominator.toLocaleString('en-US')}`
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
          </div>
        </section>

        {/* County grid */}
        <section aria-labelledby="county-grid-heading">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-4">
            <div>
              <h2 id="county-grid-heading" className="font-serif text-[28px] font-semibold m-0">
                {data.isStatisticalCountyRollupState
                  ? `County areas in ${data.stateName} (grouped from town reports)`
                  : `Counties in ${data.stateName}`}
              </h2>
              <p className="text-[15px] text-[var(--ink-soft)] mt-1 mb-0">
                Color plus ↑/↓ markers show where a county sits relative to the rest of{' '}
                {data.stateName}. Dashed outlines mean not reported.
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              {data.vcuAvailable && (
                <Link
                  to={`/explore?level=town&state=${data.stateAbbr}&year=${data.year}`}
                  className="dd-btn dd-btn-secondary !py-1.5 text-[13px]"
                >
                  View towns in Explore →
                </Link>
              )}
              <label htmlFor="county-grid-measure" className="sr-only">
                Measure for county grid
              </label>
              <select
                id="county-grid-measure"
                value={data.measureKey}
                onChange={(e) => updateQuery({ measure: e.target.value })}
                className="dd-select"
              >
                {COUNTY_GRID_MEASURES.map((opt) => (
                  <option key={opt.key} value={opt.key}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>
          </div>

          {((data.measureKey === 'wait_minutes' && data.year !== 2024) ||
            (data.measureKey === 'reporting_score' && data.year < 2020)) && (
            <div className="mb-4 bg-[var(--paper-sunk)] border border-[var(--line-strong)] rounded-[6px] p-3.5 flex flex-wrap items-center justify-between gap-3 text-[14px] text-[var(--ink-soft)]">
              <span>
                {data.measureKey === 'wait_minutes'
                  ? `Estimated polling wait times are only available for the 2024 election (not ${data.year}).`
                  : `Reporting completeness scores are only available for 2020, 2022, and 2024 (not ${data.year}).`}
              </span>
              <button
                type="button"
                onClick={() => updateQuery({ year: 2024 })}
                className="dd-btn dd-btn-secondary !py-1.5"
              >
                Switch to 2024
              </button>
            </div>
          )}

          <div className="tile-grid-compact">
            {data.countyGrid.map((c) => {
              const isHigh = c.status === 'higher';
              const isLow = c.status === 'lower';
              const isMissing = c.status === 'not_reported';
              return (
                <Link
                  key={c.fips}
                  to={`/places/${data.stateAbbr.toLowerCase()}/${c.fips}?year=${data.year}`}
                  className="p-3 rounded-[5px] no-underline transition-colors flex flex-col justify-between min-h-[76px]"
                  style={{
                    backgroundColor: isHigh
                      ? 'var(--orange-soft)'
                      : isLow
                        ? 'var(--blue-soft)'
                        : isMissing
                          ? 'var(--paper)'
                          : 'var(--surface)',
                    border: isMissing
                      ? '1.5px dashed var(--ink-muted)'
                      : isHigh
                        ? '1px solid #f5b97d'
                        : isLow
                          ? '1px solid #93c5fd'
                          : '1px solid var(--line)',
                    color: 'var(--ink)',
                  }}
                >
                  <div className="flex items-start justify-between gap-1">
                    <span className="text-[14px] font-medium leading-tight">{c.countyName}</span>
                    {isHigh && (
                      <span
                        aria-label="Higher than most"
                        className="font-mono-data text-[13px] font-bold text-[var(--orange-deep)]"
                      >
                        ↑
                      </span>
                    )}
                    {isLow && (
                      <span
                        aria-label="Lower than most"
                        className="font-mono-data text-[13px] font-bold text-[var(--blue-deep)]"
                      >
                        ↓
                      </span>
                    )}
                  </div>
                  <div className="font-mono-data text-[13px] font-semibold mt-2 text-[var(--ink-soft)]">
                    {c.formattedValue}
                  </div>
                </Link>
              );
            })}
          </div>
        </section>

        {/* Findings in this state */}
        {data.findings.length > 0 && (
          <section aria-labelledby="state-findings-heading">
            <h2 id="state-findings-heading" className="font-serif text-[26px] font-semibold m-0 mb-4">
              Standout findings in {data.stateName}
            </h2>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
              {data.findings.map((f) => (
                <FindingCard key={f.id} finding={f} showNumbers={showNumbers} />
              ))}
            </div>
          </section>
        )}

        {/* Rules & Change log */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <section aria-labelledby="state-rules-heading" className="dd-card p-6">
            <h2 id="state-rules-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
              Voting rules in {data.stateName} ({data.year})
            </h2>
            <dl className="divide-y divide-[var(--line)] m-0">
              {data.rules.map((r, idx) => (
                <div key={idx} className="py-3 flex flex-col sm:flex-row sm:justify-between gap-1">
                  <dt className="text-[14px] font-medium text-[var(--ink-soft)]">{r.label}</dt>
                  <dd className="m-0 font-mono-data text-[13px] text-[var(--ink)] sm:text-right">
                    {r.value}
                  </dd>
                </div>
              ))}
            </dl>
          </section>

          <section aria-labelledby="state-changes-heading" className="dd-card p-6">
            <div className="flex flex-wrap items-center justify-between gap-2 mb-4">
              <h2 id="state-changes-heading" className="font-serif text-[24px] font-semibold m-0">
                Recent rule &amp; court log ({data.changeLog.length})
              </h2>
              {data.changeLog.length > 8 && (
                <button
                  type="button"
                  onClick={() => setShowAllChanges((v) => !v)}
                  aria-expanded={showAllChanges}
                  className="dd-btn dd-btn-secondary !py-1.5 text-[13px]"
                >
                  {showAllChanges ? 'Show fewer' : `Show all ${data.changeLog.length}`}
                </button>
              )}
            </div>
            {data.changeLog.length === 0 ? (
              <p className="text-[14px] text-[var(--ink-muted)] m-0">
                No recent rule changes logged in the Law-in-Force registry for {data.stateName}.
              </p>
            ) : (
              <ol className="list-none p-0 m-0 divide-y divide-[var(--line)]">
                {(showAllChanges ? data.changeLog : data.changeLog.slice(0, 8)).map((ev, idx) => (
                  <li key={idx} className="py-3">
                    <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                      {ev.date} · {ev.category.toUpperCase()}
                    </div>
                    <div className="font-medium text-[15px] text-[var(--ink)]">
                      {ev.title}
                    </div>
                    <div className="text-[13px] text-[var(--ink-soft)]">{ev.detail}</div>
                  </li>
                ))}
              </ol>
            )}
          </section>
        </div>

        {data.errata.length > 0 && (
          <section className="bg-[var(--paper-sunk)] border-l-4 border-[var(--orange)] p-5 rounded-r-[6px]">
            <h2 className="font-serif text-[20px] font-semibold m-0 mb-2">
              Known EAVS reporting notes for {data.stateName}
            </h2>
            <ul className="m-0 pl-5 space-y-1 text-[14px] text-[var(--ink-soft)]">
              {data.errata.map((e, i) => (
                <li key={i}>
                  <span className="font-mono-data text-[12px]">[{e.year} · {e.item}]</span> {e.issue}
                </li>
              ))}
            </ul>
          </section>
        )}
      </div>
    </div>
  );
}
