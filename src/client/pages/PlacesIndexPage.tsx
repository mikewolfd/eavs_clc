import React, { useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import { ErrorState, LoadingState } from '../components/UiPrimitives';
import { StateTileMap } from '../components/Charts';

const MAP_MEASURES = [
  { key: 'reporting_score', label: 'Reporting score (2020–2024)' },
  { key: 'turnout_rate', label: 'Voter turnout rate' },
  { key: 'mail_rejection_rate', label: 'Mail ballots rejected' },
  { key: 'purge_rate', label: 'Voters removed from rolls' },
  { key: 'provisional_rejection_per_1k', label: 'Provisional rejected / 1,000' },
  { key: 'uocava_rejection_rate', label: 'Overseas & military rejected' },
  { key: 'wait_minutes', label: 'Estimated wait time (2024 only)' },
];

export function PlacesIndexPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const year = Number(searchParams.get('year')) || 2024;
  const measureParam = searchParams.get('measure') || '';
  const [filter, setFilter] = useState('');
  const [data, setData] = useState<Awaited<ReturnType<typeof api.getAllStates>> | null>(null);
  const [error, setError] = useState<string | null>(null);

  const load = (yr: number, ms?: string) => {
    setError(null);
    api
      .getAllStates(yr, ms || undefined)
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load(year, measureParam);
  }, [year, measureParam]);

  if (error) return <ErrorState message={error} onRetry={() => load(year, measureParam)} />;
  if (!data) return <LoadingState message="Loading 50 states and D.C..." />;

  const updateParams = (updates: { year?: number; measure?: string }) => {
    const sp = new URLSearchParams(searchParams);
    if (updates.year !== undefined) sp.set('year', String(updates.year));
    if (updates.measure !== undefined) {
      if (updates.measure) sp.set('measure', updates.measure);
      else sp.delete('measure');
    }
    setSearchParams(sp);
  };

  const q = filter.trim().toLowerCase();
  const visible = q
    ? data.states.filter(
        (s) => s.stateName.toLowerCase().includes(q) || s.stateAbbr.toLowerCase().includes(q),
      )
    : data.states;

  const isMapYearMismatch =
    (data.measureKey === 'wait_minutes' && data.year !== 2024) ||
    (data.measureKey === 'reporting_score' && data.year < 2020);

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-8">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="eyebrow m-0 mb-2">50 states, D.C. &amp; 3,200+ counties</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">Places</h1>
            <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0">
              Select any state on the national map or table below to see its county grid, reporting
              completeness score, and voting rules — or drill into any county.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-3">
            <label htmlFor="places-year" className="text-[14px] font-medium text-[var(--ink-soft)]">
              Election year
            </label>
            <select
              id="places-year"
              value={data.year}
              onChange={(e) => updateParams({ year: Number(e.target.value) })}
              className="dd-select font-mono-data"
            >
              {data.availableYears.map((yr) => (
                <option key={yr} value={yr}>
                  {yr}
                </option>
              ))}
            </select>
          </div>
        </div>

        {/* National tile map with measure switcher */}
        <section aria-labelledby="places-map-heading" className="space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <h2 id="places-map-heading" className="font-serif text-[24px] font-semibold m-0">
              National view ({data.year})
            </h2>
            <div className="flex flex-wrap items-center gap-2">
              <label htmlFor="places-map-measure" className="text-[14px] font-medium text-[var(--ink-soft)]">
                Map measure
              </label>
              <select
                id="places-map-measure"
                value={data.measureKey}
                onChange={(e) => updateParams({ measure: e.target.value })}
                className="dd-select"
              >
                {MAP_MEASURES.map((opt) => (
                  <option key={opt.key} value={opt.key}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>
          </div>

          {isMapYearMismatch && (
            <div className="bg-[var(--paper-sunk)] border border-[var(--line-strong)] rounded-[6px] p-3.5 flex flex-wrap items-center justify-between gap-3 text-[14px] text-[var(--ink-soft)]">
              <span>
                {data.measureKey === 'wait_minutes'
                  ? 'Estimated wait times are only available for the 2024 election.'
                  : 'Reporting completeness scores are available for 2020, 2022, and 2024.'}
              </span>
              <button
                type="button"
                onClick={() => updateParams({ year: 2024 })}
                className="dd-btn dd-btn-secondary !py-1.5"
              >
                Switch to 2024
              </button>
            </div>
          )}

          <StateTileMap
            states={data.tileMap.states}
            legend={data.tileMap.legend}
            measureLabel={`${data.tileMap.measureLabel} (${data.year})`}
          />
        </section>

        {/* Searchable state table */}
        <section aria-labelledby="places-table-heading" className="space-y-4">
          <div className="flex flex-wrap items-end justify-between gap-3">
            <h2 id="places-table-heading" className="font-serif text-[24px] font-semibold m-0">
              All 50 states and D.C. ({visible.length})
            </h2>
            <div className="w-full sm:w-80">
              <label htmlFor="places-filter" className="sr-only">
                Filter states by name
              </label>
              <input
                id="places-filter"
                type="search"
                value={filter}
                onChange={(e) => setFilter(e.target.value)}
                placeholder="Filter states (e.g. Georgia, AZ, Wisconsin)..."
                className="dd-input w-full"
              />
            </div>
          </div>

          <div className="table-scroll" tabIndex={0} role="region" aria-label="States summary table">
            <table className="dd-table">
              <thead>
                <tr>
                  <th scope="col">State</th>
                  <th scope="col">Counties</th>
                  <th scope="col">Turnout</th>
                  <th scope="col">Mail rejected</th>
                  <th scope="col">List removals</th>
                  <th scope="col">Reporting score</th>
                </tr>
              </thead>
              <tbody>
                {visible.map((s) => (
                  <tr key={s.stateAbbr}>
                    <td>
                      <Link
                        to={`/places/${s.stateAbbr.toLowerCase()}?year=${data.year}`}
                        className="font-semibold text-[var(--blue)] hover:underline"
                      >
                        {s.stateName} ({s.stateAbbr})
                      </Link>
                    </td>
                    <td className="font-mono-data">
                      <span>{s.countyCount}</span>
                      {(s.isStatisticalCountyRollupState || s.eavsReportingGrain === 'municipality') && (
                        <span className="ml-2 text-[11px] text-[var(--ink-muted)] bg-[var(--paper-sunk)] border border-[var(--line)] rounded px-1.5 py-0.5 whitespace-nowrap">
                          Town-run
                        </span>
                      )}
                      {!s.isStatisticalCountyRollupState &&
                        s.eavsReportingGrain !== 'municipality' &&
                        s.adminAuthorityGrain === 'municipality' && (
                          <span className="ml-2 text-[11px] text-[var(--ink-muted)] bg-[var(--paper-sunk)] border border-[var(--line)] rounded px-1.5 py-0.5 whitespace-nowrap">
                            Local + county
                          </span>
                        )}
                      {s.eavsReportingGrain === 'statewide' && (
                        <span className="ml-2 text-[11px] text-[var(--ink-muted)] bg-[var(--paper-sunk)] border border-[var(--line)] rounded px-1.5 py-0.5 whitespace-nowrap">
                          Statewide
                        </span>
                      )}
                    </td>
                    <td className="font-mono-data">
                      {s.turnoutRate !== null ? `${(s.turnoutRate * 100).toFixed(1)}%` : 'Not reported'}
                    </td>
                    <td className="font-mono-data">
                      {s.mailRejectionRate !== null ? `${(s.mailRejectionRate * 100).toFixed(2)}%` : 'Not reported'}
                    </td>
                    <td className="font-mono-data">
                      {s.purgeRate !== null ? `${(s.purgeRate * 100).toFixed(1)}%` : 'Not reported'}
                    </td>
                    <td className="font-mono-data font-semibold">
                      {s.reportingPct !== null ? `${Math.round(s.reportingPct * 100)}%` : '—'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    </div>
  );
}
