import React, { useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { ExploreResponse } from '../../server/types';
import { ErrorState, LoadingState, StatusChip } from '../components/UiPrimitives';
import { ScatterPlot, StateTileMap } from '../components/Charts';
import { formatWilsonCI } from '../../server/analytics';

const MEASURE_OPTIONS = [
  { key: 'mail_rejection_rate', label: 'Mail ballots rejected (%)', stateOnly: false },
  { key: 'mail_return_rate', label: 'Mail ballots returned (%)', stateOnly: false },
  { key: 'purge_rate', label: 'Voters removed from rolls (%)', stateOnly: false },
  { key: 'nonvoting_removal_rate', label: 'Non-voting removals A12e (%)', stateOnly: false },
  { key: 'provisional_rejection_per_1k', label: 'Provisional rejected per 1,000', stateOnly: false },
  { key: 'wait_minutes', label: 'Estimated wait time (min)', stateOnly: false },
  { key: 'voters_per_pollworker', label: 'Voters per poll worker', stateOnly: false },
  { key: 'reporting_score', label: 'Reporting completeness score', stateOnly: false },
  { key: 'uocava_rejection_rate', label: 'Overseas & military rejected (state)', stateOnly: true },
  { key: 'turnout_rate', label: 'Voter turnout rate (state)', stateOnly: true },
];

export function ExplorePage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const [copied, setCopied] = useState(false);

  const viewParam = searchParams.get('view');
  const view: 'chart' | 'map' | 'table' =
    viewParam === 'chart' || viewParam === 'map' || viewParam === 'table' ? viewParam : 'table';

  const measure = searchParams.get('measure') || 'mail_rejection_rate';
  const isStateOnlyMeasure = Boolean(MEASURE_OPTIONS.find((o) => o.key === measure)?.stateOnly);
  const compareWith = searchParams.get('compareWith') || '';
  const rawLevel = searchParams.get('level');
  const level: 'county' | 'state' | 'town' = isStateOnlyMeasure
    ? 'state'
    : rawLevel === 'state'
      ? 'state'
      : rawLevel === 'town'
        ? 'town'
        : 'county';
  const year = Number(searchParams.get('year')) || 2024;
  const stateFilter = searchParams.get('state') || '';
  const queryFilter = searchParams.get('q') || '';
  const hideErrata = searchParams.get('hideErrata') === '1';
  const minCoverage80 = searchParams.get('minCoverage80') === '1';
  const sortBy = searchParams.get('sortBy') || 'value';
  const sortDir = (searchParams.get('sortDir') as 'asc' | 'desc') || 'desc';
  const page = Number(searchParams.get('page')) || 1;

  const [data, setData] = useState<ExploreResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const effectiveLevel = data?.level ?? level;
  const effectiveYear = data?.year ?? year;

  const setParam = (updates: Record<string, string | null>) => {
    const sp = new URLSearchParams(searchParams);
    for (const [k, v] of Object.entries(updates)) {
      if (v === null || v === '') sp.delete(k);
      else sp.set(k, v);
    }
    if (!('page' in updates)) sp.delete('page');
    setSearchParams(sp);
  };

  const load = () => {
    setError(null);
    api
      .getExplore({
        measure,
        compareWith: compareWith || undefined,
        level,
        year,
        state: stateFilter || undefined,
        q: queryFilter || undefined,
        hideErrata,
        minCoverage80,
        sortBy,
        sortDir,
        page,
        pageSize: 50,
      })
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, [measure, compareWith, level, year, stateFilter, queryFilter, hideErrata, minCoverage80, sortBy, sortDir, page]);

  const handleCopyLink = () => {
    navigator.clipboard?.writeText(window.location.href).catch(() => {});
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  const exportUrl = `/api/explore/export.csv?${new URLSearchParams({
    measure,
    ...(compareWith ? { compareWith } : {}),
    level: effectiveLevel,
    year: String(effectiveYear),
    ...(stateFilter ? { state: stateFilter } : {}),
    ...(queryFilter ? { q: queryFilter } : {}),
    ...(hideErrata ? { hideErrata: '1' } : {}),
    ...(minCoverage80 ? { minCoverage80: '1' } : {}),
    sortBy,
    sortDir,
  }).toString()}`;

  const toggleSort = (col: string) => {
    if (sortBy === col) {
      setParam({ sortDir: sortDir === 'desc' ? 'asc' : 'desc' });
    } else {
      setParam({ sortBy: col, sortDir: 'desc' });
    }
  };

  return (
    <div className="py-10">
      <div className="dd-container">
        <div className="flex flex-wrap items-end justify-between gap-4 mb-6">
          <div>
            <p className="eyebrow m-0 mb-2">Interactive workbench · Live EAVS-CLC Parquet data</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">
              Explore the data
            </h1>
            <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0">
              Filter every county or state, inspect Wilson 95% confidence intervals and reporting
              scores, or export the exact CSV table.
            </p>
          </div>
          <div className="flex flex-wrap gap-2">
            <button type="button" onClick={handleCopyLink} className="dd-btn dd-btn-secondary">
              {copied ? 'Link copied' : 'Copy link'}
            </button>
            <a href={exportUrl} download className="dd-btn dd-btn-primary">
              Download CSV
            </a>
          </div>
        </div>

        <div className="grid grid-cols-1 lg:grid-cols-[290px_1fr] gap-6 items-start">
          {/* Filter sidebar */}
          <aside className="dd-card p-5 space-y-5" aria-label="Data filters">
            <div>
              <label htmlFor="ex-measure" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                Measure
              </label>
              <select
                id="ex-measure"
                value={measure}
                onChange={(e) => setParam({ measure: e.target.value })}
                className="dd-select w-full"
              >
                {MEASURE_OPTIONS.map((opt) => (
                  <option key={opt.key} value={opt.key}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>

            <div>
              <label htmlFor="ex-compare" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                Compare with (optional X-axis)
              </label>
              <select
                id="ex-compare"
                value={compareWith}
                onChange={(e) => setParam({ compareWith: e.target.value })}
                className="dd-select w-full"
              >
                <option value="">Voter roll size (log scale)</option>
                {MEASURE_OPTIONS.filter((o) => o.key !== measure && (effectiveLevel === 'state' || !o.stateOnly)).map((opt) => (
                  <option key={opt.key} value={opt.key}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>

            <div>
              <span className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                Geographic level
              </span>
              <div className="grid grid-cols-2 gap-2" role="group" aria-label="Geographic level">
                <button
                  type="button"
                  disabled={isStateOnlyMeasure}
                  aria-pressed={effectiveLevel === 'county'}
                  onClick={() => setParam({ level: 'county' })}
                  className={`dd-btn disabled:opacity-40 disabled:cursor-not-allowed ${effectiveLevel === 'county' ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                >
                  County
                </button>
                <button
                  type="button"
                  aria-pressed={effectiveLevel === 'state'}
                  onClick={() => setParam({ level: 'state' })}
                  className={`dd-btn ${effectiveLevel === 'state' ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                >
                  State
                </button>
                <button
                  type="button"
                  disabled={isStateOnlyMeasure || data?.townLevelAvailable === false}
                  aria-pressed={effectiveLevel === 'town'}
                  onClick={() => setParam({ level: 'town' })}
                  className={`dd-btn col-span-2 disabled:opacity-40 disabled:cursor-not-allowed ${effectiveLevel === 'town' ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                >
                  Towns &amp; VCUs
                </button>
              </div>
              {isStateOnlyMeasure && (
                <p className="font-mono-data text-[11px] text-[var(--ink-muted)] mt-1.5 mb-0">
                  Reported at the state level only.
                </p>
              )}
              {!isStateOnlyMeasure && data?.townLevelAvailable === false && (
                <p className="font-mono-data text-[11px] text-[var(--ink-muted)] mt-1.5 mb-0">
                  Town-level records are not in this catalog release yet.
                </p>
              )}
            </div>

            <div className="grid grid-cols-2 gap-3">
              <div>
                <label htmlFor="ex-year" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                  Year
                </label>
                <select
                  id="ex-year"
                  value={effectiveYear}
                  onChange={(e) => setParam({ year: e.target.value })}
                  className="dd-select w-full font-mono-data"
                >
                  {(data?.availableYears ?? [2024, 2022, 2020, 2018, 2016, 2014, 2012]).map((yr) => (
                    <option key={yr} value={yr}>
                      {yr}
                    </option>
                  ))}
                </select>
              </div>
              <div>
                <label htmlFor="ex-state" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                  State filter
                </label>
                <input
                  id="ex-state"
                  type="text"
                  maxLength={2}
                  value={stateFilter}
                  onChange={(e) => setParam({ state: e.target.value.toUpperCase() })}
                  placeholder="All (GA)"
                  className="dd-input w-full font-mono-data uppercase"
                />
              </div>
            </div>

            <div>
              <label htmlFor="ex-place-query" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                Place name filter
              </label>
              <input
                id="ex-place-query"
                type="search"
                value={queryFilter}
                onChange={(e) => setParam({ q: e.target.value || null })}
                placeholder="e.g. Boston, Milwaukee, Fulton"
                className="dd-input w-full"
              />
            </div>

            <fieldset className="border-t border-[var(--line)] pt-4 space-y-3 border-x-0 border-b-0 p-0 m-0">
              <legend className="eyebrow mb-2">Data quality guards</legend>
              <label className="flex items-start gap-2.5 cursor-pointer text-[14px] text-[var(--ink-soft)]">
                <input
                  type="checkbox"
                  checked={hideErrata}
                  onChange={(e) => setParam({ hideErrata: e.target.checked ? '1' : null })}
                  className="dd-checkbox mt-0.5"
                />
                <span>Hide places with known data issues or partial reporting</span>
              </label>
              <label className="flex items-start gap-2.5 cursor-pointer text-[14px] text-[var(--ink-soft)]">
                <input
                  type="checkbox"
                  checked={minCoverage80}
                  onChange={(e) => setParam({ minCoverage80: e.target.checked ? '1' : null })}
                  className="dd-checkbox mt-0.5"
                />
                <span>Only show places with at least 80% of answers reported</span>
              </label>
            </fieldset>
          </aside>

          {/* Main output panel */}
          <div className="min-w-0 space-y-5">
            {error && <ErrorState message={error} onRetry={load} />}
            {!data && !error && <LoadingState message="Querying live Parquet table..." />}
            {data && (
              <>
                {/* View toolbar & live counts */}
                <div className="dd-card p-4 flex flex-wrap items-center justify-between gap-4">
                  <div className="flex flex-wrap gap-2" role="group" aria-label="View mode">
                    {(['chart', 'map', 'table'] as const).map((v) => (
                      <button
                        key={v}
                        type="button"
                        aria-pressed={view === v}
                        onClick={() => setParam({ view: v })}
                        className={`dd-btn capitalize ${view === v ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                      >
                        {v}
                      </button>
                    ))}
                  </div>
                  <div className="font-mono-data text-[13px] text-[var(--ink-soft)]">
                    <strong>{data.reportedCount.toLocaleString('en-US')}</strong> reported ·{' '}
                    {data.notReportedCount.toLocaleString('en-US')} not reported ({data.summary.coveragePct}% coverage)
                  </div>
                </div>

                {view === 'chart' && (
                  <ScatterPlot
                    points={data.scatterPoints}
                    xLabel={data.compareWithLabel ?? 'Registered voters (log scale)'}
                    yLabel={data.measureLabel}
                    yUnit={data.measureUnit}
                    xUnit={data.compareWithUnit ?? 'log10'}
                  />
                )}

                {view === 'map' && (
                  <StateTileMap
                    states={data.stateMap}
                    measureLabel={`${data.measureLabel} (${data.year})`}
                  />
                )}

                {view === 'table' && (
                  <div className="space-y-4">
                    <div
                      className="table-scroll"
                      tabIndex={0}
                      role="region"
                      aria-label={`Data table for ${data.measureLabel}`}
                    >
                      <table className="dd-table">
                        <thead>
                          <tr>
                            <th scope="col">
                              <button
                                type="button"
                                onClick={() => toggleSort('name')}
                                className="bg-transparent border-0 p-0 font-mono-data text-[12px] uppercase font-semibold cursor-pointer text-inherit"
                              >
                                Place {sortBy === 'name' ? (sortDir === 'asc' ? '↑' : '↓') : ''}
                              </button>
                            </th>
                            <th scope="col">
                              <button
                                type="button"
                                onClick={() => toggleSort('value')}
                                className="bg-transparent border-0 p-0 font-mono-data text-[12px] uppercase font-semibold cursor-pointer text-inherit"
                              >
                                {data.measureLabel} {sortBy === 'value' ? (sortDir === 'asc' ? '↑' : '↓') : ''}
                              </button>
                            </th>
                            {data.compareWithLabel && (
                              <th scope="col">{data.compareWithLabel}</th>
                            )}
                            <th scope="col">Status</th>
                            <th scope="col">95% CI / Z</th>
                            <th scope="col">
                              <button
                                type="button"
                                onClick={() => toggleSort('reportingPct')}
                                className="bg-transparent border-0 p-0 font-mono-data text-[12px] uppercase font-semibold cursor-pointer text-inherit"
                              >
                                Reported % {sortBy === 'reportingPct' ? (sortDir === 'asc' ? '↑' : '↓') : ''}
                              </button>
                            </th>
                          </tr>
                        </thead>
                        <tbody>
                          {data.rows.map((r) => {
                            const targetFips = r.countyFips ?? r.primaryCountyFips ?? null;
                            return (
                              <tr key={r.id}>
                                <td>
                                  <Link
                                    to={
                                      targetFips
                                        ? `/places/${r.stateAbbr.toLowerCase()}/${targetFips}?year=${r.year}`
                                        : `/places/${r.stateAbbr.toLowerCase()}?year=${r.year}`
                                    }
                                    className="font-medium text-[var(--blue)] hover:underline"
                                  >
                                    {r.name}
                                  </Link>
                                  {r.isStatisticalCountyRollup && (
                                    <span className="ml-2 text-[11px] font-mono-data text-[var(--ink-muted)] bg-[var(--paper-sunk)] border border-[var(--line)] rounded px-1.5 py-0.5 whitespace-nowrap">
                                      Town-grouped
                                    </span>
                                  )}
                                  {r.isMultiCountyVcu && (
                                    <span className="ml-2 text-[11px] font-mono-data text-[var(--orange-deep)] bg-[var(--orange-soft)] border border-[#f5b97d] rounded px-1.5 py-0.5 whitespace-nowrap">
                                      Multi-county
                                    </span>
                                  )}
                                </td>
                                <td className="font-mono-data font-semibold">{r.formattedValue}</td>
                                {data.compareWithLabel && (
                                  <td className="font-mono-data">{r.formattedCompareValue ?? '—'}</td>
                                )}
                                <td>
                                  <StatusChip status={r.status} label={r.statusLabel} />
                                </td>
                                <td className="font-mono-data text-[12px] text-[var(--ink-muted)] whitespace-nowrap">
                                  {r.wilsonLow !== null && r.wilsonHigh !== null
                                    ? formatWilsonCI(
                                        { rate: 0, low: r.wilsonLow, high: r.wilsonHigh, n: 0 },
                                        data.measureUnit,
                                      )
                                    : r.zScore !== null
                                      ? `z = ${r.zScore.toFixed(2)}`
                                      : '—'}
                                </td>
                                <td className="font-mono-data">
                                  {r.reportingPct !== null ? `${Math.round(r.reportingPct * 100)}%` : '—'}
                                </td>
                              </tr>
                            );
                          })}
                        </tbody>
                      </table>
                    </div>

                    {/* Pagination */}
                    {data.totalMatched > data.pageSize && (
                      <div className="flex flex-wrap items-center justify-between gap-3">
                        <span className="font-mono-data text-[13px] text-[var(--ink-muted)]">
                          Showing {(data.page - 1) * data.pageSize + 1}–
                          {Math.min(data.page * data.pageSize, data.totalMatched)} of{' '}
                          {data.totalMatched.toLocaleString('en-US')}
                        </span>
                        <div className="flex gap-2">
                          <button
                            type="button"
                            disabled={data.page <= 1}
                            onClick={() => setParam({ page: String(data.page - 1) })}
                            className="dd-btn dd-btn-secondary disabled:opacity-40"
                          >
                            Previous
                          </button>
                          <button
                            type="button"
                            disabled={data.page * data.pageSize >= data.totalMatched}
                            onClick={() => setParam({ page: String(data.page + 1) })}
                            className="dd-btn dd-btn-secondary disabled:opacity-40"
                          >
                            Next
                          </button>
                        </div>
                      </div>
                    )}
                  </div>
                )}
              </>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
