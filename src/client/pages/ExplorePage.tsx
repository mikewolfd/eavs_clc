import React, { useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { ExploreLevel, ExploreResponse } from '../../server/types';
import { ApiLink } from '../components/ApiLink';
import { ErrorState, LoadingState, StatusChip } from '../components/UiPrimitives';
import { ScatterPlot, StateTileMap } from '../components/Charts';
import { YearNotice } from '../components/PlaceSections';
import { countyPath, statePath, townPath } from '../../places';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';
import { formatWilsonCI } from '../../server/analytics';

/** The page of a place in the results, for the year on screen. */
function pagePath(place: { id: string; stateAbbr: string; countyFips: string | null }, data: ExploreResponse): string {
  const path =
    data.level === 'town'
      ? townPath(place.stateAbbr, place.id)
      : place.countyFips
        ? countyPath(place.stateAbbr, place.countyFips)
        : statePath(place.stateAbbr);
  return `${path}?year=${data.year}`;
}

const LEVEL_WORDS: Record<ExploreLevel, { adjective: string; places: string }> = {
  county: { adjective: 'county', places: 'counties' },
  state: { adjective: 'state', places: 'states' },
  town: { adjective: 'city or town', places: 'cities and towns' },
};

/** Stands in for rows when no place at the chosen level has a number, and leads to the levels that do. */
function NoNumbersHere({
  data,
  place,
  stateFilter,
  qualityFilters,
  onSwitch,
}: {
  data: ExploreResponse;
  place: string;
  stateFilter: string;
  qualityFilters: boolean;
  onSwitch: (level: ExploreLevel) => void;
}) {
  const where = [
    stateFilter && `in ${stateFilter.toUpperCase()}`,
    place && `for places named “${place}”`,
    `in ${data.year}`,
    qualityFilters && 'with the data quality filters on',
  ].filter(Boolean);
  return (
    <div className="px-5 py-10 text-center">
      <p className="m-0 mx-auto text-[16px] font-medium text-[var(--ink)] text-balance">
        We have no {LEVEL_WORDS[data.level].adjective} numbers for “{data.measureLabel}” {where.join(' ')}.
      </p>
      {data.otherLevels.length > 0 ? (
        <>
          <p className="mt-1 mb-4 mx-auto text-[14px] text-[var(--ink-soft)]">
            We do have them for {data.otherLevels.map((l) => LEVEL_WORDS[l.level].places).join(', and for ')}.
          </p>
          <div className="flex flex-wrap justify-center gap-2">
            {data.otherLevels.map((l, i) => (
              <button
                key={l.level}
                type="button"
                onClick={() => onSwitch(l.level)}
                className={`dd-btn ${i === 0 ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
              >
                Switch to {LEVEL_WORDS[l.level].places} ({l.reportedCount.toLocaleString('en-US')})
              </button>
            ))}
          </div>
        </>
      ) : (
        <p className="mt-1 mb-0 mx-auto text-[14px] text-[var(--ink-soft)]">
          The other levels have none either. Try another year, or remove a filter.
        </p>
      )}
    </div>
  );
}

export function ExplorePage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const [copied, setCopied] = useState(false);

  const viewParam = searchParams.get('view');
  const view: 'chart' | 'map' | 'table' =
    viewParam === 'chart' || viewParam === 'map' || viewParam === 'table' ? viewParam : 'table';

  const [data, setData] = useState<ExploreResponse | null>(null);
  // The filters behind the numbers on screen. While new ones load, the address is already ahead of them.
  const [answered, setAnswered] = useState({ place: '', state: '', quality: false });
  const results = useRef<HTMLDivElement>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  usePageTitle('Chart and compare');

  const measure = searchParams.get('measure') || 'mail_rejection_rate';
  const options = data?.measureOptions ?? [];
  const isStateOnlyMeasure = options.find((o) => o.key === measure)?.levelSupport === 'state';
  const compareWith = searchParams.get('compareWith') || '';
  const levelParam = searchParams.get('level');
  const level: ExploreLevel = levelParam === 'state' || levelParam === 'town' ? levelParam : 'county';
  const year = Number(searchParams.get('year')) || undefined;
  const stateFilter = searchParams.get('state') || '';
  const placeQuery = searchParams.get('q') || '';
  const hideErrata = searchParams.get('hideErrata') === '1';
  const minCoverage80 = searchParams.get('minCoverage80') === '1';
  const sortBy = searchParams.get('sortBy') || 'value';
  const sortDir = (searchParams.get('sortDir') as 'asc' | 'desc') || 'desc';
  const page = Number(searchParams.get('page')) || 1;

  const effectiveLevel = data?.level ?? level;
  const effectiveYear = data?.year ?? year;

  const setParam = (updates: Record<string, string | null>) => {
    const sp = new URLSearchParams(searchParams);
    for (const [k, v] of Object.entries(updates)) {
      if (v === null || v === '') sp.delete(k);
      else sp.set(k, v);
    }
    if (!('page' in updates)) sp.delete('page');
    // From the first choice on, the level only changes when the reader changes it.
    if (!sp.has('level')) sp.set('level', effectiveLevel);
    setSearchParams(sp);
  };

  const load = () => {
    setError(null);
    latest(api.getExplore({
        measure,
        compareWith: compareWith || undefined,
        level,
        year,
        state: stateFilter || undefined,
        q: placeQuery || undefined,
        hideErrata,
        minCoverage80,
        sortBy,
        sortDir,
        page,
        pageSize: 50,
      }), (answer) => {
        // A link that names no level opens on one that has numbers.
        const levelWithNumbers = levelParam ? undefined : answer.otherLevels[0]?.level;
        if (levelWithNumbers) {
          const sp = new URLSearchParams(window.location.search);
          sp.set('level', levelWithNumbers);
          setSearchParams(sp, { replace: true });
          return;
        }
        setData(answer);
        setAnswered({ place: placeQuery, state: stateFilter, quality: hideErrata || minCoverage80 });
      }, setError);
  };

  useEffect(() => {
    load();
  }, [measure, compareWith, level, year, stateFilter, placeQuery, hideErrata, minCoverage80, sortBy, sortDir, page]);

  const handleCopyLink = () => {
    navigator.clipboard?.writeText(window.location.href).catch(() => {});
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  // Places that all say "Not reported" are still worth listing, unless another level has the numbers.
  const isEmpty = data !== null && (data.totalMatched === 0 || data.otherLevels.length > 0);
  const noNumbers = data && isEmpty && (
    <NoNumbersHere
      data={data}
      place={answered.place}
      stateFilter={answered.state}
      qualityFilters={answered.quality}
      onSwitch={(l) => {
        // The button goes away with the message, so keyboard focus moves to the results.
        results.current?.focus();
        setParam({ level: l });
      }}
    />
  );

  const exportUrl = `/api/explore/export.csv?${new URLSearchParams({
    measure,
    ...(compareWith ? { compareWith } : {}),
    level: effectiveLevel,
    ...(effectiveYear !== undefined ? { year: String(effectiveYear) } : {}),
    ...(stateFilter ? { state: stateFilter } : {}),
    ...(placeQuery ? { q: placeQuery } : {}),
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
            <p className="eyebrow m-0 mb-2">Every measure, every place</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">
              Chart and compare
            </h1>
            <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0">
              Pick a measure, compare states, counties or towns, and download the table. Margins of error
              and reporting scores are included.
            </p>
          </div>
          <div className="flex flex-wrap gap-2">
            <button type="button" onClick={handleCopyLink} className="dd-btn dd-btn-secondary">
              {copied ? 'Link copied' : 'Copy link to this view'}
            </button>
            <ApiLink to={exportUrl} className="dd-btn dd-btn-primary">
              Download CSV
            </ApiLink>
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
                {options.map((opt) => (
                  <option key={opt.key} value={opt.key}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>

            <div>
              <label htmlFor="ex-compare" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                Compare with (optional)
              </label>
              <select
                id="ex-compare"
                value={compareWith}
                onChange={(e) => setParam({ compareWith: e.target.value })}
                className="dd-select w-full"
              >
                <option value="">Number of registered voters</option>
                {options.filter((o) => o.key !== measure && (effectiveLevel === 'state' || o.levelSupport === 'both')).map((opt) => (
                  <option key={opt.key} value={opt.key}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>

            <div>
              <span className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                Level
              </span>
              <div className="grid grid-cols-2 gap-2" role="group" aria-label="Level">
                <button
                  type="button"
                  aria-pressed={effectiveLevel === 'county'}
                  onClick={() => setParam({ level: 'county' })}
                  className={`dd-btn ${effectiveLevel === 'county' ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                >
                  Counties
                </button>
                <button
                  type="button"
                  aria-pressed={effectiveLevel === 'state'}
                  onClick={() => setParam({ level: 'state' })}
                  className={`dd-btn ${effectiveLevel === 'state' ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                >
                  States
                </button>
                <button
                  type="button"
                  aria-pressed={effectiveLevel === 'town'}
                  onClick={() => setParam({ level: 'town' })}
                  className={`dd-btn col-span-2 ${effectiveLevel === 'town' ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                >
                  Cities and towns
                </button>
              </div>
              {isStateOnlyMeasure && (
                <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-1.5 mb-0">
                  We have this for whole states only.
                </p>
              )}
              {!isStateOnlyMeasure && data?.townLevelAvailable === false && (
                <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-1.5 mb-0">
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
                  value={effectiveYear ?? ''}
                  onChange={(e) => setParam({ year: e.target.value })}
                  className="dd-select w-full font-mono-data"
                >
                  {(data?.availableYears ?? []).map((yr) => (
                    <option key={yr} value={yr}>
                      {yr}
                    </option>
                  ))}
                </select>
              </div>
              <div>
                <label htmlFor="ex-state" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                  State
                </label>
                <input
                  id="ex-state"
                  type="text"
                  maxLength={2}
                  value={stateFilter}
                  onChange={(e) => setParam({ state: e.target.value.toUpperCase() })}
                  placeholder="All"
                  className="dd-input w-full font-mono-data uppercase"
                />
              </div>
            </div>

            <div>
              <label htmlFor="ex-place-query" className="block text-[13px] font-semibold text-[var(--ink)] mb-1.5">
                Place name
              </label>
              <input
                id="ex-place-query"
                type="search"
                value={placeQuery}
                onChange={(e) => setParam({ q: e.target.value })}
                placeholder="Boston, Milwaukee, Cook..."
                className="dd-input w-full"
              />
            </div>

            <fieldset className="border-t border-[var(--line)] pt-4 space-y-3 border-x-0 border-b-0 p-0 m-0">
              <legend className="eyebrow mb-2">Data quality</legend>
              <label className="flex items-start gap-2.5 cursor-pointer text-[14px] text-[var(--ink-soft)]">
                <input
                  type="checkbox"
                  checked={hideErrata}
                  onChange={(e) => setParam({ hideErrata: e.target.checked ? '1' : null })}
                  className="dd-checkbox mt-0.5"
                />
                <span>Hide known reporting errors</span>
              </label>
              <label className="flex items-start gap-2.5 cursor-pointer text-[14px] text-[var(--ink-soft)]">
                <input
                  type="checkbox"
                  checked={minCoverage80}
                  onChange={(e) => setParam({ minCoverage80: e.target.checked ? '1' : null })}
                  className="dd-checkbox mt-0.5"
                />
                <span>Only places that answered {data ? `${data.minCoveragePct}% or more` : 'most'} of the survey</span>
              </label>
            </fieldset>
          </aside>

          {/* Main output panel */}
          <div ref={results} tabIndex={-1} aria-label="Results" role="region" className="min-w-0 space-y-5">
            {error && <ErrorState message={error} onRetry={load} />}
            {!data && !error && <LoadingState message="Loading the table..." />}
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
                  <div role="status" className="font-mono-data text-[13px] text-[var(--ink-soft)]">
                    {isEmpty ? (
                      <span className="sr-only">No numbers for these choices.</span>
                    ) : (
                      <>
                        <strong>{data.reportedCount.toLocaleString('en-US')}</strong> reported ·{' '}
                        {data.notReportedCount.toLocaleString('en-US')} not reported ({data.summary.coveragePct}% reported)
                      </>
                    )}
                  </div>
                </div>

                <YearNotice
                  options={data.measureOptions}
                  measureKey={data.measureKey}
                  year={data.year}
                  onSwitch={(yr) => setParam({ year: String(yr) })}
                />

                {view === 'chart' && isEmpty && <div className="dd-card">{noNumbers}</div>}
                {view === 'chart' && !isEmpty && (
                  <ScatterPlot
                    points={data.scatterPoints}
                    xLabel={data.compareWithLabel ?? 'Registered voters (each step is 10 times more)'}
                    yLabel={data.measureLabel}
                    yUnit={data.measureUnit}
                    xUnit={data.compareWithUnit ?? 'log10'}
                    pagePath={(p) => pagePath(p, data)}
                  />
                )}

                {view === 'map' && (
                  <StateTileMap
                    states={data.stateMap}
                    measureLabel={`${data.measureLabel} (${data.year})`}
                    year={data.year}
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
                            <th scope="col">Margin of error (95%)</th>
                            <th scope="col">
                              <button
                                type="button"
                                onClick={() => toggleSort('reportingPct')}
                                className="bg-transparent border-0 p-0 font-mono-data text-[12px] uppercase font-semibold cursor-pointer text-inherit"
                              >
                                Reporting score {sortBy === 'reportingPct' ? (sortDir === 'asc' ? '↑' : '↓') : ''}
                              </button>
                            </th>
                          </tr>
                        </thead>
                        <tbody>
                          {isEmpty && (
                            <tr>
                              <td colSpan={data.compareWithLabel ? 6 : 5} className="!p-0">
                                <div className="table-scroll-message">{noNumbers}</div>
                              </td>
                            </tr>
                          )}
                          {!isEmpty && data.rows.map((r) => {
                            return (
                              <tr key={r.id}>
                                <td>
                                  <Link
                                    to={pagePath(r, data)}
                                    className="font-medium text-[var(--blue)] hover:underline"
                                  >
                                    {r.name}
                                  </Link>
                                  {r.isStatisticalCountyRollup && (
                                    <span className="ml-2 text-[12px] font-mono-data text-[var(--ink-muted)] bg-[var(--paper-sunk)] border border-[var(--line)] rounded px-1.5 py-0.5 whitespace-nowrap">
                                      Town-grouped
                                    </span>
                                  )}
                                  {r.isMultiCountyVcu && (
                                    <span className="ml-2 text-[12px] font-mono-data text-[var(--orange-deep)] bg-[var(--orange-soft)] border border-[#f5b97d] rounded px-1.5 py-0.5 whitespace-nowrap">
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
                    {!isEmpty && data.totalMatched > data.pageSize && (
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
                <p className="font-mono-data text-[12px] text-[var(--ink-muted)] m-0 break-all">
                  <ApiLink to={exportUrl.replace('/export.csv', '')} className="text-[var(--blue)] underline">
                    Get this table's data (JSON)
                  </ApiLink>
                  {' · '}
                  <Link to="/how-we-know#measures" className="text-[var(--blue)] underline">
                    Measure definitions
                  </Link>
                </p>
              </>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
