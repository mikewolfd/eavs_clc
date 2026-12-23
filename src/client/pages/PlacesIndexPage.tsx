import React, { useEffect, useState } from 'react';
import type { DistrictSummary } from '../../server/types';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import { ErrorState, LoadingState } from '../components/UiPrimitives';
import { StateTileMap } from '../components/Charts';
import { YearNotice } from '../components/PlaceSections';
import { SortableTable } from '../components/SortableTable';
import { MeasureLink } from '../components/PlaceText';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';
import { searchAddress } from '../zip';
import { getStateGrainBadge } from '../../server/analytics';

export function PlacesIndexPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const year = Number(searchParams.get('year')) || undefined;
  const measureParam = searchParams.get('measure') || '';
  const [filter, setFilter] = useState('');
  const [county, setCounty] = useState('');
  const [districts, setDistricts] = useState<DistrictSummary[]>([]);
  const navigate = useNavigate();
  usePageTitle('Places');
  const [data, setData] = useState<Awaited<ReturnType<typeof api.getAllStates>> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();

  const load = (yr?: number, ms?: string) => {
    setError(null);
    latest(api.getAllStates(yr, ms || undefined), setData, setError);
  };

  useEffect(() => {
    load(year, measureParam);
  }, [year, measureParam]);

  useEffect(() => {
    // The rest of the page works without the district menu, so a failure only hides it.
    api.getDistricts().then(setDistricts).catch(() => setDistricts([]));
  }, []);

  if (error) return <ErrorState message={error} onRetry={() => load(year, measureParam)} />;
  if (!data) return <LoadingState message="Loading every state..." />;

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

  const findCounty = (e: React.FormEvent) => {
    e.preventDefault();
    if (county.trim()) navigate(searchAddress(county));
  };

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-8">
        <div className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="eyebrow m-0 mb-2">50 states, D.C. and {data.countyCount.toLocaleString('en-US')} counties · {data.yearSpan}</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">What happened where you live?</h1>
            <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0">
              Enter your ZIP code, county or town, or pick a state to see its counties, its voting rules and
              what stands out.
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

        <form onSubmit={findCounty} role="search" className="dd-card p-5" aria-label="Find your county">
          <label htmlFor="county-search" className="block font-serif text-[20px] font-semibold mb-2">
            Find your county
          </label>
          <div className="flex flex-wrap sm:flex-nowrap gap-2.5 max-w-xl">
            <input
              id="county-search"
              type="search"
              value={county}
              onChange={(e) => setCounty(e.target.value)}
              placeholder="ZIP code, county or town"
              className="dd-input flex-1 min-w-[200px]"
            />
            <button type="submit" className="dd-btn dd-btn-primary">
              Find county
            </button>
          </div>
        </form>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
          {districts.length > 0 && (
            <div id="districts" className="dd-card p-5">
              <label htmlFor="district-pick" className="block font-serif text-[20px] font-semibold mb-1">
                Find your congressional district
              </label>
              <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-3">
                Not sure which one?{' '}
                <a
                  href="https://www.house.gov/representatives/find-your-representative"
                  className="text-[var(--blue)] underline"
                >
                  Look it up by ZIP code
                </a>
                .
              </p>
              <select
                id="district-pick"
                value=""
                onChange={(e) => e.target.value && navigate(e.target.value)}
                className="dd-select w-full max-w-sm"
              >
                <option value="">Pick a district</option>
                {districts.map((d) => (
                  <option key={d.geoid} value={`/places/${d.stateAbbr.toLowerCase()}/districts/${d.code}`}>
                    {d.name}
                  </option>
                ))}
              </select>
            </div>
          )}
          <div className="dd-card p-5">
            <h2 className="font-serif text-[20px] font-semibold m-0 mb-1">Compare places</h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-3">Put two to four counties or states side by side.</p>
            <Link to="/places/compare" className="dd-btn dd-btn-secondary">
              Compare places
            </Link>
          </div>
        </div>

        {/* National tile map with measure switcher */}
        <section aria-labelledby="places-map-heading" className="space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <h2 id="places-map-heading" className="font-serif text-[24px] font-semibold m-0">
              How do states compare in {data.year}?
            </h2>
            <div className="flex flex-wrap items-center gap-2">
              <label htmlFor="places-map-measure" className="text-[14px] font-medium text-[var(--ink-soft)]">
                Measure
              </label>
              <select
                id="places-map-measure"
                value={data.measureKey}
                onChange={(e) => updateParams({ measure: e.target.value })}
                className="dd-select"
              >
                {data.measureOptions.map((opt) => (
                  <option key={opt.key} value={opt.key}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </div>
          </div>

          <YearNotice
            options={data.measureOptions}
            measureKey={data.measureKey}
            year={data.year}
            onSwitch={(yr) => updateParams({ year: yr })}
          />

          <StateTileMap
            states={data.tileMap.states}
            legend={data.tileMap.legend}
            measureLabel={`${data.tileMap.measureLabel} (${data.year})`}
            year={data.year}
          />
        </section>

        {/* Searchable state table */}
        <section id="states" aria-labelledby="places-table-heading" className="space-y-4">
          <div className="flex flex-wrap items-end justify-between gap-3">
            <h2 id="places-table-heading" className="font-serif text-[24px] font-semibold m-0">
              Which state are you looking for?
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
                placeholder="State name"
                className="dd-input w-full"
              />
            </div>
          </div>

          <div className="table-scroll" tabIndex={0} role="region" aria-label="States summary table">
            <SortableTable
              columns={[
                { label: 'State', value: (s) => s.stateName },
                { label: 'Counties', value: (s) => s.countyCount },
                { label: 'Turnout of eligible voters', value: (s) => s.turnoutRate, link: <MeasureLink measure="turnout_rate" view={{ level: 'state', year: data.year }}>Turnout of eligible voters</MeasureLink> },
                { label: 'Mail ballots rejected', value: (s) => s.mailRejectionRate, link: <MeasureLink measure="mail_rejection_rate" view={{ level: 'state', year: data.year }}>Mail ballots rejected</MeasureLink> },
                { label: 'Taken off the voter list', value: (s) => s.purgeRate, link: <MeasureLink measure="purge_rate" view={{ level: 'state', year: data.year }}>Taken off the voter list</MeasureLink> },
                { label: 'Reporting score', value: (s) => s.reportingPct, link: <MeasureLink measure="reporting_score" view={{ level: 'state', year: data.year }}>Reporting score</MeasureLink> },
              ]}
              rows={visible}
              initialSort={{ key: 'State', dir: 'asc' }}
            >
              {(s) => {
                const grainBadge = getStateGrainBadge(s);
                return (
                  <tr key={s.stateAbbr}>
                    <td>
                      <Link
                        to={`/places/${s.stateAbbr.toLowerCase()}?year=${data.year}`}
                        className="font-semibold text-[var(--blue)] hover:underline"
                      >
                        {s.stateName} ({s.stateAbbr})
                      </Link>
                      {grainBadge && (
                        <span className="ml-2 text-[12px] font-mono-data text-[var(--ink-muted)] bg-[var(--paper-sunk)] border border-[var(--line)] rounded px-1.5 py-0.5 whitespace-nowrap">
                          {grainBadge}
                        </span>
                      )}
                    </td>
                    <td className="font-mono-data">{s.countyCount}</td>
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
                      {s.reportingPct !== null ? `${Math.round(s.reportingPct * 100)}%` : 'Not scored'}
                    </td>
                  </tr>
                );
              }}
            </SortableTable>
          </div>
        </section>
      </div>
    </div>
  );
}
