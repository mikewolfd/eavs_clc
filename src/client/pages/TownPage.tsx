import React, { useEffect, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { TownDetailResponse } from '../../server/types';
import { countyPath, statePath } from '../../places';
import { HeldBackNote, missing } from '../components/HeldBack';
import { ApiLink } from '../components/ApiLink';
import { SortableTable } from '../components/SortableTable';
import { MeasureLink, type MeasureView } from '../components/PlaceText';
import { MeasureList } from '../components/PlaceSections';
import { ErrorState, LoadingState, ShowNumbersToggle } from '../components/UiPrimitives';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';

const linkClass = 'text-[var(--blue)] hover:underline';
const count = (v: number | null, none = 'Not reported') => (v !== null ? v.toLocaleString('en-US') : none);
const rate = (v: number | null, digits: number, none = 'Not reported') => (v !== null ? `${(v * 100).toFixed(digits)}%` : none);

/** One city, town or other office that runs its own elections and reports on its own. */
export function TownPage() {
  const { state = '', id = '' } = useParams();
  const [params, setParams] = useSearchParams();
  const yearParam = Number(params.get('year')) || undefined;
  const [data, setData] = useState<TownDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showNumbers, setShowNumbers] = useState(false);
  const latest = useLatest();
  usePageTitle(data ? `${data.name}, ${data.stateAbbr}` : null);

  const load = () => {
    setError(null);
    latest(api.getTown(id, yearParam), setData, setError);
  };

  useEffect(() => {
    load();
  }, [id, yearParam]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data || data.id.toLowerCase() !== id.toLowerCase()) return <LoadingState message="Loading this place..." />;
  if (data.stateAbbr.toLowerCase() !== state.toLowerCase()) return <ErrorState message="City or town not found" />;

  const stateTo = `${statePath(data.stateAbbr)}?year=${data.year}`;
  const countyTo = data.county && `${countyPath(data.stateAbbr, data.county.fips)}?year=${data.year}`;
  const view: MeasureView = { level: 'town', state: data.stateAbbr, year: data.year };

  return (
    <div>
      <header className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex flex-wrap gap-2">
            <Link to="/places" className={linkClass}>
              Places
            </Link>
            <span aria-hidden="true">/</span>
            <Link to={stateTo} className={linkClass}>
              {data.stateName}
            </Link>
            {data.county && countyTo && (
              <>
                <span aria-hidden="true">/</span>
                <Link to={countyTo} className={linkClass}>
                  {data.county.name}
                </Link>
              </>
            )}
            <span aria-hidden="true">/</span>
            <span>{data.name}</span>
          </nav>

          <div className="flex flex-wrap items-start justify-between gap-4 mb-5">
            <div>
              <p className="eyebrow m-0 mb-2">
                Runs its own elections · {data.kind} · {data.stateName}
                {data.canCompare ? ` · compared with ${data.officeCount.toLocaleString('en-US')} offices in the state` : ''}
              </p>
              <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] font-semibold m-0 mb-3">
                {data.name}, {data.stateAbbr}
              </h1>
              <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[66ch]">{data.summarySentence}</p>
              {data.county?.crossesCountyLines && countyTo && (
                <p className="text-[15px] text-[var(--ink-soft)] mt-3 mb-0 max-w-[66ch]">
                  It crosses county lines, so its numbers are not part of the totals for{' '}
                  <Link to={countyTo} className="text-[var(--blue)] underline">
                    {data.county.name}
                  </Link>
                  .
                </p>
              )}
              {data.missingYear !== null && (
                <p className="text-[15px] text-[var(--ink-soft)] mt-3 mb-0" role="status">
                  We have no record for {data.name} in {data.missingYear}. This is {data.year}.
                </p>
              )}
            </div>
            <div className="flex flex-wrap items-center gap-3">
              <label htmlFor="town-year" className="sr-only">
                Election year
              </label>
              <select
                id="town-year"
                value={data.year}
                onChange={(e) => setParams({ year: e.target.value })}
                className="dd-select font-mono-data"
              >
                {data.availableYears.map((y) => (
                  <option key={y} value={y}>
                    {y} election
                  </option>
                ))}
              </select>
              <ShowNumbersToggle open={showNumbers} onToggle={() => setShowNumbers((v) => !v)} />
            </div>
          </div>

          <dl className="grid grid-cols-2 lg:grid-cols-4 gap-3 m-0">
            {[
              ['Registered voters', count(data.registeredVoters, missing(data.heldBack?.counts, 'registered'))],
              ['Ballots cast', count(data.turnoutTotal, missing(data.heldBack?.counts, 'ballots'))],
              ['Mail ballots sent back', count(data.mailReturned)],
              ['Reporting score', data.reportingPct !== null ? `${Math.round(data.reportingPct * 100)}%` : 'Not scored'],
            ].map(([label, value]) => (
              <div key={label} className="dd-card p-4">
                <dt className="eyebrow">{label}</dt>
                <dd className="font-serif text-[26px] font-semibold m-0 mt-1">{value}</dd>
              </div>
            ))}
          </dl>

          {data.heldBack && <HeldBackNote note={data.heldBack.note} />}
        </div>
      </header>

      <div className="dd-container py-10 space-y-12">
        <section aria-labelledby="town-compare-heading">
          <h2 id="town-compare-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            How does {data.name} compare in {data.year}?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5 max-w-[72ch]">
            {data.canCompare
              ? `The shaded bar is where the middle half of ${data.stateName}'s local election offices fall. The line is the typical one. In a small place, a few ballots can move a rate a lot.`
              : `Too few places in ${data.stateName} report on their own to compare them.`}
          </p>
          <MeasureList measures={data.measures} showNumbers={showNumbers} typicalLabel="Typical office in the state" view={view} />
        </section>

        <section aria-labelledby="town-history-heading">
          <h2 id="town-history-heading" className="font-serif text-[26px] font-semibold m-0 mb-4">
            How has {data.name} changed over time?
          </h2>
          <div className="table-scroll" tabIndex={0} role="region" aria-label="Past elections">
            <SortableTable
              columns={[
                { label: 'Year', value: (h) => h.year },
                { label: 'Registered', value: (h) => h.registeredVoters },
                { label: 'Ballots cast', value: (h) => h.turnoutTotal },
                { label: 'Mail ballots rejected', value: (h) => h.mailRejectionRate, link: <MeasureLink measure="mail_rejection_rate" view={view}>Mail ballots rejected</MeasureLink> },
                { label: 'Taken off the voter list', value: (h) => h.purgeRate, link: <MeasureLink measure="purge_rate" view={view}>Taken off the voter list</MeasureLink> },
              ]}
              rows={data.history}
              initialSort={{ key: 'Year', dir: 'asc' }}
            >
              {(h) => (
                <tr key={h.year}>
                  <td className="font-mono-data font-semibold">
                    <Link to={`?year=${h.year}`} className={linkClass}>
                      {h.year}
                    </Link>
                  </td>
                  <td className="font-mono-data">{count(h.registeredVoters, missing(h.heldBack, 'registered'))}</td>
                  <td className="font-mono-data">{count(h.turnoutTotal, missing(h.heldBack, 'ballots'))}</td>
                  <td className="font-mono-data">{rate(h.mailRejectionRate, 2)}</td>
                  <td className="font-mono-data">{rate(h.purgeRate, 1, missing(h.heldBack, 'registered', 'removed'))}</td>
                </tr>
              )}
            </SortableTable>
          </div>
        </section>

        <section aria-labelledby="town-next-heading" className="border-t border-[var(--line)] pt-8">
          <h2 id="town-next-heading" className="font-serif text-[24px] font-semibold m-0 mb-2">
            Where next?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 max-w-[70ch]">
            Wait times, polling places, money and the voting rules are kept by county or state, so those are on the
            {data.county ? " county's page" : " state's page"}.
          </p>
          <div className="flex flex-wrap gap-3">
            {data.county && countyTo && (
              <Link to={countyTo} className="dd-btn dd-btn-primary">
                See {data.county.name}
              </Link>
            )}
            <Link to={stateTo} className="dd-btn dd-btn-secondary">
              See {data.stateName}
            </Link>
            <Link to={`/explore?level=town&state=${data.stateAbbr}&year=${data.year}`} className="dd-btn dd-btn-secondary">
              Compare every office in {data.stateName}
            </Link>
            <a href="https://www.usa.gov/state-election-office" className="dd-btn dd-btn-secondary">
              Find your election office
            </a>
            <ApiLink to={`/api/places/town/${data.id}?year=${data.year}`} className="dd-btn dd-btn-secondary">
              Get this page's data (JSON)
            </ApiLink>
          </div>
        </section>
      </div>
    </div>
  );
}
