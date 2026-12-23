import React, { useEffect, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { DistrictDetailResponse } from '../../server/types';
import { SortableTable } from '../components/SortableTable';
import { MeasureLink, type MeasureView } from '../components/PlaceText';
import { countyPath } from '../../places';
import { roughShare } from '../zip';
import { MeasureRangeBar } from '../components/Charts';
import { ErrorState, LoadingState, StatusChip, UnknownsBox } from '../components/UiPrimitives';
import { TOPIC_BY_SLUG } from '../../server/topics';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';

/** A county wholly in one district has a share of exactly 1. */
const sharePart = (share: number) => (share === 1 ? 'All' : roughShare(share));
const rate = (v: number | null, digits: number) => (v !== null ? `${(v * 100).toFixed(digits)}%` : 'Not reported');

export function DistrictPage() {
  const { state = '', code = '' } = useParams();
  const [params, setParams] = useSearchParams();
  const yearParam = Number(params.get('year')) || undefined;
  const [data, setData] = useState<DistrictDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  usePageTitle(data?.name ?? null);

  const load = () => {
    setError(null);
    latest(api.getDistrict(state, code, yearParam), setData, setError);
  };

  useEffect(() => {
    load();
  }, [state, code, yearParam]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data || data.stateAbbr.toLowerCase() !== state.toLowerCase() || data.code !== code.toLowerCase()) {
    return <LoadingState message="Loading this district..." />;
  }

  const statePath = `/places/${data.stateAbbr.toLowerCase()}`;
  const { kind, count } = data.offices;
  const split = data.offices.splitCount ?? 0;
  const [place, places] = kind === 'town' ? ['city or town', 'cities and towns'] : ['county', 'counties'];
  const exactness = data.measures.every((m) => m.isExact || m.value === null)
    ? 'So these numbers are counts.'
    : `Where some ${places} left a number out, we estimate and show how far off we could be.`;
  const view: MeasureView = { level: 'county', state: data.stateAbbr, year: data.year };
  const hasRates = data.counties.some((c) => c.mailRejectionRate !== null || c.purgeRate !== null);

  return (
    <div>
      <header className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex flex-wrap gap-2">
            <Link to="/places" className="text-[var(--blue)] hover:underline">
              Places
            </Link>
            <span aria-hidden="true">/</span>
            <Link to={statePath} className="text-[var(--blue)] hover:underline">
              {data.stateName}
            </Link>
            <span aria-hidden="true">/</span>
            <span>{data.name}</span>
          </nav>
          <div className="flex flex-wrap items-start justify-between gap-4">
            <div>
              <p className="eyebrow m-0 mb-2">Congressional district · {data.stateName}</p>
              <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] font-semibold m-0 mb-3">{data.name}</h1>
              <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[68ch]">
                {kind === 'whole'
                  ? `${data.stateName} has one district, so it covers the whole state. ${exactness}`
                  : split === 0
                    ? `Election offices report by ${place}, and no ${place} here is split between districts. ${exactness}`
                    : `Election offices report by ${place}, not by district. This district includes ${
                        count === 1 ? `part of 1 ${place}` : `all or part of ${count} ${places}`
                      }, and ${split === 1 ? '1 is' : `${split} are`} split with other districts. So we estimate, and show how far off we could be.`}
              </p>
            </div>
            {data.availableYears.length > 0 && (
              <div>
                <label htmlFor="district-year" className="sr-only">
                  Election year
                </label>
                <select
                  id="district-year"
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
              </div>
            )}
          </div>
        </div>
      </header>

      <div className="dd-container py-10 space-y-12">
        <section aria-labelledby="district-compare-heading">
          <h2 id="district-compare-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            How does it compare in {data.year}?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5 max-w-[72ch]">
            The shaded bar is where the middle half of districts fall. The line is the typical one. We
            call a district high or low only when its whole range is.
          </p>
          <div className="dd-card divide-y divide-[var(--line)]">
            {data.measures.map((m) => (
              <div key={m.key} className="p-4 sm:p-5 grid grid-cols-1 md:grid-cols-[1.4fr_1fr_auto] gap-4 items-center">
                <div>
                  <p className="eyebrow m-0 mb-1">
                    <Link to={`/topics/${m.topicSlug}`} className="text-inherit hover:underline">
                      {TOPIC_BY_SLUG[m.topicSlug]?.name}
                    </Link>
                  </p>
                  <div className="flex flex-wrap items-center gap-2 mb-1">
                    <h3 className="font-semibold text-[15px] text-[var(--ink)] m-0">{m.label}</h3>
                    <StatusChip status={m.status} label={m.statusLabel} />
                  </div>
                  <p className="text-[14px] text-[var(--ink-soft)] m-0">{m.plainSentence}</p>
                  <p className="text-[13px] text-[var(--ink-muted)] m-0 mt-1">Typical district: {m.formattedMedian}</p>
                </div>
                <MeasureRangeBar value={m.value} peerMedian={m.median} peerP25={m.p25} peerP75={m.p75} status={m.status} />
                <div className="font-mono-data md:text-right min-w-[120px]">
                  <div className="text-[18px] font-semibold text-[var(--ink)]">
                    {m.formattedValue ? `${m.isExact ? '' : 'About '}${m.formattedValue}` : (m.formattedRange ?? "Can't tell")}
                  </div>
                  {m.formattedValue && m.formattedRange && (
                    <div className="text-[13px] text-[var(--ink-muted)]">{m.formattedRange}</div>
                  )}
                </div>
              </div>
            ))}
          </div>
        </section>

        {data.counties.length > 0 && (
          <section aria-labelledby="district-counties-heading">
            <h2 id="district-counties-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
              Which counties is it in?
            </h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5 max-w-[72ch]">
              Shares are of people 18 and older in the 2020 Census.
              {hasRates && ` The rates are each county's own for ${data.year}, and cover the whole county, not just the part in this district.`}
            </p>
            <div className="table-scroll" tabIndex={0} role="region" aria-label={`Counties in ${data.name}`}>
              <SortableTable
                columns={[
                  { label: 'County', value: (county) => county.name },
                  { label: 'Share of the district', value: (county) => county.shareOfDistrict },
                  { label: 'How much of the county is in it', value: (county) => county.shareOfCounty },
                  ...(hasRates
                    ? [
                        { label: 'Mail ballots rejected', value: (county: DistrictDetailResponse['counties'][number]) => county.mailRejectionRate, link: <MeasureLink measure="mail_rejection_rate" view={view}>Mail ballots rejected</MeasureLink> },
                        { label: 'Taken off the voter list', value: (county: DistrictDetailResponse['counties'][number]) => county.purgeRate, link: <MeasureLink measure="purge_rate" view={view}>Taken off the voter list</MeasureLink> },
                      ]
                    : []),
                ]}
                rows={data.counties}
                initialSort={{ key: 'Share of the district', dir: 'desc' }}
              >
                {(c) => (
                  <tr key={c.fips}>
                    <td className="font-medium">
                      <Link to={`${countyPath(data.stateAbbr, c.fips)}?year=${data.year}`} className="text-[var(--blue)] hover:underline">
                        {c.name}
                      </Link>
                    </td>
                    <td className="font-mono-data">{sharePart(c.shareOfDistrict)}</td>
                    <td className="font-mono-data">{sharePart(c.shareOfCounty)}</td>
                    {hasRates && (
                      <>
                        <td className="font-mono-data">{rate(c.mailRejectionRate, 2)}</td>
                        <td className="font-mono-data">{rate(c.purgeRate, 1)}</td>
                      </>
                    )}
                  </tr>
                )}
              </SortableTable>
            </div>
          </section>
        )}

        <UnknownsBox
          items={[
            'Only four measures can be worked out for districts. For the other topics, see the counties in your state.',
            ...(split > 0
              ? [`We share out a split ${place} by where its adults live. Voters in one part of it may have had a different experience from the rest.`]
              : []),
            ...(data.usesLaterLines
              ? [`We use the district lines of the ${data.congress}th Congress for every year. In ${data.year}, this area may have been in a different district.`]
              : []),
          ]}
        />

        <section aria-labelledby="district-next-heading" className="border-t border-[var(--line)] pt-8">
          <h2 id="district-next-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
            Where next?
          </h2>
          <div className="flex flex-wrap gap-3 mb-6">
            <Link to={`${statePath}?year=${data.year}`} className="dd-btn dd-btn-secondary">
              See the counties in {data.stateName}
            </Link>
            <a href="https://www.house.gov/representatives/find-your-representative" className="dd-btn dd-btn-secondary">
              Find your district by ZIP code
            </a>
          </div>
          {data.neighbors.length > 0 && (
            <>
              <h3 className="font-serif text-[19px] font-semibold m-0 mb-3">Other districts in {data.stateName}</h3>
              <div className="flex flex-wrap gap-2">
                {data.neighbors.map((d) => (
                  <Link
                    key={d.geoid}
                    to={`${statePath}/districts/${d.code}`}
                    aria-label={d.name}
                    className="dd-btn dd-btn-secondary font-mono-data !px-3 min-w-[48px]"
                  >
                    {d.code}
                  </Link>
                ))}
              </div>
            </>
          )}
        </section>
      </div>
    </div>
  );
}
