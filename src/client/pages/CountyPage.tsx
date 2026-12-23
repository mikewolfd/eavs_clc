import React, { useEffect, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { api, type ZipLookup } from '../api';
import type { CountyDetailResponse } from '../../server/types';
import { HeldBackNote, missing } from '../components/HeldBack';
import { ApiLink } from '../components/ApiLink';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
  UnknownsBox,
} from '../components/UiPrimitives';
import { ChangesCard, KnownErrors, MeasureList, RulesCard, VoterLinks } from '../components/PlaceSections';
import { ZipDetails, ZipNote } from '../components/ZipDetails';
import { SortableTable } from '../components/SortableTable';
import { MeasureLink, type MeasureView } from '../components/PlaceText';
import { countyPath, districtPath, townPath } from '../../places';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';
import { roughShare, zipIn } from '../zip';

export function CountyPage() {
  const { fips = '' } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const yearParam = Number(searchParams.get('year')) || undefined;

  const zip = zipIn(searchParams.get('zip') ?? '');
  const [zipFound, setZipFound] = useState<ZipLookup | null>(null);
  const [data, setData] = useState<CountyDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  const [showNumbers, setShowNumbers] = useState(false);
  usePageTitle(data ? `${data.countyName}, ${data.stateAbbr}` : null);

  const load = () => {
    setError(null);
    latest(api.getCountyDetail(fips, yearParam), setData, setError);
  };

  useEffect(() => {
    load();
  }, [fips, yearParam]);

  useEffect(() => {
    if (!zip) return;
    let current = true;
    // The county page works without the ZIP code, so a failure only hides that part.
    api.getZip(zip).then((place) => current && setZipFound(place)).catch(() => undefined);
    return () => {
      current = false;
    };
  }, [zip]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data || data.fips !== fips.padStart(5, '0')) return <LoadingState message="Loading this county..." />;

  const view: MeasureView = { level: 'county', state: data.stateAbbr, year: data.year };
  const townView: MeasureView = { ...view, level: 'town' };
  const county = { fips: data.fips, name: data.countyName, stateAbbr: data.stateAbbr, stateName: data.stateName };
  // Only say something about a ZIP code that really reaches this county.
  const place = zipFound?.zip === zip && zipFound.counties.some((c) => c.fips === data.fips) ? zipFound : null;

  return (
    <div>
      <header className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex flex-wrap gap-2">
            <Link to="/places" className="text-[var(--blue)] hover:underline">
              Places
            </Link>
            <span aria-hidden="true">/</span>
            <Link to={`/places/${data.stateAbbr.toLowerCase()}?year=${data.year}`} className="text-[var(--blue)] hover:underline">
              {data.stateName}
            </Link>
            <span aria-hidden="true">/</span>
            <span>{data.countyName}</span>
          </nav>

          <div className="flex flex-wrap items-start justify-between gap-4 mb-5">
            <div>
              <p className="eyebrow m-0 mb-2">
                {data.statewideEavsOnly
                  ? `Borough or county area · ${data.stateName}`
                  : data.isStatisticalCountyRollup
                    ? `Statistical county area · ${data.stateName} · grouped from town reports · compared with ${data.peerCount.toLocaleString('en-US')} similar ${data.peerGroupLabel}`
                    : `County · ${data.stateName} · compared with ${data.peerCount.toLocaleString('en-US')} similar counties`}
              </p>
              <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] font-semibold m-0 mb-3">
                {data.countyName}, {data.stateAbbr}
              </h1>
              <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[66ch]">
                {data.summarySentence}
              </p>
              {place && <ZipNote place={place} county={county} />}
              {data.missingYear !== null && (
                <p className="text-[15px] text-[var(--ink-soft)] mt-3 mb-0" role="status">
                  We have no data for {data.countyName} in {data.missingYear}. This is {data.year}.
                </p>
              )}
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <label htmlFor="county-year" className="sr-only">
                Election year
              </label>
              <select
                id="county-year"
                value={data.year}
                onChange={(e) => setSearchParams({ year: e.target.value, ...(zip ? { zip } : {}) })}
                className="dd-select font-mono-data"
              >
                {data.availableYears.map((yr) => (
                  <option key={yr} value={yr}>
                    {yr} election
                  </option>
                ))}
              </select>
              <ShowNumbersToggle open={showNumbers} onToggle={() => setShowNumbers((v) => !v)} />
              {data.hasLiveWaitFeed && (
                <Link to="/wait-times" className="dd-btn dd-btn-primary">
                  See live wait times
                </Link>
              )}
            </div>
          </div>

          <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
            <div className="dd-card p-4">
              <div className="eyebrow">Registered voters</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.registeredVoters !== null ? data.registeredVoters.toLocaleString('en-US') : missing(data.heldBack?.counts, 'registered')}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Ballots cast</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.turnoutTotal !== null ? data.turnoutTotal.toLocaleString('en-US') : missing(data.heldBack?.counts, 'ballots')}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Reporting score</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.reportingPct !== null ? `${Math.round(data.reportingPct * 100)}%` : 'Not scored'}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">People in rural areas, 2020</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.formattedRuralPct}
              </div>
            </div>
          </div>

          {data.heldBack && <HeldBackNote note={data.heldBack.note} />}

          {data.leftOut && (
            <div role="note" aria-label="What these numbers leave out" className="mt-5 bg-[var(--orange-soft)] border-l-4 border-[var(--orange)] p-4 rounded-r-[6px] text-[15px] text-[var(--ink)]">
              These numbers leave out{' '}
              <Link to={`${townPath(data.stateAbbr, data.leftOut.id)}?year=${data.year}`} className="font-semibold text-[var(--blue)] underline">
                {data.leftOut.name}
              </Link>
              {data.leftOut.others > 0 && ` and ${data.leftOut.others} smaller ${data.leftOut.others === 1 ? 'place' : 'places'}`}, which{' '}
              {data.leftOut.others > 0 ? 'cross county lines and report' : 'crosses county lines and reports'} separately.{' '}
              {data.leftOut.name} has {data.leftOut.registeredVoters.toLocaleString('en-US')} registered voters.
            </div>
          )}

          {data.isStatisticalCountyRollup && (
            <div
              role="note"
              aria-label="Statistical county rollup note"
              className="mt-5 bg-[var(--paper-sunk)] border-l-4 border-[var(--blue)] p-4 rounded-r-[6px] text-[14px] text-[var(--ink-soft)]"
            >
              Cities and towns run elections in {data.stateName} and file separate federal reports.
              Numbers on this page group local reports inside {data.countyName} and compare them
              only with other town-grouped county areas.
            </div>
          )}
        </div>
      </header>

      <div className="dd-container py-10 space-y-12">
        {place && <ZipDetails place={place} county={county} />}

        <section aria-labelledby="county-compare-heading">
          <h2 id="county-compare-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            How does {data.countyName} compare in {data.year}?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            {data.statewideEavsOnly
              ? `${data.stateName} reports as a whole, not area by area. Wait times for ${data.waitYear} are the one measure we have for ${data.countyName}.`
              : `The shaded bar is where the middle half of similar counties fall. The line is the typical one. Similar here means ${data.peerGroupLabel}.`}
          </p>

          <MeasureList measures={data.measures} showNumbers={showNumbers} typicalLabel="Typical similar county" view={view} />

          {data.similarCounties.length > 0 && (
            <div className="mt-6">
              <h3 className="font-serif text-[19px] font-semibold m-0 mb-1">Which counties count as similar?</h3>
              <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-3 max-w-[72ch]">
                {data.similarCounties.length < data.peerCount
                  ? `The ${data.similarCounties.length} closest in number of voters, of ${data.peerCount.toLocaleString('en-US')}.`
                  : 'All of them, closest in number of voters first.'}{' '}
                <Link
                  to={`/places/compare?p=${[data.fips, ...data.similarCounties.slice(0, 3).map((c) => c.fips)].join(',')}&year=${data.year}`}
                  className="text-[var(--blue)] underline"
                >
                  Compare the closest three side by side
                </Link>
              </p>
              <ul className="list-none m-0 p-0 flex flex-wrap gap-2">
                {data.similarCounties.map((c) => (
                  <li key={c.fips}>
                    <Link to={`${countyPath(c.stateAbbr, c.fips)}?year=${data.year}`} className="dd-btn dd-btn-secondary !px-3">
                      {c.name}, {c.stateAbbr}
                    </Link>
                  </li>
                ))}
              </ul>
            </div>
          )}
        </section>

        {data.findings.length > 0 && (
          <section aria-labelledby="county-findings-heading">
            <h2 id="county-findings-heading" className="font-serif text-[26px] font-semibold m-0 mb-4">
              What stands out in {data.countyName}?
            </h2>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
              {data.findings.map((f) => (
                <FindingCard key={f.id} finding={f} showNumbers={showNumbers} />
              ))}
            </div>
          </section>
        )}

        {data.unknowns && data.unknowns.length > 0 && (
          <UnknownsBox
            items={data.unknowns}
            except={data.stateAbbr}
            link={
              data.isStatisticalCountyRollup
                ? { to: `/explore?level=town&state=${data.stateAbbr}&year=${data.year}`, label: `See every city and town in ${data.stateName}` }
                : undefined
            }
          />
        )}

        {data.constituentVcus && data.constituentVcus.length > 0 && (
          <section aria-labelledby="county-vcus-heading">
            <div className="flex flex-wrap items-end justify-between gap-3 mb-4">
              <div>
                <h2 id="county-vcus-heading" className="font-serif text-[26px] font-semibold m-0">
                  Cities and towns in {data.countyName} ({data.year})
                </h2>
                <p className="text-[14px] text-[var(--ink-soft)] mt-1 mb-0">
                  Local election offices reporting separately inside {data.countyName}. Rates for
                  very small towns or shifted records are held back rather than estimated.
                </p>
              </div>
              <Link
                to={`/explore?level=town&state=${data.stateAbbr}&year=${data.year}`}
                className="dd-btn dd-btn-secondary !py-1.5 text-[13px]"
              >
                Chart and compare them →
              </Link>
            </div>
            <div
              className="table-scroll"
              tabIndex={0}
              role="region"
              aria-label={`Cities and towns in ${data.countyName}`}
            >
              <SortableTable
                columns={[
                  { label: 'Election office', value: (v) => v.jurisdictionName },
                  { label: 'Type', value: (v) => v.vcuAdminGrain ?? 'municipality' },
                  { label: 'Registered', value: (v) => v.registeredVoters },
                  { label: 'Ballots cast', value: (v) => v.turnoutTotal },
                  { label: 'Mail rejected', value: (v) => v.mailRejectionRate, link: <MeasureLink measure="mail_rejection_rate" view={townView}>Mail rejected</MeasureLink> },
                  { label: 'List removals', value: (v) => v.purgeRate, link: <MeasureLink measure="purge_rate" view={townView}>List removals</MeasureLink> },
                ]}
                rows={data.constituentVcus}
              >
                {(v) => (
                  <tr key={v.canonicalGeoId}>
                    <td className="font-medium text-[var(--ink)]">
                      <Link
                        to={`${townPath(v.stateAbbr, v.canonicalGeoId)}?year=${v.year}`}
                        className="text-[var(--blue)] hover:underline"
                      >
                        {v.jurisdictionName}
                      </Link>
                      {v.isMultiCountyVcu && (
                        <span className="ml-2 inline-block text-[12px] font-mono-data text-[var(--orange-deep)] bg-[var(--orange-soft)] border border-[#f5b97d] rounded px-1.5 py-0.5 whitespace-nowrap">
                          {v.vcuAdminGrain === 'city'
                            ? 'Multi-county city (excluded from county rollup)'
                            : 'Multi-county municipality (excluded from county rollup)'}
                        </span>
                      )}
                    </td>
                    <td className="font-mono-data text-[12px] text-[var(--ink-muted)] capitalize">
                      {v.vcuAdminGrain ?? 'municipality'}
                    </td>
                    <td className="font-mono-data">
                      {v.registeredVoters !== null ? v.registeredVoters.toLocaleString('en-US') : missing(v.heldBack?.counts, 'registered')}
                    </td>
                    <td className="font-mono-data">
                      {v.turnoutTotal !== null ? v.turnoutTotal.toLocaleString('en-US') : missing(v.heldBack?.counts, 'ballots')}
                    </td>
                    <td className="font-mono-data">
                      {v.mailRejectionRate !== null ? `${(v.mailRejectionRate * 100).toFixed(2)}%` : 'Not reported'}
                    </td>
                    <td className="font-mono-data">
                      {v.purgeRate !== null ? `${(v.purgeRate * 100).toFixed(1)}%` : missing(v.heldBack?.counts, 'registered', 'removed')}
                    </td>
                  </tr>
                )}
              </SortableTable>
            </div>
          </section>
        )}

        {data.districts.length > 0 && (
          <section id="districts" aria-labelledby="county-districts-heading">
            <h2 id="county-districts-heading" className="font-serif text-[26px] font-semibold m-0 mb-2">
              Which congressional {data.districts.length > 1 ? 'districts' : 'district'} is {data.countyName} in?
            </h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 max-w-[72ch]">
              {data.districts.length > 1 && "Shares are of the county's people 18 and older in the 2020 Census. "}
              The district lines are those of the {data.districtCongress}th Congress, elected in {1788 + 2 * (data.districtCongress - 1)}.
            </p>
            <ul className="list-none m-0 p-0 flex flex-wrap gap-x-6 gap-y-3">
              {data.districts.map((d) => (
                <li key={d.code} className="text-[15px] text-[var(--ink-soft)]">
                  <Link to={districtPath(data.stateAbbr, d.code)} className="text-[var(--blue)] underline font-semibold">
                    {d.name}
                  </Link>{' '}
                  {data.districts.length > 1 && roughShare(d.share).toLowerCase()}
                </li>
              ))}
            </ul>
          </section>
        )}

        {data.localContext.length > 0 && (
          <section aria-labelledby="county-context-heading">
            <h2 id="county-context-heading" className="font-serif text-[26px] font-semibold m-0 mb-2">
              What is {data.countyName} like?
            </h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4">
              Background that helps read the numbers. We never rank places by it.
            </p>
            <dl className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-3 m-0">
              {data.localContext.map((f) => (
                <div key={f.label} className="dd-card p-4">
                  <dt className="text-[14px] text-[var(--ink-soft)]">{f.label}</dt>
                  <dd className="m-0 mt-1 text-[18px] font-semibold text-[var(--ink)]">{f.value}</dd>
                  <dd className="m-0 mt-0.5 text-[13px] text-[var(--ink-muted)]">{f.detail}</dd>
                </div>
              ))}
            </dl>
          </section>
        )}

        {/* Historical cycles table */}
        <section aria-labelledby="county-history-heading">
          <h2 id="county-history-heading" className="font-serif text-[26px] font-semibold m-0 mb-4">
            How has {data.countyName} changed over time?
          </h2>
          {data.history.length === 0 ? (
            <div className="dd-card p-5 text-[15px] text-[var(--ink-soft)]">
              {data.stateName} reports as a whole, not area by area.{' '}
              <Link
                to={`/places/${data.stateAbbr.toLowerCase()}?year=${data.year}`}
                className="font-semibold text-[var(--blue)] hover:underline"
              >
                See {data.stateName}
              </Link>
            </div>
          ) : (
            <div className="table-scroll" tabIndex={0} role="region" aria-label="Past elections">
              <SortableTable
                columns={[
                  { label: 'Year', value: (h) => h.year },
                  { label: 'Ballots cast', value: (h) => h.turnoutTotal },
                  { label: 'Mail ballots rejected', value: (h) => h.mailRejectionRate, link: <MeasureLink measure="mail_rejection_rate" view={view}>Mail ballots rejected</MeasureLink> },
                  { label: 'Mail ballots sent back', value: (h) => h.mailReturnRate, link: <MeasureLink measure="mail_return_rate" view={view}>Mail ballots sent back</MeasureLink> },
                  { label: 'Taken off the voter list', value: (h) => h.purgeRate, link: <MeasureLink measure="purge_rate" view={view}>Taken off the voter list</MeasureLink> },
                ]}
                rows={data.history}
                initialSort={{ key: 'Year', dir: 'asc' }}
              >
                {(h) => (
                  <tr key={h.year}>
                    <td className="font-mono-data font-semibold">
                      <Link to={`?year=${h.year}${zip ? `&zip=${zip}` : ''}`} className="text-[var(--blue)] hover:underline">
                        {h.year}
                      </Link>
                    </td>
                    <td className="font-mono-data">
                      {h.turnoutTotal !== null ? h.turnoutTotal.toLocaleString('en-US') : missing(h.heldBack, 'ballots')}
                    </td>
                    <td className="font-mono-data">
                      {h.mailRejectionRate !== null ? `${(h.mailRejectionRate * 100).toFixed(2)}%` : missing(h.heldBack, 'mail')}
                    </td>
                    <td className="font-mono-data">
                      {h.mailReturnRate !== null ? `${(h.mailReturnRate * 100).toFixed(1)}%` : missing(h.heldBack, 'mail')}
                    </td>
                    <td className="font-mono-data">
                      {h.purgeRate !== null ? `${(h.purgeRate * 100).toFixed(1)}%` : missing(h.heldBack, 'registered', 'removed')}
                    </td>
                  </tr>
                )}
              </SortableTable>
            </div>
          )}
        </section>

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 items-start">
          <RulesCard stateName={data.stateName} rules={data.rules} rulesYear={data.rulesYear} />
          <ChangesCard stateName={data.stateName} changes={data.changeLog} courtCaseTotal={data.courtCaseTotal} />
        </div>

        <KnownErrors place={data.countyName} errata={data.errata} />

        <section aria-labelledby="county-next-heading" className="border-t border-[var(--line)] pt-8">
          <h2 id="county-next-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">Where next?</h2>
          <div className="flex flex-wrap gap-3">
            <Link
              to={`/places/${data.stateAbbr.toLowerCase()}?year=${data.year}`}
              className="dd-btn dd-btn-secondary"
            >
              See every county in {data.stateName}
            </Link>
            <Link to={`/places/compare?p=${data.fips}&year=${data.year}`} className="dd-btn dd-btn-secondary">
              Compare {data.countyName} with other places
            </Link>
            <VoterLinks />
            <ApiLink to={`/api/places/county/${data.fips}?year=${data.year}`} className="dd-btn dd-btn-secondary">
              Get this page's data (JSON)
            </ApiLink>
          </div>
        </section>
      </div>
    </div>
  );
}
