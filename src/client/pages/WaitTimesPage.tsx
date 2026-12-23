import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import { ErrorState, LoadingState, UnknownsBox } from '../components/UiPrimitives';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';

const ELECTION_OFFICE_URL = 'https://www.usa.gov/state-election-office';

export function WaitTimesPage() {
  const [data, setData] = useState<Awaited<ReturnType<typeof api.getWaitTimes>> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  const [query, setQuery] = useState('');
  usePageTitle('Live wait times');

  const load = () => {
    setError(null);
    latest(api.getWaitTimes(), setData, setError);
  };

  useEffect(() => {
    load();
  }, []);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading wait times..." />;

  const n = (v: number) => v.toLocaleString('en-US');
  const past = data.mrpSummary;
  const countyCount = new Set(data.feeds.map((f) => f.countyFips || f.feedId)).size;
  const stateCount = new Set(data.feeds.map((f) => f.stateAbbr)).size;
  const q = query.trim().toLowerCase();
  const visibleFeeds = data.feeds.filter((f) =>
    `${f.displayName} ${f.countyName} ${f.stateName} ${f.stateAbbr}`.toLowerCase().includes(q),
  );

  return (
    <div>
      <section className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <p
            className="inline-flex items-center gap-2 px-3 py-1.5 rounded m-0 mb-4 font-mono-data text-[12px] font-medium"
            style={{
              backgroundColor: data.activeElection ? 'var(--live-soft)' : 'var(--paper-sunk)',
              color: data.activeElection ? 'var(--live-ink)' : 'var(--ink-soft)',
            }}
          >
            <span
              className="w-2.5 h-2.5 rounded-full inline-block"
              style={{ backgroundColor: data.activeElection ? 'var(--live)' : 'var(--ink-muted)' }}
              aria-hidden="true"
            />
            {data.activeElection
              ? `Election today · ${data.activeWindow?.notes || data.activeWindow?.election_id}`
              : 'We are not following an election right now'}
          </p>
          <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] font-semibold m-0 mb-3">
            How long are the lines right now?
          </h1>
          <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[66ch]">
            Some counties post how long people are waiting at each polling place. We know of{' '}
            {countyCount} counties in {stateCount} states that do, so most places aren't listed here.
          </p>
        </div>
      </section>

      <div className="dd-container py-10 space-y-12">
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
          <section aria-labelledby="now-heading" className="dd-card p-6">
            <h2 id="now-heading" className="font-serif text-[24px] font-semibold m-0 mb-2">
              {data.activeElection
                ? 'Check the times your county posts.'
                : 'Voting today? Check with your county.'}
            </h2>
            <p className="text-[16px] text-[var(--ink-soft)] m-0">
              {data.activeElection
                ? 'Find your county in the list below. Then go to its election site for the newest times.'
                : `Counties post times on election days, while polls are open. Until then, you can see how long people waited in ${past.year}.`}
            </p>
          </section>
          <section aria-labelledby="where-heading" className="night-band rounded-[6px] p-6">
            <h2 id="where-heading" className="font-serif text-[24px] font-semibold m-0 mb-2">Where do I vote?</h2>
            <p className="text-[16px] text-[var(--on-night-muted)] m-0 mb-4">
              We are not the official source. Your election office has your polling place, its hours
              and any last-minute changes.
            </p>
            <a href={ELECTION_OFFICE_URL} className="dd-btn dd-btn-dark-outline">
              Find your election office
            </a>
          </section>
        </div>

        <section aria-labelledby="feeds-heading">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-4">
            <div>
              <h2 id="feeds-heading" className="font-serif text-[26px] font-semibold m-0">
                Which counties post wait times?
              </h2>
              <p className="text-[15px] text-[var(--ink-soft)] mt-1 mb-0">
                Next to each, how long people waited on average in {past.year}.
              </p>
            </div>
            <div className="w-full sm:w-72">
              <label htmlFor="wait-search" className="sr-only">
                Filter counties that post wait times
              </label>
              <input
                id="wait-search"
                type="search"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="County or state"
                className="dd-input w-full"
              />
            </div>
          </div>

          <div className="table-scroll" tabIndex={0} role="region" aria-label="Counties that post wait times">
            <table className="dd-table">
              <thead>
                <tr>
                  <th scope="col">County</th>
                  <th scope="col">State</th>
                  <th scope="col">Average wait in {past.year}</th>
                  <th scope="col">Waited over 30 minutes</th>
                  <th scope="col">Where that comes from</th>
                </tr>
              </thead>
              <tbody>
                {visibleFeeds.map((f) => (
                  <tr key={f.feedId}>
                    <td>
                      {f.countyFips ? (
                        <Link
                          to={`/places/${f.stateAbbr.toLowerCase()}/${f.countyFips}`}
                          className="font-medium text-[var(--blue)] hover:underline"
                        >
                          {f.displayName}
                        </Link>
                      ) : (
                        <span className="font-medium">{f.displayName}</span>
                      )}
                    </td>
                    <td>
                      <Link to={`/places/${f.stateAbbr.toLowerCase()}`} className="text-[var(--blue)] hover:underline">
                        {f.stateName}
                      </Link>
                    </td>
                    <td className="font-mono-data font-semibold">
                      {f.mrpWaitMeanMinutes !== null ? `${f.mrpWaitMeanMinutes.toFixed(1)} min` : 'No estimate'}
                    </td>
                    <td className="font-mono-data">
                      {f.mrpOver30Prob !== null ? `${Math.round(f.mrpOver30Prob * 100)}%` : 'No estimate'}
                    </td>
                    <td className="text-[13px] text-[var(--ink-soft)]">{f.baselineSourceLabel}</td>
                  </tr>
                ))}
                {visibleFeeds.length === 0 && (
                  <tr>
                    <td colSpan={5}>No county on this list matches “{query}”.</td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </section>

        <section aria-labelledby="past-heading">
          <h2 id="past-heading" className="font-serif text-[26px] font-semibold m-0 mb-2">
            Where did people wait longest in {past.year}?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5 max-w-[72ch]">
            {past.medianMinutes !== null &&
              `Across ${n(past.countiesEstimated)} counties with an estimate, the typical wait was about ${Math.round(past.medianMinutes)} minutes. `}
            These counties had the longest averages among the {n(past.directSpaeCounties)} where at least{' '}
            {past.minResponses} voters answered a national survey.
          </p>

          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4">
            {past.longestCounties.map((c) => (
              <Link
                key={c.fips}
                to={`/places/${c.stateAbbr.toLowerCase()}/${c.fips}?year=${past.year}`}
                className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between"
              >
                <div className="flex items-start justify-between gap-2">
                  <div>
                    <h3 className="font-serif text-[19px] font-semibold text-[var(--ink)] m-0">
                      {c.countyName}, {c.stateAbbr}
                    </h3>
                    <p className="text-[13px] text-[var(--ink-muted)] m-0 mt-1">{c.sourceLabel}</p>
                  </div>
                  <span className="font-mono-data text-[20px] font-semibold text-[var(--orange-deep)] whitespace-nowrap">
                    {c.waitMinutes !== null ? `${Math.round(c.waitMinutes)} min` : 'No estimate'}
                  </span>
                </div>
                {c.over30Prob !== null && (
                  <p className="text-[13px] text-[var(--ink-soft)] m-0 mt-3 pt-2 border-t border-[var(--line)]">
                    {Math.round(c.over30Prob * 100)}% waited more than 30 minutes
                  </p>
                )}
              </Link>
            ))}
          </div>
        </section>

        <UnknownsBox
          items={[
            "This page doesn't show each polling place's posted times yet. It lists the counties that post them.",
            "Posted times are the county's own estimate, often from poll workers. We don't measure lines ourselves.",
            "Most counties don't post times. If yours isn't listed, it doesn't mean there were no lines.",
            `The ${past.year} averages come from voters' answers to a survey, so counties with few answers can be off by a lot.`,
            ...(past.countyMrpSuppressed
              ? [`Where fewer than ${past.minResponses} voters answered, we show the estimate for the whole state instead.`]
              : []),
          ]}
        />
      </div>
    </div>
  );
}
