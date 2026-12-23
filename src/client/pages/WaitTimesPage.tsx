import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import { ErrorState, LoadingState, UnknownsBox } from '../components/UiPrimitives';

export function WaitTimesPage() {
  const [data, setData] = useState<Awaited<ReturnType<typeof api.getWaitTimes>> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [query, setQuery] = useState('');

  const load = () => {
    setError(null);
    api
      .getWaitTimes()
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, []);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading live polling wait-time registry..." />;

  const q = query.trim().toLowerCase();
  const visibleFeeds = q
    ? data.feeds.filter(
        (f) =>
          f.displayName.toLowerCase().includes(q) ||
          f.countyName.toLowerCase().includes(q) ||
          f.stateName.toLowerCase().includes(q) ||
          f.stateAbbr.toLowerCase().includes(q),
      )
    : data.feeds;

  return (
    <div>
      <section className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <div className="inline-flex items-center gap-2 px-3 py-1.5 rounded mb-4 font-mono-data text-[12px] font-medium"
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
              ? `Live polling window active · ${data.activeWindow?.notes || data.activeWindow?.election_id}`
              : `No active election window today · ${data.feedCount} county feeds on standby`}
          </div>

          <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] font-semibold m-0 mb-3">
            Live polling-place wait times
          </h1>
          <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[66ch]">
            During early voting and Election Day windows, our poller checks {data.feedCount}{' '}
            official county ArcGIS and Tenex feeds every five minutes using a strict PII allowlist.
            Between elections, you can inspect 2024 wait-time baselines across{' '}
            {data.mrpSummary.countiesEstimated.toLocaleString('en-US')} counties (including{' '}
            {data.mrpSummary.directSpaeCounties.toLocaleString('en-US')} counties with direct SPAE
            survey samples of n ≥ 10).
          </p>
          {data.mrpSummary.countyMrpSuppressed && (
            <p className="font-mono-data text-[13px] text-[var(--ink-muted)] mt-3 mb-0 max-w-[72ch]">
              Quality-gate note: County-level MRP point estimates in the 2024 release were
              suppressed by the pipeline validation gate, so we display direct SPAE county surveys
              where sample sizes are at least 10 respondents and statewide MRP baselines elsewhere.
            </p>
          )}
        </div>
      </section>

      <div className="dd-container py-10 space-y-12">
        {/* 34 registered live county feeds */}
        <section aria-labelledby="live-feeds-heading">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-4">
            <div>
              <h2 id="live-feeds-heading" className="font-serif text-[26px] font-semibold m-0">
                Registered live county feeds ({visibleFeeds.length})
              </h2>
              <p className="text-[14px] text-[var(--ink-soft)] mt-1 mb-0">
                Official county wait-time endpoints paired with each county’s 2024 survey or
                statewide MRP baseline.
              </p>
            </div>
            <div className="w-full sm:w-72">
              <label htmlFor="wait-search" className="sr-only">
                Search counties with live wait feeds
              </label>
              <input
                id="wait-search"
                type="search"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="Filter by county or state..."
                className="dd-input w-full"
              />
            </div>
          </div>

          <div className="table-scroll" tabIndex={0} role="region" aria-label="Registered live wait-time feeds">
            <table className="dd-table">
              <thead>
                <tr>
                  <th scope="col">County</th>
                  <th scope="col">State</th>
                  <th scope="col">Feed type</th>
                  <th scope="col">2024 baseline</th>
                  <th scope="col">Over 30m chance</th>
                  <th scope="col">Source</th>
                  <th scope="col">Status</th>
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
                    <td className="font-mono-data">{f.stateAbbr}</td>
                    <td className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                      {f.adapter === 'tenex_mapbox_html' ? 'Tenex ElectionLink' : 'ArcGIS Feature Layer'}
                    </td>
                    <td className="font-mono-data font-semibold">
                      {f.mrpWaitMeanMinutes !== null ? `${f.mrpWaitMeanMinutes.toFixed(1)} min` : 'Not modeled'}
                    </td>
                    <td className="font-mono-data">
                      {f.mrpOver30Prob !== null ? `${Math.round(f.mrpOver30Prob * 100)}%` : '—'}
                    </td>
                    <td className="font-mono-data text-[12px] text-[var(--ink-soft)]">
                      {f.baselineSourceLabel}
                    </td>
                    <td className="font-mono-data text-[12px] uppercase text-[var(--ink-muted)]">
                      {f.lastStatus}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        {/* Longest estimated waits in 2024 */}
        <section aria-labelledby="mrp-wait-heading">
          <h2 id="mrp-wait-heading" className="font-serif text-[26px] font-semibold m-0 mb-2">
            Counties with the longest 2024 surveyed wait times
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            Across {data.mrpSummary.countiesEstimated.toLocaleString('en-US')} counties with 2024
            baselines, the median wait was{' '}
            <strong className="font-mono-data">
              {data.mrpSummary.medianMinutes !== null ? `${data.mrpSummary.medianMinutes.toFixed(1)} minutes` : '—'}
            </strong>
            . Below are the highest-wait counties with direct MIT SPAE samples (n ≥ 10).
          </p>

          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4">
            {data.mrpSummary.longestCounties.map((c) => (
              <Link
                key={c.fips}
                to={`/places/${c.stateAbbr.toLowerCase()}/${c.fips}`}
                className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between"
              >
                <div className="flex items-start justify-between gap-2">
                  <div>
                    <div className="font-serif text-[19px] font-semibold text-[var(--ink)]">
                      {c.countyName}
                    </div>
                    <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                      {c.stateName} ({c.stateAbbr}) · {c.sourceLabel}
                    </div>
                  </div>
                  <div className="font-mono-data text-[20px] font-semibold text-[var(--orange-deep)]">
                    {c.waitMinutes !== null ? `${c.waitMinutes.toFixed(1)}m` : '—'}
                  </div>
                </div>
                <div className="font-mono-data text-[12px] text-[var(--ink-soft)] mt-3 pt-2 border-t border-[var(--line)]">
                  Share waiting &gt;30 min:{' '}
                  {c.over30Prob !== null ? `${Math.round(c.over30Prob * 100)}%` : '—'}
                </div>
              </Link>
            ))}
          </div>
        </section>

        <UnknownsBox
          items={[
            'Only a small share of U.S. counties publish machine-readable live wait-time APIs. Absence from the 34-feed list means no public live feed exists, not that wait times were zero.',
            'County-level MRP estimates in the 2024 release did not clear the cross-validation kill gate and are intentionally suppressed; where direct SPAE county samples have fewer than 10 respondents, we show the statewide MRP baseline instead.',
            'All live feed ingestion enforces a strict field allowlist so voter, clerk, or contact PII is discarded before storage.',
          ]}
        />
      </div>
    </div>
  );
}
