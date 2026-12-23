import React, { useEffect, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { CountyDetailResponse } from '../../server/types';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
  StatusChip,
  UnknownsBox,
} from '../components/UiPrimitives';
import { MeasureRangeBar } from '../components/Charts';
import { formatWilsonCI } from '../../server/analytics';

export function CountyPage() {
  const { fips = '' } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const yearParam = Number(searchParams.get('year')) || 2024;

  const [data, setData] = useState<CountyDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showNumbers, setShowNumbers] = useState(false);
  const [showAllChanges, setShowAllChanges] = useState(false);

  const load = () => {
    setError(null);
    api
      .getCountyDetail(fips, yearParam)
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, [fips, yearParam]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading county profile and peer group..." />;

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
                  ? `Borough / county area · FIPS ${data.fips} · EAVS reported statewide by ${data.stateName}`
                  : data.isStatisticalCountyRollup
                    ? `Statistical county area · FIPS ${data.fips} · Grouped from town reports · Compared with ${data.peerCount} similar ${data.peerGroupLabel}`
                    : `County profile · FIPS ${data.fips} · Compared with ${data.peerCount} similar ${data.peerGroupLabel}`}
              </p>
              <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] font-semibold m-0 mb-3">
                {data.countyName}, {data.stateAbbr}
              </h1>
              <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[66ch]">
                {data.summarySentence}
              </p>
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <label htmlFor="county-year" className="sr-only">
                Election year
              </label>
              <select
                id="county-year"
                value={data.year}
                onChange={(e) => setSearchParams({ year: e.target.value })}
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
                  Live wait feed →
                </Link>
              )}
            </div>
          </div>

          <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
            <div className="dd-card p-4">
              <div className="eyebrow">Registered voters</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.registeredVoters !== null ? data.registeredVoters.toLocaleString('en-US') : 'Not reported'}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Ballots cast</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.turnoutTotal !== null ? data.turnoutTotal.toLocaleString('en-US') : 'Not reported'}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Reporting score</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.reportingPct !== null ? `${Math.round(data.reportingPct * 100)}%` : 'Not scored'}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Rural share (Census)</div>
              <div className="font-serif text-[26px] font-semibold mt-1">
                {data.formattedRuralPct}
              </div>
            </div>
          </div>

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
        <section aria-labelledby="county-compare-heading">
          <h2 id="county-compare-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            {data.statewideEavsOnly
              ? `Local measures & statewide reporting (${data.countyName})`
              : `How ${data.countyName} compares with similar ${data.peerGroupLabel}`}
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            {data.statewideEavsOnly
              ? `${data.stateName} files EAVS election administration counts statewide rather than by borough. Where borough-level survey or baseline data exists (such as 2024 wait times), it appears below.`
              : `Shaded bar marks the middle half of ${data.peerCount} ${data.peerGroupLabel} with similar voter base and rural population share.`}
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
                      Peer median: {m.formattedPeerMedian}
                      {m.wilsonCI
                        ? ` · 95% CI: ${formatWilsonCI(m.wilsonCI, m.unit)}`
                        : ''}
                      {m.numerator !== null && m.denominator !== null
                        ? ` · ${m.numerator.toLocaleString('en-US')} / ${m.denominator.toLocaleString('en-US')}`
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

        {data.findings.length > 0 && (
          <section aria-labelledby="county-findings-heading">
            <h2 id="county-findings-heading" className="font-serif text-[26px] font-semibold m-0 mb-4">
              Standout findings for {data.countyName}
            </h2>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
              {data.findings.map((f) => (
                <FindingCard key={f.id} finding={f} showNumbers={showNumbers} />
              ))}
            </div>
          </section>
        )}

        {data.unknowns && data.unknowns.length > 0 && (
          <UnknownsBox items={data.unknowns} />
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
                Open in Explore →
              </Link>
            </div>
            <div
              className="table-scroll"
              tabIndex={0}
              role="region"
              aria-label={`Cities and towns in ${data.countyName}`}
            >
              <table className="dd-table">
                <thead>
                  <tr>
                    <th scope="col">Election office</th>
                    <th scope="col">Type</th>
                    <th scope="col">Registered</th>
                    <th scope="col">Ballots cast</th>
                    <th scope="col">Mail rejected</th>
                    <th scope="col">List removals</th>
                  </tr>
                </thead>
                <tbody>
                  {data.constituentVcus.map((v) => (
                    <tr key={v.canonicalGeoId}>
                      <td className="font-medium text-[var(--ink)]">
                        <span>{v.jurisdictionName}</span>
                        {v.isMultiCountyVcu && (
                          <span className="ml-2 inline-block text-[11px] font-mono-data text-[var(--orange-deep)] bg-[var(--orange-soft)] border border-[#f5b97d] rounded px-1.5 py-0.5 whitespace-nowrap">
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
                        {v.registeredVoters !== null ? v.registeredVoters.toLocaleString('en-US') : 'Not reported'}
                      </td>
                      <td className="font-mono-data">
                        {v.turnoutTotal !== null ? v.turnoutTotal.toLocaleString('en-US') : 'Not reported'}
                      </td>
                      <td className="font-mono-data">
                        {v.mailRejectionRate !== null ? `${(v.mailRejectionRate * 100).toFixed(2)}%` : 'Not reported'}
                      </td>
                      <td className="font-mono-data">
                        {v.purgeRate !== null ? `${(v.purgeRate * 100).toFixed(1)}%` : 'Not reported'}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        )}

        {/* Historical cycles table */}
        <section aria-labelledby="county-history-heading">
          <h2 id="county-history-heading" className="font-serif text-[26px] font-semibold m-0 mb-4">
            Past election cycles ({data.countyName})
          </h2>
          {data.history.length === 0 ? (
            <div className="dd-card p-5 text-[15px] text-[var(--ink-soft)]">
              {data.stateName} reports EAVS administration totals at the statewide level rather than
              for individual boroughs or counties.{' '}
              <Link
                to={`/places/${data.stateAbbr.toLowerCase()}?year=${data.year}`}
                className="font-semibold text-[var(--blue)] hover:underline"
              >
                View {data.stateName} statewide election history →
              </Link>
            </div>
          ) : (
            <div className="table-scroll" tabIndex={0} role="region" aria-label="County historical table">
              <table className="dd-table">
                <thead>
                  <tr>
                    <th scope="col">Year</th>
                    <th scope="col">Ballots cast</th>
                    <th scope="col">Mail rejected</th>
                    <th scope="col">Mail returned</th>
                    <th scope="col">List removals</th>
                  </tr>
                </thead>
                <tbody>
                  {data.history.map((h) => (
                    <tr key={h.year}>
                      <td className="font-mono-data font-semibold">{h.year}</td>
                      <td className="font-mono-data">
                        {h.turnoutTotal !== null ? h.turnoutTotal.toLocaleString('en-US') : 'Not reported'}
                      </td>
                      <td className="font-mono-data">
                        {h.mailRejectionRate !== null ? `${(h.mailRejectionRate * 100).toFixed(2)}%` : 'Not reported'}
                      </td>
                      <td className="font-mono-data">
                        {h.mailReturnRate !== null ? `${(h.mailReturnRate * 100).toFixed(1)}%` : 'Not reported'}
                      </td>
                      <td className="font-mono-data">
                        {h.purgeRate !== null ? `${(h.purgeRate * 100).toFixed(1)}%` : 'Not reported'}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>

        {/* State rules & Recent rule / court log */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
          <section aria-labelledby="county-rules-heading" className="dd-card p-6">
            <div className="flex flex-wrap items-center justify-between gap-2 mb-4">
              <h2 id="county-rules-heading" className="font-serif text-[24px] font-semibold m-0">
                {data.stateName} voting rules applying here
              </h2>
              <Link to={`/places/${data.stateAbbr.toLowerCase()}`} className="text-[14px] font-semibold text-[var(--blue)] hover:underline">
                Full {data.stateName} overview →
              </Link>
            </div>
            <dl className="divide-y divide-[var(--line)] m-0">
              {data.rules.map((r, idx) => (
                <div key={idx} className="py-3 flex flex-col sm:flex-row sm:justify-between gap-1">
                  <dt className="text-[14px] font-medium text-[var(--ink-soft)]">{r.label}</dt>
                  <dd className="m-0 font-mono-data text-[13px] text-[var(--ink)] sm:text-right">{r.value}</dd>
                </div>
              ))}
            </dl>
          </section>

          <section aria-labelledby="county-changes-heading" className="dd-card p-6">
            <div className="flex flex-wrap items-center justify-between gap-2 mb-4">
              <h2 id="county-changes-heading" className="font-serif text-[24px] font-semibold m-0">
                Recent rule &amp; court log ({data.changeLog.length})
              </h2>
              {data.changeLog.length > 6 && (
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
                {(showAllChanges ? data.changeLog : data.changeLog.slice(0, 6)).map((ev, idx) => (
                  <li key={idx} className="py-3">
                    <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                      {ev.date} · {ev.category.toUpperCase()}
                    </div>
                    <div className="font-medium text-[15px] text-[var(--ink)]">{ev.title}</div>
                    <div className="text-[13px] text-[var(--ink-soft)]">{ev.detail}</div>
                  </li>
                ))}
              </ol>
            )}
          </section>
        </div>

        {data.errata.length > 0 && (
          <section
            aria-labelledby="county-errata-heading"
            className="bg-[var(--paper-sunk)] border-l-4 border-[var(--orange)] p-5 rounded-r-[6px]"
          >
            <h2 id="county-errata-heading" className="font-serif text-[20px] font-semibold m-0 mb-2">
              Known EAVS reporting notes for {data.countyName}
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
