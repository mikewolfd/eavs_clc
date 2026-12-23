import React, { useEffect, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { StateDetailResponse } from '../../server/types';
import { HeldBackNote } from '../components/HeldBack';
import { ApiLink } from '../components/ApiLink';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
  StatusChip,
} from '../components/UiPrimitives';
import { ChangesCard, KnownErrors, MeasureList, RulesCard, VoterLinks, YearNotice } from '../components/PlaceSections';
import { TOPIC_BY_SLUG } from '../../server/topics';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';

export function StatePage() {
  const { state = '' } = useParams();
  const [searchParams, setSearchParams] = useSearchParams();
  const yearParam = Number(searchParams.get('year')) || undefined;
  const measureParam = searchParams.get('measure') || undefined;

  const [data, setData] = useState<StateDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  const [showNumbers, setShowNumbers] = useState(false);
  usePageTitle(data?.stateName ?? null);

  const load = () => {
    setError(null);
    latest(api.getStateDetail(state, yearParam, measureParam), setData, setError);
  };

  useEffect(() => {
    load();
  }, [state, yearParam, measureParam]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data || data.stateAbbr.toLowerCase() !== state.toLowerCase()) return <LoadingState message={'Loading this state...'} />;

  const gridTopic = TOPIC_BY_SLUG[data.measureOptions.find((o) => o.key === data.measureKey)?.topicSlug ?? ''];

  const updateQuery = (next: { year?: number; measure?: string }) => {
    const sp = new URLSearchParams(searchParams);
    if (next.year) sp.set('year', String(next.year));
    if (next.measure) sp.set('measure', next.measure);
    setSearchParams(sp);
  };

  return (
    <div>
      {/* State header */}
      <header className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex gap-2">
            <Link to="/places" className="text-[var(--blue)] hover:underline">
              Places
            </Link>
            <span aria-hidden="true">/</span>
            <span>{data.stateName}</span>
          </nav>

          <div className="flex flex-wrap items-start justify-between gap-4 mb-5">
            <div>
              <p className="eyebrow m-0 mb-2">
                {data.isStatisticalCountyRollupState
                  ? `State · ${data.kpis.countyCount} county areas (grouped from town reports) · ${data.year}`
                  : `State · ${data.kpis.countyCount} county areas · ${data.year}`}
              </p>
              <h1 className="font-serif text-[clamp(32px,4.5vw,46px)] font-semibold m-0 mb-3">
                {data.stateName}
              </h1>
              <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[66ch]">
                {data.summarySentence}
              </p>
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <div>
                <label htmlFor="state-year-select" className="sr-only">
                  Election year
                </label>
                <select
                  id="state-year-select"
                  value={data.year}
                  onChange={(e) => updateQuery({ year: Number(e.target.value) })}
                  className="dd-select font-mono-data"
                >
                  {data.availableYears.map((yr) => (
                    <option key={yr} value={yr}>
                      {yr} election
                    </option>
                  ))}
                </select>
              </div>
              <ShowNumbersToggle open={showNumbers} onToggle={() => setShowNumbers((v) => !v)} />
            </div>
          </div>

          <div className="grid grid-cols-2 lg:grid-cols-4 gap-3 pt-2">
            <div className="dd-card p-4">
              <div className="eyebrow">Reporting score</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.reportingPct !== null ? `${Math.round(data.kpis.reportingPct * 100)}%` : 'Not scored'}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                Share of survey questions answered
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Registered voters</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.registeredVoters !== null
                  ? data.kpis.registeredVoters.toLocaleString('en-US')
                  : data.heldBackNote
                    ? 'Left out'
                    : 'Not reported'}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">On the list in {data.year}</div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">Ballots cast</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.turnoutTotal !== null
                  ? data.kpis.turnoutTotal.toLocaleString('en-US')
                  : 'Not reported'}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                {data.kpis.turnoutRateCvap !== null
                  ? `${(data.kpis.turnoutRateCvap * 100).toFixed(1)}% of eligible voters`
                  : `In the ${data.year} election`}
              </div>
            </div>
            <div className="dd-card p-4">
              <div className="eyebrow">County areas</div>
              <div className="font-serif text-[28px] font-semibold text-[var(--ink)] mt-1">
                {data.kpis.countyCount}
              </div>
              <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                Census code {data.stateFips}
              </div>
            </div>
          </div>

          {data.heldBackNote && <HeldBackNote note={data.heldBackNote} />}

          {data.governanceBanner && (
            <div
              role="note"
              aria-label="How elections are administered"
              className="mt-5 bg-[var(--paper-sunk)] border-l-4 border-[var(--blue)] p-4 rounded-r-[6px] text-[14px] text-[var(--ink-soft)] flex flex-wrap items-center justify-between gap-3"
            >
              <p className="m-0 max-w-[74ch]">{data.governanceBanner}</p>
              {data.vcuAvailable && (
                <Link
                  to={`/explore?level=town&state=${data.stateAbbr}&year=${data.year}`}
                  className="dd-btn dd-btn-secondary !py-1.5 text-[13px] whitespace-nowrap"
                >
                  Explore cities and towns →
                </Link>
              )}
            </div>
          )}
        </div>
      </header>

      <div className="dd-container py-10 space-y-12">
        <section aria-labelledby="state-findings-heading">
          <h2 id="state-findings-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            What stands out in {data.stateName}?
          </h2>
          {data.findings.length > 0 ? (
            <>
              <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
                Ranked by how many checks agree.{' '}
                <Link to="/how-we-know" className="text-[var(--blue)] underline">
                  How this works
                </Link>
              </p>
              <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
                {data.findings.map((f) => (
                  <FindingCard key={f.id} finding={f} showNumbers={showNumbers} />
                ))}
              </div>
            </>
          ) : (
            <p className="text-[15px] text-[var(--ink-soft)] m-0">
              No county here reached our front page. That takes an unusual number and other records
              that point the same way. You can still compare every county below.
            </p>
          )}
        </section>

        {/* How this state compares */}
        <section aria-labelledby="state-measures-heading">
          <h2 id="state-measures-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            How does {data.stateName} compare in {data.year}?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            The shaded bar is where the middle half of states fall. The line is the typical state.
          </p>
          <MeasureList measures={data.measures} showNumbers={showNumbers} typicalLabel="Typical state" view={{ level: 'state', year: data.year }} />
        </section>

        {/* County grid */}
        <section aria-labelledby="county-grid-heading">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-4">
            <div>
              <h2 id="county-grid-heading" className="font-serif text-[28px] font-semibold m-0">
                {data.isStatisticalCountyRollupState
                  ? `County areas in ${data.stateName} (grouped from town reports)`
                  : 'Which counties stand out?'}
              </h2>
              <p className="text-[15px] text-[var(--ink-soft)] mt-1 mb-0">
                Each square is a county. {data.gridSentence}
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              {data.vcuAvailable && (
                <Link
                  to={`/explore?level=town&state=${data.stateAbbr}&year=${data.year}`}
                  className="dd-btn dd-btn-secondary !py-1.5 text-[13px]"
                >
                  See every city and town →
                </Link>
              )}
              <label htmlFor="county-grid-measure" className="sr-only">
                Measure for the county squares
              </label>
              <select
                id="county-grid-measure"
                value={data.measureKey}
                onChange={(e) => updateQuery({ measure: e.target.value })}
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
            onSwitch={(year) => updateQuery({ year })}
          />

          <div className="tile-grid-compact">
            {data.countyGrid.map((c) => {
              const isHigh = c.status === 'higher';
              const isLow = c.status === 'lower';
              const isMissing = c.status === 'not_reported';
              return (
                <Link
                  key={c.fips}
                  to={`/places/${data.stateAbbr.toLowerCase()}/${c.fips}?year=${data.year}`}
                  className="p-3 rounded-[5px] no-underline transition-colors flex flex-col justify-between min-h-[76px]"
                  style={{
                    backgroundColor: isHigh
                      ? 'var(--orange-soft)'
                      : isLow
                        ? 'var(--blue-soft)'
                        : isMissing
                          ? 'var(--paper)'
                          : 'var(--surface)',
                    border: isMissing
                      ? '1.5px dashed var(--ink-muted)'
                      : isHigh
                        ? '1px solid #f5b97d'
                        : isLow
                          ? '1px solid #93c5fd'
                          : '1px solid var(--line)',
                    color: 'var(--ink)',
                  }}
                >
                  <div className="flex items-start justify-between gap-1">
                    <span className="text-[14px] font-medium leading-tight">{c.countyName}</span>
                    {isHigh && (
                      <span
                        aria-label="Higher than most"
                        className="font-mono-data text-[13px] font-bold text-[var(--orange-deep)]"
                      >
                        ↑
                      </span>
                    )}
                    {isLow && (
                      <span
                        aria-label="Lower than most"
                        className="font-mono-data text-[13px] font-bold text-[var(--blue-deep)]"
                      >
                        ↓
                      </span>
                    )}
                  </div>
                  <div className="font-mono-data text-[13px] font-semibold mt-2 text-[var(--ink-soft)]">
                    {c.formattedValue}
                  </div>
                </Link>
              );
            })}
          </div>
          <ul className="list-none m-0 mt-4 p-0 flex flex-wrap gap-x-5 gap-y-2 text-[13px] text-[var(--ink-soft)]" aria-label="What the squares mean">
            <li>↑ Higher than most similar counties</li>
            <li>No mark: typical</li>
            <li>↓ Lower than most</li>
            <li>Dashed: not reported</li>
          </ul>

          {data.furthestCounties.length > 0 && (
            <div className="mt-8">
              <h3 className="font-serif text-[21px] font-semibold m-0 mb-3">Furthest from similar counties</h3>
              <ol className="dd-card list-none m-0 p-0 divide-y divide-[var(--line)]">
                {data.furthestCounties.map((c) => (
                  <li key={c.fips} className="p-4 flex flex-wrap items-center gap-3">
                    <Link
                      to={`/places/${data.stateAbbr.toLowerCase()}/${c.fips}?year=${data.year}`}
                      className="font-medium text-[var(--blue)] hover:underline flex-1 min-w-[160px]"
                    >
                      {c.countyName}
                    </Link>
                    <StatusChip status={c.status} label={c.statusLabel} />
                    <span className="font-mono-data text-[15px] font-semibold min-w-[80px] text-right">
                      {c.formattedValue}
                    </span>
                  </li>
                ))}
              </ol>
              <p className="text-[14px] text-[var(--ink-soft)] mt-3 mb-0">
                Small counties can swing a lot from one odd year.{' '}
                <Link
                  to={`/explore?measure=${data.measureKey}&level=county&state=${data.stateAbbr}&year=${data.year}`}
                  className="text-[var(--blue)] underline"
                >
                  Chart and compare every county
                </Link>
              </p>
            </div>
          )}
        </section>

        {data.districts.length > 0 && (
          <section id="districts" aria-labelledby="state-districts-heading">
            <h2 id="state-districts-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
              Which congressional district are you in?
            </h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 max-w-[70ch]">
              Offices report by county, so most district numbers are estimates. Not sure which is yours?{' '}
              <a
                href="https://www.house.gov/representatives/find-your-representative"
                className="text-[var(--blue)] underline"
              >
                Look it up by ZIP code
              </a>
              .
            </p>
            <div className="flex flex-wrap gap-2">
              {data.districts.map((d) => (
                <Link
                  key={d.geoid}
                  to={`/places/${data.stateAbbr.toLowerCase()}/districts/${d.code}`}
                  aria-label={d.code === 'at-large' ? undefined : d.name}
                  className="dd-btn dd-btn-secondary !px-3 min-w-[48px]"
                >
                  {d.code === 'at-large' ? 'The whole state is one district' : d.code}
                </Link>
              ))}
            </div>
          </section>
        )}

        <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 items-start">
          <RulesCard stateName={data.stateName} rules={data.rules} rulesYear={data.rulesYear} />
          <ChangesCard stateName={data.stateName} changes={data.changeLog} courtCaseTotal={data.courtCaseTotal} />
        </div>

        <KnownErrors place={data.stateName} errata={data.errata} />

        <section aria-labelledby="state-next-heading" className="border-t border-[var(--line)] pt-8">
          <h2 id="state-next-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">Where next?</h2>
          <div className="flex flex-wrap gap-3">
            <Link to="/wait-times" className="dd-btn dd-btn-secondary">
              See live wait times
            </Link>
            {gridTopic && (
              <Link to={`/topics/${gridTopic.slug}`} className="dd-btn dd-btn-secondary">
                {gridTopic.title}
              </Link>
            )}
            <Link to={`/places/compare?p=${data.stateAbbr}&year=${data.year}`} className="dd-btn dd-btn-secondary">
              Compare {data.stateName} with other places
            </Link>
            <VoterLinks />
            <ApiLink
              to={`/api/explore/export.csv?measure=${data.measureKey}&level=county&state=${data.stateAbbr}&year=${data.year}`}
              className="dd-btn dd-btn-secondary"
            >
              Download {data.stateName}'s counties (CSV)
            </ApiLink>
          </div>
        </section>
      </div>
    </div>
  );
}
