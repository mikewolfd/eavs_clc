import React, { useEffect, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { api } from '../lib/api';
import type { HomeSummaryResponse } from '../../server/types';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
} from '../components/UiPrimitives';
import { ReportingBarsChart } from '../components/Charts';

export function HomePage() {
  const navigate = useNavigate();
  const [data, setData] = useState<HomeSummaryResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [query, setQuery] = useState('');
  const [showNumbers, setShowNumbers] = useState(false);

  const load = () => {
    setError(null);
    api
      .getHomeSummary()
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, []);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading 2004–2024 election records..." />;

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = query.trim();
    navigate(trimmed ? `/search?q=${encodeURIComponent(trimmed)}` : '/search');
  };

  return (
    <div>
      {/* Hero section — warm paper */}
      <section className="py-12 sm:py-16 border-b border-[var(--line)]">
        <div className="dd-container">
          <p className="eyebrow m-0 mb-3">
            U.S. election administration records · {data.yearSpan} · {data.datasetCount} live datasets
          </p>
          <h1 className="font-serif text-[clamp(34px,5vw,52px)] leading-[1.1] font-semibold text-[var(--ink)] m-0 mb-4 max-w-[24ch]">
            How elections actually ran in every county and state.
          </h1>
          <p className="text-[18px] leading-relaxed text-[var(--ink-soft)] m-0 mb-8 max-w-[62ch]">
            Plain-language findings from 20 years of federal election surveys, postal delivery
            records, court filings, and voting equipment logs — built so any voter, reporter, or
            election worker can check the numbers.
          </p>

          <form
            onSubmit={handleSearch}
            role="search"
            aria-label="Find your county, state, or topic"
            className="flex flex-wrap sm:flex-nowrap gap-2.5 max-w-2xl mb-6"
          >
            <label htmlFor="home-search-input" className="sr-only">
              Search by county, state, or election topic
            </label>
            <input
              id="home-search-input"
              type="search"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Find your county or state (e.g. Maricopa, Georgia, ballot cure, ERIC)"
              className="dd-input flex-1 min-w-[220px]"
            />
            <button type="submit" className="dd-btn dd-btn-primary px-6">
              Look it up
            </button>
          </form>

          {/* 4 quick shortcuts */}
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 pt-2">
            <Link
              to="/places"
              className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between min-h-[84px]"
            >
              <span className="eyebrow text-[var(--blue-deep)]">Places</span>
              <span className="text-[15px] font-semibold text-[var(--ink)] mt-1">
                Look up {data.stateCount} states &amp; {data.jurisdictionCount.toLocaleString('en-US')} counties →
              </span>
            </Link>
            <Link
              to="/questions/mail"
              className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between min-h-[84px]"
            >
              <span className="eyebrow text-[var(--orange-deep)]">Mail ballots</span>
              <span className="text-[15px] font-semibold text-[var(--ink)] mt-1">
                Rejected envelopes, curing &amp; postal speed →
              </span>
            </Link>
            <Link
              to="/explore"
              className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between min-h-[84px]"
            >
              <span className="eyebrow text-[var(--ink-muted)]">Explore the data</span>
              <span className="text-[15px] font-semibold text-[var(--ink)] mt-1">
                Chart, filter, and download CSV tables →
              </span>
            </Link>
            <Link
              to="/wait-times"
              className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between min-h-[84px]"
            >
              <span className="inline-flex items-center gap-1.5 eyebrow" style={{ color: data.liveWaitStatus.activeElection ? 'var(--live-ink)' : 'var(--ink-muted)' }}>
                <span
                  className="w-2 h-2 rounded-full inline-block"
                  style={{ backgroundColor: data.liveWaitStatus.activeElection ? 'var(--live)' : 'var(--ink-muted)' }}
                  aria-hidden="true"
                />
                Live wait times
              </span>
              <span className="text-[15px] font-semibold text-[var(--ink)] mt-1">
                {data.liveWaitStatus.feedCount} live county feeds &amp; wait baselines →
              </span>
            </Link>
          </div>
        </div>
      </section>

      {/* Night band: What stands out this year? */}
      <section className="night-band py-14" aria-labelledby="stands-out-heading">
        <div className="dd-container">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-8">
            <div>
              <p className="eyebrow m-0 mb-2">Ranked by multi-record agreement · {data.latestYear}</p>
              <h2 id="stands-out-heading" className="font-serif text-[clamp(28px,3.6vw,38px)] font-semibold m-0">
                What stands out this year?
              </h2>
              <p className="text-[16px] text-[var(--on-night-muted)] mt-2 mb-0 max-w-[64ch]">
                Each finding compares a county or state group against similar peers, prior election
                cycles, postal or equipment records, and federal survey completeness.
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-3">
              <ShowNumbersToggle
                open={showNumbers}
                onToggle={() => setShowNumbers((v) => !v)}
                dark
              />
              <Link to="/findings" className="dd-btn dd-btn-dark-outline">
                All findings ({data.findings.length})
              </Link>
            </div>
          </div>

          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
            {data.findings.slice(0, 6).map((f) => (
              <FindingCard key={f.id} finding={f} dark showNumbers={showNumbers} />
            ))}
          </div>
        </div>
      </section>

      {/* 6 Big Questions */}
      <section className="py-14 border-b border-[var(--line)]" aria-labelledby="questions-heading">
        <div className="dd-container">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-8">
            <div>
              <p className="eyebrow m-0 mb-2">Six core topics</p>
              <h2 id="questions-heading" className="font-serif text-[32px] font-semibold m-0">
                Start with a question
              </h2>
            </div>
            <Link to="/questions" className="dd-btn dd-btn-secondary">
              View all six questions
            </Link>
          </div>

          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
            {data.questions.map((q) => (
              <Link
                key={q.slug}
                to={`/questions/${q.slug}`}
                className="dd-card p-5 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between"
              >
                <div>
                  <div className="flex items-center justify-between gap-2 mb-2">
                    <span className="eyebrow">{q.yearSpan}</span>
                    <span className="font-mono-data text-[12px] text-[var(--ink-muted)]">{q.sourceLabel}</span>
                  </div>
                  <h3 className="font-serif text-[22px] font-semibold text-[var(--ink)] m-0 mb-2">
                    {q.title}
                  </h3>
                  <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 leading-relaxed">
                    {q.shortDesc}
                  </p>
                </div>
                <div className="pt-3 border-t border-[var(--line)] flex items-center justify-between gap-2">
                  <span className="font-mono-data text-[13px] font-semibold text-[var(--orange-deep)]">
                    {q.headlineStat}
                  </span>
                  <span className="text-[14px] font-semibold text-[var(--blue)] whitespace-nowrap shrink-0">
                    Explore →
                  </span>
                </div>
              </Link>
            ))}
          </div>
        </div>
      </section>

      {/* Reporting completeness strip */}
      <section className="py-14" aria-labelledby="reporting-heading">
        <div className="dd-container">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-6">
            <div>
              <p className="eyebrow m-0 mb-2">
                EAVS Transparency Scorecard · {data.reportingSummary.year}
              </p>
              <h2 id="reporting-heading" className="font-serif text-[30px] font-semibold m-0">
                How completely did states answer the {data.reportingSummary.year} survey?
              </h2>
              <p className="text-[15px] text-[var(--ink-soft)] mt-2 mb-0">
                The typical state answered{' '}
                <strong className="font-mono-data">{data.reportingSummary.medianPct}%</strong> of
                applicable questions ({data.reportingSummary.statesAbove90} states reached 90% or
                higher; {data.reportingSummary.statesBelow80} fell below 80%). Blank cells are
                never counted as zero.
              </p>
            </div>
            <Link to="/questions/missing" className="dd-btn dd-btn-secondary">
              See missing data details
            </Link>
          </div>

          <ReportingBarsChart bars={data.reportingBars} showTable={showNumbers} />
        </div>
      </section>
    </div>
  );
}
