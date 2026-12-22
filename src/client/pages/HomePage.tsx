import React, { useEffect, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { api } from '../api';
import type { HomeSummaryResponse } from '../../server/types';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  QuestionCard,
  ShowNumbersToggle,
} from '../components/UiPrimitives';
import { ReportingBarsChart } from '../components/Charts';
import { usePageTitle } from '../site';

const SHORTCUTS = [
  { label: 'Check my county', to: '/places' },
  { label: 'Will my mail ballot count?', to: '/questions/mail' },
  { label: 'What stands out in my state', to: '/places#states' },
  { label: 'Get the data', to: '/explore' },
];

export function HomePage() {
  const navigate = useNavigate();
  const [data, setData] = useState<HomeSummaryResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [query, setQuery] = useState('');
  const [showNumbers, setShowNumbers] = useState(false);
  usePageTitle('');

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
  if (!data) return <LoadingState message="Loading election records..." />;

  const [firstYear, lastYear] = data.yearSpan.split('–').map(Number);
  const yearsCovered = (lastYear ?? firstYear ?? 0) - (firstYear ?? 0);
  const rep = data.reportingSummary;

  const handleSearch = (e: React.FormEvent) => {
    e.preventDefault();
    const trimmed = query.trim();
    navigate(trimmed ? `/search?q=${encodeURIComponent(trimmed)}` : '/search');
  };

  return (
    <div>
      <section className="py-12 sm:py-16 border-b border-[var(--line)]">
        <div className="dd-container">
          <p className="eyebrow m-0 mb-3">
            {yearsCovered} years of U.S. election administration, {data.yearSpan}
          </p>
          <h1 className="font-serif text-[clamp(34px,5vw,56px)] leading-[1.08] font-semibold text-[var(--ink)] m-0 mb-4 max-w-[20ch]">
            What happened in your local elections?
          </h1>
          <p className="text-[18px] leading-relaxed text-[var(--ink-soft)] m-0 mb-8 max-w-[66ch]">
            Not who won, but how the election was run: whether ballots were counted, who stayed on
            the voter list, and whether polls had enough staff. We check {yearsCovered} years of
            official records against each other and show you where they point to the same problem.
          </p>

          <form
            onSubmit={handleSearch}
            role="search"
            aria-label="Search a place or a question"
            className="flex flex-wrap sm:flex-nowrap gap-2.5 max-w-2xl mb-8"
          >
            <label htmlFor="home-search-input" className="sr-only">
              Search a place or a question
            </label>
            <input
              id="home-search-input"
              type="search"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Search a county, state or topic"
              className="dd-input flex-1 min-w-[220px]"
            />
            <button type="submit" className="dd-btn dd-btn-primary px-6">
              Search
            </button>
          </form>

          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-3">Or start with what you came for:</p>
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
            {SHORTCUTS.map((s) => (
              <Link
                key={s.label}
                to={s.to}
                className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors flex items-center justify-between gap-3 min-h-[64px] text-[16px] font-semibold text-[var(--ink)]"
              >
                <span>{s.label}</span>
                <span aria-hidden="true">→</span>
              </Link>
            ))}
          </div>
        </div>
      </section>

      <section className="night-band py-14" aria-labelledby="stands-out-heading">
        <div className="dd-container">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-8">
            <div>
              <p className="eyebrow m-0 mb-2">Where the records agree</p>
              <h2 id="stands-out-heading" className="font-serif text-[clamp(28px,3.6vw,38px)] font-semibold m-0">
                What stands out this year?
              </h2>
              <p className="text-[16px] text-[var(--on-night-muted)] mt-2 mb-0 max-w-[64ch]">
                From the {data.latestYear} election. Ranked by how many separate records point the
                same way, not by how big one number is.{' '}
                <Link to="/how-we-know" className="text-[var(--on-night)] underline">
                  How this works
                </Link>
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-3">
              <ShowNumbersToggle open={showNumbers} onToggle={() => setShowNumbers((v) => !v)} dark />
              <Link to="/findings" className="dd-btn dd-btn-dark-outline">
                See all {data.findings.length} findings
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

      <section className="py-14 border-b border-[var(--line)]" aria-labelledby="questions-heading">
        <div className="dd-container">
          <p className="eyebrow m-0 mb-2">Big questions</p>
          <h2 id="questions-heading" className="font-serif text-[32px] font-semibold m-0">
            What do you want to know?
          </h2>
          <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-8 max-w-[66ch]">
            Pick a question. We show what the records say about it, the places that stand out, and
            what the records can't tell you.
          </p>
          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
            {data.questions.map((q) => (
              <QuestionCard key={q.slug} question={q} />
            ))}
          </div>
          {data.liveWaitStatus.feedCount > 0 && (
            <p className="mt-6 mb-0 text-[16px]">
              <Link to="/wait-times" className="font-semibold text-[var(--blue)] underline">
                How long are the lines right now?
              </Link>{' '}
              <span className="text-[var(--ink-soft)]">
                {data.liveWaitStatus.activeElection
                  ? 'Some counties are posting wait times today.'
                  : 'Some counties post wait times on election days.'}
              </span>
            </p>
          )}
        </div>
      </section>

      <section className="py-14" aria-labelledby="reporting-heading">
        <div className="dd-container">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-6">
            <div>
              <h2 id="reporting-heading" className="font-serif text-[30px] font-semibold m-0">
                What's missing from the record?
              </h2>
              <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0 max-w-[70ch]">
                Some election offices leave questions blank. Every state and county gets a reporting
                score for how many it answered. We never fill in a blank with a guess.
              </p>
              <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0 max-w-[70ch]">
                In {rep.year}, {rep.statesBelow80} states left more than {rep.lowShareWords} of the
                questions unanswered.
                {rep.lowestState ? ` ${rep.lowestState} answered the fewest.` : ''}
              </p>
            </div>
            <Link to="/questions/missing" className="dd-btn dd-btn-secondary">
              See who reports the least
            </Link>
          </div>

          <ReportingBarsChart
            bars={data.reportingBars}
            lowPct={rep.lowThresholdPct}
            highPct={rep.highThresholdPct}
            showTable={showNumbers}
          />
          <p className="text-[14px] text-[var(--ink-muted)] mt-4 mb-0">
            Covers {data.stateCount - 1} states, D.C. and {data.jurisdictionCount.toLocaleString('en-US')} counties.
          </p>
        </div>
      </section>
    </div>
  );
}
