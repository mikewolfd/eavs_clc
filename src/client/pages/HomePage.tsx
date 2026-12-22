import React, { useEffect, useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { api } from '../api';
import type { HomeSummaryResponse } from '../../server/types';
import { ErrorState, FindingCard, LoadingState, ShowNumbersToggle, TopicCard } from '../components/UiPrimitives';
import { usePageTitle } from '../site';

const SHORTCUTS = [
  { label: 'Check my county', to: '/places' },
  { label: 'Will my mail ballot count?', to: '/topics/mail-voting' },
  { label: 'What changed in the law?', to: '/topics/laws' },
  { label: 'Browse all the data', to: '/data' },
];

const PLACE_KINDS = [
  { title: 'Your county', body: 'Every topic, compared with similar counties.', to: '/places' },
  { title: 'Your state', body: 'Its counties, its laws and its reporting score.', to: '/places#states' },
  { title: 'Your congressional district', body: 'What county records can say about the area you vote for Congress in.', to: '/places#districts' },
  { title: 'Compare places', body: 'Two to four side by side.', to: '/places/compare' },
];

/** One finding per topic first, so the front page is not all about one subject. */
function leadFindings(findings: HomeSummaryResponse['findings'], count: number) {
  const seen = new Set<string>();
  const firstOfTopic = findings.filter((f) => !seen.has(f.topicSlug) && seen.add(f.topicSlug));
  return [...firstOfTopic, ...findings.filter((f) => !firstOfTopic.includes(f))].slice(0, count);
}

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
            How U.S. elections were run, {data.yearSpan.replace('–', ' to ')}, from {data.sourceCount} public datasets
          </p>
          <h1 className="font-serif text-[clamp(34px,5vw,56px)] leading-[1.08] font-semibold text-[var(--ink)] m-0 mb-4 max-w-[20ch]">
            What happened in your local elections?
          </h1>
          <p className="text-[18px] leading-relaxed text-[var(--ink-soft)] m-0 mb-8 max-w-[68ch]">
            Not who won, but how the election was run. We bring the records together in one place: the
            federal election survey, state ballot files, the Postal Service, the Census, court
            records, county budgets and more. Then we check them against each other and show you where
            they point to the same problem.
          </p>

          <form
            onSubmit={handleSearch}
            role="search"
            aria-label="Search a place or a topic"
            className="flex flex-wrap sm:flex-nowrap gap-2.5 max-w-2xl mb-8"
          >
            <label htmlFor="home-search-input" className="sr-only">
              Search a place or a topic
            </label>
            <input
              id="home-search-input"
              type="search"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Your county, your state, or a topic"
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
              <p className="text-[16px] text-[var(--on-night-muted)] mt-2 mb-0 max-w-[66ch]">
                The strongest from different topics in the {data.latestYear} election. Ranked by how
                many separate records point the same way, not by how big one number is.{' '}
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
            {leadFindings(data.findings, 3).map((f) => (
              <FindingCard key={f.id} finding={f} dark showNumbers={showNumbers} />
            ))}
          </div>
        </div>
      </section>

      <section className="py-14 border-b border-[var(--line)]" aria-labelledby="topics-heading">
        <div className="dd-container">
          <p className="eyebrow m-0 mb-2">Topics</p>
          <h2 id="topics-heading" className="font-serif text-[32px] font-semibold m-0">
            What do you want to know?
          </h2>
          <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-8 max-w-[68ch]">
            Pick a topic. Each one shows what the records say, the places that stand out, the rules
            behind them, and what the records can't tell you.
          </p>
          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
            {data.topics.map((t) => (
              <TopicCard key={t.slug} topic={t} />
            ))}
          </div>
        </div>
      </section>

      <section className="py-14 bg-[var(--paper-sunk)] border-b border-[var(--line)]" aria-labelledby="places-heading">
        <div className="dd-container">
          <p className="eyebrow m-0 mb-2">Places</p>
          <h2 id="places-heading" className="font-serif text-[32px] font-semibold m-0">
            What does it look like where you live?
          </h2>
          <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-8 max-w-[68ch]">
            One page per place, with every topic on it: mail ballots, voter lists, lines, machines,
            money and the rules in force. Counties are compared with similar counties, never with the
            whole country.
          </p>
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
            {PLACE_KINDS.map((p) => (
              <Link
                key={p.title}
                to={p.to}
                className="dd-card p-5 no-underline hover:border-[var(--ink)] transition-colors"
              >
                <h3 className="font-serif text-[21px] leading-snug font-semibold text-[var(--ink)] m-0 mb-2">{p.title}</h3>
                <p className="text-[15px] text-[var(--ink-soft)] m-0">{p.body}</p>
              </Link>
            ))}
          </div>
        </div>
      </section>

      <section className="py-14" aria-labelledby="data-heading">
        <div className="dd-container">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-8">
            <div>
              <p className="eyebrow m-0 mb-2">Data</p>
              <h2 id="data-heading" className="font-serif text-[32px] font-semibold m-0">
                Want the data itself?
              </h2>
              <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0 max-w-[68ch]">
                All {data.datasetCount} tables behind this site are free to download, each with a
                note on what it holds and what to watch for.
              </p>
            </div>
            <div className="flex flex-wrap gap-3">
              <Link to="/data" className="dd-btn dd-btn-primary">
                Open the data library
              </Link>
              <Link to="/explore" className="dd-btn dd-btn-secondary">
                Chart and compare
              </Link>
            </div>
          </div>
          <div className="grid grid-cols-1 md:grid-cols-3 gap-5">
            {data.dataLayers.map((l) => (
              <Link
                key={l.layer}
                to={`/data?layer=${l.layer}`}
                className="dd-card p-5 no-underline hover:border-[var(--ink)] transition-colors"
              >
                <p className="font-mono-data text-[13px] text-[var(--ink-muted)] m-0 mb-1">{l.count} tables</p>
                <h3 className="font-serif text-[21px] font-semibold text-[var(--ink)] m-0 mb-2">{l.name}</h3>
                <p className="text-[15px] text-[var(--ink-soft)] m-0">{l.plain}</p>
                <p className="text-[14px] text-[var(--ink-muted)] mt-3 mb-0">For example: {l.examples.join(', ')}.</p>
              </Link>
            ))}
          </div>
          {data.liveWaitStatus.feedCount > 0 && (
            <p className="mt-8 mb-0 text-[16px]">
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
    </div>
  );
}
