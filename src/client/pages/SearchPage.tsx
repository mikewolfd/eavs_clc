import React, { useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { SearchResponse } from '../../server/types';
import { ErrorState, FindingCard, LoadingState } from '../components/UiPrimitives';

export function SearchPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const initialQ = searchParams.get('q') || '';
  const [input, setInput] = useState(initialQ);
  const [data, setData] = useState<SearchResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    setInput(initialQ);
    setError(null);
    api
      .search(initialQ)
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [initialQ]);

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    setSearchParams(input.trim() ? { q: input.trim() } : {});
  };

  return (
    <div className="py-10">
      <div className="dd-container space-y-8">
        <h1 className="sr-only">Search results</h1>

        <div>
          <p className="eyebrow m-0 mb-2">Search places, findings, measures &amp; official EAVS terms</p>
          <form onSubmit={handleSubmit} role="search" className="flex flex-wrap sm:flex-nowrap gap-2.5 max-w-2xl">
            <label htmlFor="search-page-input" className="sr-only">
              Search Data and Democracy
            </label>
            <input
              id="search-page-input"
              type="search"
              value={input}
              onChange={(e) => setInput(e.target.value)}
              placeholder="Search a county, state, or term like Maricopa, ballot cure, A12e, DRE..."
              className="dd-input flex-1 min-w-[220px]"
            />
            <button type="submit" className="dd-btn dd-btn-primary px-6">
              Search
            </button>
          </form>
        </div>

        {error && <ErrorState message={error} />}
        {!data && !error && <LoadingState message="Searching counties, states, and live election tables..." />}

        {data && (
          <>
            {data.jargonNote && (
              <div className="bg-[var(--blue-soft)] border border-[#93c5fd] rounded-[6px] p-4 text-[14px] text-[var(--blue-deep)]">
                {data.jargonNote}
              </div>
            )}

            {data.bestMatch && (
              <section aria-label="Best match" className="night-band rounded-[8px] p-6">
                <div className="flex flex-wrap items-center justify-between gap-2 mb-2">
                  <span className="eyebrow text-[var(--orange-on-night)]">
                    Best match · {data.bestMatch.kind}
                  </span>
                  <span className="font-mono-data text-[12px] text-[var(--on-night-muted)]">
                    {data.bestMatch.badge}
                  </span>
                </div>
                <h2 className="font-serif text-[28px] font-semibold m-0 mb-2">
                  <Link to={data.bestMatch.to} className="text-[var(--on-night)] no-underline hover:underline">
                    {data.bestMatch.title}
                  </Link>
                </h2>
                <p className="text-[15px] text-[var(--on-night-muted)] m-0 mb-4">
                  {data.bestMatch.subtitle}
                </p>
                <Link to={data.bestMatch.to} className="dd-btn dd-btn-dark-outline">
                  Open result →
                </Link>
              </section>
            )}

            {data.query && data.totalCount === 0 && (
              <div className="dd-card p-6">
                <p className="m-0 text-[16px] text-[var(--ink-soft)]">
                  No matching places, findings, or measures found for “{data.query}”. Try a state
                  name, county name, or term like <em>mail</em>, <em>ERIC</em>, or <em>DRE</em>.
                </p>
              </div>
            )}

            {data.groups.places.length > 0 && (
              <section aria-labelledby="res-places">
                <h2 id="res-places" className="font-serif text-[24px] font-semibold m-0 mb-3">
                  Places ({data.groups.places.length})
                </h2>
                <div className="tile-grid-responsive">
                  {data.groups.places.map((p) => (
                    <Link
                      key={p.to}
                      to={p.to}
                      className="dd-card p-4 no-underline hover:border-[var(--ink)] transition-colors"
                    >
                      <div className="eyebrow mb-1">{p.badge}</div>
                      <div className="font-serif text-[19px] font-semibold text-[var(--ink)]">{p.title}</div>
                      <div className="text-[13px] text-[var(--ink-muted)] mt-1">{p.subtitle}</div>
                    </Link>
                  ))}
                </div>
              </section>
            )}

            {data.groups.findings.length > 0 && (
              <section aria-labelledby="res-findings">
                <h2 id="res-findings" className="font-serif text-[24px] font-semibold m-0 mb-3">
                  Findings ({data.groups.findings.length})
                </h2>
                <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                  {data.groups.findings.map((f) => (
                    <FindingCard key={f.id} finding={f} />
                  ))}
                </div>
              </section>
            )}

            {data.groups.questions.length > 0 && (
              <section aria-labelledby="res-questions">
                <h2 id="res-questions" className="font-serif text-[24px] font-semibold m-0 mb-3">
                  Questions ({data.groups.questions.length})
                </h2>
                <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
                  {data.groups.questions.map((q) => (
                    <Link
                      key={q.slug}
                      to={`/questions/${q.slug}`}
                      className="dd-card p-4 no-underline hover:border-[var(--ink)]"
                    >
                      <div className="font-serif text-[20px] font-semibold text-[var(--ink)] mb-1">
                        {q.title}
                      </div>
                      <p className="text-[14px] text-[var(--ink-soft)] m-0">{q.shortDesc}</p>
                    </Link>
                  ))}
                </div>
              </section>
            )}

            {data.groups.measures.length > 0 && (
              <section aria-labelledby="res-measures">
                <h2 id="res-measures" className="font-serif text-[24px] font-semibold m-0 mb-3">
                  Measures ({data.groups.measures.length})
                </h2>
                <div className="space-y-2.5">
                  {data.groups.measures.map((m) => (
                    <Link
                      key={m.key}
                      to={m.to}
                      className="dd-card p-4 no-underline hover:border-[var(--ink)] flex flex-wrap justify-between gap-2"
                    >
                      <div>
                        <div className="font-semibold text-[15px] text-[var(--ink)]">{m.title}</div>
                        <div className="text-[13px] text-[var(--ink-soft)]">{m.subtitle}</div>
                      </div>
                      <span className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                        {m.officialCode}
                      </span>
                    </Link>
                  ))}
                </div>
              </section>
            )}
          </>
        )}
      </div>
    </div>
  );
}
