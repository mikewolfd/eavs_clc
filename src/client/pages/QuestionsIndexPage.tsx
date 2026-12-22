import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import type { HomeSummaryResponse } from '../../server/types';
import { ErrorState, LoadingState } from '../components/UiPrimitives';

export function QuestionsIndexPage() {
  const [data, setData] = useState<HomeSummaryResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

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
  if (!data) return <LoadingState message="Loading the six big questions..." />;

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container">
        <p className="eyebrow m-0 mb-2">Six core investigations · {data.yearSpan}</p>
        <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0 mb-3">
          Questions
        </h1>
        <p className="text-[17px] text-[var(--ink-soft)] m-0 mb-8 max-w-[64ch]">
          Every question brings together multi-year federal EAVS counts, state-by-state tile maps,
          enacted laws, court cases, and known data gaps.
        </p>

        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
          {data.questions.map((q) => (
            <Link
              key={q.slug}
              to={`/questions/${q.slug}`}
              className="dd-card p-6 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between"
            >
              <div>
                <div className="flex items-center justify-between gap-2 mb-3">
                  <span className="eyebrow">{q.yearSpan}</span>
                  <span className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                    {q.sourceLabel}
                  </span>
                </div>
                <h2 className="font-serif text-[24px] font-semibold text-[var(--ink)] m-0 mb-2">
                  {q.title}
                </h2>
                <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5 leading-relaxed">
                  {q.shortDesc}
                </p>
              </div>
              <div className="pt-4 border-t border-[var(--line)] flex items-center justify-between gap-2">
                <span className="font-mono-data text-[13px] font-semibold text-[var(--orange-deep)]">
                  {q.headlineStat}
                </span>
                <span className="text-[14px] font-semibold text-[var(--blue)]">Open →</span>
              </div>
            </Link>
          ))}
        </div>
      </div>
    </div>
  );
}
