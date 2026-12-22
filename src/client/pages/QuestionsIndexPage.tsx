import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import type { HomeSummaryResponse } from '../../server/types';
import { ErrorState, LoadingState, QuestionCard } from '../components/UiPrimitives';
import { usePageTitle } from '../site';

export function QuestionsIndexPage() {
  const [data, setData] = useState<HomeSummaryResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  usePageTitle('Questions');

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
  if (!data) return <LoadingState message="Loading the big questions..." />;

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container">
        <p className="eyebrow m-0 mb-2">Big questions · {data.yearSpan}</p>
        <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0 mb-3">
          What do you want to know?
        </h1>
        <p className="text-[17px] text-[var(--ink-soft)] m-0 mb-8 max-w-[66ch]">
          Pick a question. We show what the records say about it, the places that stand out, and what
          the records can't tell you.
        </p>

        <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-5">
          {data.questions.map((q) => (
            <QuestionCard key={q.slug} question={q} as="h2" />
          ))}
        </div>
        <p className="mt-8 mb-0 text-[16px]">
          <Link to="/wait-times" className="font-semibold text-[var(--blue)] underline">
            How long are the lines right now?
          </Link>
        </p>
      </div>
    </div>
  );
}
