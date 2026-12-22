import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import { QUESTIONS } from '../../server/questions';
import { usePageTitle } from '../site';
import type { FindingCardSummary } from '../../server/types';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
} from '../components/UiPrimitives';

const QUESTION_FILTERS = [
  { slug: '', label: 'All questions' },
  ...QUESTIONS.map((q) => ({ slug: q.slug, label: q.topic })),
];

export function FindingsIndexPage() {
  const [findings, setFindings] = useState<FindingCardSummary[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [selectedQuestion, setSelectedQuestion] = useState('');
  const [showNumbers, setShowNumbers] = useState(false);

  usePageTitle('Findings');

  const load = (q: string) => {
    setError(null);
    api
      .getFindings(q || undefined)
      .then((res) => setFindings(res.findings))
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load(selectedQuestion);
  }, [selectedQuestion]);

  if (error) return <ErrorState message={error} onRetry={() => load(selectedQuestion)} />;
  if (!findings) return <LoadingState message="Loading findings..." />;

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container">
        <div className="flex flex-wrap items-end justify-between gap-4 mb-8">
          <div>
            <p className="eyebrow m-0 mb-2">Where the records agree</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">What stands out?</h1>
            <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0">
              Ranked by how many separate records point the same way, not by how big one number is.{' '}
              <Link to="/how-we-know" className="text-[var(--blue)] underline">
                How this works
              </Link>
            </p>
          </div>
          <ShowNumbersToggle open={showNumbers} onToggle={() => setShowNumbers((v) => !v)} />
        </div>

        <div className="flex flex-wrap gap-2 mb-8" role="group" aria-label="Filter findings by question">
          {QUESTION_FILTERS.map((f) => {
            const active = selectedQuestion === f.slug;
            return (
              <button
                key={f.slug || 'all'}
                type="button"
                aria-pressed={active}
                onClick={() => setSelectedQuestion(f.slug)}
                className={`dd-btn ${active ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
              >
                {f.label}
              </button>
            );
          })}
        </div>

        {findings.length === 0 ? (
          <div className="dd-card p-8">
            <p className="m-0 text-[var(--ink-soft)]">
              Nothing stands out on this question right now.{' '}
              <Link to="/explore" className="text-[var(--blue)] underline">
                Explore the data
              </Link>{' '}
              to compare every county and state yourself.
            </p>
          </div>
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
            {findings.map((f) => (
              <FindingCard key={f.id} finding={f} showNumbers={showNumbers} />
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
