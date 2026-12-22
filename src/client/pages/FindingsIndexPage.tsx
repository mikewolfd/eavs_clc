import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import type { FindingCardSummary } from '../../server/types';
import {
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
} from '../components/UiPrimitives';

const QUESTION_FILTERS = [
  { slug: '', label: 'All topics' },
  { slug: 'mail', label: 'Mail ballots' },
  { slug: 'removals', label: 'Voter list removals' },
  { slug: 'provisional', label: 'Provisional ballots' },
  { slug: 'equipment', label: 'Voting equipment' },
  { slug: 'missing', label: 'Missing data' },
];

export function FindingsIndexPage() {
  const [findings, setFindings] = useState<FindingCardSummary[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [selectedQuestion, setSelectedQuestion] = useState('');
  const [showNumbers, setShowNumbers] = useState(false);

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
  if (!findings) return <LoadingState message="Computing ranked election findings..." />;

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container">
        <div className="flex flex-wrap items-end justify-between gap-4 mb-8">
          <div>
            <p className="eyebrow m-0 mb-2">Ranked by multi-record convergence</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">Findings</h1>
            <p className="text-[16px] text-[var(--ink-soft)] mt-2 mb-0">
              Every finding cross-checks federal EAVS counts against peer counties, prior election
              cycles, and independent postal, policy, or equipment records.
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
              No standout findings are currently ranked for this topic.{' '}
              <Link to="/explore" className="text-[var(--blue)] underline">
                Open Explore the data
              </Link>{' '}
              to inspect all counties and states directly.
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
