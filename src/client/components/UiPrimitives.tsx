import React, { useRef } from 'react';
import { Link } from 'react-router-dom';
import type { FindingCardSummary, PeerStatus, QuestionOverview, TopicCardData } from '../../server/types';
import { questionPath } from '../../server/topics';
import { countyPath, statePath } from '../../places';
import { PlaceText } from './PlaceText';

export function ShowNumbersToggle({
  open,
  onToggle,
  controlsId,
  dark = false,
}: {
  open: boolean;
  onToggle: () => void;
  controlsId?: string;
  dark?: boolean;
}) {
  return (
    <button
      type="button"
      onClick={onToggle}
      aria-expanded={open}
      aria-controls={controlsId}
      className={dark ? 'dd-btn dd-btn-dark-outline' : 'dd-btn dd-btn-secondary'}
    >
      <span
        aria-hidden="true"
        className="font-mono-data text-[13px] font-semibold px-1.5 py-0.5 rounded bg-[var(--paper-sunk)] text-[var(--ink)]"
      >
        #
      </span>
      <span>{open ? 'Hide the numbers' : 'Show the numbers'}</span>
    </button>
  );
}

export function ChecksAgree({
  agree,
  total,
  dark = false,
}: {
  agree: number;
  total: number;
  dark?: boolean;
}) {
  const dots = Array.from({ length: total }, (_, i) => i < agree);
  return (
    <span className="inline-flex items-center gap-2 font-mono-data text-[12px]">
      <span className="inline-flex items-center gap-1" aria-hidden="true">
        {dots.map((filled, idx) => (
          <span
            key={idx}
            className="inline-block w-2 h-2 rounded-full"
            style={{
              backgroundColor: filled
                ? dark
                  ? 'var(--orange-on-night)'
                  : 'var(--orange)'
                : dark
                  ? 'var(--night-line)'
                  : 'var(--line-strong)',
            }}
          />
        ))}
      </span>
      <span className={dark ? 'text-[var(--on-night-muted)]' : 'text-[var(--ink-soft)]'}>
        {agree} of {total} checks agree
      </span>
    </span>
  );
}

export function StatusChip({
  status,
  label,
  dark = false,
}: {
  status: PeerStatus;
  label?: string;
  dark?: boolean;
}) {
  const text =
    label ||
    (status === 'higher'
      ? 'Higher than most'
      : status === 'lower'
        ? 'Lower than most'
        : status === 'not_reported'
          ? 'Not reported'
          : 'Typical');

  if (status === 'higher') {
    return (
      <span
        className="inline-flex items-center gap-1 whitespace-nowrap font-mono-data text-[12px] font-medium px-2 py-0.5 rounded"
        style={{
          backgroundColor: dark ? 'rgba(251, 146, 60, 0.16)' : 'var(--orange-soft)',
          color: dark ? 'var(--orange-on-night)' : 'var(--orange-deep)',
        }}
      >
        <span aria-hidden="true">↑</span>
        {text}
      </span>
    );
  }
  if (status === 'lower') {
    return (
      <span
        className="inline-flex items-center gap-1 whitespace-nowrap font-mono-data text-[12px] font-medium px-2 py-0.5 rounded"
        style={{
          backgroundColor: dark ? 'rgba(59, 130, 246, 0.18)' : 'var(--blue-soft)',
          color: dark ? '#93c5fd' : 'var(--blue-deep)',
        }}
      >
        <span aria-hidden="true">↓</span>
        {text}
      </span>
    );
  }
  if (status === 'not_reported') {
    return (
      <span
        className="inline-flex items-center font-mono-data text-[12px] font-medium px-2 py-0.5 rounded border border-dashed"
        style={{
          borderColor: dark ? 'var(--night-line)' : 'var(--ink-muted)',
          color: dark ? 'var(--on-night-muted)' : 'var(--ink-muted)',
        }}
      >
        {text}
      </span>
    );
  }
  return (
    <span
      className="inline-flex items-center font-mono-data text-[12px] font-medium px-2 py-0.5 rounded"
      style={{
        backgroundColor: dark ? 'var(--night-line)' : 'var(--neutral-tag)',
        color: dark ? 'var(--on-night)' : 'var(--ink-soft)',
      }}
    >
      {text}
    </span>
  );
}

export function FindingCard({
  finding,
  dark = false,
  showNumbers = false,
}: {
  finding: FindingCardSummary;
  dark?: boolean;
  showNumbers?: boolean;
}) {
  return (
    <article
      className={`flex flex-col justify-between p-5 rounded-[6px] transition-colors ${
        dark
          ? 'bg-[var(--night-raised)] border border-[var(--night-line)] hover:border-[var(--orange-on-night)]'
          : 'bg-[var(--surface)] border border-[var(--line)] hover:border-[var(--ink-muted)]'
      }`}
    >
      <div>
        <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
          <span
            className="font-mono-data text-[12px] uppercase tracking-wider font-medium"
            style={{
              color:
                finding.kind === 'place'
                  ? dark
                    ? 'var(--orange-on-night)'
                    : 'var(--orange-deep)'
                  : dark
                    ? '#93c5fd'
                    : 'var(--blue-deep)',
            }}
          >
            {finding.kindLabel}
          </span>
          <span className={`font-mono-data text-[12px] ${dark ? 'text-[var(--on-night-muted)]' : 'text-[var(--ink-muted)]'}`}>
            {finding.stateAbbr ? (
              <Link
                to={finding.countyFips ? countyPath(finding.stateAbbr, finding.countyFips) : statePath(finding.stateAbbr)}
                className={`inline-flex items-center min-h-[24px] underline ${dark ? 'text-[var(--on-night)]' : 'text-[var(--blue)]'}`}
              >
                {finding.placeName}
              </Link>
            ) : (
              finding.placeName
            )}{' '}
            · {finding.year}
          </span>
        </div>

        <h3 className="font-serif text-[21px] leading-snug font-semibold m-0 mb-2">
          <Link
            to={`/findings/${finding.id}`}
            className={`no-underline hover:underline ${dark ? 'text-[var(--on-night)]' : 'text-[var(--ink)]'}`}
          >
            {finding.title}
          </Link>
        </h3>

        <p className={`text-[15px] leading-relaxed m-0 mb-4 ${dark ? 'text-[var(--on-night-muted)]' : 'text-[var(--ink-soft)]'}`}>
          {finding.plainSentence}
        </p>

        {showNumbers && (
          <p
            className={`font-mono-data text-[12px] px-3 py-2 rounded mb-4 ${
              dark
                ? 'bg-[var(--night)] text-[var(--on-night)] border border-[var(--night-line)]'
                : 'bg-[var(--paper-sunk)] text-[var(--ink)] border border-[var(--line)]'
            }`}
          >
            {finding.technicalStat}
          </p>
        )}
      </div>

      <div className={`pt-3 border-t flex flex-wrap items-center justify-between gap-2 ${dark ? 'border-[var(--night-line)]' : 'border-[var(--line)]'}`}>
        <ChecksAgree agree={finding.checksAgree} total={finding.checksTotal} dark={dark} />
        <Link
          to={`/findings/${finding.id}`}
          className={`inline-flex items-center min-h-[44px] text-[14px] font-semibold no-underline hover:underline ${
            dark ? 'text-[var(--orange-on-night)]' : 'text-[var(--blue)]'
          }`}
        >
          <span aria-hidden="true">Read this finding →</span>
          <span className="sr-only">Read: {finding.title}</span>
        </Link>
      </div>
    </article>
  );
}

export function TopicCard({ topic, as: Heading = 'h3' }: { topic: TopicCardData; as?: 'h2' | 'h3' }) {
  return (
    <Link
      to={`/topics/${topic.slug}`}
      className="dd-card p-5 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between"
    >
      <div>
        <p className="font-mono-data text-[13px] text-[var(--ink-muted)] m-0 mb-2">{topic.name}</p>
        <Heading className="font-serif text-[22px] leading-snug font-semibold text-[var(--ink)] m-0 mb-2">
          {topic.title}
        </Heading>
        <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-3 leading-relaxed">{topic.shortDesc}</p>
        <p className="text-[14px] text-[var(--ink-muted)] m-0 mb-4">From {topic.sources}</p>
      </div>
      <p className="pt-3 border-t border-[var(--line)] m-0 font-mono-data text-[13px] font-semibold text-[var(--orange-deep)]">
        {topic.leadsLine}
      </p>
    </Link>
  );
}

export function QuestionCard({ question, as: Heading = 'h3' }: { question: QuestionOverview; as?: 'h2' | 'h3' }) {
  const n = question.findingCount;
  return (
    <Link
      to={questionPath(question.slug)}
      className="dd-card p-5 no-underline hover:border-[var(--ink)] transition-colors flex flex-col justify-between"
    >
      <div>
        <Heading className="font-serif text-[22px] leading-snug font-semibold text-[var(--ink)] m-0 mb-2">
          {question.title}
        </Heading>
        <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 leading-relaxed">{question.shortDesc}</p>
      </div>
      <div className="pt-3 border-t border-[var(--line)] flex flex-wrap items-center justify-between gap-2 font-mono-data text-[13px]">
        <span className="font-semibold text-[var(--orange-deep)]">{question.headlineStat}</span>
        <span className="text-[var(--ink-muted)]">
          {n === 0 ? 'Nothing stands out' : `${n} ${n === 1 ? 'finding' : 'findings'}`}
        </span>
      </div>
    </Link>
  );
}

export function UnknownsBox({
  items,
  heading = "What don't we know?",
  except,
  link,
}: {
  items: string[];
  heading?: string;
  /** The state the page is about, which needs no link. */
  except?: string | null;
  /** Where to find what the list says is missing here. */
  link?: { to: string; label: string };
}) {
  return (
    <section
      aria-label={heading}
      className="bg-[var(--paper-sunk)] border-l-4 border-[var(--ink)] rounded-r-[6px] p-5 sm:p-6"
    >
      <h2 className="font-serif text-[22px] font-semibold text-[var(--ink)] m-0 mb-3">
        {heading}
      </h2>
      <ul className="m-0 pl-5 space-y-2 text-[15px] text-[var(--ink-soft)]">
        {items.map((item, idx) => (
          <li key={idx} className="leading-relaxed">
            <PlaceText text={item} except={except} />
          </li>
        ))}
      </ul>
      {link && (
        <Link to={link.to} className="inline-flex items-center min-h-[44px] mt-1 text-[15px] font-semibold text-[var(--blue)] underline">
          {link.label}
        </Link>
      )}
    </section>
  );
}

export interface TabDefinition {
  id: string;
  label: string;
  count?: number;
}

export function AccessibleTabs({
  tabs,
  activeId,
  onChange,
  label,
}: {
  tabs: TabDefinition[];
  activeId: string;
  onChange: (id: string) => void;
  label: string;
}) {
  const refs = useRef<Array<HTMLButtonElement | null>>([]);

  const handleKeyDown = (e: React.KeyboardEvent, idx: number) => {
    let next = idx;
    if (e.key === 'ArrowRight') next = (idx + 1) % tabs.length;
    else if (e.key === 'ArrowLeft') next = (idx - 1 + tabs.length) % tabs.length;
    else if (e.key === 'Home') next = 0;
    else if (e.key === 'End') next = tabs.length - 1;
    else return;
    e.preventDefault();
    const target = tabs[next];
    if (target) {
      onChange(target.id);
      refs.current[next]?.focus();
    }
  };

  return (
    <div
      role="tablist"
      aria-label={label}
      className="flex flex-wrap gap-1 border-b border-[var(--line)] bg-[var(--paper)] sticky top-[var(--header-height)] z-30 pt-2"
    >
      {tabs.map((tab, idx) => {
        const selected = tab.id === activeId;
        return (
          <button
            key={tab.id}
            ref={(el) => {
              refs.current[idx] = el;
            }}
            id={`tab-${tab.id}`}
            role="tab"
            type="button"
            aria-selected={selected}
            aria-controls={`panel-${tab.id}`}
            tabIndex={selected ? 0 : -1}
            onClick={() => onChange(tab.id)}
            onKeyDown={(e) => handleKeyDown(e, idx)}
            className={`inline-flex items-center gap-2 min-h-[44px] px-4 text-[15px] font-medium border-b-[3px] transition-colors cursor-pointer bg-transparent border-x-0 border-t-0 ${
              selected
                ? 'border-b-[var(--orange)] text-[var(--ink)] font-semibold'
                : 'border-b-transparent text-[var(--ink-soft)] hover:text-[var(--ink)]'
            }`}
          >
            <span>{tab.label}</span>
            {tab.count !== undefined && (
              <span className="font-mono-data text-[12px] px-1.5 py-0.5 rounded bg-[var(--paper-sunk)] text-[var(--ink-muted)]">
                {tab.count.toLocaleString('en-US')}
              </span>
            )}
          </button>
        );
      })}
    </div>
  );
}

export function LoadingState({ message = 'Loading election records...' }: { message?: string }) {
  return (
    <div className="dd-container py-16" role="status" aria-live="polite">
      <div className="dd-card p-8 max-w-xl">
        <p className="eyebrow m-0 mb-2">Loading</p>
        <p className="font-serif text-[22px] text-[var(--ink)] m-0 mb-2">{message}</p>
        <p className="text-[14px] text-[var(--ink-muted)] m-0">
          The first visit can take a few seconds while we read the public records.
        </p>
      </div>
    </div>
  );
}

export function ErrorState({ message, onRetry }: { message: string; onRetry?: () => void }) {
  return (
    <div className="dd-container py-16" role="alert">
      <div className="dd-card p-8 max-w-xl border-l-4 border-l-[var(--orange)]">
        <p className="eyebrow m-0 mb-2 text-[var(--orange-deep)]">We couldn't load this page</p>
        <p className="text-[16px] text-[var(--ink)] m-0 mb-4">{message}</p>
        {onRetry && (
          <button type="button" onClick={onRetry} className="dd-btn dd-btn-primary">
            Try again
          </button>
        )}
      </div>
    </div>
  );
}
