import React, { useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api } from '../api';
import type { FindingDetail } from '../../server/types';
import {
  ChecksAgree,
  ErrorState,
  LoadingState,
  ShowNumbersToggle,
  StatusChip,
  UnknownsBox,
} from '../components/UiPrimitives';
import { BandChart, BeforeAfterChart, StateMultiplesGrid } from '../components/Charts';

export function FindingDetailPage() {
  const { id = '' } = useParams();
  const [finding, setFinding] = useState<FindingDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showNumbers, setShowNumbers] = useState(false);

  const load = () => {
    setError(null);
    api
      .getFinding(id)
      .then(setFinding)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, [id]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!finding) return <LoadingState message="Loading finding and supporting records..." />;

  const csvUrl =
    finding.csvExportUrl ??
    `/api/explore/export.csv?measure=${encodeURIComponent(finding.measureKey)}&level=${
      finding.countyFips ? 'county' : 'state'
    }&year=${finding.year}${finding.stateAbbr ? `&state=${finding.stateAbbr}` : ''}`;

  return (
    <article>
      {/* Editorial header */}
      <header className="border-b border-[var(--line)] py-10 sm:py-12">
        <div className="dd-container">
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex flex-wrap gap-2">
            <Link to="/findings" className="text-[var(--blue)] hover:underline">
              Findings
            </Link>
            <span aria-hidden="true">/</span>
            <Link to={`/questions/${finding.questionSlug}`} className="text-[var(--blue)] hover:underline">
              {finding.questionTitle}
            </Link>
            <span aria-hidden="true">/</span>
            <span>{finding.placeName}</span>
          </nav>

          <div className="flex flex-wrap items-center gap-3 mb-3">
            <span className="eyebrow text-[var(--orange-deep)]">{finding.kindLabel}</span>
            <StatusChip status={finding.status} label={finding.statusLabel} />
            <ChecksAgree agree={finding.checksAgree} total={finding.checksTotal} />
          </div>

          <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] leading-[1.15] font-semibold text-[var(--ink)] m-0 mb-4 max-w-[28ch]">
            {finding.title}
          </h1>
          <p className="text-[18px] leading-relaxed text-[var(--ink-soft)] m-0 mb-6 max-w-[68ch]">
            {finding.subtitle}
          </p>

          <div className="flex flex-wrap items-center gap-3">
            <ShowNumbersToggle
              open={showNumbers}
              onToggle={() => setShowNumbers((v) => !v)}
              controlsId="finding-numbers-panel"
            />
            {finding.countyFips && finding.stateAbbr && (
              <Link
                to={`/places/${finding.stateAbbr.toLowerCase()}/${finding.countyFips}`}
                className="dd-btn dd-btn-secondary"
              >
                Open {finding.placeName} profile
              </Link>
            )}
            <a href={csvUrl} download className="dd-btn dd-btn-secondary">
              Download CSV
            </a>
          </div>

          {showNumbers && (
            <div
              id="finding-numbers-panel"
              className="mt-6 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 bg-[var(--paper-sunk)] border border-[var(--line-strong)] rounded-[6px] p-4"
            >
              <div>
                <div className="eyebrow">Observed ({finding.year})</div>
                <div className="font-mono-data text-[20px] font-semibold text-[var(--orange-deep)] mt-1">
                  {finding.headlineNumber}
                </div>
                {finding.numerator !== null && finding.denominator !== null && (
                  <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                    {finding.numerator.toLocaleString('en-US')} / {finding.denominator.toLocaleString('en-US')}
                  </div>
                )}
              </div>
              <div>
                <div className="eyebrow">Peer median</div>
                <div className="font-mono-data text-[20px] font-semibold text-[var(--ink)] mt-1">
                  {finding.peerMedian !== null
                    ? finding.measureUnit === 'percent' || finding.measureUnit === 'score'
                      ? `${(finding.peerMedian * 100).toFixed(2)}%`
                      : finding.peerMedian.toFixed(1)
                    : '—'}
                </div>
                <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                  n = {finding.peerCount} ({finding.peerGroupLabel})
                </div>
              </div>
              <div>
                <div className="eyebrow">95% Wilson CI / Z-score</div>
                <div className="font-mono-data text-[16px] font-semibold text-[var(--ink)] mt-1">
                  {finding.formattedWilsonCI ??
                    (finding.wilsonCI
                      ? `${(finding.wilsonCI.low * 100).toFixed(2)}% – ${(finding.wilsonCI.high * 100).toFixed(2)}%`
                      : 'State-group median')}
                </div>
                <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                  {finding.zScore !== null ? `Robust z = ${finding.zScore.toFixed(2)}` : 'Non-parametric comparison'}
                </div>
              </div>
              <div>
                <div className="eyebrow">Reporting score</div>
                <div className="font-mono-data text-[20px] font-semibold text-[var(--ink)] mt-1">
                  {finding.reportingScore !== null ? `${Math.round(finding.reportingScore * 100)}%` : 'State aggregate'}
                </div>
                <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                  EAVS Transparency Scorecard
                </div>
              </div>
            </div>
          )}
        </div>
      </header>

      <div className="dd-container py-10 space-y-12">
        {/* How does this compare? */}
        <section aria-labelledby="compare-heading">
          <h2 id="compare-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            How does this compare?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            {finding.seriesDescription ??
              (finding.groupComparison
                ? `We compare ${finding.groupComparison.groupALabel.toLowerCase()} against ${finding.groupComparison.groupBLabel.toLowerCase()} across election cycles before and after ${finding.groupComparison.eventYear}.`
                : `The orange line tracks ${finding.placeName} across federal election cycles. The shaded band marks the middle half of similar ${finding.peerGroupLabel}.`)}
          </p>

          {finding.groupComparison ? (
            <BeforeAfterChart
              groupALabel={finding.groupComparison.groupALabel}
              groupBLabel={finding.groupComparison.groupBLabel}
              eventYear={finding.groupComparison.eventYear}
              eventLabel={finding.groupComparison.eventLabel}
              points={finding.groupComparison.points}
              unit={finding.measureUnit}
              showTable={showNumbers}
            />
          ) : (
            <BandChart
              series={finding.series}
              placeLabel={finding.seriesLabel ?? finding.placeName}
              peerLabel={finding.peerGroupLabel}
              unit={finding.measureUnit}
              showTable={showNumbers}
            />
          )}
        </section>

        {/* Per-state small multiples ("Did every state follow the pattern?") */}
        {finding.stateMultiples && <StateMultiplesGrid section={finding.stateMultiples} />}

        {/* How sure are we? */}
        <section aria-labelledby="sure-heading">
          <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
            <h2 id="sure-heading" className="font-serif text-[28px] font-semibold m-0">
              How sure are we?
            </h2>
            <ChecksAgree agree={finding.checksAgree} total={finding.checksTotal} />
          </div>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            We run five independent checks before putting a finding on the front page. Agreement
            across unrelated records lowers the chance of a data entry error.
          </p>

          <ol className="list-none p-0 m-0 space-y-3">
            {finding.checks.map((chk) => (
              <li key={chk.id} className="dd-card p-4 sm:p-5 flex gap-4 items-start">
                <span
                  aria-label={chk.agrees ? 'Check agrees' : 'Check does not agree or adds caveat'}
                  className="font-mono-data text-[13px] font-semibold px-2.5 py-1 rounded shrink-0 mt-0.5"
                  style={{
                    backgroundColor: chk.agrees ? 'var(--orange-soft)' : 'var(--neutral-tag)',
                    color: chk.agrees ? 'var(--orange-deep)' : 'var(--ink-soft)',
                  }}
                >
                  {chk.agrees ? 'Agrees' : 'Context'}
                </span>
                <div className="min-w-0">
                  <div className="font-mono-data text-[12px] uppercase tracking-wider text-[var(--ink-muted)] mb-1">
                    {chk.source}
                  </div>
                  <p className="text-[15px] text-[var(--ink)] m-0 leading-relaxed">
                    {chk.plainSummary}
                  </p>
                  {showNumbers && (
                    <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-2 mb-0">
                      {chk.technicalDetail}
                    </p>
                  )}
                </div>
              </li>
            ))}
          </ol>
        </section>

        {/* What don't we know? */}
        <UnknownsBox items={finding.unknowns} />

        {/* What can I do? */}
        {finding.whatCanIDo.length > 0 && (
          <section aria-labelledby="do-heading">
            <h2 id="do-heading" className="font-serif text-[28px] font-semibold m-0 mb-4">
              What can I do?
            </h2>
            <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
              {finding.whatCanIDo.map((action, idx) => (
                <div key={idx} className="dd-card p-5 flex flex-col justify-between">
                  <div>
                    <h3 className="font-serif text-[19px] font-semibold m-0 mb-2 text-[var(--ink)]">
                      {action.label}
                    </h3>
                    <p className="text-[14px] text-[var(--ink-soft)] m-0 mb-4 leading-relaxed">
                      {action.detail}
                    </p>
                  </div>
                  {action.href && (
                    <Link
                      to={action.href}
                      className="inline-flex items-center min-h-[44px] text-[14px] font-semibold text-[var(--blue)] hover:underline"
                    >
                      Go there →
                    </Link>
                  )}
                </div>
              ))}
            </div>
          </section>
        )}

        {/* Glossary */}
        {finding.glossary.length > 0 && (
          <section aria-labelledby="glossary-heading" className="border-t border-[var(--line)] pt-8">
            <h2 id="glossary-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
              Terms used on this page
            </h2>
            <dl className="grid grid-cols-1 md:grid-cols-3 gap-4 m-0">
              {finding.glossary.map((g, idx) => (
                <div key={idx} className="dd-card p-4">
                  <dt className="font-semibold text-[15px] text-[var(--ink)] mb-1">
                    {g.term}
                    {g.officialCode && (
                      <span className="block font-mono-data text-[12px] font-normal text-[var(--ink-muted)] mt-0.5">
                        {g.officialCode}
                      </span>
                    )}
                  </dt>
                  <dd className="m-0 text-[14px] text-[var(--ink-soft)] leading-relaxed">{g.plain}</dd>
                </div>
              ))}
            </dl>
          </section>
        )}

        {/* Where next? */}
        <section aria-labelledby="next-heading" className="border-t border-[var(--line)] pt-8">
          <h2 id="next-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
            Where next?
          </h2>
          <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
            {finding.nextLinks.map((lnk, idx) => (
              <Link
                key={idx}
                to={lnk.to}
                className="dd-card p-5 no-underline hover:border-[var(--ink)] transition-colors"
              >
                <div className="font-serif text-[19px] font-semibold text-[var(--ink)] mb-1">
                  {lnk.label}
                </div>
                <p className="text-[14px] text-[var(--ink-soft)] m-0">{lnk.description}</p>
              </Link>
            ))}
          </div>
        </section>
      </div>
    </article>
  );
}
