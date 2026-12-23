import React, { useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api } from '../api';
import { countyPath } from '../../places';
import { PlaceText } from '../components/PlaceText';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';
import type { CheckVerdict, FindingDetail } from '../../server/types';
import { ApiLink } from '../components/ApiLink';
import {
  ChecksAgree,
  ErrorState,
  LoadingState,
  ShowNumbersToggle,
  StatusChip,
  UnknownsBox,
} from '../components/UiPrimitives';
import { BandChart, BeforeAfterChart, StateMultiplesGrid } from '../components/Charts';

const VERDICTS: Record<CheckVerdict, { label: string; bg: string; fg: string }> = {
  agrees: { label: 'Agrees', bg: 'var(--orange-soft)', fg: 'var(--orange-deep)' },
  differs: { label: 'Differs', bg: 'var(--blue-soft)', fg: 'var(--blue-deep)' },
  no_data: { label: 'No data', bg: 'var(--neutral-tag)', fg: 'var(--ink-soft)' },
};

export function FindingDetailPage() {
  const { id = '' } = useParams();
  const [finding, setFinding] = useState<FindingDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  const [showNumbers, setShowNumbers] = useState(false);

  usePageTitle(finding?.title ?? null);

  const load = () => {
    setError(null);
    setFinding(null);
    latest(api.getFinding(id), setFinding, setError);
  };

  useEffect(() => {
    load();
  }, [id]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!finding) return <LoadingState message="Loading this finding..." />;

  const csvUrl = finding.csvExportUrl ?? `/api/findings/${encodeURIComponent(finding.id)}/export.csv`;
  const isPlace = finding.kind === 'place';
  const exploreUrl = `/explore?measure=${finding.measureKey}&level=${isPlace ? 'county' : 'state'}&year=${finding.year}${
    finding.stateAbbr ? `&state=${finding.stateAbbr}` : ''
  }`;
  const noData = finding.checks.filter((c) => c.verdict === 'no_data').length;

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
            <Link to={`/topics/${finding.topicSlug}`} className="text-[var(--blue)] hover:underline">
              {finding.topicName}
            </Link>
            <span aria-hidden="true">/</span>
            {finding.countyFips && finding.stateAbbr ? (
              <Link to={countyPath(finding.stateAbbr, finding.countyFips)} className="text-[var(--blue)] hover:underline">
                {finding.placeName}
              </Link>
            ) : (
              <span>{finding.placeName}</span>
            )}
          </nav>

          <div className="flex flex-wrap items-center gap-3 mb-3">
            <span className="eyebrow text-[var(--orange-deep)]">{finding.kindLabel}</span>
            {isPlace && <StatusChip status={finding.status} label={finding.statusLabel} />}
            <ChecksAgree agree={finding.checksAgree} total={finding.checksTotal} />
          </div>

          <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] leading-[1.15] font-semibold text-[var(--ink)] m-0 mb-4 max-w-[28ch]">
            {finding.title}
          </h1>
          <p className="text-[18px] leading-relaxed text-[var(--ink-soft)] m-0 mb-6 max-w-[68ch]">
            <PlaceText text={finding.subtitle} />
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
                See everything about {finding.placeName}
              </Link>
            )}
          </div>

          {showNumbers && (
            <div
              id="finding-numbers-panel"
              className="mt-6 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 bg-[var(--paper-sunk)] border border-[var(--line-strong)] rounded-[6px] p-4"
            >
              <div>
                <div className="eyebrow">In {finding.year}</div>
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
                <div className="eyebrow">{isPlace ? 'Typical similar county' : 'Compared with'}</div>
                <div className="font-mono-data text-[20px] font-semibold text-[var(--ink)] mt-1">
                  {finding.peerMedian !== null
                    ? finding.measureUnit === 'percent' || finding.measureUnit === 'score'
                      ? `${(finding.peerMedian * 100).toFixed(2)}%`
                      : finding.peerMedian.toFixed(1)
                    : '—'}
                </div>
                <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                  {finding.peerMedian !== null ? `Median of ${finding.peerCount} ${finding.peerGroupLabel}` : 'No comparison group'}
                </div>
              </div>
              <div>
                <div className="eyebrow">Margin of error</div>
                <div className="font-mono-data text-[16px] font-semibold text-[var(--ink)] mt-1">
                  {finding.formattedWilsonCI ??
                    (finding.wilsonCI
                      ? `${(finding.wilsonCI.low * 100).toFixed(2)}% – ${(finding.wilsonCI.high * 100).toFixed(2)}%`
                      : 'Not calculated')}
                </div>
                <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                  {finding.zScore !== null ? `95% Wilson interval, robust z = ${finding.zScore.toFixed(2)}` : 'This compares medians of states'}
                </div>
              </div>
              <div>
                <div className="eyebrow">Reporting score</div>
                <div className="font-mono-data text-[20px] font-semibold text-[var(--ink)] mt-1">
                  {finding.reportingScore !== null ? `${Math.round(finding.reportingScore * 100)}%` : 'Varies by state'}
                </div>
                <div className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                  Share of survey questions answered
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
            {finding.groupComparison ? 'What changed after states left?' : 'How does this compare?'}
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            {finding.seriesDescription}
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
            One odd number can be a reporting mistake, so we check it against other records. Here,{' '}
            {finding.checksAgree} of {finding.checksTotal} point the same way.
            {noData > 0 ? ` For ${noData}, we have no record to check.` : ''}
          </p>

          <ol className="list-none p-0 m-0 space-y-3">
            {finding.checks.map((chk) => (
              <li key={chk.id} className="dd-card p-4 sm:p-5 flex gap-4 items-start">
                <span
                  className="font-mono-data text-[13px] font-semibold px-2.5 py-1 rounded shrink-0 mt-0.5 min-w-[76px] text-center"
                  style={{ backgroundColor: VERDICTS[chk.verdict].bg, color: VERDICTS[chk.verdict].fg }}
                >
                  {VERDICTS[chk.verdict].label}
                </span>
                <div className="min-w-0">
                  <div className="font-mono-data text-[12px] uppercase tracking-wider text-[var(--ink-muted)] mb-1">
                    {chk.source}
                  </div>
                  <p className="text-[15px] text-[var(--ink)] m-0 leading-relaxed">
                    <PlaceText text={chk.plainSummary} except={finding.stateAbbr} />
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

        {finding.context.length > 0 && (
          <section aria-labelledby="context-heading">
            <h2 id="context-heading" className="font-serif text-[24px] font-semibold m-0 mb-1">
              What else should I know?
            </h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4">
              Background for this finding. We don't count these as checks.
            </p>
            <dl className="dd-card divide-y divide-[var(--line)] m-0">
              {finding.context.map((n) => (
                <div key={n.id} className="p-4 sm:p-5">
                  <dt className="font-mono-data text-[12px] uppercase tracking-wider text-[var(--ink-muted)] mb-1">
                    {n.source}
                  </dt>
                  <dd className="m-0 text-[15px] leading-relaxed">
                    <PlaceText text={n.plainSummary} except={finding.stateAbbr} />
                    {showNumbers && (
                      <span className="block font-mono-data text-[12px] text-[var(--ink-muted)] mt-2">
                        {n.technicalDetail}
                      </span>
                    )}
                  </dd>
                </div>
              ))}
            </dl>
          </section>
        )}

        {/* What don't we know? */}
        <UnknownsBox items={finding.unknowns} except={finding.stateAbbr} />

        {/* What can I do? */}
        <section aria-labelledby="do-heading" className="night-band rounded-[6px] p-6 sm:p-8">
          <h2 id="do-heading" className="font-serif text-[28px] font-semibold m-0 mb-3">
            {finding.action.heading}
          </h2>
          <p className="text-[17px] leading-relaxed text-[var(--on-night-muted)] m-0 mb-5 max-w-[68ch]">
            {finding.action.body}
          </p>
          <div className="flex flex-wrap gap-3">
            {finding.action.links.map((l) =>
              l.href.startsWith('/') ? (
                <Link key={l.href} to={l.href} className="dd-btn dd-btn-dark-outline">
                  {l.label}
                </Link>
              ) : (
                <a key={l.href} href={l.href} className="dd-btn dd-btn-dark-outline">
                  {l.label}
                </a>
              ),
            )}
          </div>
        </section>

        {/* Glossary */}
        {finding.glossary.length > 0 && (
          <section aria-labelledby="glossary-heading" className="border-t border-[var(--line)] pt-8">
            <h2 id="glossary-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
              Words on this page
            </h2>
            <dl className="grid grid-cols-1 md:grid-cols-3 gap-4 m-0">
              {finding.glossary.map((g, idx) => (
                <div key={idx} className="dd-card p-4">
                  <dt className="font-semibold text-[15px] text-[var(--ink)] mb-1">
                    {g.term}
                    {showNumbers && g.officialCode && (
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

        <section aria-labelledby="data-heading" className="border-t border-[var(--line)] pt-8">
          <h2 id="data-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
            Want the numbers?
          </h2>
          <div className="flex flex-wrap gap-3">
            <ApiLink to={csvUrl} className="dd-btn dd-btn-secondary">
              Download CSV
            </ApiLink>
            {finding.measureKey !== 'paperless_dre_share' && (
              <Link to={exploreUrl} className="dd-btn dd-btn-secondary">
                Chart and compare
              </Link>
            )}
            <Link to="/how-we-know#cite" className="dd-btn dd-btn-secondary">
              Cite this
            </Link>
          </div>
          <p className="font-mono-data text-[13px] text-[var(--ink-muted)] mt-3 mb-0 break-all">
            <ApiLink to={`/api/findings/${finding.id}`} className="text-[var(--blue)] underline">
              Get this finding's data (JSON)
            </ApiLink>
          </p>
        </section>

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
