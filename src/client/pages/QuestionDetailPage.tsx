import React, { useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api } from '../lib/api';
import type { QuestionDetailResponse } from '../../server/types';
import {
  AccessibleTabs,
  ErrorState,
  FindingCard,
  LoadingState,
  ShowNumbersToggle,
  UnknownsBox,
} from '../components/UiPrimitives';
import { StateTileMap } from '../components/Charts';

const QUESTION_NAV = [
  { slug: 'mail', label: 'Mail ballots' },
  { slug: 'removals', label: 'Voter list removals' },
  { slug: 'provisional', label: 'Provisional ballots' },
  { slug: 'uocava', label: 'Overseas & military' },
  { slug: 'equipment', label: 'Voting equipment' },
  { slug: 'missing', label: 'Missing data' },
];

export function QuestionDetailPage() {
  const { slug = 'mail' } = useParams();
  const [data, setData] = useState<QuestionDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [activeTab, setActiveTab] = useState('stands-out');
  const [showNumbers, setShowNumbers] = useState(false);
  const [lawSearch, setLawSearch] = useState('');
  const [lawFilter, setLawFilter] = useState<'all' | 'override' | 'purcell' | 'emergency'>('all');

  const load = () => {
    setError(null);
    setData(null);
    api
      .getQuestion(slug)
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    setActiveTab('stands-out');
    setLawSearch('');
    setLawFilter('all');
    load();
  }, [slug]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading question records and state map..." />;

  const lawQ = lawSearch.trim().toLowerCase();
  const filteredLawEvents = data.lawsAndCourts.lawEvents.filter((ev) => {
    if (lawFilter === 'override' && !ev.isJudicialOverride) return false;
    if (lawFilter === 'purcell' || lawFilter === 'emergency') return false;
    if (
      lawQ &&
      !`${ev.stateName} ${ev.stateAbbr} ${ev.policy} ${ev.value} ${ev.citation} ${ev.notes}`
        .toLowerCase()
        .includes(lawQ)
    ) {
      return false;
    }
    return true;
  });
  const filteredCourtCases = data.lawsAndCourts.courtCases.filter((c) => {
    if (lawFilter === 'override') return false;
    if (lawFilter === 'purcell' && !c.purcellMentioned) return false;
    if (lawFilter === 'emergency' && !c.emergencyRelief) return false;
    if (
      lawQ &&
      !`${c.stateAbbr} ${c.caseName} ${c.courtName} ${c.summary} ${c.year}`.toLowerCase().includes(lawQ)
    ) {
      return false;
    }
    return true;
  });

  const tabs = [
    { id: 'stands-out', label: 'What stands out', count: data.findings.length },
    { id: 'measures', label: 'Measures', count: data.measures.length },
    {
      id: 'laws',
      label: 'Laws and court cases',
      count: data.lawsAndCourts.lawEvents.length + data.lawsAndCourts.courtCases.length,
    },
    { id: 'about', label: 'About' },
  ];

  return (
    <div>
      {/* Night hero */}
      <section className="night-band py-10 sm:py-12">
        <div className="dd-container">
          <nav aria-label="Switch question" className="flex flex-wrap gap-2 mb-6">
            {QUESTION_NAV.map((q) => {
              const current = q.slug === slug;
              return (
                <Link
                  key={q.slug}
                  to={`/questions/${q.slug}`}
                  aria-current={current ? 'page' : undefined}
                  className={`inline-flex items-center min-h-[44px] px-3.5 rounded-[4px] text-[14px] font-medium no-underline transition-colors ${
                    current
                      ? 'bg-[var(--orange)] text-white font-semibold'
                      : 'bg-[var(--night-raised)] text-[var(--on-night-muted)] border border-[var(--night-line)] hover:text-white'
                  }`}
                >
                  {q.label}
                </Link>
              );
            })}
          </nav>

          <div className="flex flex-wrap items-start justify-between gap-4 mb-6">
            <div>
              <p className="eyebrow m-0 mb-2">
                Question · {data.yearSpan} · Latest cycle {data.latestYear}
              </p>
              <h1 className="font-serif text-[clamp(32px,4.5vw,46px)] font-semibold m-0 mb-3">
                {data.title}
              </h1>
              <p className="text-[17px] text-[var(--on-night-muted)] m-0 max-w-[68ch] leading-relaxed">
                {data.plainIntro}
              </p>
            </div>
            <ShowNumbersToggle
              open={showNumbers}
              onToggle={() => setShowNumbers((v) => !v)}
              dark
            />
          </div>

          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
            {data.kpis.map((kpi, idx) => (
              <div key={idx} className="dd-card-dark p-4">
                <div className="eyebrow">{kpi.label}</div>
                <div className="font-serif text-[28px] font-semibold text-[var(--on-night)] mt-1">
                  {kpi.value}
                </div>
                <div className="text-[13px] text-[var(--on-night-muted)] mt-1">{kpi.detail}</div>
                {showNumbers && (
                  <div className="font-mono-data text-[12px] text-[var(--orange-on-night)] mt-2 pt-2 border-t border-[var(--night-line)]">
                    {kpi.technical}
                  </div>
                )}
              </div>
            ))}
          </div>
        </div>
      </section>

      {/* Sticky WAI-ARIA tablist */}
      <div className="dd-container">
        <AccessibleTabs
          tabs={tabs}
          activeId={activeTab}
          onChange={setActiveTab}
          label={`${data.title} sections`}
        />

        {/* Tab 1: What stands out */}
        <div
          id="panel-stands-out"
          role="tabpanel"
          aria-labelledby="tab-stands-out"
          hidden={activeTab !== 'stands-out'}
          className="py-8 space-y-10"
        >
          {data.equipmentBreakdown && (
            <section aria-labelledby="equip-share-heading" className="space-y-6">
              <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
                <div className="dd-card p-5">
                  <p className="eyebrow m-0 mb-1">Verified Voting {data.equipmentBreakdown.year}</p>
                  <h2 id="equip-share-heading" className="font-serif text-[22px] font-semibold m-0 mb-4">
                    How jurisdictions mark ballots ({data.equipmentBreakdown.totalJurisdictions.toLocaleString('en-US')} local offices)
                  </h2>
                  <div className="space-y-3">
                    {data.equipmentBreakdown.markingMethods.map((m) => (
                      <div key={m.label}>
                        <div className="flex justify-between text-[14px] mb-1 gap-2">
                          <span className="font-medium text-[var(--ink)]">{m.label}</span>
                          <span className="font-mono-data text-[13px] text-[var(--ink-soft)] shrink-0">
                            {m.sharePct.toFixed(1)}% ({m.count.toLocaleString('en-US')})
                          </span>
                        </div>
                        <div className="h-2.5 rounded bg-[var(--paper-sunk)] overflow-hidden">
                          <div
                            className="h-full rounded bg-[var(--ink)]"
                            style={{ width: `${Math.max(2, m.sharePct)}%` }}
                          />
                        </div>
                      </div>
                    ))}
                  </div>
                </div>

                <div className="dd-card p-5">
                  <p className="eyebrow m-0 mb-1">Primary equipment vendors</p>
                  <h3 className="font-serif text-[22px] font-semibold m-0 mb-4">
                    Share of local jurisdictions by manufacturer
                  </h3>
                  <div className="space-y-3">
                    {data.equipmentBreakdown.manufacturers.map((m) => (
                      <div key={m.label}>
                        <div className="flex justify-between text-[14px] mb-1 gap-2">
                          <span className="font-medium text-[var(--ink)]">{m.label}</span>
                          <span className="font-mono-data text-[13px] text-[var(--ink-soft)] shrink-0">
                            {m.sharePct.toFixed(1)}% ({m.count.toLocaleString('en-US')})
                          </span>
                        </div>
                        <div className="h-2.5 rounded bg-[var(--paper-sunk)] overflow-hidden">
                          <div
                            className="h-full rounded bg-[var(--blue)]"
                            style={{ width: `${Math.max(2, m.sharePct)}%` }}
                          />
                        </div>
                      </div>
                    ))}
                  </div>
                </div>
              </div>

              {data.equipmentBreakdown.paperlessDiscrepancies.length > 0 && (
                <div className="dd-card p-5">
                  <h3 className="font-serif text-[20px] font-semibold m-0 mb-2">
                    EAVS vs. Verified Voting paperless DRE audit (2024)
                  </h3>
                  <p className="text-[14px] text-[var(--ink-soft)] m-0 mb-4">
                    Compares federal EAVS paperless DRE filings against Verified Voting’s{' '}
                    <strong>standalone</strong> paperless DRE inventory. Hybrid optical-scan/assistive
                    interfaces (such as Oklahoma’s Hart eScan A/T) and states with missing EAVS
                    equipment responses are shown separately so every row reconciles cleanly.
                  </p>
                  <div className="table-scroll" tabIndex={0} role="region" aria-label="Paperless DRE audit table">
                    <table className="dd-table">
                      <thead>
                        <tr>
                          <th scope="col">State</th>
                          <th scope="col">EAVS paperless DRE</th>
                          <th scope="col">VV standalone DRE</th>
                          <th scope="col">VV hybrid assistive</th>
                          <th scope="col">Discrepancies</th>
                          <th scope="col">Agreement</th>
                        </tr>
                      </thead>
                      <tbody>
                        {data.equipmentBreakdown.paperlessDiscrepancies.map((d) => (
                          <tr key={d.stateAbbr}>
                            <td>
                              <Link
                                to={`/places/${d.stateAbbr.toLowerCase()}`}
                                className="font-medium text-[var(--blue)] hover:underline"
                              >
                                {d.stateName} ({d.stateAbbr})
                              </Link>
                            </td>
                            <td className="font-mono-data">
                              {d.eavsPaperless !== null ? d.eavsPaperless : (
                                <span className="text-[var(--ink-muted)]">Not reported</span>
                              )}
                            </td>
                            <td
                              className={`font-mono-data ${
                                d.verifiedStandalone > 0
                                  ? 'font-semibold text-[var(--orange-deep)]'
                                  : 'text-[var(--ink-soft)]'
                              }`}
                            >
                              {d.verifiedStandalone}
                            </td>
                            <td className="font-mono-data text-[var(--ink-soft)]">
                              {d.verifiedHybrid}
                            </td>
                            <td className="font-mono-data">
                              {d.comparableJurisdictions === 0 && d.eavsMissing > 0 ? (
                                <span className="text-[var(--ink-muted)]">
                                  — ({d.eavsMissing} EAVS blank)
                                </span>
                              ) : d.discrepancyCount > 0 ? (
                                <span>
                                  <strong className="text-[var(--ink)]">{d.discrepancyCount}</strong>{' '}
                                  <span className="text-[12px] text-[var(--ink-muted)]">
                                    ({d.eavsOnly} EAVS · {d.verifierOnly} VV only)
                                  </span>
                                </span>
                              ) : (
                                '0'
                              )}
                            </td>
                            <td className="font-mono-data">
                              {d.agreementPct !== null ? `${d.agreementPct.toFixed(1)}%` : (
                                <span className="text-[var(--ink-muted)]">Not comparable</span>
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}
            </section>
          )}

          <StateTileMap
            states={data.tileMap.states}
            legend={data.tileMap.legend}
            measureLabel={data.tileMap.measureLabel}
          />

          <section aria-labelledby="question-findings-heading">
            <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
              <h2 id="question-findings-heading" className="font-serif text-[26px] font-semibold m-0">
                Ranked findings on {data.title.toLowerCase()}
              </h2>
              <Link
                to={`/explore?measure=${data.measures[0]?.exploreKey ?? 'mail_rejection_rate'}${
                  data.measures[0]?.exploreKey === 'uocava_rejection_rate' ||
                  data.measures[0]?.exploreKey === 'turnout_rate'
                    ? '&level=state'
                    : ''
                }`}
                className="dd-btn dd-btn-secondary"
              >
                {data.measures[0]?.exploreKey === 'uocava_rejection_rate' ||
                data.measures[0]?.exploreKey === 'turnout_rate'
                  ? 'Explore all states in this topic →'
                  : 'Explore all counties in this topic →'}
              </Link>
            </div>
            {data.findings.length === 0 ? (
              <div className="dd-card p-6 text-[15px] text-[var(--ink-soft)]">
                No single-county outlier is currently spotlighted for this topic; use the 50-state
                map above or open{' '}
                <Link
                  to={`/explore?measure=${data.measures[0]?.exploreKey ?? 'mail_rejection_rate'}${
                    data.measures[0]?.exploreKey === 'uocava_rejection_rate' ||
                    data.measures[0]?.exploreKey === 'turnout_rate'
                      ? '&level=state'
                      : ''
                  }`}
                  className="text-[var(--blue)] underline"
                >
                  Explore the data
                </Link>{' '}
                to compare every state and county directly.
              </div>
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
                {data.findings.map((f) => (
                  <FindingCard key={f.id} finding={f} showNumbers={showNumbers} />
                ))}
              </div>
            )}
          </section>
        </div>

        {/* Tab 2: Measures */}
        <div
          id="panel-measures"
          role="tabpanel"
          aria-labelledby="tab-measures"
          hidden={activeTab !== 'measures'}
          className="py-8 space-y-4"
        >
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4">
            Every measure on this page is computed from official public filings without filling in
            blank cells as zero.
          </p>
          {data.measures.map((m) => (
            <div key={m.key} className="dd-card p-5 flex flex-col md:flex-row md:items-center justify-between gap-4">
              <div className="space-y-1.5">
                <div className="flex flex-wrap items-center gap-2">
                  <h2 className="font-serif text-[21px] font-semibold m-0 text-[var(--ink)]">
                    {m.plainName}
                  </h2>
                  <span className="font-mono-data text-[12px] px-2 py-0.5 rounded bg-[var(--paper-sunk)] text-[var(--ink-soft)]">
                    {m.coveragePct}% reported ({data.latestYear})
                  </span>
                </div>
                <p className="text-[15px] text-[var(--ink-soft)] m-0">{m.description}</p>
                <div className="font-mono-data text-[12px] text-[var(--ink-muted)] pt-1">
                  Formula: {m.formula} · Items: {m.eavsItems} · Source: {m.source}
                </div>
              </div>
              {m.exploreKey && (
                <Link
                  to={`/explore?measure=${m.exploreKey}${
                    m.exploreKey === 'uocava_rejection_rate' || m.exploreKey === 'turnout_rate'
                      ? '&level=state'
                      : ''
                  }`}
                  className="dd-btn dd-btn-secondary shrink-0"
                >
                  Open in Explore →
                </Link>
              )}
            </div>
          ))}
        </div>

        {/* Tab 3: Laws and court cases */}
        <div
          id="panel-laws"
          role="tabpanel"
          aria-labelledby="tab-laws"
          hidden={activeTab !== 'laws'}
          className="py-8 space-y-8"
        >
          <div className="dd-card p-4 flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap gap-2" role="group" aria-label="Filter laws and court cases">
              {(
                [
                  { id: 'all', label: 'All records' },
                  { id: 'override', label: 'Court orders' },
                  { id: 'purcell', label: 'Purcell cited' },
                  { id: 'emergency', label: 'Emergency relief' },
                ] as const
              ).map((pill) => (
                <button
                  key={pill.id}
                  type="button"
                  aria-pressed={lawFilter === pill.id}
                  onClick={() => setLawFilter(pill.id)}
                  className={`dd-btn !py-1.5 text-[13px] ${lawFilter === pill.id ? 'dd-btn-primary' : 'dd-btn-secondary'}`}
                >
                  {pill.label}
                </button>
              ))}
            </div>
            <div className="w-full sm:w-72">
              <label htmlFor="laws-filter-input" className="sr-only">
                Filter laws and court cases by state or keyword
              </label>
              <input
                id="laws-filter-input"
                type="search"
                value={lawSearch}
                onChange={(e) => setLawSearch(e.target.value)}
                placeholder="Filter by state, rule, or case..."
                className="dd-input w-full"
              />
            </div>
          </div>

          {lawFilter !== 'purcell' && lawFilter !== 'emergency' && (
            <section aria-labelledby="laws-sub-heading">
              <h2 id="laws-sub-heading" className="font-serif text-[24px] font-semibold m-0 mb-3">
                State policy changes ({filteredLawEvents.length})
              </h2>
              {filteredLawEvents.length === 0 ? (
                <p className="text-[var(--ink-muted)]">No specific law-in-force events matched this filter.</p>
              ) : (
                <div className="table-scroll" tabIndex={0} role="region" aria-label="State policy changes">
                  <table className="dd-table">
                    <thead>
                      <tr>
                        <th scope="col">Effective</th>
                        <th scope="col">State</th>
                        <th scope="col">Rule</th>
                        <th scope="col">Change</th>
                        <th scope="col">Citation / Note</th>
                      </tr>
                    </thead>
                    <tbody>
                      {filteredLawEvents.map((ev) => (
                        <tr key={ev.id}>
                          <td className="font-mono-data whitespace-nowrap">{ev.effectiveDate || '—'}</td>
                          <td className="whitespace-nowrap">
                            <Link
                              to={`/places/${ev.stateAbbr.toLowerCase()}`}
                              className="font-medium text-[var(--blue)] hover:underline"
                            >
                              {ev.stateName}
                            </Link>
                          </td>
                          <td className="font-medium">{ev.policy}</td>
                          <td className="font-mono-data text-[13px]">
                            {ev.value}
                            {ev.isJudicialOverride && (
                              <span className="ml-2 px-1.5 py-0.5 rounded bg-[var(--orange-soft)] text-[var(--orange-deep)] text-[12px]">
                                Court order
                              </span>
                            )}
                          </td>
                          <td className="text-[13px] text-[var(--ink-soft)] max-w-[34ch]">
                            {ev.citation || ev.notes || '—'}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </section>
          )}

          {lawFilter !== 'override' && (
            <section aria-labelledby="courts-sub-heading">
              <h2 id="courts-sub-heading" className="font-serif text-[24px] font-semibold m-0 mb-3">
                Election litigation ({filteredCourtCases.length})
              </h2>
              {filteredCourtCases.length === 0 ? (
                <p className="text-[var(--ink-muted)]">No court filings matched this filter.</p>
              ) : (
                <div className="space-y-3">
                  {filteredCourtCases.map((c) => (
                    <div key={c.id} className="dd-card p-4">
                      <div className="flex flex-wrap items-center justify-between gap-2 mb-1">
                        <span className="font-mono-data text-[12px] text-[var(--ink-muted)]">
                          {[c.stateAbbr, c.courtName, c.dateFiled || c.year].filter(Boolean).join(' · ')}
                        </span>
                        <div className="flex gap-2">
                          {c.purcellMentioned && (
                            <span className="font-mono-data text-[12px] px-2 py-0.5 rounded bg-[var(--orange-soft)] text-[var(--orange-deep)]">
                              Purcell cited
                            </span>
                          )}
                          {c.emergencyRelief && (
                            <span className="font-mono-data text-[12px] px-2 py-0.5 rounded bg-[var(--blue-soft)] text-[var(--blue-deep)]">
                              Emergency relief
                            </span>
                          )}
                        </div>
                      </div>
                      <h3 className="font-serif text-[19px] font-semibold m-0 mb-1 text-[var(--ink)]">
                        {c.caseName}
                      </h3>
                      {c.summary && (
                        <p className="text-[14px] text-[var(--ink-soft)] m-0">{c.summary}</p>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </section>
          )}
        </div>

        {/* Tab 4: About */}
        <div
          id="panel-about"
          role="tabpanel"
          aria-labelledby="tab-about"
          hidden={activeTab !== 'about'}
          className="py-8 space-y-8"
        >
          <div className="dd-card p-6">
            <h2 className="font-serif text-[24px] font-semibold m-0 mb-3">How we measure this</h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 leading-relaxed">
              {data.about.methodNote}
            </p>
            <h3 className="font-serif text-[19px] font-semibold m-0 mb-2">Primary public sources</h3>
            <ul className="m-0 pl-5 space-y-1 text-[15px] text-[var(--ink-soft)]">
              {data.about.sources.map((s, idx) => (
                <li key={idx}>{s}</li>
              ))}
            </ul>
          </div>

          <UnknownsBox items={data.about.limitations} />
        </div>
      </div>
    </div>
  );
}
