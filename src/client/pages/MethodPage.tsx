import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import { ErrorState, LoadingState, UnknownsBox } from '../components/UiPrimitives';
import { ERRATA_EDIT_URL, REPO_URL, SITE_NAME, usePageTitle } from '../site';

const FIRST_DATASETS = 40;

const LAYERS: Record<string, { label: string; plain: string }> = {
  source: { label: 'Source', plain: 'One dataset each, cleaned up.' },
  linked: { label: 'Linked', plain: 'Sources matched to the same places, plus scores and estimates.' },
  answers: { label: 'Answers', plain: 'Ready-to-use tables that combine the other two.' },
  unlabeled: { label: 'Not labeled', plain: 'The catalog does not say.' },
};
const layerLabel = (layer: string) => LAYERS[layer]?.label ?? layer;

export function MethodPage() {
  const [data, setData] = useState<Awaited<ReturnType<typeof api.getMethod>> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [layerFilter, setLayerFilter] = useState('');
  const [dsSearch, setDsSearch] = useState('');
  const [showAllDatasets, setShowAllDatasets] = useState(false);
  usePageTitle('How we know');

  const load = () => {
    setError(null);
    api
      .getMethod()
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, []);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading how we know..." />;

  const n = (v: number) => v.toLocaleString('en-US');
  const r = data.rules;
  const q = dsSearch.trim().toLowerCase();
  const visibleDatasets = data.datasets.filter((d) => {
    if (layerFilter && d.layer !== layerFilter) return false;
    if (q && !`${d.alias} ${d.name} ${d.description}`.toLowerCase().includes(q)) return false;
    return true;
  });

  const steps = [
    {
      title: 'Measure',
      body: `We work out the same rates for every county and state that answered, from ${data.yearSpan}.`,
      detail: `Rates come from ${data.measures.length} measures. A year is drawn on a finding's chart only if at least ${Math.round(r.minYearCoverage * 100)}% of places reported it.`,
    },
    {
      title: 'Compare fairly',
      body: 'Each county is compared with similar counties, with the rest of its state, and with its own past.',
      detail: `Similar means about as many registered voters and about as rural or urban. “Its own past” is the last ${r.historyElections} federal elections it reported.`,
    },
    {
      title: 'Check other records',
      body: 'Do other records point the same way? We look at state files, the Postal Service, Census moves and deaths, and voting machine inventories. Each comparison is a “check.”',
      detail: 'A check can come out either way. If we have no record for a check, we say so, and it does not count as agreeing.',
    },
    {
      title: 'Count the checks that agree',
      body: 'Findings are ranked by how many checks agree, then by what share of them do.',
      detail: `A county is listed only if more than half of its checks agree. A pattern needs at least ${r.minPatternChecks}. State rules and reporting scores are shown for context and never counted.`,
    },
    {
      title: 'Show our work',
      body: 'Every finding is written in plain language. The exact numbers, margins of error and sources are one tap away.',
      detail: '“Show the numbers” is on every finding, question, state and county page.',
    },
  ];

  const citation = `${SITE_NAME}. Data release ${data.catalogVersion}. ${window.location.origin}`;
  const apiExamples = [
    { path: '/api/findings', what: 'Every finding, with its checks' },
    { path: `/api/explore?measure=mail_rejection_rate&level=county&year=${data.latestYear}`, what: 'One measure for every county' },
    { path: `/api/explore/export.csv?measure=mail_rejection_rate&level=state&year=${data.latestYear}`, what: 'The same table as a CSV file' },
    { path: `/api/places/states?year=${data.latestYear}`, what: 'Every state for one election' },
  ];

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-14">
        <header>
          <p className="eyebrow m-0 mb-2">How we know</p>
          <h1 className="font-serif text-[clamp(32px,4.5vw,48px)] font-semibold m-0 mb-4">How do we know?</h1>
          <p className="text-[18px] text-[var(--ink-soft)] m-0 max-w-[70ch] leading-relaxed">
            Here's how a finding reaches the front page. We don't rank findings by the most shocking
            number. A finding moves up when separate records point the same way. It is left out when
            the records behind it are thin or known to have errors.
          </p>
        </header>

        <ol className="list-none p-0 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-4" aria-label="How a finding is made">
          {steps.map((s, i) => (
            <li key={s.title} className="dd-card p-5 flex flex-col gap-2.5">
              <span className="font-mono-data text-[26px] text-[var(--orange-deep)]" aria-hidden="true">
                {String(i + 1).padStart(2, '0')}
              </span>
              <h2 className="font-serif text-[21px] font-semibold m-0">{s.title}</h2>
              <p className="text-[15px] text-[var(--ink-soft)] m-0 leading-relaxed">{s.body}</p>
              <p className="text-[13px] text-[var(--ink-muted)] m-0 mt-auto pt-3 border-t border-[var(--line)]">{s.detail}</p>
            </li>
          ))}
        </ol>

        <section aria-labelledby="kinds-heading">
          <h2 id="kinds-heading" className="font-serif text-[30px] font-semibold m-0 mb-5">
            What kinds of findings are there?
          </h2>
          <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
            <div className="night-band rounded-[6px] p-6">
              <p className="eyebrow m-0 mb-2">Seen across states · {r.patternsNow} now</p>
              <h3 className="font-serif text-[23px] font-semibold m-0 mb-2">The same thing shows up in many places at once</h3>
              <p className="text-[15px] text-[var(--on-night-muted)] m-0">
                Useful for policy questions: what happened after a law, a program or a practice
                changed in many states?
              </p>
            </div>
            <div className="dd-card p-6">
              <p className="eyebrow m-0 mb-2 text-[var(--orange-deep)]">One place stands out · {r.placesNow} now</p>
              <h3 className="font-serif text-[23px] font-semibold m-0 mb-2">Several checks flag the same county</h3>
              <p className="text-[15px] text-[var(--ink-soft)] m-0">
                Useful for residents, reporters and lawyers: something specific may have gone wrong
                here, and it's worth asking the election office about.
              </p>
            </div>
          </div>
        </section>

        <UnknownsBox
          heading="How do we avoid getting it wrong?"
          items={[
            'A pattern is not proof. Findings say “look here”, never “this was illegal” or “this caused that”.',
            `Small places can swing a lot from one odd year. To be listed, a county needs at least ${n(r.placeMinimums.mailBallots)} mail ballots sent back, ${n(r.placeMinimums.registeredVoters)} registered voters or ${n(r.placeMinimums.votesCast)} votes cast, depending on the measure.`,
            `Known reporting errors are left out of findings. We keep a public list of ${data.errata.length}, with the reason for each.`,
            'Blank is not zero. Unanswered questions lower the reporting score. They never count as zero in a rate.',
            'We use neutral words about voter lists. Removals are shown next to how many we would expect from people moving or dying, not as accusations.',
            `Wait times are estimates. We show a county's own average only when at least ${r.minWaitResponses} voters there answered the survey.`,
          ]}
        />

        <section id="measures" aria-labelledby="measures-heading">
          <h2 id="measures-heading" className="font-serif text-[28px] font-semibold m-0 mb-4">What do we measure?</h2>
          <div className="dd-card divide-y divide-[var(--line)]">
            {data.measures.map((m) => (
              <div key={m.key} className="p-4 sm:p-5">
                <h3 className="text-[16px] font-semibold m-0 mb-1">
                  <Link to={`/explore?measure=${m.key}`} className="text-[var(--blue)] hover:underline">
                    {m.label}
                  </Link>
                </h3>
                <p className="text-[15px] text-[var(--ink-soft)] m-0">{m.description}</p>
                <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-1.5 mb-0">
                  {m.formula} · {m.source}
                </p>
              </div>
            ))}
          </div>
        </section>

        <section id="errata" aria-labelledby="errata-heading">
          <h2 id="errata-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            Which reporting errors do we know about?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            {data.errata.length} so far. You can hide these places in{' '}
            <Link to="/explore?hideErrata=1" className="text-[var(--blue)] underline">
              Explore the data
            </Link>
            .
          </p>
          <div className="table-scroll" tabIndex={0} role="region" aria-label="Known reporting errors">
            <table className="dd-table">
              <thead>
                <tr>
                  <th scope="col">Year</th>
                  <th scope="col">State</th>
                  <th scope="col">What is wrong</th>
                  <th scope="col">Survey item</th>
                </tr>
              </thead>
              <tbody>
                {data.errata.map((row, idx) => (
                  <tr key={row.erratum_id || idx}>
                    <td className="font-mono-data whitespace-nowrap">{row.years || 'All years'}</td>
                    <td className="font-mono-data font-semibold">{row.state_abbr || 'All'}</td>
                    <td className="text-[14px] text-[var(--ink-soft)]">
                      {row.evidence_summary || row.pipeline_handling || 'No description'}
                    </td>
                    <td className="font-mono-data text-[12px] max-w-[26ch] break-words">
                      {(row.affected_columns || row.erratum_id || '').replace(/[;,]\s*/g, ', ')}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section id="mistakes" aria-labelledby="mistakes-heading" className="night-band rounded-[6px] p-6 sm:p-8">
          <h2 id="mistakes-heading" className="font-serif text-[26px] font-semibold m-0 mb-2">Found a mistake?</h2>
          <p className="text-[16px] text-[var(--on-night-muted)] m-0 mb-5 max-w-[66ch]">
            First see if it is in the list above. If not, suggest a new line for the list. It is a
            public file on GitHub, and you need a free account there to send a change.
          </p>
          <a href={ERRATA_EDIT_URL} className="dd-btn dd-btn-dark-outline">
            Suggest a correction on GitHub
          </a>
        </section>

        <section aria-labelledby="catalog-heading" id="sources">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-4">
            <div>
              <h2 id="catalog-heading" className="font-serif text-[28px] font-semibold m-0">
                Where does the data come from?
              </h2>
              <p className="text-[15px] text-[var(--ink-soft)] mt-1 mb-0">
                {data.datasetCount} public tables. This page reads the live list.
              </p>
              <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-1 mb-0 break-all">
                Release {data.activeReleaseId}
              </p>
            </div>
            <div className="flex flex-wrap gap-2">
              <label htmlFor="ds-search" className="sr-only">
                Search the tables
              </label>
              <input
                id="ds-search"
                type="search"
                value={dsSearch}
                onChange={(e) => setDsSearch(e.target.value)}
                placeholder="Search the tables"
                className="dd-input w-56"
              />
              <select
                aria-label="Layer"
                value={layerFilter}
                onChange={(e) => setLayerFilter(e.target.value)}
                className="dd-select"
              >
                <option value="">All layers</option>
                {data.layerCounts.map((l) => (
                  <option key={l.layer} value={l.layer}>
                    {layerLabel(l.layer)} ({l.count})
                  </option>
                ))}
              </select>
            </div>
          </div>

          <dl className="grid grid-cols-1 sm:grid-cols-3 gap-3 m-0 mb-4">
            {data.layerCounts.map((l) => (
              <div key={l.layer} className="dd-card p-4">
                <dt className="font-semibold text-[15px]">
                  {layerLabel(l.layer)} · {l.count} tables
                </dt>
                <dd className="m-0 mt-1 text-[14px] text-[var(--ink-soft)]">{LAYERS[l.layer]?.plain}</dd>
              </div>
            ))}
          </dl>

          <div className="table-scroll" tabIndex={0} role="region" aria-label="Data tables">
            <table className="dd-table">
              <thead>
                <tr>
                  <th scope="col">Table</th>
                  <th scope="col">Layer</th>
                  <th scope="col">Rows</th>
                  <th scope="col">Columns</th>
                  <th scope="col">Size</th>
                </tr>
              </thead>
              <tbody>
                {(showAllDatasets ? visibleDatasets : visibleDatasets.slice(0, FIRST_DATASETS)).map((ds) => (
                  <tr key={ds.alias}>
                    <td className="font-mono-data text-[13px] font-medium text-[var(--ink)] align-top">
                      {ds.alias}
                      {ds.description && (
                        <span className="block font-sans font-normal text-[13px] text-[var(--ink-soft)] mt-1 max-w-[70ch] line-clamp-3">
                          {ds.description}
                        </span>
                      )}
                    </td>
                    <td className="font-mono-data text-[12px] text-[var(--ink-muted)]">{layerLabel(ds.layer)}</td>
                    <td className="font-mono-data">{n(ds.rows)}</td>
                    <td className="font-mono-data">{ds.columnCount}</td>
                    <td className="font-mono-data text-[var(--ink-muted)]">{n(ds.sizeKb)} KB</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {visibleDatasets.length > FIRST_DATASETS && (
            <button
              type="button"
              onClick={() => setShowAllDatasets((v) => !v)}
              aria-expanded={showAllDatasets}
              className="dd-btn dd-btn-secondary mt-3"
            >
              {showAllDatasets ? `Show the first ${FIRST_DATASETS}` : `Show all ${visibleDatasets.length} tables`}
            </button>
          )}
        </section>

        <section id="api" aria-labelledby="api-heading">
          <h2 id="api-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">Want to use the data in code?</h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4">
            These addresses return the same numbers you see on the site. No key is needed.
          </p>
          <ul className="dd-card list-none m-0 p-0 divide-y divide-[var(--line)]">
            {apiExamples.map((e) => (
              <li key={e.path} className="p-4">
                <p className="text-[15px] m-0 mb-1">{e.what}</p>
                <a href={e.path} className="font-mono-data text-[13px] text-[var(--blue)] underline break-all">
                  GET {e.path}
                </a>
              </li>
            ))}
          </ul>
        </section>

        <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
          <section id="cite" aria-labelledby="cite-heading" className="dd-card p-6">
            <h2 id="cite-heading" className="font-serif text-[24px] font-semibold m-0 mb-2">How do I cite this site?</h2>
            <p className="font-mono-data text-[13px] m-0 p-3 bg-[var(--paper-sunk)] rounded break-words">{citation}</p>
            <p className="text-[14px] text-[var(--ink-soft)] mt-3 mb-0">
              Add the date you visited. The release number tells others which version of the data you used.
            </p>
          </section>
          <section id="about" aria-labelledby="about-heading" className="dd-card p-6">
            <h2 id="about-heading" className="font-serif text-[24px] font-semibold m-0 mb-2">About us</h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0">
              {SITE_NAME} is an open project. The code, the cleaning steps and the list of known
              errors are public.
            </p>
            <a href={REPO_URL} className="inline-flex items-center min-h-[44px] text-[15px] font-semibold text-[var(--blue)] underline">
              See the code on GitHub
            </a>
          </section>
        </div>
      </div>
    </div>
  );
}
