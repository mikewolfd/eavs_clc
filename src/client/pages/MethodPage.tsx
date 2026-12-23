import React, { useEffect, useState } from 'react';
import { api } from '../api';
import { ErrorState, LoadingState } from '../components/UiPrimitives';

export function MethodPage() {
  const [data, setData] = useState<Awaited<ReturnType<typeof api.getMethod>> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [layerFilter, setLayerFilter] = useState('');
  const [dsSearch, setDsSearch] = useState('');
  const [showAllDatasets, setShowAllDatasets] = useState(false);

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
  if (!data) return <LoadingState message="Loading live catalog provenance and errata..." />;

  const q = dsSearch.trim().toLowerCase();
  const visibleDatasets = data.datasets.filter((d) => {
    if (layerFilter && d.layer !== layerFilter) return false;
    if (q && !`${d.alias} ${d.name} ${d.description}`.toLowerCase().includes(q)) return false;
    return true;
  });

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-12">
        <header className="border-b border-[var(--line)] pb-8">
          <p className="eyebrow m-0 mb-2">
            Methodology &amp; live catalog provenance · v{data.catalogVersion}
          </p>
          <h1 className="font-serif text-[clamp(30px,4.5vw,44px)] font-semibold m-0 mb-3">
            How we know
          </h1>
          <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[68ch] leading-relaxed">
            Every number on Data and Democracy is pulled directly from the live EAVS-CLC public
            data catalog ({data.datasetCount} datasets) and paired with official errata registries.
            We never fill blank survey cells with zero, and we never claim a policy change caused
            an outcome on its own.
          </p>
        </header>

        {/* Three principles */}
        <section aria-labelledby="principles-heading">
          <h2 id="principles-heading" className="font-serif text-[28px] font-semibold m-0 mb-5">
            Four rules we follow on every page
          </h2>
          <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
            <div className="dd-card p-5">
              <h3 className="font-serif text-[20px] font-semibold m-0 mb-2">
                1. Blank is never zero
              </h3>
              <p className="text-[15px] text-[var(--ink-soft)] m-0">
                Federal EAVS files use negative codes (-99 for “Data not available”, -88 for “Not
                applicable”) alongside empty cells. Our data layer separates all sentinel codes and
                blanks as “Not reported” rather than folding them into averages.
              </p>
            </div>
            <div className="dd-card p-5">
              <h3 className="font-serif text-[20px] font-semibold m-0 mb-2">
                2. Compare like with like
              </h3>
              <p className="text-[15px] text-[var(--ink-soft)] m-0">
                Counties are compared against peer counties with similar registered-voter size and
                Census rural population share using robust medians and interquartile ranges — not
                raw statewide averages dominated by one metro county. Town-administered New England
                and Wisconsin county rollups are grouped separately from single-clerk county boards.
              </p>
            </div>
            <div className="dd-card p-5">
              <h3 className="font-serif text-[20px] font-semibold m-0 mb-2">
                3. Five checks before a headline
              </h3>
              <p className="text-[15px] text-[var(--ink-soft)] m-0">
                Standout findings require agreement across independent records — peer comparison,
                prior election cycles, USPS delivery or natural churn baselines, state rules, and
                EAVS reporting completeness.
              </p>
            </div>
            <div className="dd-card p-5">
              <h3 className="font-serif text-[20px] font-semibold m-0 mb-2">
                4. Plain language first, exact numbers one click away
              </h3>
              <p className="text-[15px] text-[var(--ink-soft)] m-0">
                Every finding opens in everyday English (“About 4 in every 100 mail ballots”) while
                “Show the numbers” reveals Wilson 95% confidence intervals, z-scores, numerators,
                denominators, and downloadable CSVs.
              </p>
            </div>
          </div>
        </section>

        {/* Known errata */}
        <section id="errata" aria-labelledby="errata-heading">
          <h2 id="errata-heading" className="font-serif text-[28px] font-semibold m-0 mb-2">
            Known data issues and upstream errata ({data.errata.length})
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-5">
            When a state or county reports a known federal filing anomaly, we log it here and let
            readers exclude flagged rows in Explore the data.
          </p>
          <div className="table-scroll" tabIndex={0} role="region" aria-label="Known upstream errata table">
            <table className="dd-table">
              <thead>
                <tr>
                  <th scope="col">Year</th>
                  <th scope="col">State</th>
                  <th scope="col">Item</th>
                  <th scope="col">Severity</th>
                  <th scope="col">Issue summary</th>
                </tr>
              </thead>
              <tbody>
                {data.errata.map((row, idx) => (
                  <tr key={idx}>
                    <td className="font-mono-data whitespace-nowrap">{row.years || '—'}</td>
                    <td className="font-mono-data font-semibold">{row.state_abbr || 'ALL'}</td>
                    <td className="font-mono-data text-[12px]">{row.affected_columns || row.erratum_id || '—'}</td>
                    <td className="font-mono-data text-[12px] uppercase">{row.severity || 'note'}</td>
                    <td className="text-[14px] text-[var(--ink-soft)]">
                      {row.evidence_summary || row.pipeline_handling || '—'}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        {/* Live DDK Catalog table */}
        <section aria-labelledby="catalog-heading">
          <div className="flex flex-wrap items-end justify-between gap-4 mb-4">
            <div>
              <h2 id="catalog-heading" className="font-serif text-[28px] font-semibold m-0">
                Live data catalog ({data.datasetCount} tables)
              </h2>
              <p className="font-mono-data text-[12px] text-[var(--ink-muted)] mt-1 mb-0 break-all">
                Active release: {data.activeReleaseId}
              </p>
            </div>
            <div className="flex flex-wrap gap-2">
              <label htmlFor="ds-search" className="sr-only">
                Search catalog datasets
              </label>
              <input
                id="ds-search"
                type="search"
                value={dsSearch}
                onChange={(e) => setDsSearch(e.target.value)}
                placeholder={`Search ${data.datasetCount} datasets...`}
                className="dd-input w-56"
              />
              <select
                aria-label="Filter datasets by layer"
                value={layerFilter}
                onChange={(e) => setLayerFilter(e.target.value)}
                className="dd-select"
              >
                <option value="">All layers</option>
                {data.layerCounts.map((l) => (
                  <option key={l.layer} value={l.layer}>
                    {l.layer} ({l.count})
                  </option>
                ))}
              </select>
            </div>
          </div>

          <div className="table-scroll" tabIndex={0} role="region" aria-label="Live DDK catalog tables">
            <table className="dd-table">
              <thead>
                <tr>
                  <th scope="col">Dataset alias</th>
                  <th scope="col">Layer</th>
                  <th scope="col">Rows</th>
                  <th scope="col">Columns</th>
                  <th scope="col">Size</th>
                </tr>
              </thead>
              <tbody>
                {(showAllDatasets ? visibleDatasets : visibleDatasets.slice(0, 40)).map((ds) => (
                  <tr key={ds.alias}>
                    <td className="font-mono-data text-[13px] font-medium text-[var(--ink)]">
                      {ds.alias}
                    </td>
                    <td className="font-mono-data text-[12px] text-[var(--ink-muted)]">{ds.layer}</td>
                    <td className="font-mono-data">{ds.rows.toLocaleString('en-US')}</td>
                    <td className="font-mono-data">{ds.columnCount}</td>
                    <td className="font-mono-data text-[var(--ink-muted)]">{ds.sizeKb.toLocaleString('en-US')} KB</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {visibleDatasets.length > 40 && (
            <div className="mt-3 flex flex-wrap items-center justify-between gap-3">
              <p className="font-mono-data text-[12px] text-[var(--ink-muted)] m-0">
                Showing {showAllDatasets ? visibleDatasets.length : 40} of {visibleDatasets.length} matching datasets.
              </p>
              <button
                type="button"
                onClick={() => setShowAllDatasets((v) => !v)}
                aria-expanded={showAllDatasets}
                className="dd-btn dd-btn-secondary !py-1.5 text-[13px]"
              >
                {showAllDatasets ? 'Show first 40' : `Show all ${visibleDatasets.length} datasets`}
              </button>
            </div>
          )}
        </section>
      </div>
    </div>
  );
}
