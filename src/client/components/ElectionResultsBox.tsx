import React, { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api } from '../api';
import { SortableTable } from './SortableTable';
import type { ElectionResultsResponse } from '../../server/types';

const share = (votes: number, total: number) => (total > 0 ? `${((votes / total) * 100).toFixed(1)}%` : 'Not reported');

/** Presidential results as background. Closed until the reader opens it, and in alphabetical order until the reader sorts it. */
export function ElectionResultsBox() {
  const [open, setOpen] = useState(false);
  const [year, setYear] = useState<number | undefined>();
  const [state, setState] = useState('');
  const [data, setData] = useState<ElectionResultsResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    let current = true;
    setError(null);
    api
      .getElectionResults(year, state || undefined)
      .then((d) => current && setData(d))
      .catch((e) => current && setError(e instanceof Error ? e.message : String(e)));
    return () => {
      current = false;
    };
  }, [open, year, state]);

  return (
    <section aria-labelledby="results-heading" className="bg-[var(--paper-sunk)] rounded-[6px] p-5 sm:p-6">
      <p className="eyebrow m-0 mb-1">Background</p>
      <h2 id="results-heading" className="font-serif text-[22px] font-semibold m-0 mb-1.5">
        How did people vote for president?
      </h2>
      <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 max-w-[70ch]">
        This site is about how elections are run, not who won. Results are here to help you read the
        other numbers. We never use them to pick or rank a finding.
      </p>
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        aria-expanded={open}
        aria-controls="results-body"
        className="dd-btn dd-btn-secondary"
      >
        {open ? 'Hide the results' : 'Show the results'}
      </button>

      <div id="results-body" hidden={!open} className="mt-5">
        {error && <p role="alert" className="text-[15px] m-0">We couldn't load the results. {error}</p>}
        {!error && !data && <p role="status" className="text-[15px] m-0">Loading the results...</p>}
        {data && (
          <>
            <div className="flex flex-wrap items-center gap-3 mb-4">
              <label htmlFor="results-year" className="sr-only">
                Election year
              </label>
              <select
                id="results-year"
                value={data.year}
                onChange={(e) => setYear(Number(e.target.value))}
                className="dd-select font-mono-data"
              >
                {data.years.map((y) => (
                  <option key={y} value={y}>
                    {y}
                  </option>
                ))}
              </select>
              <label htmlFor="results-state" className="sr-only">
                Show states or one state's counties
              </label>
              <select id="results-state" value={state} onChange={(e) => setState(e.target.value)} className="dd-select">
                <option value="">Every state</option>
                {data.states.map((s) => (
                  <option key={s.abbr} value={s.abbr}>
                    Counties in {s.name}
                  </option>
                ))}
              </select>
            </div>
            <div
              className="table-scroll max-h-[480px] overflow-y-auto"
              tabIndex={0}
              role="region"
              aria-label="Presidential results"
            >
              <SortableTable
                columns={[
                  { key: 'name', label: data.state ? 'County' : 'State', value: (r) => r.name },
                  { label: 'Democrat', value: (r) => (r.total > 0 ? r.democrat / r.total : null) },
                  { label: 'Republican', value: (r) => (r.total > 0 ? r.republican / r.total : null) },
                  { label: 'Others', value: (r) => (r.total > 0 ? r.other / r.total : null) },
                  { label: 'Votes for president', value: (r) => r.total },
                ]}
                rows={data.rows}
                initialSort={{ key: 'name', dir: 'asc' }}
              >
                {(r) => (
                  <tr key={r.to ?? r.name}>
                    <td>
                      {r.to ? (
                        <Link to={r.to} className="font-medium text-[var(--blue)] hover:underline">
                          {r.name}
                        </Link>
                      ) : (
                        r.name
                      )}
                    </td>
                    <td className="font-mono-data">{share(r.democrat, r.total)}</td>
                    <td className="font-mono-data">{share(r.republican, r.total)}</td>
                    <td className="font-mono-data">{share(r.other, r.total)}</td>
                    <td className="font-mono-data">{r.total.toLocaleString('en-US')}</td>
                  </tr>
                )}
              </SortableTable>
            </div>
            <p className="text-[13px] text-[var(--ink-muted)] mt-3 mb-0">
              Certified results, from MIT Election Lab. Alaska reports results for
              the whole state only.
            </p>
          </>
        )}
      </div>
    </section>
  );
}
