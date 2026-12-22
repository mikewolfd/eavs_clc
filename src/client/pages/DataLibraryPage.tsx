import React, { useEffect, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { api } from '../api';
import type { DataLibraryResponse } from '../../server/types';
import { TableCards } from '../components/DataPanels';
import { ErrorState, LoadingState } from '../components/UiPrimitives';
import { usePageTitle } from '../site';

export function DataLibraryPage() {
  const [params, setParams] = useSearchParams();
  const [data, setData] = useState<DataLibraryResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  usePageTitle('Data library');

  const load = () => {
    setError(null);
    api
      .getDataLibrary()
      .then(setData)
      .catch((e) => setError(e instanceof Error ? e.message : String(e)));
  };

  useEffect(() => {
    load();
  }, []);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading the data library..." />;

  const layer = params.get('layer') ?? '';
  const topic = params.get('topic') ?? '';
  const text = params.get('q') ?? '';
  const update = (key: string, value: string) => {
    const next = new URLSearchParams(params);
    if (value) next.set(key, value);
    else next.delete(key);
    setParams(next, { replace: true });
  };

  const words = text.trim().toLowerCase().split(/\s+/).filter(Boolean);
  const visible = data.tables.filter(
    (t) =>
      (!layer || t.layer === layer) &&
      (!topic || t.topics.some((x) => x.slug === topic)) &&
      words.every((w) => `${t.alias} ${t.description}`.toLowerCase().includes(w)),
  );
  const filtered = Boolean(layer || topic || words.length);

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-8">
        <header className="flex flex-wrap items-end justify-between gap-4">
          <div>
            <p className="eyebrow m-0 mb-2">Data library</p>
            <h1 className="font-serif text-[clamp(30px,4vw,42px)] font-semibold m-0">Want the data itself?</h1>
            <p className="text-[17px] text-[var(--ink-soft)] mt-2 mb-0 max-w-[68ch]">
              All {data.tables.length} tables behind this site, free to download. The list comes
              straight from the data catalog. Table names are the ones used in code.
            </p>
          </div>
          <Link to="/explore" className="dd-btn dd-btn-secondary">
            Chart and compare
          </Link>
        </header>

        <div className="grid grid-cols-1 md:grid-cols-3 gap-4" role="group" aria-label="Filter by how ready the table is">
          {data.layers.map((l) => {
            const active = layer === l.layer;
            return (
              <button
                key={l.layer}
                type="button"
                aria-pressed={active}
                onClick={() => update('layer', active ? '' : l.layer)}
                className={`dd-card p-5 text-left cursor-pointer transition-colors ${
                  active ? '!border-[var(--ink)] outline outline-2 outline-[var(--ink)]' : 'hover:border-[var(--ink)]'
                }`}
              >
                <span className="block font-mono-data text-[13px] text-[var(--ink-muted)]">{l.count} tables</span>
                <span className="block font-serif text-[21px] font-semibold text-[var(--ink)] my-1">{l.name}</span>
                <span className="block text-[15px] text-[var(--ink-soft)]">{l.plain}</span>
              </button>
            );
          })}
        </div>

        <div className="flex flex-wrap items-end gap-4">
          <div>
            <label htmlFor="data-topic" className="block text-[14px] font-medium text-[var(--ink-soft)] mb-1">
              Topic
            </label>
            <select id="data-topic" value={topic} onChange={(e) => update('topic', e.target.value)} className="dd-select max-w-full">
              <option value="">Every topic</option>
              {data.topics.map((t) => (
                <option key={t.slug} value={t.slug}>
                  {t.name} ({t.count})
                </option>
              ))}
            </select>
          </div>
          <div className="flex-1 min-w-[220px] max-w-md">
            <label htmlFor="data-text" className="block text-[14px] font-medium text-[var(--ink-soft)] mb-1">
              Word in the name or description
            </label>
            <input
              id="data-text"
              type="search"
              value={text}
              onChange={(e) => update('q', e.target.value)}
              className="dd-input w-full"
            />
          </div>
          <p role="status" className="text-[15px] text-[var(--ink-soft)] m-0 pb-2.5">
            {visible.length} of {data.tables.length} tables
            {filtered && (
              <button
                type="button"
                onClick={() => setParams({}, { replace: true })}
                className="ml-3 bg-transparent border-0 p-0 text-[var(--blue)] underline cursor-pointer"
              >
                Show all
              </button>
            )}
          </p>
        </div>

        {visible.length > 0 ? (
          <TableCards tables={visible} showTopics />
        ) : (
          <p className="dd-card p-6 text-[15px] text-[var(--ink-soft)] m-0">No table matches. Try fewer words or another topic.</p>
        )}

        <p className="font-mono-data text-[12px] text-[var(--ink-muted)] m-0 break-all">Release {data.releaseId}</p>
      </div>
    </div>
  );
}
