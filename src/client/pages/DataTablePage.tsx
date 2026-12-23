import React, { useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api } from '../api';
import type { TableDetailResponse } from '../../server/types';
import { ErrorState, LoadingState } from '../components/UiPrimitives';
import { SortableTable } from '../components/SortableTable';
import { usePageTitle } from '../site';
import { useLatest } from '../use-latest';

const FIRST_FILES = 6;

function fileSize(bytes: number): string {
  return bytes >= 1_000_000 ? `${(bytes / 1_000_000).toFixed(1)} MB` : `${Math.max(1, Math.round(bytes / 1000))} KB`;
}

export function DataTablePage() {
  const { alias = '' } = useParams();
  const [data, setData] = useState<TableDetailResponse | null>(null);
  const [error, setError] = useState<string | null>(null);
  const latest = useLatest();
  const [allFiles, setAllFiles] = useState(false);
  usePageTitle(data ? data.alias : null);

  const load = () => {
    setError(null);
    setData(null);
    latest(api.getDataTable(alias), setData, setError);
  };

  useEffect(() => {
    load();
  }, [alias]);

  if (error) return <ErrorState message={error} onRetry={load} />;
  if (!data) return <LoadingState message="Loading this table..." />;

  const files = allFiles ? data.files : data.files.slice(0, FIRST_FILES);
  const described = data.columns.some((c) => c.description);

  return (
    <div className="py-10 sm:py-12">
      <div className="dd-container space-y-10">
        <header>
          <nav aria-label="Breadcrumb" className="text-[13px] font-mono-data text-[var(--ink-muted)] mb-4 flex flex-wrap gap-2">
            <Link to="/data" className="text-[var(--blue)] hover:underline">
              Data library
            </Link>
            <span aria-hidden="true">/</span>
            <span className="break-all">{data.alias}</span>
          </nav>
          <p className="eyebrow m-0 mb-2">
            <Link to={`/data?layer=${data.layer}`} className="text-inherit hover:underline">
              {data.layerName}
            </Link>
          </p>
          <h1 className="font-mono-data text-[clamp(22px,3.4vw,32px)] font-semibold m-0 mb-3 break-words">{data.alias}</h1>
          <p className="text-[17px] text-[var(--ink-soft)] m-0 max-w-[72ch] break-words">{data.description}</p>
          <dl className="flex flex-wrap gap-x-8 gap-y-3 mt-6 mb-0">
            {[
              ['Rows', data.rows.toLocaleString('en-US')],
              ['Columns', String(data.columnCount)],
              ['Size', fileSize(data.sizeBytes)],
              ['How it was made', data.origin || 'Not recorded'],
            ].map(([k, v]) => (
              <div key={k}>
                <dt className="eyebrow">{k}</dt>
                <dd className="m-0 mt-0.5 text-[16px] font-semibold">{v}</dd>
              </div>
            ))}
          </dl>
          <p className="text-[15px] mt-5 mb-0">
            Used for:{' '}
            {data.topics.map((t, i) => (
              <React.Fragment key={t.slug}>
                {i > 0 && ', '}
                <Link
                  to={t.slug === 'places' ? '/data?topic=places' : `/topics/${t.slug}`}
                  className="text-[var(--blue)] underline"
                >
                  {t.name}
                </Link>
              </React.Fragment>
            ))}
          </p>
        </header>

        <section aria-labelledby="download-heading" className="dd-card p-5 sm:p-6">
          <h2 id="download-heading" className="font-serif text-[24px] font-semibold m-0 mb-2">
            How do I get it?
          </h2>
          <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 max-w-[72ch]">
            {data.files.length > 1 ? `This table comes in ${data.files.length} files. ` : ''}
            Files are in Parquet format, which R, Python, DuckDB and many data tools can open. Excel can't
            open it without an add-on.
          </p>
          <ul className="list-none m-0 p-0 space-y-2">
            {files.map((f) => (
              <li key={f.url} className="flex flex-wrap items-center gap-x-4 gap-y-1">
                <a href={f.url} download className="dd-btn dd-btn-secondary max-w-full">
                  <span className="break-all text-left">Download {f.name}</span>
                </a>
                <span className="font-mono-data text-[13px] text-[var(--ink-muted)]">{fileSize(f.sizeBytes)}</span>
              </li>
            ))}
          </ul>
          {data.files.length > FIRST_FILES && (
            <button
              type="button"
              onClick={() => setAllFiles((v) => !v)}
              aria-expanded={allFiles}
              className="dd-btn dd-btn-secondary mt-3"
            >
              {allFiles ? 'Show fewer files' : `Show all ${data.files.length} files`}
            </button>
          )}
          <p className="text-[14px] text-[var(--ink-soft)] mt-4 mb-0 max-w-[72ch]">
            {data.hasLicenseColumn
              ? 'A column in this table gives the license for each row. Check it before you republish.'
              : 'The catalog does not record a license for this table. Check with the publisher before you republish it.'}
          </p>
        </section>

        {data.limitations && (
          <section
            aria-labelledby="limits-heading"
            className="bg-[var(--paper-sunk)] border-l-4 border-[var(--ink)] rounded-r-[6px] p-5 sm:p-6"
          >
            <h2 id="limits-heading" className="font-serif text-[22px] font-semibold m-0 mb-2">
              What should I watch for?
            </h2>
            <p className="text-[13px] text-[var(--ink-muted)] m-0 mb-2">In the words of the data catalog, written for analysts.</p>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 max-w-[75ch] break-words">{data.limitations}</p>
          </section>
        )}

        <section aria-labelledby="columns-heading">
          <h2 id="columns-heading" className="font-serif text-[24px] font-semibold m-0 mb-4">
            What are the columns?
          </h2>
          <div
            className="table-scroll max-h-[640px] overflow-y-auto"
            tabIndex={0}
            role="region"
            aria-label={`Columns of ${data.alias}`}
          >
            <SortableTable
              columns={[
                { label: 'Column', value: (col) => col.name },
                { label: 'Kind', value: (col) => col.type },
                ...(described ? [{ label: 'What it holds', value: (col: TableDetailResponse['columns'][number]) => col.description || null }] : []),
              ]}
              rows={data.columns}
            >
              {(c) => (
                <tr key={c.name}>
                  <td className="font-mono-data text-[13px]">{c.name}</td>
                  <td className="text-[14px] text-[var(--ink-soft)]">{c.type}</td>
                  {described && <td className="text-[14px] text-[var(--ink-soft)]">{c.description || 'No description yet'}</td>}
                </tr>
              )}
            </SortableTable>
          </div>
        </section>
      </div>
    </div>
  );
}
