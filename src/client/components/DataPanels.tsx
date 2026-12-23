import React from 'react';
import { Link } from 'react-router-dom';
import { PlaceText } from './PlaceText';
import { SortableTable } from './SortableTable';
import type { SortValue } from '../sort';
import type { DataPanel, TableSummary } from '../../server/types';

function PanelBars({ bars }: { bars: NonNullable<DataPanel['bars']> }) {
  const longest = Math.max(...bars.map((b) => b.value), 0);
  return (
    <ul className="list-none m-0 p-0 space-y-3">
      {bars.map((b) => (
        <li key={b.label}>
          <div className="flex justify-between items-baseline gap-3 text-[15px] mb-1">
            {b.to ? (
              <Link to={b.to} className="font-medium text-[var(--blue)] hover:underline">
                {b.label}
              </Link>
            ) : (
              <span className="font-medium text-[var(--ink)]">{b.label}</span>
            )}
            <span className="font-mono-data text-[14px] text-[var(--ink-soft)] shrink-0">{b.formatted}</span>
          </div>
          <div className="h-2.5 rounded bg-[var(--paper-sunk)] overflow-hidden" aria-hidden="true">
            <div
              className="h-full rounded bg-[var(--ink)]"
              style={{ width: `${longest > 0 ? Math.max(1, (b.value / longest) * 100) : 0}%` }}
            />
          </div>
        </li>
      ))}
    </ul>
  );
}

type PanelRow = NonNullable<DataPanel['table']>['rows'][number];

function cellValue(cell: PanelRow[number]): SortValue {
  if (cell.missing) return null;
  return cell.sort === undefined ? cell.text : cell.sort;
}

function PanelTable({ table, label }: { table: NonNullable<DataPanel['table']>; label: string }) {
  return (
    <div className="table-scroll" tabIndex={0} role="region" aria-label={label}>
      <SortableTable
        columns={table.columns.map((label, j) => ({
          label,
          value: (row: PanelRow) => cellValue(row[j]!),
        }))}
        rows={table.rows}
      >
        {(row, i) => (
          <tr key={i}>
            {row.map((cell, j) => (
              <td key={j} className={/^\d{4}-\d{2}-\d{2}$/.test(cell.text) ? 'whitespace-nowrap' : undefined}>
                {cell.to ? (
                  <Link to={cell.to} className="font-medium text-[var(--blue)] hover:underline">
                    {cell.text}
                  </Link>
                ) : (
                  cell.text
                )}
              </td>
            ))}
          </tr>
        )}
      </SortableTable>
    </div>
  );
}

/** A topic's extra looks at the data. Bars sit two to a row, and tables take the full width. */
export function DataPanels({ panels }: { panels: DataPanel[] }) {
  const pairs = panels.filter((p) => !p.table);
  const inOrder = [...pairs, ...panels.filter((p) => p.table)];
  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 items-start">
      {inOrder.map((p) => {
        // A lone bar panel would leave a hole beside it.
        const alone = !p.table && pairs.length % 2 === 1 && pairs[pairs.length - 1] === p;
        return (
          <section
            key={p.id}
            aria-labelledby={`panel-${p.id}-heading`}
            className={`dd-card p-5 sm:p-6 min-w-0 ${p.table || alone ? 'lg:col-span-2' : ''}`}
          >
            <p className="eyebrow m-0 mb-1">{p.eyebrow}</p>
            <h2 id={`panel-${p.id}-heading`} className="font-serif text-[22px] font-semibold m-0 mb-1.5">
              {p.heading}
            </h2>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mb-4 max-w-[70ch]">
              <PlaceText text={p.text} />
            </p>
            {p.bars && <PanelBars bars={p.bars} />}
            {p.table && <PanelTable table={p.table} label={p.heading} />}
            {p.note && <p className="text-[14px] text-[var(--ink-soft)] mt-4 mb-0 max-w-[75ch]"><PlaceText text={p.note} /></p>}
            {p.link && (
              <Link
                to={p.link.to}
                className="inline-flex items-center min-h-[44px] mt-1 text-[15px] font-semibold text-[var(--blue)] underline"
              >
                {p.link.label}
              </Link>
            )}
          </section>
        );
      })}
    </div>
  );
}

/** Catalog tables, each linking to its own page. */
export function TableCards({ tables, showTopics = false }: { tables: TableSummary[]; showTopics?: boolean }) {
  return (
    <ul className="dd-card list-none m-0 p-0 divide-y divide-[var(--line)]">
      {tables.map((t) => (
        <li key={t.alias} className="p-4 sm:p-5 flex flex-col md:flex-row md:items-start justify-between gap-x-6 gap-y-2">
          <div className="min-w-0">
            <Link
              to={`/data/${t.alias}`}
              className="font-mono-data text-[14px] font-semibold text-[var(--blue)] hover:underline break-words"
            >
              {t.alias}
            </Link>
            <p className="text-[15px] text-[var(--ink-soft)] m-0 mt-1 max-w-[75ch] line-clamp-3 break-words">{t.description}</p>
            {showTopics && (
              <p className="text-[13px] text-[var(--ink-muted)] m-0 mt-1.5">
                {t.topics.map((x, i) => (
                  <React.Fragment key={x.slug}>
                    {i > 0 && ' · '}
                    <Link to={x.slug === 'places' ? '/places' : `/topics/${x.slug}`} className="text-[var(--blue)] hover:underline">
                      {x.name}
                    </Link>
                  </React.Fragment>
                ))}
              </p>
            )}
          </div>
          <div className="font-mono-data text-[13px] text-[var(--ink-muted)] shrink-0 md:text-right">
            <div className="text-[var(--ink-soft)]">{t.layerName}</div>
            <div>{t.rows.toLocaleString('en-US')} rows</div>
          </div>
        </li>
      ))}
    </ul>
  );
}
