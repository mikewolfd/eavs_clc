import React, { useState } from 'react';
import { compareSortValues, nextSort, type SortDir, type SortState, type SortValue } from '../sort';

function SortIcon({ dir }: { dir: SortDir | null }) {
  return (
    <svg className="sort-icon" viewBox="0 0 10 14" width="10" height="14" aria-hidden="true">
      <path d="M5 1 9 6H1z" className={dir === 'asc' ? 'on' : undefined} />
      <path d="M5 13 1 8h8z" className={dir === 'desc' ? 'on' : undefined} />
    </svg>
  );
}

/**
 * A column heading that sorts its table. When the heading is also a link (`children`), the link keeps its
 * place and the arrows beside it sort.
 */
export function SortHeader({
  label,
  dir,
  onSort,
  className,
  sortName,
  children,
  below,
}: {
  label: string;
  /** How the table is sorted by this column now, or null when it is not. */
  dir: SortDir | null;
  onSort: () => void;
  className?: string;
  /** What the arrows sort by, when that is not simply the label. */
  sortName?: string;
  children?: React.ReactNode;
  /** Anything more to show under the heading. */
  below?: React.ReactNode;
}) {
  return (
    <th scope="col" className={className} aria-sort={dir ? (dir === 'asc' ? 'ascending' : 'descending') : undefined}>
      {children ? (
        <>
          {children}
          <button type="button" onClick={onSort} className="sort-btn sort-btn-icon" aria-label={`Sort by ${sortName ?? label}`}>
            <SortIcon dir={dir} />
          </button>
        </>
      ) : (
        <button type="button" onClick={onSort} className="sort-btn" title={`Sort by ${sortName ?? label}`}>
          {label}
          <SortIcon dir={dir} />
        </button>
      )}
      {below}
    </th>
  );
}

export interface SortColumn<T> {
  label: string;
  /** Tells columns apart when the label changes with the data. The label itself when left out. */
  key?: string;
  /** What to sort by. Use the number itself, not its text, and null when there is none. */
  value: (row: T) => SortValue;
  /** The heading as a link, when the measure has a page. */
  link?: React.ReactNode;
}

/** A table that sorts by any column. `children` draws one row. */
export function SortableTable<T>({
  columns,
  rows,
  initialSort = null,
  caption,
  empty,
  children,
}: {
  columns: Array<SortColumn<T>>;
  rows: T[];
  /** The column that the rows are in order of when the page opens. */
  initialSort?: SortState | null;
  caption?: React.ReactNode;
  /** Shown in place of rows when there are none. */
  empty?: React.ReactNode;
  children: (row: T, index: number) => React.ReactNode;
}) {
  const [sort, setSort] = useState<SortState | null>(initialSort);
  const keyOf = (c: SortColumn<T>) => c.key ?? c.label;
  const by = columns.find((c) => keyOf(c) === sort?.key);
  const sorted = by && sort ? [...rows].sort((a, b) => compareSortValues(by.value(a), by.value(b), sort.dir)) : rows;

  return (
    <table className="dd-table">
      {caption && <caption className="sr-only">{caption}</caption>}
      <thead>
        <tr>
          {columns.map((c) =>
            rows.length > 1 ? (
              <SortHeader
                key={keyOf(c)}
                label={c.label}
                dir={sort?.key === keyOf(c) ? sort.dir : null}
                onSort={() => setSort(nextSort(sort, keyOf(c), rows.some((r) => typeof c.value(r) === 'number')))}
              >
                {c.link}
              </SortHeader>
            ) : (
              <th key={keyOf(c)} scope="col">
                {c.link ?? c.label}
              </th>
            ),
          )}
        </tr>
      </thead>
      <tbody>
        {sorted.map(children)}
        {rows.length === 0 && empty && (
          <tr>
            <td colSpan={columns.length}>{empty}</td>
          </tr>
        )}
      </tbody>
    </table>
  );
}
