'use client';

/**
 * Zero-dep sortable editorial DataTable (distinct from ui/DataGrid, which is a
 * raw key/value `<dl>` flattener). Features aria-sort, sticky header, tabular
 * numerals, and keyboard-accessible column sorting.
 */

import React from 'react';
import { ArrowDown, ArrowUp, ArrowUpDown } from 'lucide-react';

export type SortDirection = 'asc' | 'desc';

export interface DataTableColumn<T> {
  key: string;
  header: React.ReactNode;
  align?: 'left' | 'right';
  /** Return a comparable primitive to make this column sortable. */
  sortValue?: (row: T) => string | number | null | undefined;
  render: (row: T, index: number) => React.ReactNode;
  headerClassName?: string;
  cellClassName?: string;
}

export interface DataTableProps<T> {
  columns: DataTableColumn<T>[];
  rows: T[];
  rowKey: (row: T, index: number) => string;
  caption?: string;
  defaultSortKey?: string;
  defaultSortDir?: SortDirection;
  onRowClick?: (row: T) => void;
  empty?: React.ReactNode;
  stickyHeader?: boolean;
  className?: string;
}

function compareValues(a: string | number | null | undefined, b: string | number | null | undefined): number {
  const aMissing = a === null || a === undefined || (typeof a === 'number' && Number.isNaN(a));
  const bMissing = b === null || b === undefined || (typeof b === 'number' && Number.isNaN(b));
  if (aMissing && bMissing) return 0;
  if (aMissing) return 1;
  if (bMissing) return -1;
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  return String(a).localeCompare(String(b), undefined, { numeric: true, sensitivity: 'base' });
}

export function DataTable<T>({
  columns,
  rows,
  rowKey,
  caption,
  defaultSortKey,
  defaultSortDir = 'desc',
  onRowClick,
  empty = 'No rows to show.',
  stickyHeader = true,
  className,
}: DataTableProps<T>) {
  const [sortKey, setSortKey] = React.useState<string | null>(defaultSortKey ?? null);
  const [sortDir, setSortDir] = React.useState<SortDirection>(defaultSortDir);

  const toggleSort = (key: string) => {
    if (sortKey === key) {
      setSortDir((d) => (d === 'desc' ? 'asc' : 'desc'));
    } else {
      setSortKey(key);
      setSortDir('desc');
    }
  };

  const sortedRows = React.useMemo(() => {
    if (!sortKey) return rows;
    const col = columns.find((c) => c.key === sortKey);
    if (!col?.sortValue) return rows;
    const getter = col.sortValue;
    const mult = sortDir === 'asc' ? 1 : -1;
    return [...rows].sort((a, b) => {
      const av = getter(a);
      const bv = getter(b);
      const aMissing = av === null || av === undefined || (typeof av === 'number' && Number.isNaN(av));
      const bMissing = bv === null || bv === undefined || (typeof bv === 'number' && Number.isNaN(bv));
      if (aMissing && bMissing) return 0;
      if (aMissing) return 1;
      if (bMissing) return -1;
      return compareValues(av, bv) * mult;
    });
  }, [rows, columns, sortKey, sortDir]);

  if (rows.length === 0) {
    return <p className="py-4 text-sm text-ink-mute">{empty}</p>;
  }

  return (
    <div className={`w-full overflow-x-auto ${className ?? ''}`}>
      <table className="w-full border-collapse text-left text-sm">
        {caption && <caption className="sr-only">{caption}</caption>}
        <thead className={stickyHeader ? 'sticky top-0 z-10 bg-page' : undefined}>
          <tr className="border-b-2 border-ink text-micro text-ink-dim">
            {columns.map((col) => {
              const sortable = Boolean(col.sortValue);
              const isSorted = sortKey === col.key;
              const ariaSort: 'ascending' | 'descending' | 'none' | undefined = sortable
                ? isSorted
                  ? sortDir === 'asc'
                    ? 'ascending'
                    : 'descending'
                  : 'none'
                : undefined;
              return (
                <th
                  key={col.key}
                  scope="col"
                  aria-sort={ariaSort}
                  className={`py-2 pr-3 font-semibold ${col.align === 'right' ? 'text-right' : 'text-left'} ${col.headerClassName ?? ''}`}
                >
                  {sortable ? (
                    <button
                      type="button"
                      onClick={() => toggleSort(col.key)}
                      className={`inline-flex min-h-6 cursor-pointer items-center gap-1 font-semibold text-ink-dim transition-colors hover:text-ink ${
                        col.align === 'right' ? 'flex-row-reverse' : ''
                      }`}
                    >
                      <span>{col.header}</span>
                      {isSorted ? (
                        sortDir === 'asc' ? (
                          <ArrowUp className="h-3.5 w-3.5 text-accent" aria-hidden="true" />
                        ) : (
                          <ArrowDown className="h-3.5 w-3.5 text-accent" aria-hidden="true" />
                        )
                      ) : (
                        <ArrowUpDown className="h-3.5 w-3.5 opacity-45" aria-hidden="true" />
                      )}
                    </button>
                  ) : (
                    col.header
                  )}
                </th>
              );
            })}
          </tr>
        </thead>
        <tbody className="divide-y divide-line">
          {sortedRows.map((row, idx) => (
            <tr
              key={rowKey(row, idx)}
              tabIndex={onRowClick ? 0 : undefined}
              onClick={
                onRowClick
                  ? (e) => {
                      if ((e.target as HTMLElement | null)?.closest('a,button,input,select,textarea,[role="button"]')) return;
                      onRowClick(row);
                    }
                  : undefined
              }
              onKeyDown={
                onRowClick
                  ? (e) => {
                      if (e.target !== e.currentTarget) return;
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        onRowClick(row);
                      }
                    }
                  : undefined
              }
              className={
                onRowClick
                  ? 'cursor-pointer transition-colors hover:bg-raised focus-visible:outline focus-visible:outline-accent'
                  : 'transition-colors hover:bg-raised/60'
              }
            >
              {columns.map((col) => (
                <td
                  key={col.key}
                  className={`py-2 pr-3 align-top ${col.align === 'right' ? 'text-right tabular-nums' : 'text-left'} ${col.cellClassName ?? ''}`}
                >
                  {col.render(row, idx)}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export default DataTable;
