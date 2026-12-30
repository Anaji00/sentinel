'use client';

/**
 * Progressive-disclosure list that shows an initial slice and offers a clean
 * "Show all N" / "Show fewer" toggle instead of silently truncating rows.
 */

import React from 'react';

export interface ExpandableListProps<T> {
  items: T[];
  initialCount?: number;
  renderItem: (item: T, index: number) => React.ReactNode;
  itemKey: (item: T, index: number) => string;
  itemLabel?: string;
  listClassName?: string;
  className?: string;
}

export function ExpandableList<T>({
  items,
  initialCount = 5,
  renderItem,
  itemKey,
  itemLabel = 'items',
  listClassName = 'ruled',
  className,
}: ExpandableListProps<T>) {
  const [expanded, setExpanded] = React.useState(false);
  const canExpand = items.length > initialCount;
  const visible = expanded || !canExpand ? items : items.slice(0, initialCount);

  return (
    <div className={className}>
      <div className={listClassName}>
        {visible.map((item, idx) => (
          <React.Fragment key={itemKey(item, idx)}>{renderItem(item, idx)}</React.Fragment>
        ))}
      </div>
      {canExpand && (
        <div className="mt-2">
          <button
            type="button"
            aria-expanded={expanded}
            onClick={() => setExpanded((v) => !v)}
            className="inline-flex min-h-6 cursor-pointer items-center border border-line-strong px-2.5 py-0.5 text-micro font-medium text-ink transition-colors hover:border-ink"
          >
            {expanded ? `Show fewer ${itemLabel}` : `Show all ${items.length} ${itemLabel}`}
          </button>
        </div>
      )}
    </div>
  );
}

export default ExpandableList;
