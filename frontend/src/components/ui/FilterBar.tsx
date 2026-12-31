'use client';

/**
 * Shared FilterBar chip group with optional counts and URL query-param sync.
 */

import React from 'react';
import { usePathname, useRouter } from 'next/navigation';

export interface FilterOption {
  value: string;
  label: string;
  count?: number;
}

export interface FilterBarProps {
  label: string;
  options: FilterOption[];
  value: string;
  onChange: (value: string) => void;
  /** Optional query param name to keep the active filter shareable in the URL. */
  paramName?: string;
  className?: string;
}

export function FilterBar({
  label,
  options,
  value,
  onChange,
  paramName,
  className,
}: FilterBarProps) {
  const router = useRouter();
  const pathname = usePathname();

  const select = React.useCallback(
    (next: string) => {
      onChange(next);
      if (!paramName) return;
      const currentSearch = typeof window !== 'undefined' ? window.location.search : '';
      const params = new URLSearchParams(currentSearch);
      if (!next || next === 'all') params.delete(paramName);
      else params.set(paramName, next);
      const qs = params.toString();
      router.replace(qs ? `${pathname}?${qs}` : pathname, { scroll: false });
    },
    [onChange, paramName, pathname, router],
  );

  return (
    <div
      role="group"
      aria-label={label}
      className={`flex flex-wrap items-center gap-1.5 ${className ?? ''}`}
    >
      {options.map((opt) => {
        const pressed = opt.value === value;
        return (
          <button
            key={opt.value}
            type="button"
            aria-pressed={pressed}
            onClick={() => select(opt.value)}
            className="inline-flex min-h-6 cursor-pointer items-center gap-1.5 border border-line-strong px-2.5 py-0.5 text-micro font-medium text-ink transition-colors hover:border-ink"
          >
            <span>{opt.label}</span>
            {opt.count !== undefined && (
              <span className="font-mono text-micro opacity-75">{opt.count}</span>
            )}
          </button>
        );
      })}
    </div>
  );
}

export default FilterBar;
