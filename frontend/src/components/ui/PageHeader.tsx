/**
 * One header for every page that is not a full chart: a plain title, one
 * sentence, and the pages a reader usually goes to next.
 */

import React from 'react';
import Link from 'next/link';

export interface RelatedLink {
  href: string;
  label: string;
}

interface PageHeaderProps {
  title: string;
  description: React.ReactNode;
  related?: RelatedLink[];
  /** Controls on the right (tabs, a live badge). */
  children?: React.ReactNode;
}

export function PageHeader({ title, description, related = [], children }: PageHeaderProps) {
  const isLong = typeof description === 'string' && description.length > 160;
  return (
    <header className="space-y-3 pb-6">
      <div className="flex flex-col gap-4 lg:flex-row lg:items-end lg:justify-between">
        <div className="min-w-0 space-y-3">
          <h1 className="title-2 text-ink">{title}</h1>
          {isLong ? (
            <details className="group max-w-[44em]">
              <summary className="flex cursor-pointer list-none items-baseline gap-1.5 text-base text-ink-dim hover:text-ink" title="Show or hide the full description">
                <span className="line-clamp-1 group-open:line-clamp-none">{description}</span>
                <span aria-hidden className="shrink-0 text-micro text-ink-mute transition-transform group-open:rotate-180">
                  ▾
                </span>
              </summary>
            </details>
          ) : (
            <p className="max-w-[44em] text-base text-ink-dim">{description}</p>
          )}
        </div>
        {children && <div className="shrink-0">{children}</div>}
      </div>
      {related.length > 0 && (
        <nav aria-label="Related pages" className="flex flex-wrap gap-x-5 gap-y-1 text-sm">
          {related.map((r) => (
            <Link key={`${r.href}|${r.label}`} href={r.href} className="prose-link">
              {r.label}
            </Link>
          ))}
        </nav>
      )}
    </header>
  );
}

export default PageHeader;
