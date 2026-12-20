/**
 * One header for every page: a broadsheet masthead rule, a plain-English
 * serif title, a crisp description, and the pages a reader usually goes to next.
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
    <header className="editorial-rule space-y-3 pb-5">
      <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
        <span className="font-mono text-micro font-semibold uppercase tracking-[0.16em] text-ink-mute">
          Sentinel Desk
        </span>
        {related.length > 0 && (
          <nav aria-label="Related pages" className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs">
            {related.map((r) => (
              <Link
                key={`${r.href}|${r.label}`}
                href={r.href}
                className="font-medium text-ink-dim transition-colors hover:text-accent hover:underline"
              >
                {r.label} →
              </Link>
            ))}
          </nav>
        )}
      </div>

      <div className="flex flex-col gap-3 lg:flex-row lg:items-end lg:justify-between">
        <div className="min-w-0 space-y-1.5">
          <h1 className="font-serif text-3xl sm:text-4xl font-normal tracking-tight text-ink leading-[1.08]">
            {title}
          </h1>
          {isLong ? (
            <details className="group max-w-2xl">
              <summary
                className="flex cursor-pointer list-none items-baseline gap-1.5 text-sm leading-relaxed text-ink-dim hover:text-ink"
                title="Show or hide the full description"
              >
                <span className="line-clamp-1 group-open:line-clamp-none">{description}</span>
                <span aria-hidden className="shrink-0 text-micro text-ink-mute transition-transform group-open:rotate-180">
                  ▾
                </span>
              </summary>
            </details>
          ) : (
            <p className="max-w-2xl text-sm leading-relaxed text-ink-dim">{description}</p>
          )}
        </div>
        {children && <div className="shrink-0">{children}</div>}
      </div>
    </header>
  );
}

export default PageHeader;
