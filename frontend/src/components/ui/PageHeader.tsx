/**
 * One header for every page: a plain-English title, a sentence on what the
 * page answers, and the pages a reader usually goes to next.
 *
 * Most pages had only an `sr-only` <h1> and let their first panel's title
 * stand in, so nothing on screen said what the page was for or where to go
 * from it. Related links make the market pages one connected place: from a
 * signal to the stock behind it, from the board to the portfolio built on it.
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
  return (
    <header className="flex flex-col gap-2 lg:flex-row lg:items-start lg:justify-between">
      <div className="min-w-0 space-y-0.5">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          <h1 className="text-lead font-semibold text-ink leading-tight">{title}</h1>
          {related.length > 0 && (
            <nav aria-label="Related pages" className="flex flex-wrap items-center gap-1.5">
              {related.map((r) => (
                <Link
                  key={`${r.href}|${r.label}`}
                  href={r.href}
                  className="rounded-full border border-line px-2.5 py-0.5 text-micro text-ink-dim hover:border-line-accent hover:text-ink"
                >
                  {r.label}
                </Link>
              ))}
            </nav>
          )}
        </div>
        {/* One line until asked for: the page's content should start near the top, and the whole text is one tap away. */}
        <details className="group max-w-3xl">
          <summary className="cursor-pointer list-none text-xs text-ink-mute hover:text-ink-dim" title="Show or hide the whole description">
            <span className="line-clamp-1 group-open:line-clamp-none">{description}</span>
          </summary>
        </details>
      </div>
      {children && <div className="shrink-0">{children}</div>}
    </header>
  );
}

export default PageHeader;
