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
  /** What the page found, set as its largest words. The page's name then becomes a small line above it. */
  claim?: React.ReactNode;
  /** Tabs and other controls, on their own line under the words. */
  children?: React.ReactNode;
}

export function PageHeader({ title, description, claim, related = [], children }: PageHeaderProps) {
  const isLong = typeof description === 'string' && description.length > 160;
  return (
    <header className="space-y-4 pb-6">
      <div className="min-w-0 space-y-4">
          <h1 className={claim ? 'text-lg font-semibold text-ink-dim' : 'title-1 !text-[clamp(38px,5.4vw,76px)] text-ink'}>{title}</h1>
          {claim}
          {isLong ? (
            <details className="group max-w-[40em]">
              <summary className="flex cursor-pointer list-none items-baseline gap-1.5 text-lg leading-snug text-ink-dim hover:text-ink" title="Show or hide the full description">
                <span className="line-clamp-1 group-open:line-clamp-none">{description}</span>
                <span aria-hidden className="shrink-0 text-micro text-ink-mute transition-transform group-open:rotate-180">
                  ▾
                </span>
              </summary>
            </details>
          ) : (
            <p className="max-w-[40em] text-lg leading-snug text-ink-dim">{description}</p>
          )}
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
      {children && <div className="border-b border-line">{children}</div>}
    </header>
  );
}

export default PageHeader;
