'use client';

/** Every page and every view inside one, in a single list: the tools behind the six links, and the system's own state. */

import React from 'react';
import Link from 'next/link';
import { NAV, pagesFor } from '../lib/nav';
import { OperatorConsole } from './OperatorConsole';
import SystemHealthHUD from './SystemHealthHUD';
import { PAGES } from './ui/CommandPalette';
import { useSession } from './ui/SessionContext';

const LISTED = new Set(NAV.flatMap((s) => s.pages.map((p) => p.href)));

/** The views inside a page that have an address of their own and no place in the menu. */
export function viewsOf(href: string): { href: string; label: string }[] {
  return PAGES.filter((p) => p.href !== href && !LISTED.has(p.href) && p.href.split(/[?#]/)[0] === href).map((p) => ({
    href: p.href,
    label: p.label.replace(/^[^:]+: /, ''),
  }));
}

export function Workbench() {
  const { role } = useSession();
  const operator = (role || '').toUpperCase() === 'ADMIN';
  return (
    <div className="gutter pb-14 pt-10">
      <h1 className="title-1 text-ink">Workbench</h1>
      <p className="mt-4 max-w-[36em] text-[20px] leading-[1.45] text-ink-dim">Every page and tool, in one list. Press Ctrl K anywhere to jump to one by name.</p>
      <div className="mt-10">
        {NAV.map((section) => (
          <section key={section.key} aria-label={section.label} className="grid gap-x-12 gap-y-4 border-t border-line-strong py-8 md:grid-cols-[minmax(0,1fr)_minmax(0,3fr)]">
            <h2 className="title-3 text-ink">{section.label}</h2>
            <ul className="grid gap-x-12 gap-y-6 lg:grid-cols-2">
              {pagesFor(section, operator)
                .filter((p) => p.href !== '/workbench')
                .map((p) => {
                  const views = viewsOf(p.href);
                  return (
                    <li key={p.href} className="space-y-1">
                      <Link href={p.href} className="text-head font-bold text-ink hover:underline">
                        {p.label}
                      </Link>
                      <p className="text-ink-dim">{p.hint}</p>
                      {views.length > 0 && (
                        <p className="flex flex-wrap gap-x-4 gap-y-1 text-sm">
                          {views.map((v) => (
                            <Link key={v.href} href={v.href} className="prose-link">
                              {v.label}
                            </Link>
                          ))}
                        </p>
                      )}
                    </li>
                  );
                })}
            </ul>
          </section>
        ))}
        <section aria-label="The system itself" className="space-y-5 border-t border-line-strong py-8">
          <div className="flex flex-wrap items-center gap-4">
            <h2 className="title-3 text-ink">The system itself</h2>
            <SystemHealthHUD />
          </div>
          <OperatorConsole />
        </section>
      </div>
    </div>
  );
}

export default Workbench;
