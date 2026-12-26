'use client';

/**
 * The way round the site, drawn from lib/nav.ts: six links and the workbench along the top, the pages of the current
 * section under them, and on a phone five links along the bottom, where a thumb reaches.
 */

import React from 'react';
import Link from 'next/link';
import { usePathname, useSearchParams } from 'next/navigation';
import { NAV, pagesFor, placeInNav } from '../../lib/nav';
import { useSession } from './SessionContext';

function useHere() {
  const pathname = usePathname() || '/';
  const view = useSearchParams()?.get('view') ?? null;
  return placeInNav(pathname, view);
}

function useOperator(): boolean {
  const { role } = useSession();
  return (role || '').toUpperCase() === 'ADMIN';
}

const MARK = 'decoration-caution decoration-[3px] underline-offset-8';

export function TopNav() {
  const here = useHere();
  return (
    <nav aria-label="Main" className="hidden min-w-0 flex-1 items-center gap-x-5 md:flex xl:gap-x-7">
      {NAV.map((s) => {
        const on = here?.section.key === s.key;
        return (
          <Link
            key={s.key}
            href={s.pages[0].href}
            aria-current={on ? 'page' : undefined}
            className={`flex min-h-11 items-center whitespace-nowrap text-base text-ink hover:underline ${MARK} ${on ? 'font-bold underline' : 'font-medium'} ${
              s.key === 'workbench' ? 'max-lg:hidden' : ''
            }`}
          >
            {s.label}
          </Link>
        );
      })}
    </nav>
  );
}

/** The other pages of the section being read. A section with one page has no row. */
export function SectionNav() {
  const here = useHere();
  const operator = useOperator();
  if (!here) return null;
  const pages = pagesFor(here.section, operator);
  if (pages.length < 2) return null;
  return (
    <nav aria-label={`Pages in ${here.section.label}`} className="gutter shrink-0 overflow-x-auto border-t border-line [scrollbar-width:none]">
      <ul className="flex gap-x-6">
        {pages.map((p) => {
          const on = p.href === here.page.href;
          return (
            <li key={p.href} className="shrink-0">
              <Link
                href={p.href}
                aria-current={on ? 'page' : undefined}
                className={`flex min-h-10 items-center whitespace-nowrap text-sm ${on ? 'font-bold text-ink' : 'text-ink-dim hover:text-ink hover:underline underline-offset-4'}`}
              >
                {p.label}
              </Link>
            </li>
          );
        })}
      </ul>
    </nav>
  );
}

export function PhoneNav() {
  const here = useHere();
  return (
    <nav aria-label="Main" className="grid shrink-0 grid-cols-5 border-t border-ink bg-page pb-[env(safe-area-inset-bottom)] md:hidden">
      {NAV.slice(0, 5).map((s) => {
        const on = here?.section.key === s.key;
        return (
          <Link
            key={s.key}
            href={s.pages[0].href}
            aria-current={on ? 'page' : undefined}
            className={`flex min-h-13 items-center justify-center text-sm text-ink ${MARK} ${on ? 'font-bold underline' : 'font-medium'}`}
          >
            {s.short ?? s.label}
          </Link>
        );
      })}
    </nav>
  );
}
