import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';

/**
 * 25 Dec 2026: replaces sidebar_roles.test.tsx. The sidebar's fifteen links became six sections and a workbench (the owner chose the
 * redesign), all drawn from lib/nav.ts. What the old test guarded still holds: every page keeps a link, and Operations and Audit
 * trail are deployment tooling, offered to admins only.
 */

let role: string | null = 'VIEWER';
const pathname = '/operations';

vi.mock('next/navigation', () => ({ usePathname: () => pathname, useSearchParams: () => new URLSearchParams(), useRouter: () => ({ push: () => undefined }) }));
vi.mock('../components/ui/SessionContext', () => ({ useSession: () => ({ role }) }));

import { PhoneNav, SectionNav, TopNav } from '../components/ui/MainNav';
import { Workbench } from '../components/Workbench';
import { PAGES } from '../components/ui/CommandPalette';
import { NAV, pagesFor, placeInNav } from '../lib/nav';

const links = (html: string) => [...html.matchAll(/href="([^"]+)"/g)].map((m) => m[1].replace(/&amp;/g, '&'));

/** Every address the old sidebar held. None may be lost. */
const OLD_SIDEBAR = ['/', '/morning', '/calls', '/markets', '/scan', '/performance', '/intel', '/places', '/osint', '/connections', '/filings', '/watch', '/money', '/agents', '/methodology'];

describe('the menu', () => {
  it('has six links and the workbench, five of them on a phone', () => {
    expect(links(renderToStaticMarkup(<TopNav />))).toEqual(['/', '/places', '/markets', '/money', '/watch', '/performance', '/workbench']);
    expect(links(renderToStaticMarkup(<PhoneNav />))).toHaveLength(5);
  });

  it('keeps every page the sidebar had', () => {
    const all = NAV.flatMap((s) => pagesFor(s, false)).map((p) => p.href);
    for (const href of OLD_SIDEBAR) expect(all, href).toContain(href);
  });

  it('lists every page and every view on the workbench, operator tooling for admins only', () => {
    role = 'VIEWER';
    const viewer = links(renderToStaticMarkup(<Workbench />));
    for (const p of PAGES) if (!['/operations', '/audit', '/account', '/workbench'].includes(p.href)) expect(viewer, p.href).toContain(p.href);
    expect(viewer).not.toContain('/operations');
    expect(viewer).not.toContain('/audit');
    role = 'ADMIN';
    const admin = links(renderToStaticMarkup(<Workbench />));
    expect(admin).toContain('/operations');
    expect(admin).toContain('/audit');
  });

  it('shows operator pages in the section row to admins only, and no role is not admin', () => {
    role = null;
    expect(links(renderToStaticMarkup(<SectionNav />))).not.toContain('/operations');
    role = 'ADMIN';
    expect(links(renderToStaticMarkup(<SectionNav />))).toContain('/operations');
  });

  it('keeps a nested address lit under its parent, and the root under itself only', () => {
    expect(placeInNav('/places/hormuz', null)?.page.href).toBe('/places');
    expect(placeInNav('/', null)?.page.href).toBe('/');
    expect(placeInNav('/calls', 'record')?.section.key).toBe('record');
    expect(placeInNav('/calls', 'board')?.section.key).toBe('markets');
    expect(placeInNav('/stock/NVDA', null)?.section.key).toBe('markets');
    expect(placeInNav('/account', null)).toBeNull();
  });
});
