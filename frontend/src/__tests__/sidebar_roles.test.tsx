import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';

/**
 * Operations and Audit trail are deployment tooling: offered to admins only,
 * the same rule as the account panel's Data sources tab. Checked here because
 * the browser checks were all made signed in as an admin.
 */

let role: string | null = 'VIEWER';

vi.mock('next/navigation', () => ({ usePathname: () => '/calls' }));
vi.mock('../components/ui/SessionContext', () => ({ useSession: () => ({ role }) }));
vi.mock('../components/ui/NavContext', () => ({ useNav: () => ({ drawerOpen: false, closeDrawer: () => {} }) }));

import { Sidebar } from '../components/ui/Sidebar';

const links = (html: string) => [...html.matchAll(/href="([^"]+)"/g)].map((m) => m[1]);

describe('sidebar by role', () => {
  // Scan was added on purpose (the screener, sector map and market breadth live there): twelve links for a viewer, fourteen for an admin.
  // 9 Dec: the Desk Hub page was added, which makes fourteen for a viewer and sixteen for an admin.
  // 12 Dec: the view-only Portfolio page was added: fifteen and seventeen.
  // 16 Dec: the reader's morning page (what's coming, headline check, local money) was added: sixteen and eighteen.
  // 17 Dec: Watchlight (civic) separated into its own Sidebar lens grouping (/watch + /money) instead of nesting
  // Follow the Money under trading Book; same sixteen viewer / eighteen admin destinations.
  // 18 Dec: Portfolio was a subset of Performance's Now view and Desk Hub repeated Intel's hub tab, so both pages were
  // folded in (the addresses redirect): fourteen and sixteen.
  // 25 Dec: Sensitive Places was added (the owner asked for a page for each): fifteen and seventeen.
  it('a viewer sees fifteen links and no operator tooling', () => {
    role = 'VIEWER';
    const hrefs = links(renderToStaticMarkup(<Sidebar />));
    expect(hrefs).toEqual([
      '/', '/morning', '/calls', '/markets', '/scan', '/performance',
      '/intel', '/places', '/osint', '/connections', '/filings', '/watch', '/money', '/agents', '/methodology',
    ]);
  });

  it('an admin also sees Operations and Audit trail', () => {
    role = 'ADMIN';
    const hrefs = links(renderToStaticMarkup(<Sidebar />));
    expect(hrefs).toContain('/operations');
    expect(hrefs).toContain('/audit');
    expect(hrefs).toHaveLength(17);
  });

  it('no role is not admin', () => {
    role = null;
    expect(links(renderToStaticMarkup(<Sidebar />))).not.toContain('/operations');
  });
});
