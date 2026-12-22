'use client';

/**
 * Primary navigation.
 *
 * Was a flat list of thirteen destinations in a rail that only revealed its
 * labels on hover (`w-16 hover:w-64`), so the navigation could not be read
 * without pointing at it -- unusable from a keyboard, and impossible to scan.
 * Thirteen peers also carry no hierarchy: "Options Flow" and "Methodology" sat
 * at the same level, so nothing told you where to start.
 *
 * Now grouped by the question being asked, with an explicit pinned/collapsed
 * toggle that persists, and active state matched by path prefix so nested
 * routes keep their parent highlighted.
 */

import React from 'react';
import Link from 'next/link';
import { usePathname } from 'next/navigation';
import {
  LayoutDashboard,
  ShieldAlert,
  LineChart,
  Gauge,
  Globe,
  ScrollText,
  Crosshair,
  Bot,
  FileText,
  BookOpen,
  PanelLeftClose,
  PanelLeftOpen,
  Eye,
  Wrench,
  Landmark,
  Network,
  ScanSearch,
  Sunrise,
  Keyboard,
} from 'lucide-react';

import { Button } from './Button';
import { OPEN_SHORTCUTS_EVENT } from './ShortcutsSheet';
import { useNav } from './NavContext';
import { useSession } from './SessionContext';

interface NavItem {
  href: string;
  label: string;
  icon: React.ComponentType<{ className?: string }>;
  /** Civic watch carries the civic hue, so it reads as its own half wherever it sits. */
  civic?: boolean;
  /** Deployment tooling, offered only to admins -- the same rule the account
   * panel applies to its Data sources tab. */
  operator?: boolean;
}

interface NavGroup {
  /** When set, the group sits folded under this title. */
  foldedAs?: string;
  label: string;
  items: NavItem[];
}

const NAV_GROUPS: NavGroup[] = [
  {
    // Four workspaces, named for what you are doing: look at the market, check the book, scan the world, check the work.
    // Every page keeps its own link; each old address still redirects to its view (see next.config.ts).
    label: 'Desk',
    items: [
      { href: '/', label: 'Home', icon: LayoutDashboard },
      // What's coming, a headline check and the money where you live: the page for a reader rather than a trader.
      { href: '/morning', label: 'Your Morning', icon: Sunrise },
      { href: '/calls', label: 'Calls', icon: Crosshair },
      { href: '/markets', label: 'Markets', icon: LineChart },
      { href: '/scan', label: 'Scan', icon: ScanSearch },
    ],
  },
  {
    label: 'Book',
    // One page since Portfolio folded into it on 18 Dec, so it is shown rather than folded behind a heading.
    items: [
      { href: '/performance', label: 'Performance', icon: Gauge },
    ],
  },
  {
    label: 'Radar',
    foldedAs: 'Maps & filings',
    items: [
      { href: '/intel', label: 'Intel & Map', icon: ShieldAlert },
      { href: '/osint', label: 'Open-source Intel', icon: Globe },
      { href: '/connections', label: 'Connections', icon: Network },
      { href: '/filings', label: 'Filings & Fund Holdings', icon: FileText },
    ],
  },
  {
    label: 'Watchlight',
    items: [
      { href: '/watch', label: 'Watchlight', icon: Eye, civic: true },
      { href: '/money', label: 'Follow the Money', icon: Landmark, civic: true },
    ],
  },
  {
    label: 'Audit',
    // Background and admin pages, folded under one entry so the everyday links stand out. Every link is still there.
    foldedAs: 'Under the hood',
    items: [
      { href: '/agents', label: 'AI Analysts', icon: Bot },
      { href: '/methodology', label: 'How It Works', icon: BookOpen },
      // The three surfaces that need a person: the merge queue, the rule feedback loop and the dead-letter backlog.
      { href: '/operations', label: 'Operations', icon: Wrench, operator: true },
      { href: '/audit', label: 'Audit Trail', icon: ScrollText, operator: true },
    ],
  },
];

const STORAGE_KEY = 'sentinel.nav.expanded';

const HASHED = new Set(NAV_GROUPS.flatMap((g) => g.items.map((i) => i.href)).filter((h) => h.includes('#')));

/** Entries that open a part of a page (`/watch#money`) light only on that part;
 * the page's own entry lights only when none of its listed parts is open.
 * Null: an ordinary route, decided by isActive. */
function hashActive(pathname: string, hash: string, href: string): boolean | null {
  const [base, frag] = href.split('#');
  if (frag !== undefined) return pathname === base && hash === `#${frag}`;
  if (Array.from(HASHED).some((h) => h.startsWith(`${href}#`))) return pathname === href && !HASHED.has(`${href}${hash}`);
  return null;
}

function isActive(pathname: string, href: string): boolean {
  // Prefix match, so a nested route keeps its parent lit.
  // Root is exact, otherwise it would match every route.
  return href === '/' ? pathname === '/' : pathname === href || pathname.startsWith(`${href}/`);
}

/** A group tucked behind one line. It opens by itself while one of its pages is showing. Without a title it adds nothing. */
function Fold({ title, holdsCurrent, children }: { title?: string; holdsCurrent: boolean; children: React.ReactNode }) {
  const [chosen, setChosen] = React.useState(false);
  if (!title) return <>{children}</>;
  return (
    <details open={chosen || holdsCurrent} onToggle={(e) => setChosen(e.currentTarget.open)}>
      <summary className="cursor-pointer list-none px-4 pb-1.5 text-micro font-medium uppercase tracking-[0.12em] text-ink-mute hover:text-ink">
        {title} <span aria-hidden>▾</span>
      </summary>
      {children}
    </details>
  );
}

export function Sidebar() {
  const pathname = usePathname();
  const [expanded, setExpanded] = React.useState(true);
  const [ready, setReady] = React.useState(false);
  const { drawerOpen, closeDrawer } = useNav();
  const [hash, setHash] = React.useState('');
  const { role } = useSession();
  const isOperator = (role || '').toUpperCase() === 'ADMIN';
  const groups = NAV_GROUPS.map((g) => ({
    ...g,
    items: g.items.filter((i) => !i.operator || isOperator),
  })).filter((g) => g.items.length > 0);

  // Next's router changes the URL with pushState, which fires no hashchange;
  // re-read on every path change as well as on the event.
  React.useEffect(() => {
    const read = () => setHash(window.location.hash);
    read();
    window.addEventListener('hashchange', read);
    return () => window.removeEventListener('hashchange', read);
  }, [pathname]);

  // Read the stored preference after mount: localStorage is not available
  // during server render, and reading it inline would desynchronise hydration.
  React.useEffect(() => {
    try {
      const stored = window.localStorage.getItem(STORAGE_KEY);
      if (stored !== null) setExpanded(stored === '1');
    } catch {
      /* private mode; the default stands */
    }
    setReady(true);
  }, []);

  const toggle = React.useCallback(() => {
    setExpanded((prev) => {
      const next = !prev;
      try {
        window.localStorage.setItem(STORAGE_KEY, next ? '1' : '0');
      } catch {
        /* nothing to persist to; the session still works */
      }
      return next;
    });
  }, []);

  return (
    <>
      {/* Below `md` the drawer sits over the content, so a tap outside is the
          way out. Above it there is no overlay and this renders nothing. */}
      <div
        onClick={closeDrawer}
        aria-hidden="true"
        className={`fixed inset-0 z-30 bg-black/60 md:hidden transition-opacity duration-200 ${
          drawerOpen ? 'opacity-100' : 'pointer-events-none opacity-0'
        }`}
      />

      <aside
        className={`${expanded ? 'w-56' : 'w-14'} shrink-0 bg-page border-r border-line/60
                  flex flex-col h-full z-40 select-none
                  transition-[width,transform] duration-200
                  max-md:fixed max-md:inset-y-0 max-md:left-0 max-md:w-60
                  max-md:pt-14
                  ${drawerOpen ? 'max-md:translate-x-0' : 'max-md:-translate-x-full'}`}
        aria-label="Primary"
        data-ready={ready}
        data-drawer-open={drawerOpen}
      >
        <nav className="flex-1 overflow-y-auto py-4">
          {groups.map((group) => {
            // In narrow icon-rail mode, hide folded secondary groups so the rail stays calm (7 core icons instead of 18).
            //
            // Not in the mobile drawer, though. The drawer is 60 wide and shows labels whatever `expanded` says (see the label spans
            // below, which already carry `max-md:inline`), but this test did not, so a reader whose sidebar happened to be collapsed on
            // the desktop lost Book, Radar and Audit from the phone menu entirely -- those routes had no reachable link at all.
            if (!expanded && !drawerOpen && group.foldedAs && !group.items.some((i) => isActive(pathname, i.href))) {
              return null;
            }
            return (
            <div key={group.label} className="mb-4 last:mb-0">
              {expanded && !group.foldedAs && (
                <div
                  className="px-4 pb-1.5 text-micro font-medium tracking-wide text-ink-mute"
                >
                  {group.label}
                </div>
              )}
              {!expanded && <div className="mx-3 mb-2 border-t border-line/60" />}
              <Fold title={expanded ? group.foldedAs : undefined} holdsCurrent={group.items.some((i) => isActive(pathname, i.href))}>

              <ul className="space-y-0.5 px-2">
                {group.items.map((item) => {
                  const active = hashActive(pathname, hash, item.href) ?? isActive(pathname, item.href);
                  const [base, frag] = item.href.split('#');
                  const Icon = item.icon;
                  return (
                    <li key={item.href}>
                      <Link
                        href={item.href}
                        onClick={(e) => {
                          closeDrawer();
                          // Already on the page: change the hash in place (the
                          // page listens for it) rather than pushing a route.
                          if (pathname === base) {
                            e.preventDefault();
                            const next = frag ? `#${frag}` : '';
                            // The query survives the hash change. Rewriting the URL as `${base}${next}` dropped it, so following a hash
                            // link from /intel?view=sim landed on bare /intel and silently reset the view the reader had chosen.
                            history.replaceState(null, '', `${base}${window.location.search}${next}`);
                            setHash(next);
                            window.dispatchEvent(new HashChangeEvent('hashchange'));
                          }
                        }}
                        aria-current={active ? 'page' : undefined}
                        title={expanded ? undefined : item.label}
                        className={`group relative flex items-center gap-3 rounded-md px-3 py-2
                                  text-sm transition-colors outline-none
                                  focus-visible:ring-1 focus-visible:ring-accent/60 ${
                                    active
                                      ? 'bg-overlay text-ink'
                                      : 'text-ink-dim hover:bg-overlay/50 hover:text-ink'
                                  }`}
                      >
                        {active && (
                          <span className="absolute left-0 top-1.5 bottom-1.5 w-[3px] rounded-r bg-accent" />
                        )}
                        <Icon
                          className={`h-4 w-4 shrink-0 ${
                            item.civic
                              ? 'text-civic'
                              : active
                                ? 'text-accent'
                                : 'text-ink-mute group-hover:text-ink-dim'
                          }`}
                        />
                        {/* In the drawer the label always shows: a 240px overlay
                          has the room, and an icon-only drawer would be the
                          worst of both. */}
                        <span className={expanded ? 'truncate' : 'truncate max-md:inline hidden'}>
                          {item.label}
                        </span>
                      </Link>
                    </li>
                  );
                })}
              </ul>
              </Fold>
            </div>
            );
          })}
        </nav>

        <Button
          variant="ghost"
          onClick={() => window.dispatchEvent(new Event(OPEN_SHORTCUTS_EVENT))}
          title="Keyboard shortcuts (press ?)"
          className="w-full justify-start! gap-3 rounded-none border-t border-line/60 px-4 py-2.5 text-xs text-ink-mute hover:bg-overlay/40"
        >
          <Keyboard className="h-4 w-4" aria-hidden />
          <span className={expanded ? '' : 'max-md:inline hidden'}>Shortcuts</span>
        </Button>
        <button
          type="button"
          onClick={toggle}
          aria-expanded={expanded}
          aria-label={expanded ? 'Collapse navigation' : 'Expand navigation'}
          className="flex items-center gap-3 border-t border-line/60 px-4 py-3 text-xs
                   text-ink-mute hover:text-ink hover:bg-overlay/40 transition-colors
                   outline-none focus-visible:ring-1 focus-visible:ring-accent/60"
        >
          {expanded ? (
            <PanelLeftClose className="h-4 w-4" />
          ) : (
            <PanelLeftOpen className="h-4 w-4" />
          )}
          <span className={expanded ? '' : 'max-md:inline hidden'}>Collapse</span>
        </button>
      </aside>
    </>
  );
}
