'use client';

/**
 * Global command palette (Cmd/Ctrl-K).
 *
 * The platform had no search of any kind. Reaching a ticker meant knowing which
 * of thirteen pages showed it and then finding it in a list, and there was no
 * way at all to jump to an entity by name -- on a system whose whole subject is
 * named entities and correlations between them.
 *
 * Tickers come from recent tradfi events -- not from /watchlists/equities,
 * which is ANALYST-gated on purpose: the tracked symbol set is deployment
 * configuration, and with open signup a VIEWER is any stranger with an email
 * address (test_open_signup_exposure pins that). The palette therefore indexes
 * what the signed-in user can already see.
 *
 * Fetched once on open, not per keystroke.
 */

import React from 'react';
import { useRouter } from 'next/navigation';
import { Search, CornerDownLeft, LineChart, Compass, MapPin, Briefcase, Building2 } from 'lucide-react';
import { fetcher } from '../../lib/api';
import { useDialog } from './useDialog';

type Kind = 'page' | 'ticker' | 'place' | 'case' | 'entity';

interface Command {
  id: string;
  label: string;
  hint?: string;
  kind: Kind;
  href: string;
}

export const PAGES: Command[] = [
  { id: 'p:/', label: 'Today', hint: 'What changed in the world and what it touches', kind: 'page', href: '/' },
  { id: 'p:/morning', label: 'Your morning', hint: "What's coming, headline check, money where you live", kind: 'page', href: '/morning' },
  { id: 'p:/calls', label: 'Stock signals', hint: 'Stock calls, the signal board, and look up any stock', kind: 'page', href: '/calls' },
  { id: 'p:/calls?mode=peers', label: 'Stock signals: moving against peers', hint: 'Peer divergence open situations', kind: 'page', href: '/calls?mode=peers' },
  { id: 'p:/calls?view=signals', label: 'Stock signals: proven signals', hint: 'Backtested high-conviction signals', kind: 'page', href: '/calls?view=signals' },
  { id: 'p:/calls?view=record', label: 'Stock signals: how the calls did', hint: 'Track record of past calls', kind: 'page', href: '/calls?view=record' },
  { id: 'p:/markets', label: 'Markets', hint: 'Prices, with a live tape', kind: 'page', href: '/markets' },
  { id: 'p:/markets?view=economy', label: 'Markets: The Economy', hint: 'Yields, oil, betting markets, Fed odds', kind: 'page', href: '/markets?view=economy' },
  { id: 'p:/markets?view=crypto', label: 'Markets: Crypto', hint: 'Bitcoin, Ethereum, flows', kind: 'page', href: '/markets?view=crypto' },
  { id: 'p:/markets?view=flow', label: 'Markets: Big-Money Flow', hint: 'Dark pools, block trades', kind: 'page', href: '/markets?view=flow' },
  { id: 'p:/markets?view=radar', label: 'Markets: Unusual Volume', hint: 'Volume sweeps and anomalies', kind: 'page', href: '/markets?view=radar' },
  { id: 'p:/scan', label: 'Scan the market', hint: 'Market breadth, sector heatmap, earnings week, screener', kind: 'page', href: '/scan' },
  { id: 'p:/filings', label: 'Filings & Fund Holdings', hint: 'SEC 8-K filings, insiders, 13F institutions', kind: 'page', href: '/filings' },
  { id: 'p:/performance', label: 'Practice money', hint: 'Model portfolio, practice account, track record, backtests, portfolio lab', kind: 'page', href: '/performance' },
  { id: 'p:/money', label: 'Who owns it', hint: 'Who owns the companies, Big Three, who owns your day', kind: 'page', href: '/money' },
  { id: 'p:/watch', label: 'Your town', hint: 'Who is watching your town, Flock cameras, surveillance', kind: 'page', href: '/watch' },
  { id: 'p:/watch#accountability', label: 'Your town: Accountability', hint: 'Oversight laws, CCOPS, audits, agency grades', kind: 'page', href: '/watch#accountability' },
  { id: 'p:/watch#money', label: 'Your town: Procurement & Contracts', hint: 'Surveillance vendor contracts, lobbying, public stocks', kind: 'page', href: '/watch#money' },
  { id: 'p:/watch#protect', label: 'Your town: Protect Yourself', hint: 'Two-minute privacy plan', kind: 'page', href: '/watch#protect' },
  { id: 'p:/intel', label: 'World map', hint: 'World map and news feed on one time window', kind: 'page', href: '/intel' },
  { id: 'p:/intel?view=brief', label: 'Situation', hint: 'What stands out today, how calm or tense it is', kind: 'page', href: '/intel?view=brief' },
  { id: 'p:/intel?view=exposure', label: 'Your exposure', hint: 'Do your stocks share a factory, lane, lawsuit or rule', kind: 'page', href: '/intel?view=exposure' },
  { id: 'p:/intel?view=whatif', label: 'What if', hint: 'Shock simulator and supply-chain ripple', kind: 'page', href: '/intel?view=whatif' },
  { id: 'p:/places', label: 'Places', hint: 'Hormuz, Bab el-Mandeb, Suez, Black Sea, Taiwan, Cuba: open or not', kind: 'page', href: '/places' },
  { id: 'p:/osint', label: 'Open-source reports', hint: 'Ships, aircraft and conflict from public sources', kind: 'page', href: '/osint' },
  { id: 'p:/connections', label: 'Who is linked to whom', hint: 'Entity graph, supply chain, shared owners', kind: 'page', href: '/connections' },
  { id: 'p:/intel?view=cases', label: 'Cases', hint: 'Active investigations', kind: 'page', href: '/intel?view=cases' },
  { id: 'p:/intel?view=briefs', label: 'Reports', hint: 'Report builder', kind: 'page', href: '/intel?view=briefs' },
  { id: 'p:/agents', label: 'AI analysts', hint: 'Agent conclusions and what the AI analysts are doing', kind: 'page', href: '/agents' },
  { id: 'p:/workbench', label: 'Workbench', hint: 'Every page and tool in one list', kind: 'page', href: '/workbench' },
  { id: 'p:/operations', label: 'Operations', hint: 'Failed messages, merges, rule feedback', kind: 'page', href: '/operations' },
  { id: 'p:/audit', label: 'Audit Trail', hint: 'System audit log', kind: 'page', href: '/audit' },
  { id: 'p:/account', label: 'Account & active alerts', hint: 'Profile, active alerts, digest preview, and subscription settings', kind: 'page', href: '/account' },
  { id: 'p:/methodology', label: 'How It Works', hint: 'Methodology, factor model, grading rules', kind: 'page', href: '/methodology' },
];

const KIND_ICON: Record<Kind, React.ComponentType<{ className?: string }>> = {
  page: Compass,
  ticker: LineChart,
  place: MapPin,
  case: Briefcase,
  entity: Building2,
};

const KIND_LABEL: Record<Kind, string> = {
  page: 'Page',
  ticker: 'Ticker',
  place: 'Place',
  case: 'Case',
  entity: 'Entity',
};

export function CommandPalette() {
  const router = useRouter();
  const [open, setOpen] = React.useState(false);
  const [query, setQuery] = React.useState('');
  const [cursor, setCursor] = React.useState(0);
  const [dynamic, setDynamic] = React.useState<Command[]>([]);
  const inputRef = React.useRef<HTMLInputElement>(null);
  const itemRefs = React.useRef<Array<HTMLButtonElement | null>>([]);
  const listId = React.useId();

  const close = React.useCallback(() => setOpen(false), []);
  const { overlayProps, panelProps } = useDialog(open, close, 'Command palette');

  React.useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        setOpen((prev) => !prev);
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  // Loaded once when the palette opens: recent tradfi tickers/entities, watched places, and active cases.
  React.useEffect(() => {
    if (!open || dynamic.length > 0) return;
    let cancelled = false;

    (async () => {
      try {
        const found: Command[] = [];
        const seenTickers = new Set<string>();
        const seenEntities = new Set<string>();

        const [eventsRes, placesRes, casesRes] = await Promise.allSettled([
          fetcher('/events/tradfi?limit=120'),
          fetcher('/places'),
          fetcher('/cases?limit=40'),
        ]);

        if (eventsRes.status === 'fulfilled' && Array.isArray(eventsRes.value)) {
          for (const ev of eventsRes.value) {
            const d = ev?.domain_data || ev?.financial_data || {};
            const ticker = String(d.ticker || ev?.primary_entity_id || '')
              .toUpperCase()
              .trim();
            const entityName = ev?.primary_entity_name ? String(ev.primary_entity_name).trim() : '';
            if (ticker && !seenTickers.has(ticker)) {
              seenTickers.add(ticker);
              found.push({
                id: `t:${ticker}`,
                label: ticker,
                hint: entityName && entityName !== ticker ? entityName : 'Open stock page',
                kind: 'ticker',
                href: `/stock/${encodeURIComponent(ticker)}`,
              });
            } else if (entityName && !seenEntities.has(entityName.toLowerCase())) {
              seenEntities.add(entityName.toLowerCase());
              found.push({
                id: `e:${entityName}`,
                label: entityName,
                hint: 'Search entity connections',
                kind: 'entity',
                href: `/connections?e=${encodeURIComponent(entityName)}`,
              });
            }
          }
        }

        if (placesRes.status === 'fulfilled' && Array.isArray(placesRes.value)) {
          for (const p of placesRes.value) {
            if (!p?.key || !p?.name) continue;
            found.push({
              id: `pl:${p.key}`,
              label: String(p.name),
              hint: p.headline ? String(p.headline) : `Watched chokepoint (${p.verdict ?? 'status'})`,
              kind: 'place',
              href: `/places/${encodeURIComponent(String(p.key))}`,
            });
          }
        }

        if (casesRes.status === 'fulfilled' && casesRes.value && typeof casesRes.value === 'object') {
          const casesList = (casesRes.value as { cases?: Array<Record<string, unknown>> }).cases;
          if (Array.isArray(casesList)) {
            for (const c of casesList) {
              if (!c?.case_id || !c?.title) continue;
              found.push({
                id: `cs:${String(c.case_id)}`,
                label: `${String(c.case_id)}: ${String(c.title)}`,
                hint: `${String(c.status || '').replace(/_/g, ' ').toLowerCase()} · ${String(c.priority || '').toLowerCase()} priority`,
                kind: 'case',
                href: `/intel?view=cases&case=${encodeURIComponent(String(c.case_id))}`,
              });
            }
          }
        }

        if (!cancelled) setDynamic(found);
      } catch {
        // Degrade to built-in navigation commands when dynamic search fails.
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [open, dynamic.length]);

  React.useEffect(() => {
    if (open) {
      setQuery('');
      setCursor(0);
      const focus = () => inputRef.current?.focus();
      const frame = requestAnimationFrame(focus);
      const timer = setTimeout(focus, 50);
      return () => {
        cancelAnimationFrame(frame);
        clearTimeout(timer);
      };
    }
  }, [open]);

  const results = React.useMemo(() => {
    const all = [...PAGES, ...dynamic];
    const q = query.trim().toLowerCase();
    if (!q) return PAGES;
    const scored = all
      .map((c) => {
        const label = c.label.toLowerCase();
        const hint = (c.hint ?? '').toLowerCase();
        if (label === q) return { c, score: 0 };
        if (label.startsWith(q)) return { c, score: 1 };
        if (label.includes(q)) return { c, score: 2 };
        if (hint.includes(q)) return { c, score: 3 };
        return null;
      })
      .filter(Boolean) as Array<{ c: Command; score: number }>;
    // Also offer a direct ticker jump when the user types a valid symbol not in the recent events list.
    if (/^[a-z]{1,5}$/.test(q) && !scored.some((s) => s.c.kind === 'ticker' && s.c.label.toLowerCase() === q)) {
      const sym = q.toUpperCase();
      scored.push({
        c: {
          id: `t:direct:${sym}`,
          label: sym,
          hint: `Open ${sym} stock page`,
          kind: 'ticker',
          href: `/stock/${encodeURIComponent(sym)}`,
        },
        score: 2,
      });
    }
    scored.sort((a, b) => a.score - b.score || a.c.label.length - b.c.label.length);
    return scored.slice(0, 40).map((s) => s.c);
  }, [query, dynamic]);

  React.useEffect(() => setCursor(0), [query]);

  React.useEffect(() => {
    if (!open) return;
    const el = itemRefs.current[cursor];
    if (el && typeof el.scrollIntoView === 'function') {
      el.scrollIntoView({ block: 'nearest' });
    }
  }, [cursor, open, results.length]);

  const go = React.useCallback(
    (cmd: Command) => {
      setOpen(false);
      router.push(cmd.href);
    },
    [router],
  );

  if (!open) return null;

  const activeOptionId = results[cursor] ? `${listId}-opt-${cursor}` : undefined;

  return (
    <div
      {...overlayProps}
      className="fixed inset-0 z-[100] flex items-start justify-center bg-black/70 px-4 pt-[12vh]"
      role="presentation"
    >
      <div
        {...panelProps}
        className="w-full max-w-xl overflow-hidden border border-line-strong bg-inset shadow-overlay"
      >
        <div className="flex items-center gap-3 border-b border-line px-4">
          <Search className="h-4 w-4 shrink-0 text-ink-mute" aria-hidden="true" />
          <input
            ref={inputRef}
            role="combobox"
            aria-autocomplete="list"
            aria-expanded={open}
            aria-controls={listId}
            aria-activedescendant={activeOptionId}
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'ArrowDown') {
                e.preventDefault();
                setCursor((c) => Math.min(c + 1, Math.max(0, results.length - 1)));
              } else if (e.key === 'ArrowUp') {
                e.preventDefault();
                setCursor((c) => Math.max(c - 1, 0));
              } else if (e.key === 'Enter' && results[cursor]) {
                e.preventDefault();
                go(results[cursor]);
              }
            }}
            placeholder="Search pages, tickers, entities…"
            className="flex-1 bg-transparent py-3.5 text-sm text-ink placeholder:text-ink-mute outline-none"
            aria-label="Search"
          />
          <kbd className="border border-line-strong px-1.5 py-0.5 text-micro text-ink-mute">
            ESC
          </kbd>
        </div>

        <ul
          id={listId}
          role="listbox"
          aria-label="Search results"
          className="max-h-[52vh] overflow-y-auto py-1"
        >
          {results.length === 0 && (
            <li className="px-4 py-6 text-center text-xs text-ink-mute">
              Nothing matches “{query}”.
            </li>
          )}
          {results.map((cmd, i) => {
            const Icon = KIND_ICON[cmd.kind];
            const active = i === cursor;
            return (
              <li key={cmd.id} role="presentation">
                <button
                  ref={(el) => {
                    itemRefs.current[i] = el;
                  }}
                  id={`${listId}-opt-${i}`}
                  role="option"
                  aria-selected={active}
                  type="button"
                  tabIndex={-1}
                  onMouseEnter={() => setCursor(i)}
                  onClick={() => go(cmd)}
                  className={`flex min-h-6 w-full cursor-pointer items-center gap-3 px-4 py-2 text-left text-sm transition-colors ${
                    active ? 'bg-accent-dim text-accent' : 'text-ink-dim hover:bg-overlay/50'
                  }`}
                >
                  <Icon
                    className={`h-4 w-4 shrink-0 ${active ? 'text-accent' : 'text-ink-mute'}`}
                  />
                  <span className="flex-1 truncate">{cmd.label}</span>
                  {cmd.hint && (
                    <span className="truncate text-micro text-ink-mute">{cmd.hint}</span>
                  )}
                  <span className="text-micro text-ink-mute">
                    {KIND_LABEL[cmd.kind]}
                  </span>
                  {active && <CornerDownLeft className="h-3.5 w-3.5 text-ink-mute" aria-hidden="true" />}
                </button>
              </li>
            );
          })}
        </ul>
      </div>
    </div>
  );
}
