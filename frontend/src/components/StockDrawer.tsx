'use client';

/**
 * Any stock, without leaving the page: a lightweight URL-param shell mounted once in the
 * dashboard layout. The heavy drawer body (`StockDrawerBody`) is loaded lazily only when
 * `?t=TICKER` is present, saving ~78 KB from every dashboard route's initial JS bundle.
 */

import React from 'react';
import Link from 'next/link';
import dynamic from 'next/dynamic';
import useSWR from 'swr';
import { usePathname, useRouter, useSearchParams } from 'next/navigation';
import { fetcher } from '../lib/api';
import { formatNumber } from '../lib/format';
import { shortName, type HoldersResponse } from '../lib/money';

const StockDrawerBody = dynamic(() => import('./StockDrawerBody'), { ssr: false });

/** The `t` search parameter, cleaned: letters, digits, dot and dash, at most ten. */
export function drawerTicker(raw: string | null | undefined): string {
  return (raw || '').toUpperCase().replace(/[^A-Z0-9.-]/g, '').slice(0, 10);
}

export function Owners({ ticker }: { ticker: string }) {
  const { data } = useSWR<HoldersResponse>(`/ownership/holders/${encodeURIComponent(ticker)}`, fetcher);
  const top = (data?.holders ?? []).filter((h) => (h.pct_outstanding ?? 0) > 0).slice(0, 4);
  if (!top.length) return null;
  return (
    <section className="space-y-2 rounded-md border border-line bg-inset p-4">
      <h3 className="text-xs font-semibold uppercase tracking-[0.08em] text-ink-mute">Who owns it</h3>
      <p className="text-sm text-ink-dim">
        {top.map((h, i) => (
          <span key={h.filer_id}>
            {i > 0 && ', '}
            <span className="text-ink">{shortName(h.filer)}</span>{' '}
            <span className="font-mono">{formatNumber(h.pct_outstanding, { decimals: 1 })}%</span>
          </span>
        ))}
        . BlackRock, Vanguard and State Street together:{' '}
        <span className="font-mono text-civic">{formatNumber(data?.big_three_pct, { decimals: 1 })}%</span>.
      </p>
      <Link href="/money#lookup" className="text-xs text-accent hover:underline">
        Follow the money →
      </Link>
    </section>
  );
}

/** Mounted once, in the dashboard layout, under a Suspense boundary. */
export function StockDrawer() {
  const params = useSearchParams();
  const pathname = usePathname();
  const router = useRouter();
  const ticker = drawerTicker(params?.get('t'));
  if (!ticker) return null;
  const close = () => {
    const next = new URLSearchParams(params?.toString() ?? '');
    next.delete('t');
    next.delete('c');
    const q = next.toString();
    router.replace(q ? `${pathname}?${q}` : pathname || '/', { scroll: false });
  };
  return <StockDrawerBody key={ticker} ticker={ticker} onClose={close} />;
}

/**
 * A ticker that opens the drawer on the current page instead of navigating away.
 */
export function StockLink({
  ticker,
  className,
  title,
  children,
}: {
  ticker: string;
  className?: string;
  title?: string;
  children?: React.ReactNode;
}) {
  const pathname = usePathname() || '/';
  const router = useRouter();
  const t = drawerTicker(ticker);
  return (
    <Link
      href={`${pathname}?t=${encodeURIComponent(t)}`}
      scroll={false}
      className={className}
      title={title}
      onClick={(e) => {
        if (e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
        e.preventDefault();
        const next = new URLSearchParams(window.location.search);
        next.set('t', t);
        router.push(`${pathname}?${next.toString()}`, { scroll: false });
      }}
    >
      {children ?? t}
    </Link>
  );
}

export default StockDrawer;
