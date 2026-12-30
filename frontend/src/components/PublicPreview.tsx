'use client';

/**
 * Read-only public-preview landing surface (`/preview`).
 * Calls ONLY the exact GET-only, per-IP rate-limited, cached `/public-preview` DTO.
 * Zero mutating forms, zero operator configuration, zero 401 panel waterfalls.
 */

import React from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { Badge, type BadgeVariant } from './ui/Badge';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

export interface PublicPreviewPlace {
  key: string;
  name: string;
  verdict: 'open' | 'restricted' | 'closed' | 'unclear';
  headline: string;
  attacks_7d: number | null;
}

export interface PublicPreviewResponse {
  mode: string;
  coverage: {
    collector_services: number;
    public_data_fetchers: number;
    chokepoints_watched: number;
  };
  places: PublicPreviewPlace[];
  methodology: Array<{
    title: string;
    detail: string;
  }>;
  disclaimer: string;
  unavailable: string[];
}

const VERDICT_BADGE: Record<PublicPreviewPlace['verdict'], { variant: BadgeVariant; label: string }> = {
  open: { variant: 'success', label: 'Open' },
  restricted: { variant: 'warning', label: 'Restricted' },
  closed: { variant: 'anomaly', label: 'Closed' },
  unclear: { variant: 'neutral', label: 'Unclear' },
};

export function PublicPreviewView({ data }: { data: PublicPreviewResponse }) {
  return (
    <div className="min-h-screen bg-page text-ink">
      <div className="mx-auto max-w-5xl px-5 py-10 space-y-10">
        <header className="flex flex-wrap items-center justify-between gap-4 border-b border-line pb-5">
          <div>
            <div className="text-micro font-mono text-ink-mute">Sentinel · Read-only public preview</div>
            <h1 className="title-1 mt-1 text-ink">Market intelligence grounded in physical reality</h1>
            <p className="mt-2 max-w-2xl text-sm text-ink-dim">
              Sentinel tracks maritime shipping lanes, satellite passes, public filings, and civic ledgers alongside market prices — with day-clustered statistical grading and deterministic paper-only risk controls.
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Link
              href="/login"
              className="rounded-md bg-accent px-4 py-2 text-sm font-semibold text-page transition-all hover:brightness-110"
            >
              Sign in
            </Link>
            <Link
              href="/signup"
              className="rounded-md border border-line-strong bg-raised px-4 py-2 text-sm font-medium text-ink hover:border-line-accent"
            >
              Create account
            </Link>
          </div>
        </header>

        {/* Coverage metrics */}
        <section aria-label="Platform coverage" className="grid grid-cols-1 gap-4 sm:grid-cols-3">
          <div className="rounded-md border border-line bg-raised p-4">
            <div className="text-xs text-ink-dim">Live collector services</div>
            <div className="mt-1 font-mono text-2xl font-bold text-ink tabular-nums">
              {data.coverage.collector_services}
            </div>
            <div className="mt-1 text-micro text-ink-mute">
              AIS, SAR radar, ADS-B, SEC EDGAR, FRED, news, civic, and equities
            </div>
          </div>
          <div className="rounded-md border border-line bg-raised p-4">
            <div className="text-xs text-ink-dim">Public-data fetchers</div>
            <div className="mt-1 font-mono text-2xl font-bold text-ink tabular-nums">
              {data.coverage.public_data_fetchers}
            </div>
            <div className="mt-1 text-micro text-ink-mute">
              FTDs, Reg SHO, Congress trades, USAspending, FDA trials, court dockets
            </div>
          </div>
          <div className="rounded-md border border-line bg-raised p-4">
            <div className="text-xs text-ink-dim">Watched shipping chokepoints</div>
            <div className="mt-1 font-mono text-2xl font-bold text-ink tabular-nums">
              {data.coverage.chokepoints_watched}
            </div>
            <div className="mt-1 text-micro text-ink-mute">
              Measured by AIS, IMF PortWatch, Sentinel-1 radar, and maritime incident reports
            </div>
          </div>
        </section>

        {/* Chokepoint summary */}
        <section aria-label="Chokepoint status preview" className="space-y-3">
          <div className="flex flex-wrap items-baseline justify-between gap-2">
            <h2 className="title-2 text-ink">Watched shipping corridors</h2>
            <span className="text-xs text-ink-mute">Sign in for full satellite passes, replays, and ship filmstrips</span>
          </div>

          {data.places.length === 0 ? (
            <div className="rounded-md border border-line bg-raised p-4 text-xs text-ink-dim">
              {data.unavailable.includes('places')
                ? 'Live chokepoint verdicts are temporarily unavailable right now.'
                : 'No chokepoint snapshots are published yet.'}
            </div>
          ) : (
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
              {data.places.map((p) => {
                const cfg = VERDICT_BADGE[p.verdict] ?? VERDICT_BADGE.unclear;
                return (
                  <div key={p.key} className="rounded-md border border-line bg-raised p-4 space-y-1.5">
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-head font-bold text-ink">{p.name}</span>
                      <Badge variant={cfg.variant}>{cfg.label}</Badge>
                    </div>
                    <p className="text-xs text-ink-dim leading-snug">{p.headline}</p>
                    {p.attacks_7d != null && (
                      <div className="text-micro font-mono text-ink-mute">
                        {p.attacks_7d} reported maritime {p.attacks_7d === 1 ? 'attack' : 'attacks'} (7d)
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </section>

        {/* Methodology principles */}
        <section aria-label="How Sentinel works" className="space-y-3">
          <h2 className="title-2 text-ink">Built for verifiable evidence</h2>
          <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
            {data.methodology.map((m) => (
              <div key={m.title} className="rounded-md border border-line bg-raised p-4 space-y-1">
                <h3 className="text-sm font-bold text-ink">{m.title}</h3>
                <p className="text-xs text-ink-dim leading-relaxed">{m.detail}</p>
              </div>
            ))}
          </div>
        </section>

        <footer className="flex flex-wrap items-center justify-between gap-2 border-t border-line pt-4 text-micro text-ink-mute">
          <span>{data.disclaimer}</span>
          <Link href="/login" className="text-accent hover:underline">
            Sign in for full interactive desk
          </Link>
        </footer>
      </div>
    </div>
  );
}

export default function PublicPreview() {
  const { data, error, mutate } = useSWR<PublicPreviewResponse>('/public-preview', fetcher, {
    revalidateOnFocus: false,
  });

  if (failedWithout(error, data)) {
    return (
      <div className="mx-auto max-w-3xl px-5 py-12">
        <PanelError what="the public preview" onRetry={() => void mutate()} />
      </div>
    );
  }
  if (!data) {
    return (
      <div className="mx-auto max-w-3xl px-5 py-12">
        <LoadingLines lines={6} label="Loading Sentinel public preview" />
      </div>
    );
  }
  return <PublicPreviewView data={data} />;
}
