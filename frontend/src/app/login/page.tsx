'use client';

import React, { useEffect, useState } from 'react';
import { Input } from '@/components/ui/Input';
import Link from 'next/link';
import { useRouter } from 'next/navigation';
import { useSession } from '@/components/ui/SessionContext';
import { safeNextPath } from '@/lib/safeNext';

const RECEIPT_BEATS = [
  {
    index: '01',
    kicker: 'Markets & Filings',
    accent: 'text-accent',
    headline: 'See who owns the stock before you buy it.',
    detail:
      'SEC 13F big-three ownership, 8-K shocks, Form 4 insider clusters, options skew, and a nightly factor model tested in the open against the S&P 500.',
  },
  {
    index: '02',
    kicker: 'Power & Public Watch',
    accent: 'text-civic',
    headline: 'Look up your town. Grade who watches it.',
    detail:
      'Mapped police plate readers, Flock audit trails, local oversight grades (A–F), Congressional STOCK Act filings, corporate PAC money, and DOJ foreign agents.',
  },
  {
    index: '03',
    kicker: 'Physical World & Receipts',
    accent: 'text-positive',
    headline: 'Ships, power grids, recalls, and river levels.',
    detail:
      'Strait chokepoint traffic, satellite refinery alerts, US power-grid demand, Mississippi barge gauges, CFPB complaint spikes, and FDA/NHTSA safety recalls.',
  },
] as const;

export default function LoginPage() {
  const router = useRouter();
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [isLoading, setIsLoading] = useState(false);
  const [isSuccess, setIsSuccess] = useState(false);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const session = useSession();
  const [sso, setSso] = useState<{ enabled: boolean; label: string; preview?: boolean } | null>(null);
  const [ssoBusy, setSsoBusy] = useState(false);

  useEffect(() => {
    let cancelled = false;
    fetch('/api/auth/sso/start')
      .then((r) => r.json())
      .then((d) => {
        if (!cancelled) setSso({ enabled: !!d?.enabled, label: d?.label || 'Single sign-on', preview: !!d?.public_preview });
      })
      .catch(() => {
        if (!cancelled) setSso({ enabled: false, label: '' });
      });

    const params = new URLSearchParams(window.location.search);
    const ssoError = params.get('sso_error');
    if (ssoError) setErrorMsg(ssoError);

    const reason = params.get('reason');
    if (!ssoError) {
      if (reason === 'expired') {
        setNotice('Your session expired. Sign in to pick up where you were.');
      } else if (reason === 'signin' && params.get('next')) {
        const cleanNext = safeNextPath(params.get('next'));
        if (cleanNext !== '/') {
          setNotice(`Sign in to continue to ${cleanNext}.`);
        }
      }
    }
    return () => {
      cancelled = true;
    };
  }, []);

  const startSso = async () => {
    setSsoBusy(true);
    setErrorMsg(null);
    try {
      const res = await fetch('/api/auth/sso/start', { method: 'POST' });
      const data = await res.json();
      if (res.ok && data?.authorization_url) {
        window.location.href = data.authorization_url;
        return;
      }
      setErrorMsg(data?.error || 'Single sign-on is unavailable.');
    } catch {
      setErrorMsg('Could not reach the sign-on provider.');
    }
    setSsoBusy(false);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setIsLoading(true);
    setErrorMsg(null);

    try {
      const payload = { email, password };
      const res = await fetch('/api/auth/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });

      const data = await res.json();
      if (res.ok && data.success) {
        setIsSuccess(true);
        await session.refresh();
        const next = new URLSearchParams(window.location.search).get('next');
        router.push(safeNextPath(next));
      } else {
        setErrorMsg(data.error || 'Authentication failed. Please check credentials.');
      }
    } catch {
      setErrorMsg('Connection error during authentication.');
    } finally {
      setIsLoading(false);
    }
  };

  return (
    <div className="min-h-screen w-full bg-page text-ink broadsheet-grid overflow-y-auto overflow-x-hidden">
      <div className="mx-auto flex min-h-screen max-w-6xl flex-col justify-between px-6 py-8 sm:px-10 lg:py-12">
        {/* Top Masthead Bar */}
        <header className="editorial-rule flex flex-wrap items-center justify-between gap-3 pb-3">
          <div className="flex items-center gap-2.5">
            <span className="inline-flex h-6 w-6 items-center justify-center rounded border border-line-accent bg-accent-dim">
              <svg
                viewBox="0 0 24 24"
                className="h-3.5 w-3.5 text-accent"
                fill="none"
                stroke="currentColor"
                strokeWidth="2"
                aria-hidden="true"
              >
                <circle cx="12" cy="12" r="8.5" opacity="0.45" />
                <polygon points="12,6.5 15.5,12 12,17.5 8.5,12" fill="currentColor" stroke="none" />
              </svg>
            </span>
            <span className="font-mono text-xs font-semibold text-ink">
              Sentinel
            </span>
          </div>
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1 font-mono text-micro text-ink-mute">
            <span>Public Records &amp; Market Desk</span>
            <span aria-hidden="true">·</span>
            <span className="text-ink-dim">Zero Tracking</span>
          </div>
        </header>

        {/* Asymmetric Broadsheet Main Grid */}
        <main className="my-auto grid grid-cols-1 items-center gap-12 py-10 lg:grid-cols-[minmax(0,1.25fr)_minmax(21rem,0.85fr)] lg:gap-16">
          {/* Left: Manifesto & Proof Board */}
          <section className="space-y-8">
            <div className="space-y-4">
              <p className="font-mono text-micro font-semibold text-civic">
                Open-Source Markets × Civic Accountability
              </p>
              <h1 className="font-serif text-4xl font-normal leading-[1.03] tracking-tight text-ink sm:text-5xl lg:text-6xl">
                Follow the money.
                <br />
                See who&apos;s watching.
                <br />
                <span className="text-accent">Check the receipts.</span>
              </h1>
              <p className="max-w-xl text-sm leading-relaxed text-ink-dim sm:text-base">
                Sentinel connects stock market filings, corporate ownership, physical supply-chain sensors, and local
                surveillance records in one desk—so every claim points straight to a public filing, docket, or sensor.
              </p>
            </div>

            <ol className="divide-y divide-line/70 border-y border-line/70">
              {RECEIPT_BEATS.map((beat) => (
                <li key={beat.index} className="grid grid-cols-[2.25rem_minmax(0,1fr)] gap-3 py-4">
                  <span className={`font-mono text-xs font-semibold ${beat.accent}`}>{beat.index}</span>
                  <div className="space-y-1">
                    <div className="flex flex-wrap items-baseline gap-x-2.5 gap-y-0.5">
                      <span className={`font-mono text-micro font-semibold ${beat.accent}`}>
                        {beat.kicker}
                      </span>
                      <span className="text-sm font-semibold text-ink">{beat.headline}</span>
                    </div>
                    <p className="text-xs leading-relaxed text-ink-dim">{beat.detail}</p>
                  </div>
                </li>
              ))}
            </ol>
          </section>

          {/* Right: Sharp Sign-In Desk */}
          <section
            aria-label="Sign in"
            className="w-full rounded-md border border-line-strong border-t-2 border-t-accent bg-raised p-6 sm:p-8 space-y-6 shadow-[var(--shadow-panel)]"
          >
            <div className="space-y-1.5">
              <span className="font-mono text-micro font-semibold text-ink-mute">
                Desk Access
              </span>
              <h2 className="title-2 text-ink">Sign in to Sentinel</h2>
              <p className="text-xs text-ink-dim">
                Enter your operator or reader credentials to open the live desk.
              </p>
            </div>

            <form onSubmit={handleSubmit} className="space-y-4 text-xs">
              <Input
                label="Email"
                size="lg"
                type="email"
                value={email}
                placeholder="you@example.com"
                onChange={(e) => setEmail(e.target.value)}
                required
                autoComplete="email"
              />
              <Input
                label="Password"
                size="lg"
                type="password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                required
                autoComplete="current-password"
              />

              {notice && !errorMsg && (
                <div
                  role="status"
                  className="rounded-md border border-line-strong bg-inset p-3 text-micro text-ink-dim"
                >
                  {notice}
                </div>
              )}

              {errorMsg && (
                <div
                  role="alert"
                  className="rounded-md border border-negative/40 bg-negative/10 p-3 text-micro font-medium text-negative"
                >
                  {errorMsg}
                </div>
              )}

              <button
                type="submit"
                disabled={isLoading || isSuccess}
                className="w-full cursor-pointer rounded-md bg-accent py-3 text-sm font-semibold text-page transition-all hover:brightness-110 disabled:opacity-50 flex items-center justify-center gap-2"
              >
                {isLoading ? (
                  <span className="flex items-center gap-2">
                    <span className="h-2 w-2 rounded-full bg-page animate-ping" />
                    Opening desk…
                  </span>
                ) : isSuccess ? (
                  <span>Signed in</span>
                ) : (
                  <span>Open the desk</span>
                )}
              </button>
            </form>

            {sso?.enabled && (
              <div className="space-y-3 pt-1">
                <div className="flex items-center gap-3">
                  <span className="h-px flex-1 bg-line" />
                  <span className="font-mono text-micro text-ink-mute">or</span>
                  <span className="h-px flex-1 bg-line" />
                </div>
                <button
                  type="button"
                  onClick={startSso}
                  disabled={ssoBusy || isLoading || isSuccess}
                  className="w-full cursor-pointer rounded-md border border-line-strong py-2.5 text-sm font-medium text-ink transition-colors hover:border-line-accent disabled:opacity-50"
                >
                  {ssoBusy ? 'Redirecting…' : sso.label}
                </button>
              </div>
            )}

            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line/60 pt-4 text-xs">
              <div className="flex items-center gap-4">
                <Link href="/forgot" className="text-ink-dim transition-colors hover:text-accent">
                  Forgot password?
                </Link>
                {sso?.preview && (
                  <Link href="/preview" className="text-accent transition-colors hover:underline">
                    Read-only preview
                  </Link>
                )}
              </div>
              <span className="font-mono text-micro text-ink-mute">Private session</span>
            </div>
          </section>
        </main>

        {/* Bottom Receipt Footer */}
        <footer className="flex flex-wrap items-center justify-between gap-2 border-t border-line/60 pt-4 text-micro text-ink-mute">
          <span>Your searches, watchlists, and the towns you look up are never shared.</span>
          <span className="font-mono">SEC · OpenFEC · DOJ FARA · EFF · OSM · EIA · USGS · CFPB</span>
        </footer>
      </div>
    </div>
  );
}
