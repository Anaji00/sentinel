'use client';

import React, { useMemo, useState } from 'react';
import Link from 'next/link';
import useSWR from 'swr';
import {
  Activity,
  Anchor,
  ArrowRight,
  Building2,
  CalendarClock,
  CheckCircle2,
  Flame,
  Globe2,
  Newspaper,
  Radar,
  ShieldAlert,
  Sparkles,
} from 'lucide-react';
import { fetcher } from '../lib/api';
import { failedWithout } from '../lib/dataHealth';
import { formatNumber, formatPercent } from '../lib/format';
import {
  categoryLabel,
  parseWatchlistTickers,
  RIPPLE_PRESETS,
  type BlastRadiusResponse,
  type CatalystCalendarResponse,
  type CivicGrowthResponse,
  type CorporateOsintDossierResponse,
  type CorporateOsintLeaderboardResponse,
  type EnergyFreightResponse,
  type HubTab,
  type MorningBriefResponse,
  type OsintFeedsResponse,
  type ReceiptsResponse,
  type ShockRippleResponse,
  type StockSignalsResponse,
  type TickerTimelineResponse,
  chokepointWords,
  feedProblem,
} from '../lib/intelHub';
import SourceFacts from './SourceFacts';
import VendorFootprint from './VendorFootprint';
import { StockLink } from './StockDrawer';
import { PortfolioChokepointRadar } from './PortfolioChokepointRadar';
import { ShockSimulator } from './ShockSimulator';
import { StockIntelHeader } from './StockIntelHeader';
import { SurveillanceAlphaBridge } from './SurveillanceAlphaBridge';
import { MacroExpansionStrip, RiskRadarPanel } from './PublicDataPack';
import { CopyReceiptButton, type ReceiptPayload } from './ui/CopyReceiptButton';
import { Card } from './ui/Card';
import { Badge } from './ui/Badge';
import { Button } from './ui/Button';
import { Input } from './ui/Input';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

interface HubTabMeta {
  key: HubTab;
  label: string;
  tagline: string;
  icon: React.ComponentType<{ className?: string }>;
}

/** A NOAA-style scale as a row of segments: G, R and S run 0-5, Kp runs 0-9. Quiet is muted, 1-2 caution, higher negative. */
function ScaleMeter({ label, code, level, max }: { label: string; code: string; level: number; max: number }) {
  const lit = Math.max(0, Math.min(max, Math.round(level)));
  const hot = max === 9 ? lit >= 5 : lit >= 3;
  const tone = lit === 0 ? 'bg-line' : hot ? 'bg-negative' : 'bg-caution';
  const text = lit === 0 ? 'text-ink-mute' : hot ? 'text-negative' : 'text-caution';
  return (
    <div className="flex items-center gap-3 text-xs" title={`${label}: ${code}${level} on a 0-${max} scale`}>
      <span className="w-36 shrink-0 text-ink-dim">{label}</span>
      <span className="flex flex-1 gap-0.5" aria-hidden="true">
        {Array.from({ length: max }, (_, i) => (
          <span key={i} className={`h-2 flex-1 rounded-sm ${i < lit ? tone : 'bg-inset'}`} />
        ))}
      </span>
      <span className={`w-10 shrink-0 text-right font-mono ${text}`}>
        {code}
        {level}
      </span>
    </div>
  );
}

/** Natural events grouped by name, first seen first, with how many reports each name had. */
function eventsByTitle(events: ReadonlyArray<{ title: string; categories: string[] }>): Array<{ title: string; categories: string[]; count: number }> {
  const out = new Map<string, { title: string; categories: string[]; count: number }>();
  for (const e of events) {
    const seen = out.get(e.title);
    if (seen) seen.count += 1;
    else out.set(e.title, { title: e.title, categories: e.categories, count: 1 });
  }
  return [...out.values()];
}

const TABS: HubTabMeta[] = [
  {
    key: 'brief',
    label: 'Morning Brief',
    tagline: 'What stands out today across world events, shipping, and official filings.',
    icon: Newspaper,
  },
  {
    key: 'blast',
    label: 'My Blast Radius',
    tagline: 'Check if your stocks share the same factory, shipping lane, lawsuit, or rule.',
    icon: Radar,
  },
  {
    key: 'ripple',
    label: 'What-If Ripple',
    tagline: 'Test what happens to stocks if a major factory, strait, or company takes a hit.',
    icon: Flame,
  },
  {
    key: 'timeline',
    label: 'Ticker Timeline',
    tagline: 'Price and trend alongside verified filings, lawsuits, contracts, and signals.',
    icon: Activity,
  },
  {
    key: 'energy',
    label: 'Energy & Freight',
    tagline: 'Live shipping traffic at global chokepoints and satellite refinery fire watch.',
    icon: Anchor,
  },
  {
    key: 'catalysts',
    label: 'Catalyst Calendar',
    tagline: 'Upcoming federal rules, deadlines, and recent SEC or court actions.',
    icon: CalendarClock,
  },
  {
    key: 'receipts',
    label: 'Receipts & Track Record',
    tagline: 'Every model and signal family graded honestly against real outcomes.',
    icon: CheckCircle2,
  },
  {
    key: 'osint',
    label: 'Global OSINT',
    tagline: 'Solar storms vs. GPS jamming, internet blackouts, and global disaster feeds.',
    icon: Globe2,
  },
  {
    key: 'civic',
    label: 'Corporate & Civic',
    tagline: 'Lawsuit/lobbying pressure on companies, police tech stocks, and local department grades.',
    icon: Building2,
  },
];

const BLAST_PRESETS: Array<{ label: string; tickers: string }> = [
  { label: 'Mag 7', tickers: 'AAPL, MSFT, NVDA, AMZN, GOOGL, META, TSLA' },
  { label: 'AI Chips', tickers: 'NVDA, TSM, AMD, AVGO, ASML, MU' },
  { label: 'Defense & Intel', tickers: 'PLTR, AXON, LMT, RTX, LDOS, BAH' },
  { label: 'Energy & Travel', tickers: 'XOM, CVX, FRO, ZIM, DAL, CCL' },
];

const POPULAR_TICKERS = ['NVDA', 'TSM', 'AAPL', 'PLTR', 'AXON', 'XOM', 'LMT'];

interface SitRoomSnapshot {
  executive_digest?: {
    threat_posture?: string;
    active_crisis_count?: number;
    debunked_false_alarm_count?: number;
    recommended_actions?: string[];
  };
  macro_regime?: {
    regime?: string;
    stress_score?: number;
  };
  data_health?: {
    sensor_coverage_pct?: number;
  };
}

function humanizeSlug(s: string | null | undefined): string {
  if (!s) return '—';
  return s.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase());
}

function cleanHeadline(text: string): string {
  const s = (text || '').trim();
  // Clean mid-word backend truncations (e.g. "...Republic of Chi" -> "...Republic of…")
  if (s.length >= 90 && !/[.!?)"]$/.test(s)) {
    const cut = s.lastIndexOf(' ');
    if (cut > 60) return `${s.slice(0, cut)}…`;
  }
  return s;
}

function admiraltyWords(code: string): string {
  const c = (code || '').toUpperCase();
  if (c === 'A1') return 'Primary record';
  if (c === 'A2') return 'Verified source';
  if (c === 'B1' || c === 'B2') return 'Corroborated';
  return c || 'Unrated';
}

function isTickerLike(s: string): boolean {
  return /^[A-Z]{1,5}$/.test(s);
}

function standingBadgeVariant(standing: string): 'success' | 'warning' | 'neutral' {
  const s = (standing || '').toLowerCase();
  if (s.includes('proven') || s.includes('strong') || s.includes('promot')) return 'success';
  if (s.includes('support') || s.includes('trial') || s.includes('watch')) return 'warning';
  return 'neutral';
}

function daysLabel(isoDate: string): string | null {
  const ms = Date.parse(isoDate);
  if (!Number.isFinite(ms)) return null;
  const diffDays = Math.round((ms - Date.now()) / 86_400_000);
  if (diffDays === 0) return 'Today';
  if (diffDays > 0) return `In ${diffDays}d`;
  return `${Math.abs(diffDays)}d ago`;
}

/** Where each section lives now that the hub is split across the pages it belongs to (18 Dec 2026). */
export const HUB_SECTION_HREF: Record<HubTab, string> = {
  brief: '/intel?view=brief',
  blast: '/intel?view=exposure',
  ripple: '/intel?view=whatif',
  timeline: '/intel?view=exposure',
  energy: '/markets?view=altdata',
  catalysts: '/morning',
  receipts: '/performance?view=record',
  osint: '/osint',
  civic: '/money',
};

/**
 * One section of the hub, or all of them behind a tab row. Pages pass `section` to show one part where it
 * belongs; a link inside a section to another section then goes to that section's page.
 */
export default function IntelHub({ section }: { section?: HubTab } = {}) {
  const [tab, setTabState] = useState<HubTab>(section ?? 'brief');
  // A cross-link is rare, so a plain navigation is enough and keeps the component free of the app router.
  const setTab = (next: HubTab) => (section ? window.location.assign(HUB_SECTION_HREF[next]) : setTabState(next));
  const [watchlistInput, setWatchlistInput] = useState('NVDA, XOM, TSM, AAPL, LMT');
  const [activeTickers, setActiveTickers] = useState('NVDA,XOM,TSM,AAPL,LMT');
  const [rippleNode, setRippleNode] = useState('fab:tsmc_hsinchu');
  const [timelineInput, setTimelineInput] = useState('NVDA');
  const [activeTicker, setActiveTicker] = useState('NVDA');
  const [civicTickerInput, setCivicTickerInput] = useState('AXON');
  const [activeCivicTicker, setActiveCivicTicker] = useState('AXON');
  const [catalystFilter, setCatalystFilter] = useState<'all' | 'regulatory' | 'legal' | 'macro'>('all');
  const [includeContext, setIncludeContext] = useState(false);
  const [vendor, setVendor] = useState<string | null>(null);

  const brief = useSWR<MorningBriefResponse>(tab === 'brief' ? '/api/v1/intel/morning-brief' : null, fetcher);
  const sitRoom = useSWR<SitRoomSnapshot>(tab === 'brief' ? '/intel/situation-room' : null, fetcher);
  const blast = useSWR<BlastRadiusResponse>(
    tab === 'blast' && activeTickers ? `/api/v1/intel/blast-radius?tickers=${encodeURIComponent(activeTickers)}` : null,
    fetcher,
  );
  const ripple = useSWR<ShockRippleResponse>(
    tab === 'ripple' && rippleNode ? `/api/v1/intel/ripple?node=${encodeURIComponent(rippleNode)}` : null,
    fetcher,
  );
  const timeline = useSWR<TickerTimelineResponse>(
    tab === 'timeline' && activeTicker ? `/api/v1/intel/timeline/${encodeURIComponent(activeTicker)}` : null,
    fetcher,
  );
  const stockSignals = useSWR<StockSignalsResponse>(
    tab === 'timeline' && activeTicker ? `/api/v1/intel/stock-signals/${encodeURIComponent(activeTicker)}` : null,
    fetcher,
  );
  const energy = useSWR<EnergyFreightResponse>(tab === 'energy' ? '/api/v1/intel/energy-freight' : null, fetcher);
  const chokepointsDown = (energy.data?.chokepoints ?? []).filter((c) => chokepointWords(c).tone === 'bad').length;
  const catalysts = useSWR<CatalystCalendarResponse>(tab === 'catalysts' ? '/api/v1/intel/catalysts' : null, fetcher);
  const receipts = useSWR<ReceiptsResponse>(
    tab === 'receipts' ? `/api/v1/intel/receipts?include_context=${includeContext}` : null,
    fetcher,
  );
  const osintFeeds = useSWR<OsintFeedsResponse>(tab === 'osint' ? '/api/v1/intel/osint-feeds' : null, fetcher);
  const civicLeaders = useSWR<CorporateOsintLeaderboardResponse>(
    tab === 'civic' ? '/api/v1/civic/corporate-osint/leaderboard?limit=15' : null,
    fetcher,
  );
  const civicDossier = useSWR<CorporateOsintDossierResponse>(
    tab === 'civic' && activeCivicTicker
      ? `/api/v1/civic/corporate-osint/${encodeURIComponent(activeCivicTicker)}`
      : null,
    fetcher,
  );
  const civicGrowth = useSWR<CivicGrowthResponse>(tab === 'civic' ? '/api/v1/civic/growth' : null, fetcher);

  const activeMeta = TABS.find((t) => t.key === tab) ?? TABS[0];

  const applyWatchlist = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = parseWatchlistTickers(watchlistInput);
    if (cleaned.length > 0) setActiveTickers(cleaned.join(','));
  };

  const applyTicker = (e: React.FormEvent) => {
    e.preventDefault();
    const clean = timelineInput.trim().toUpperCase().replace(/[^A-Z0-9.]/g, '');
    if (clean) setActiveTicker(clean);
  };

  const filteredRecentCatalysts = useMemo(() => {
    const list = catalysts.data?.recent ?? [];
    if (catalystFilter === 'all') return list;
    return list.filter((c) => {
      const cat = (c.category || '').toLowerCase();
      if (catalystFilter === 'regulatory') return cat.includes('fed') || cat.includes('reg') || cat.includes('rule');
      if (catalystFilter === 'legal') return cat.includes('pacer') || cat.includes('litig') || cat.includes('sec') || cat.includes('court');
      return cat.includes('macro') || cat.includes('econ') || cat.includes('contract');
    });
  }, [catalysts.data, catalystFilter]);

  const briefReceipt: ReceiptPayload | null = brief.data
    ? {
        kicker: 'SENTINEL MORNING DESK BRIEF',
        headline: sitRoom.data?.executive_digest?.active_crisis_count
          ? `${sitRoom.data.executive_digest.active_crisis_count} live crisis playbooks · ${brief.data.top_osint.length} verified field reports`
          : `${brief.data.top_osint.length} grade A–B field reports across ${brief.data.trust_strip.domains_tracked} domains`,
        subtitle: brief.data.top_osint[0]?.headline,
        stats: [
          {
            label: 'Threat posture',
            value: sitRoom.data?.executive_digest?.threat_posture ?? 'CALM',
            tone: sitRoom.data?.executive_digest?.threat_posture === 'CRITICAL' ? 'negative' : 'positive',
          },
          {
            label: 'Verified OSINT (A–B)',
            value: String(brief.data.top_osint.length),
            tone: 'neutral',
          },
          {
            label: 'Elevated hotspots',
            value: String(brief.data.elevated_hotspots.length),
            tone: brief.data.elevated_hotspots.length > 0 ? 'caution' : 'positive',
          },
          {
            label: 'Event scoring',
            value:
              brief.data.trust_strip.score_drift_detected == null
                ? 'Not measured'
                : brief.data.trust_strip.score_drift_detected
                  ? 'Unlike the last 2 weeks'
                  : 'Steady',
            tone: brief.data.trust_strip.score_drift_detected == null ? 'neutral' : brief.data.trust_strip.score_drift_detected ? 'caution' : 'positive',
          },
        ],
        source: 'Sentinel /intel/morning-brief',
      }
    : null;

  const posture = sitRoom.data?.executive_digest?.threat_posture ?? 'CALM';
  const postureTone =
    posture === 'CRITICAL'
      ? 'border-negative/50 bg-negative/15 text-negative'
      : posture === 'ELEVATED'
        ? 'border-caution/50 bg-caution/15 text-caution'
        : posture === 'GUARDED'
          ? 'border-info/50 bg-info/15 text-info'
          : 'border-positive/40 bg-positive/10 text-positive';

  return (
    <div className="space-y-5">
      {/* Segmented Icon Rail + Plain-English Active View Tagline */}
      {!section && (
      <div className="space-y-2.5">
        <div
          role="tablist"
          aria-label="Desk Hub sections"
          className="flex flex-wrap gap-1.5 rounded-lg border border-line bg-inset p-1.5"
        >
          {TABS.map((t) => {
            const Icon = t.icon;
            const active = tab === t.key;
            return (
              <Button variant="ghost"
                key={t.key}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => setTab(t.key)}
                className={`inline-flex cursor-pointer items-center gap-1.5 rounded-md border px-3 py-1.5 text-xs font-medium transition-all ${
                  active
                    ? 'border-line-accent bg-accent-dim text-accent shadow-panel'
                    : 'border-transparent text-ink-dim hover:bg-raised hover:text-ink'
                }`}
              >
                <Icon className="h-3.5 w-3.5 shrink-0" aria-hidden="true" />
                <span>{t.label}</span>
              </Button>
            );
          })}
        </div>
        <p className="text-xs text-ink-dim px-0.5">{activeMeta.tagline}</p>
      </div>
      )}

      {/* 1. MORNING DESK BRIEF */}
      {tab === 'brief' && (
        <div className="space-y-4 fade-in">
          {/* Live Situation Room Lead Banner */}
          <section className="panel-hero p-4 sm:p-5 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex flex-wrap items-center gap-2">
                <span className={`inline-flex items-center gap-1.5 rounded-md border px-2 py-0.5 font-mono text-micro font-semibold ${postureTone}`}>
                  <ShieldAlert className="h-3.5 w-3.5" aria-hidden="true" />
                  <span>POSTURE: {posture}</span>
                </span>
                {sitRoom.data?.macro_regime?.regime && (
                  <span className="font-mono text-xs text-ink-dim">
                    {humanizeSlug(sitRoom.data.macro_regime.regime)}
                    {sitRoom.data.macro_regime.stress_score != null
                      ? ` · stress ${sitRoom.data.macro_regime.stress_score.toFixed(0)}/100`
                      : ''}
                  </span>
                )}
                {sitRoom.data?.data_health?.sensor_coverage_pct != null && (
                  <span className="font-mono text-micro text-ink-mute">
                    · {sitRoom.data.data_health.sensor_coverage_pct.toFixed(0)}% sensors live
                  </span>
                )}
              </div>
              {briefReceipt && <CopyReceiptButton receipt={briefReceipt} compact />}
            </div>

            <div className="flex flex-wrap items-end justify-between gap-3">
              <div className="space-y-1 max-w-3xl">
                <h2 className="font-serif text-2xl sm:text-3xl font-normal text-ink leading-tight">
                  {sitRoom.data?.executive_digest?.active_crisis_count
                    ? `${sitRoom.data.executive_digest.active_crisis_count} active disruption${sitRoom.data.executive_digest.active_crisis_count === 1 ? '' : 's'} right now`
                    : 'No major shipping or geopolitical disruptions right now'}
                </h2>
                {sitRoom.data?.executive_digest?.recommended_actions?.[0] &&
                  !sitRoom.data.executive_digest.recommended_actions[0].includes('No acute multi-domain') && (
                    <p className="text-xs text-ink-dim">{sitRoom.data.executive_digest.recommended_actions[0]}</p>
                  )}
              </div>
              <div className="flex flex-wrap gap-2">
                <Button size="sm" variant="secondary" onClick={() => setTab('blast')}>
                  Check my stocks
                </Button>
                <Button size="sm" variant="outline" onClick={() => setTab('ripple')}>
                  Run a what-if →
                </Button>
              </div>
            </div>
          </section>

          {failedWithout(brief.error, brief.data) ? (
            <PanelError what="the Morning Desk Brief" onRetry={() => void brief.mutate()} />
          ) : !brief.data ? (
            <LoadingLines lines={5} label="Loading Morning Desk Brief" />
          ) : (
            <>
              {/* One line of what the brief is built from, instead of four number tiles. */}
              <p className="text-sm text-ink-dim">
                Built from {brief.data.trust_strip.domains_tracked} live feeds and {brief.data.top_osint.length} official
                {brief.data.top_osint.length === 1 ? ' filing' : ' filings'}.{' '}
                {brief.data.elevated_hotspots.length > 0 ? (
                  <span className="text-caution">
                    {brief.data.elevated_hotspots.length} {brief.data.elevated_hotspots.length === 1 ? 'hotspot is' : 'hotspots are'} running hot.
                  </span>
                ) : (
                  'No hotspot is running hot.'
                )}{' '}
                <span title="Whether Sentinel's own event scores are spread as they were over the last two weeks, checked hourly. This is not about the market.">
                  {brief.data.trust_strip.score_drift_detected == null
                    ? 'Whether events are scoring as usual has not been measured.'
                    : brief.data.trust_strip.score_drift_detected
                      ? 'Events are scoring differently from the last two weeks, so compare scores with care.'
                      : 'Events are scoring much as they did over the last two weeks.'}
                </span>
              </p>

              {/* Avoid a giant blank right column: only split 2-up when hotspots or spillovers have rows */}
              <div
                className={
                  brief.data.elevated_hotspots.length > 0 || brief.data.sector_excitations.length > 0
                    ? 'grid grid-cols-1 lg:grid-cols-2 gap-4 items-start'
                    : 'space-y-4'
                }
              >
                <Card className="p-4 sm:p-5 space-y-3">
                  <div className="flex items-center justify-between gap-2">
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                      Recent primary filings &amp; notices
                    </h3>
                    <span className="text-micro text-ink-mute">Showing latest {Math.min(5, brief.data.top_osint.length)} of {brief.data.top_osint.length}</span>
                  </div>
                  {brief.data.top_osint.length === 0 ? (
                    <div className="rounded-md border border-line bg-inset p-3.5 text-xs text-ink-dim">
                      No new primary filings in this window. Check{' '}
                      <Button variant="link"
                        type="button"
                        onClick={() => setTab('osint')}
                        className="cursor-pointer text-accent hover:underline"
                      >
                        Global OSINT
                      </Button>{' '}
                      for live outage and satellite feeds.
                    </div>
                  ) : (
                    <ul className="space-y-2 text-xs">
                      {brief.data.top_osint.slice(0, 5).map((item, idx) => (
                        <li
                          key={idx}
                          className="rounded-md border border-line/70 bg-inset/60 p-3 space-y-1 transition-colors hover:border-line-strong"
                        >
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <span className="font-mono font-semibold text-accent">
                              {isTickerLike(item.ticker) ? <StockLink ticker={item.ticker} /> : item.ticker}
                            </span>
                            <span className="inline-flex items-center gap-1.5 text-micro font-mono">
                              <span className="rounded border border-positive/30 bg-positive/10 px-1.5 py-0.5 text-positive">
                                {admiraltyWords(item.admiralty_code)}
                              </span>
                              <span className="text-ink-mute">{item.horizon}</span>
                            </span>
                          </div>
                          <div className="text-ink leading-snug">{cleanHeadline(item.headline)}</div>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                {(brief.data.elevated_hotspots.length > 0 || brief.data.sector_excitations.length > 0) && (
                  <Card className="p-4 sm:p-5 space-y-3">
                    <div className="flex items-center justify-between gap-2">
                      <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                        Hotspots &amp; sector spillovers
                      </h3>
                      <Button variant="link"
                        type="button"
                        onClick={() => setTab('ripple')}
                        className="cursor-pointer text-micro text-accent hover:underline"
                      >
                        Simulate fallout →
                      </Button>
                    </div>
                    {brief.data.elevated_hotspots.length > 0 && (
                      <div className="space-y-2">
                        {brief.data.elevated_hotspots.map((h) => (
                          <div key={h.key} className="rounded-md border border-line bg-inset p-2.5 space-y-1.5">
                            <div className="flex items-center justify-between text-xs">
                              <span className="font-semibold text-ink">{h.name}</span>
                              <span className="font-mono font-semibold text-negative">
                                {h.tier} · {h.composite_score}/100
                              </span>
                            </div>
                            <div className="h-1.5 w-full rounded-full bg-raised overflow-hidden">
                              <div
                                className="h-full bg-negative"
                                style={{ width: `${Math.min(100, h.composite_score)}%` }}
                              />
                            </div>
                          </div>
                        ))}
                      </div>
                    )}
                    {brief.data.sector_excitations.length > 0 && (
                      <ul className="space-y-1.5 text-xs">
                        {brief.data.sector_excitations.map((ex, i) => (
                          <li
                            key={i}
                            className="flex items-center justify-between rounded bg-inset px-2.5 py-1.5 text-ink-dim"
                            title={`Cross-sector spillover intensity ${ex.ratio.toFixed(2)}`}
                          >
                            <span className="text-ink">
                              {ex.source} <span className="text-ink-mute">→</span> {ex.target}
                            </span>
                            <span className="font-mono text-accent">
                              {ex.ratio.toFixed(2)} spillover
                            </span>
                          </li>
                        ))}
                      </ul>
                    )}
                  </Card>
                )}
              </div>
            </>
          )}
        </div>
      )}

      {/* 2. MY BLAST RADIUS WATCHLIST */}
      {tab === 'blast' && (
        <div className="space-y-4 fade-in">
          <Card className="p-4 space-y-3">
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="text-micro uppercase tracking-wider text-ink-mute mr-1">Quick baskets</span>
              {BLAST_PRESETS.map((p) => (
                <Button variant="ghost"
                  key={p.label}
                  type="button"
                  onClick={() => {
                    setWatchlistInput(p.tickers);
                    setActiveTickers(parseWatchlistTickers(p.tickers).join(','));
                  }}
                  className="cursor-pointer rounded-md border border-line bg-inset px-2.5 py-1 text-micro font-medium text-ink-dim hover:border-line-accent hover:text-ink"
                >
                  {p.label}
                </Button>
              ))}
            </div>
            <form onSubmit={applyWatchlist} className="flex flex-wrap gap-2">
              <Input
                label="Stocks to scan, separated by commas"
                hideLabel
                size="sm"
                containerClassName="flex-1 min-w-[220px]"
                className="font-mono uppercase"
                value={watchlistInput}
                onChange={(e) => setWatchlistInput(e.target.value)}
                placeholder="NVDA, XOM, TSM, AAPL, LMT"
              />
              <Button type="submit" size="sm" variant="secondary">
                Scan Blast Radius
              </Button>
            </form>
          </Card>

          {failedWithout(blast.error, blast.data) ? (
            <PanelError what="your Blast Radius scan" onRetry={() => void blast.mutate()} />
          ) : !blast.data ? (
            <LoadingLines lines={4} label="Scanning physical factories, shipping lanes, lawsuits, and contracts" />
          ) : (
            <div className="space-y-3">
              {blast.data.concentrated_nodes.length > 0 && (
                <Card className="p-3.5 border-caution/40 bg-caution/10 space-y-2">
                  <div className="text-micro uppercase tracking-wider text-caution font-semibold">
                    Shared single points of failure across your watchlist
                  </div>
                  <div className="flex flex-wrap gap-2">
                    {blast.data.concentrated_nodes.map((cn) => (
                      <span
                        key={cn.node}
                        className="inline-flex flex-wrap items-center gap-1.5 rounded-md border border-line bg-raised px-2.5 py-1 text-xs text-ink"
                      >
                        <span className="font-semibold">{cn.node}:</span>
                        {cn.tickers.map((t) => (
                          <StockLink key={t} ticker={t} />
                        ))}
                      </span>
                    ))}
                  </div>
                </Card>
              )}

              <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
                {blast.data.items.map((item) => (
                  <Card key={item.ticker} className="p-4 space-y-2.5 panel-interactive">
                    <div className="flex items-center justify-between">
                      <span className="font-mono text-sm font-bold text-accent">
                        <StockLink ticker={item.ticker} />
                      </span>
                      <Badge variant={item.exposure_count >= 3 ? 'warning' : 'neutral'}>
                        {item.exposure_count} tracked link{item.exposure_count === 1 ? '' : 's'}
                      </Badge>
                    </div>
                    {item.physical_assets.length > 0 && (
                      <div className="text-xs space-y-1">
                        <div className="text-micro uppercase tracking-wider text-ink-mute">
                          Physical bottlenecks &amp; facilities
                        </div>
                        {item.physical_assets.map((a) => (
                          <div key={a.asset_id} className="flex justify-between gap-2 text-ink-dim">
                            <span className="truncate">
                              {a.name} ({a.iso3})
                            </span>
                            <span className="font-mono shrink-0 text-ink">
                              {a.global_capacity_share_pct}% world cap
                            </span>
                          </div>
                        ))}
                      </div>
                    )}
                    {item.litigation.length > 0 && (
                      <div className="rounded bg-negative/10 border border-negative/30 px-2.5 py-1.5 text-xs text-negative">
                        Federal lawsuits: {item.litigation.length} recent — {item.litigation[0].case_name}
                      </div>
                    )}
                    {item.regulatory_rules.length > 0 && (
                      <div className="rounded bg-caution/10 border border-caution/30 px-2.5 py-1.5 text-xs text-caution">
                        Proposed federal rule: {item.regulatory_rules[0].title}
                      </div>
                    )}
                    {item.federal_contracts.length > 0 && (
                      <div className="rounded bg-positive/10 border border-positive/30 px-2.5 py-1.5 text-xs text-positive">
                        Gov contract: {item.federal_contracts[0].revenue_pct}% of revenue ({item.federal_contracts[0].agency})
                      </div>
                    )}
                    {item.supply_chain.length > 0 && (
                      <div className="flex flex-wrap items-center gap-1.5 text-micro text-ink-mute pt-1 border-t border-line/60">
                        <span>10-K partners:</span>
                        {item.supply_chain.map((s) => (
                          <span key={`${s.ticker}-${s.role}`} className="inline-flex items-center gap-1 rounded bg-inset px-1.5 py-0.5">
                            {isTickerLike(s.ticker) ? <StockLink ticker={s.ticker} /> : s.ticker}
                            <span>({s.role})</span>
                          </span>
                        ))}
                      </div>
                    )}
                  </Card>
                ))}
              </div>
            </div>
          )}

          {/* Cross-Domain Portfolio Chokepoint X-Ray */}
          <PortfolioChokepointRadar initialTickers={activeTickers} />
        </div>
      )}

      {/* 3. WHAT-IF SHOCK RIPPLE SIMULATOR */}
      {tab === 'ripple' && (
        <div className="space-y-5 fade-in">
          <Card className="p-4 sm:p-5 space-y-4">
            <div className="space-y-1">
              <div className="text-micro uppercase tracking-wider font-mono text-accent">
                Physical Infrastructure Node Ripple
              </div>
              <h2 className="font-serif text-xl sm:text-2xl font-normal text-ink">
                If one factory, port, or strait goes offline — who feels it first?
              </h2>
            </div>

            <div className="flex flex-wrap gap-1.5">
              {RIPPLE_PRESETS.map((p) => (
                <Button
                  key={p.id}
                  size="sm"
                  pressed={rippleNode === p.id}
                  variant={rippleNode === p.id ? 'secondary' : 'outline'}
                  onClick={() => setRippleNode(p.id)}
                >
                  {p.label}
                </Button>
              ))}
            </div>

            {failedWithout(ripple.error, ripple.data) ? (
              <PanelError what="the Shock Ripple simulator" onRetry={() => void ripple.mutate()} />
            ) : !ripple.data ? (
              <LoadingLines lines={4} label="Tracing 1st and 2nd-order supply-chain fallout" />
            ) : (
              <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                <div className="rounded-md border border-line bg-inset p-3.5 space-y-2.5">
                  <div className="flex items-center justify-between border-b border-line pb-2">
                    <span className="font-mono text-xs font-semibold text-ink">
                      1st Wave · Direct Hit ({ripple.data.origin.label})
                    </span>
                    <span className="text-micro text-ink-mute">{ripple.data.hop1.length} exposed</span>
                  </div>
                  {ripple.data.commodities.length > 0 && (
                    <div className="flex flex-wrap gap-1.5">
                      {ripple.data.commodities.map((c) => (
                        <span
                          key={c}
                          className="rounded border border-caution/40 bg-caution/10 px-2 py-0.5 font-mono text-micro text-caution"
                        >
                          {c}
                        </span>
                      ))}
                    </div>
                  )}
                  {ripple.data.hop1.length === 0 ? (
                    <p className="text-xs text-ink-mute">No direct 1-hop links stored for this node yet.</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {ripple.data.hop1.map((h, i) => (
                        <li key={i} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                          <span className="font-mono font-semibold text-ink">
                            {isTickerLike(h.target) ? <StockLink ticker={h.target} /> : h.target}
                          </span>
                          <span className="text-ink-dim text-right">{h.basis}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>

                <div className="rounded-md border border-line bg-inset p-3.5 space-y-2.5">
                  <div className="flex items-center justify-between border-b border-line pb-2">
                    <span className="font-mono text-xs font-semibold text-ink">
                      2nd Wave · Suppliers, Customers &amp; Peers
                    </span>
                    <span className="text-micro text-ink-mute">{ripple.data.hop2.length} downstream</span>
                  </div>
                  {ripple.data.hop2.length === 0 ? (
                    <p className="text-xs text-ink-mute">No 2-hop contagion paths stored for this node yet.</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {ripple.data.hop2.map((h, i) => (
                        <li key={i} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                          <span className="inline-flex items-center gap-1 font-mono text-ink">
                            <span>{h.via}</span>
                            <ArrowRight className="h-3 w-3 text-ink-mute" aria-hidden="true" />
                            <span className="font-semibold text-accent">
                              {isTickerLike(h.target) ? <StockLink ticker={h.target} /> : h.target}
                            </span>
                          </span>
                          <span className="text-ink-dim text-right">{h.basis}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
              </div>
            )}
          </Card>

          {/* Interactive 3-Hop Severity-Slider Contagion Simulator */}
          <ShockSimulator />
        </div>
      )}

      {/* 4. PER-TICKER UNIFIED TIMELINE */}
      {tab === 'timeline' && (
        <div className="space-y-4 fade-in">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <form onSubmit={applyTicker} className="flex items-center gap-2">
              <Input
                label="Stock for the timeline"
                hideLabel
                size="sm"
                containerClassName="w-36"
                className="font-mono uppercase"
                value={timelineInput}
                onChange={(e) => setTimelineInput(e.target.value)}
                placeholder="NVDA"
              />
              <Button type="submit" size="sm" variant="secondary">
                Inspect stock
              </Button>
            </form>
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="text-micro uppercase tracking-wider text-ink-mute">Quick jump</span>
              {POPULAR_TICKERS.map((sym) => (
                <Button variant="ghost"
                  key={sym}
                  type="button"
                  onClick={() => {
                    setTimelineInput(sym);
                    setActiveTicker(sym);
                  }}
                  className={`cursor-pointer rounded-md border px-2 py-0.5 font-mono text-micro transition-colors ${
                    activeTicker === sym
                      ? 'border-line-accent bg-accent-dim text-accent font-semibold'
                      : 'border-line bg-inset text-ink-dim hover:border-line-strong hover:text-ink'
                  }`}
                >
                  {sym}
                </Button>
              ))}
            </div>
          </div>

          {/* Full Visual Multi-Domain Signal Header + 90D Kalman Price Chart */}
          <StockIntelHeader ticker={activeTicker} />

          {stockSignals.data && stockSignals.data.event_stack?.pills?.length > 0 && (
            <Card className="p-3.5 flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-1.5 text-micro uppercase tracking-wider text-ink-mute">
                <Sparkles className="h-3.5 w-3.5 text-accent" aria-hidden="true" />
                <span>Active event stack</span>
              </div>
              <div className="flex flex-wrap gap-1.5">
                {stockSignals.data.event_stack.pills.map((p) => (
                  <Badge
                    key={p.label}
                    variant={
                      p.tone === 'positive'
                        ? 'success'
                        : p.tone === 'negative'
                          ? 'anomaly'
                          : p.tone === 'warning'
                            ? 'warning'
                            : 'neutral'
                    }
                  >
                    {p.label}: {p.value}
                  </Badge>
                ))}
              </div>
            </Card>
          )}

          {failedWithout(timeline.error, timeline.data) ? (
            <PanelError what={`the timeline for ${activeTicker}`} onRetry={() => void timeline.mutate()} />
          ) : !timeline.data ? (
            <LoadingLines lines={4} label="Loading verified events and records" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 sm:p-5 space-y-3">
                <div className="flex items-center justify-between gap-2">
                  <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                    {timeline.data.ticker} Verified Events Log
                  </h3>
                  <StockLink ticker={timeline.data.ticker} className="text-micro text-accent hover:underline" />
                </div>
                {timeline.data.markers.length === 0 ? (
                  <p className="rounded-md border border-line bg-inset p-3 text-xs text-ink-dim">
                    No recent SEC filings, federal lawsuits, rules, or verified OSINT events for {timeline.data.ticker}.
                  </p>
                ) : (
                  <ul className="space-y-2.5 text-xs">
                    {timeline.data.markers.map((m, idx) => (
                      <li key={idx} className="border-b border-line/60 pb-2.5 last:border-none">
                        <div className="flex items-center justify-between text-micro text-ink-mute">
                          <span>
                            {m.day} · {categoryLabel(m.kind)}
                          </span>
                          <span className="font-mono text-positive">{admiraltyWords(m.admiralty_code)}</span>
                        </div>
                        <div className="text-ink mt-0.5 leading-snug">{m.headline}</div>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>
              <SourceFacts ticker={timeline.data.ticker} />
            </div>
          )}
        </div>
      )}

      {/* 5. LIVE ENERGY & FREIGHT STRESS */}
      {tab === 'energy' && (
        <div className="space-y-4 fade-in">
          {failedWithout(energy.error, energy.data) ? (
            <PanelError what="the Energy & Freight dashboard" onRetry={() => void energy.mutate()} />
          ) : !energy.data ? (
            <LoadingLines lines={5} label="Loading global maritime chokepoints and thermal alerts" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 sm:p-5 space-y-3">
                <div className="flex items-center justify-between gap-2">
                  <div>
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                      Global Shipping Chokepoints
                    </h3>
                    <p className="text-micro text-ink-mute">
                      Ship counts from IMF PortWatch against traffic before each crisis. The bar shows the last 30 days only. PortWatch misses
                      ships that switch off their signal, so Hormuz is busier than it shows.
                    </p>
                  </div>
                  <Badge variant={chokepointsDown > 0 ? 'warning' : 'neutral'}>{chokepointsDown} below normal or falling</Badge>
                </div>
                {energy.data.chokepoints.length === 0 ? (
                  <p className="text-xs text-ink-mute">Waiting for the next IMF PortWatch shipping poll.</p>
                ) : (
                  <ul className="space-y-2.5 text-xs">
                    {energy.data.chokepoints.map((c) => {
                      const z = c.transit_z_30d;
                      const mag = z == null ? 0 : Math.min(100, (Math.abs(z) / 3) * 100);
                      const isDrop = c.direction === 'drop' || (z != null && z <= -1.2);
                      const isSurge = c.direction === 'surge' || (z != null && z >= 1.2);
                      const words = chokepointWords(c);
                      return (
                        <li key={c.chokepoint} className="rounded-md border border-line/70 bg-inset p-2.5 space-y-1.5">
                          <div className="flex items-center justify-between gap-2">
                            {c.place ? (
                              <Link href={`/places/${c.place}`} className="font-semibold capitalize text-ink underline decoration-line-strong underline-offset-2 hover:text-accent">
                                {c.chokepoint.replaceAll('_', ' ')}
                              </Link>
                            ) : (
                              <span className="font-semibold capitalize text-ink">{c.chokepoint.replaceAll('_', ' ')}</span>
                            )}
                            <span
                              className={`font-mono text-micro ${
                                words.tone === 'bad' ? 'text-negative font-semibold' : words.tone === 'watch' ? 'text-caution font-semibold' : 'text-ink-dim'
                              }`}
                            >
                              {words.text}
                            </span>
                          </div>
                          <div className="flex items-center gap-0.5 h-1.5 w-full">
                            <div className="flex-1 flex justify-end rounded-l-full bg-raised overflow-hidden h-full">
                              {z != null && z < 0 && (
                                <div className={isDrop ? 'h-full bg-negative' : 'h-full bg-ink-mute/60'} style={{ width: `${mag}%` }} />
                              )}
                            </div>
                            <div className="w-0.5 h-2.5 bg-line-strong" />
                            <div className="flex-1 rounded-r-full bg-raised overflow-hidden h-full">
                              {z != null && z > 0 && (
                                <div className={isSurge ? 'h-full bg-caution' : 'h-full bg-positive/60'} style={{ width: `${mag}%` }} />
                              )}
                            </div>
                          </div>
                        </li>
                      );
                    })}
                  </ul>
                )}
              </Card>

              <Card className="p-4 sm:p-5 space-y-3">
                <div className="flex items-center justify-between gap-2">
                  <div>
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                      Satellite Refinery &amp; LNG Fire Watch
                    </h3>
                    <p className="text-micro text-ink-mute">NASA FIRMS thermal anomalies excluding routine gas flares</p>
                  </div>
                  <Badge variant={energy.data.thermal_alert_count > 0 ? 'anomaly' : 'success'}>
                    {energy.data.thermal_alert_count} alert{energy.data.thermal_alert_count === 1 ? '' : 's'}
                  </Badge>
                </div>
                {energy.data.thermal_alerts.length > 0 ? (
                  <ul className="space-y-2 text-xs">
                    {energy.data.thermal_alerts.map((t, i) => (
                      <li key={i} className="rounded-md border border-negative/40 bg-negative/10 p-2.5 text-negative">
                        <span className="font-mono font-semibold mr-1.5">[{t.reliability_grade}]</span>
                        <span>{t.headline}</span>
                      </li>
                    ))}
                  </ul>
                ) : (
                  <div className="rounded-md border border-positive/30 bg-positive/10 p-3 text-xs text-positive">
                    All clear — zero abnormal refinery or LNG terminal thermal events in the last 14 days.
                  </div>
                )}
                <div className="rounded-md border border-line bg-inset p-3 space-y-2">
                  <div className="text-micro uppercase tracking-wider text-ink-mute">
                    Monitored global energy footprint ({energy.data.energy_assets.length} sites)
                  </div>
                  <div className="flex flex-wrap gap-1.5">
                    {energy.data.exposed_commodities.map((c) => (
                      <span
                        key={c}
                        className="rounded border border-line bg-raised px-2 py-0.5 font-mono text-micro text-ink-dim"
                      >
                        {c}
                      </span>
                    ))}
                  </div>
                </div>
              </Card>
            </div>
          )}
          <MacroExpansionStrip />
          <RiskRadarPanel />
        </div>
      )}

      {/* 6. CONGRESSIONAL & REGULATORY CATALYST CALENDAR */}
      {tab === 'catalysts' && (
        <div className="space-y-4 fade-in">
          <div className="flex flex-wrap items-center gap-1.5">
            {([
              ['all', 'All events'],
              ['regulatory', 'Federal Register'],
              ['legal', 'Lawsuits & SEC'],
              ['macro', 'Contracts & Macro'],
            ] as const).map(([id, label]) => (
              <Button variant="ghost"
                key={id}
                type="button"
                onClick={() => setCatalystFilter(id)}
                className={`cursor-pointer rounded-md border px-2.5 py-1 text-xs font-medium transition-colors ${
                  catalystFilter === id
                    ? 'border-line-accent bg-accent-dim text-accent'
                    : 'border-line bg-inset text-ink-dim hover:text-ink'
                }`}
              >
                {label}
              </Button>
            ))}
          </div>

          {failedWithout(catalysts.error, catalysts.data) ? (
            <PanelError what="the Catalyst Calendar" onRetry={() => void catalysts.mutate()} />
          ) : !catalysts.data ? (
            <LoadingLines lines={5} label="Loading upcoming catalysts and filings" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 sm:p-5 space-y-3">
                <div className="flex items-center justify-between">
                  <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                    Coming Up ({catalysts.data.upcoming_count})
                  </h3>
                  <span className="text-micro text-ink-mute">Scheduled rules &amp; deadlines</span>
                </div>
                {catalysts.data.upcoming.length === 0 ? (
                  <p className="text-xs text-ink-mute">No upcoming Federal Register or macro catalysts scheduled.</p>
                ) : (
                  <ul className="space-y-2.5 text-xs">
                    {catalysts.data.upcoming.map((c, i) => {
                      const rel = daysLabel(c.date);
                      return (
                        <li key={i} className="rounded-md border border-line/70 bg-inset/60 p-2.5 space-y-1">
                          <div className="flex items-center justify-between gap-2 text-micro">
                            <span className="font-mono text-accent font-semibold">
                              {c.date}
                              {rel ? ` · ${rel}` : ''}
                            </span>
                            <span className="text-ink-mute">
                              {categoryLabel(c.category)} · {c.admiralty_code}
                            </span>
                          </div>
                          <div className="text-ink leading-snug">{c.title}</div>
                        </li>
                      );
                    })}
                  </ul>
                )}
              </Card>

              <Card className="p-4 sm:p-5 space-y-3">
                <div className="flex items-center justify-between">
                  <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                    Recent Actions ({filteredRecentCatalysts.length})
                  </h3>
                  <span className="text-micro text-ink-mute">Last 30 days</span>
                </div>
                {filteredRecentCatalysts.length === 0 ? (
                  <p className="text-xs text-ink-mute">No recent actions matching this filter.</p>
                ) : (
                  <ul className="space-y-2.5 text-xs">
                    {filteredRecentCatalysts.map((c, i) => (
                      <li key={i} className="rounded-md border border-line/70 bg-inset/60 p-2.5 space-y-1">
                        <div className="flex flex-wrap items-center justify-between gap-2 text-micro text-ink-mute">
                          <span className="font-mono">{c.date}</span>
                          <div className="flex flex-wrap items-center gap-1.5">
                            <span>{categoryLabel(c.category)}</span>
                            {c.tickers.slice(0, 4).map((t) => (
                              <StockLink key={t} ticker={t} />
                            ))}
                          </div>
                        </div>
                        <div className="text-ink leading-snug">{c.title}</div>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>
            </div>
          )}
        </div>
      )}

      {/* 7. RECEIPTS & TRACK RECORD */}
      {tab === 'receipts' && (
        <div className="space-y-4 fade-in">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <p className="text-xs text-ink-dim">
              Showing only agents and signal families with enough closed outcomes to judge fairly.
            </p>
            <Button
              size="sm"
              pressed={includeContext}
              variant={includeContext ? 'secondary' : 'outline'}
              onClick={() => setIncludeContext((v) => !v)}
            >
              {includeContext ? 'Hiding nothing (including unproven)' : 'Show unproven & trial families too'}
            </Button>
          </div>

          {failedWithout(receipts.error, receipts.data) ? (
            <PanelError what="the Track Record receipts" onRetry={() => void receipts.mutate()} />
          ) : !receipts.data ? (
            <LoadingLines lines={4} label="Loading graded agent scorecards and pattern hit rates" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 sm:p-5 space-y-3">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                  Agent Scorecards ({receipts.data.agents.length})
                </h3>
                {receipts.data.agents.length === 0 ? (
                  <p className="text-xs text-ink-mute">
                    No agents have cleared the current standing threshold yet. Toggle unproven families to inspect early runs.
                  </p>
                ) : (
                  <ul className="space-y-2.5 text-xs">
                    {receipts.data.agents.map((a) => {
                      const pct = a.accuracy == null ? 0 : Math.max(0, Math.min(100, a.accuracy * 100));
                      return (
                        <li key={a.agent_name} className="space-y-1">
                          <div className="flex items-center justify-between gap-2">
                            <span className="font-semibold text-ink">{humanizeSlug(a.agent_name)}</span>
                            <div className="flex items-center gap-2 font-mono text-micro">
                              <span className="text-ink-mute">{a.resolved} graded</span>
                              <span className={pct >= 55 ? 'text-positive font-semibold' : 'text-ink-dim'}>
                                {a.accuracy == null ? '—' : formatPercent(a.accuracy, { from: 'ratio', decimals: 0 })}
                              </span>
                              <Badge variant={standingBadgeVariant(a.standing)}>{humanizeSlug(a.standing)}</Badge>
                            </div>
                          </div>
                          <div className="h-1.5 w-full rounded-full bg-inset overflow-hidden">
                            <div
                              className={pct >= 55 ? 'h-full bg-positive' : pct >= 48 ? 'h-full bg-accent' : 'h-full bg-negative'}
                              style={{ width: `${pct}%` }}
                            />
                          </div>
                        </li>
                      );
                    })}
                  </ul>
                )}
              </Card>

              <Card className="p-4 sm:p-5 space-y-3">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                  Pattern Follow-Up Hit Rates ({receipts.data.patterns.length})
                </h3>
                {receipts.data.patterns.length === 0 ? (
                  <p className="text-xs text-ink-mute">No graded pattern follow-ups yet.</p>
                ) : (
                  <ul className="space-y-2.5 text-xs">
                    {receipts.data.patterns.map((p, idx) => {
                      const pct = p.hit_rate == null ? 0 : Math.max(0, Math.min(100, p.hit_rate * 100));
                      return (
                        <li key={idx} className="space-y-1">
                          <div className="flex items-center justify-between gap-2">
                            <span className="text-ink font-medium">
                              {humanizeSlug(p.family)}{' '}
                              <span className="text-micro text-ink-mute">({p.sessions}d hold)</span>
                            </span>
                            <span className="font-mono text-micro text-ink-dim">
                              {p.held}/{p.n} ({p.hit_rate == null ? '—' : formatPercent(p.hit_rate, { from: 'ratio', decimals: 0 })})
                            </span>
                          </div>
                          <div className="h-1.5 w-full rounded-full bg-inset overflow-hidden">
                            <div
                              className={pct >= 55 ? 'h-full bg-positive' : 'h-full bg-accent/70'}
                              style={{ width: `${pct}%` }}
                            />
                          </div>
                        </li>
                      );
                    })}
                  </ul>
                )}
              </Card>
            </div>
          )}
        </div>
      )}

      {/* 8. GLOBAL OSINT FEEDS + SOLAR-STORM EW CONFOUNDER */}
      {tab === 'osint' && (
        <div className="space-y-4 fade-in">
          {failedWithout(osintFeeds.error, osintFeeds.data) ? (
            <PanelError what="Global OSINT Feeds" onRetry={() => void osintFeeds.mutate()} />
          ) : !osintFeeds.data ? (
            <LoadingLines lines={5} label="Loading space weather, GPS jamming, outages, and natural hazards" />
          ) : (
            <>
              <Card className="p-4 sm:p-5 space-y-3">
                <div className="flex flex-wrap items-start justify-between gap-3">
                  <div className="space-y-1">
                    <div className="text-micro uppercase tracking-wider font-mono text-accent">
                      NOAA Space Weather vs. Electronic Warfare Check
                    </div>
                    <h2 className="font-serif text-xl font-normal text-ink">
                      {feedProblem(osintFeeds.data, 'swpc')
                        ? 'Space weather was not read, so GPS trouble can\'t be told apart from a solar storm'
                        : osintFeeds.data.space_weather.geomagnetic_gnss_interference
                        ? 'Solar storm active — treat GPS glitches as natural interference first'
                        : 'Quiet sun — widespread GPS jamming points to deliberate electronic warfare'}
                    </h2>
                  </div>
                  <div className="flex flex-wrap items-center gap-2">
                    <Badge variant={feedProblem(osintFeeds.data, 'swpc') ? 'neutral' : osintFeeds.data.space_weather.geomagnetic_gnss_interference ? 'warning' : 'success'}>
                      {feedProblem(osintFeeds.data, 'swpc') ? 'Space weather not read' : osintFeeds.data.space_weather.geomagnetic_gnss_interference ? 'Solar confounder active' : 'Quiet sun baseline'}
                    </Badge>
                    <Badge variant={osintFeeds.data.gpsjam.red_count > 5 ? 'anomaly' : 'neutral'}>
                      {feedProblem(osintFeeds.data, 'gpsjam')
                        ? 'GPSJam: not read'
                        : `GPSJam: ${osintFeeds.data.gpsjam.red_count} severe · ${osintFeeds.data.gpsjam.yellow_count} moderate`}
                    </Badge>
                  </div>
                </div>

                <div className="space-y-1.5">
                  <ScaleMeter label="Geomagnetic storm" code="G" level={osintFeeds.data.space_weather.scales.G} max={5} />
                  <ScaleMeter label="Radio blackout" code="R" level={osintFeeds.data.space_weather.scales.R} max={5} />
                  <ScaleMeter label="Solar radiation" code="S" level={osintFeeds.data.space_weather.scales.S} max={5} />
                  {osintFeeds.data.space_weather.kp.latest_kp != null && (
                    <ScaleMeter label="Planetary Kp index" code="Kp" level={osintFeeds.data.space_weather.kp.latest_kp} max={9} />
                  )}
                </div>
              </Card>

              <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                <Card className="p-4 space-y-2.5">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">Internet Blackouts (IODA)</h3>
                    <span className="text-micro font-mono text-ink-mute">{osintFeeds.data.counts.ioda ?? 'not read'}{osintFeeds.data.counts.ioda != null && ' alerts'}</span>
                  </div>
                  {osintFeeds.data.ioda_outages.length === 0 ? (
                    <p className="text-xs text-ink-mute">{feedProblem(osintFeeds.data, 'ioda') ?? 'No major national internet outages in the last 24 hours.'}</p>
                  ) : (
                    <ul className="space-y-2 text-xs">
                      {osintFeeds.data.ioda_outages.slice(0, 8).map((o, idx) => (
                        <li key={idx} className="space-y-1 border-b border-line/50 pb-2 last:border-none">
                          <div className="flex justify-between gap-2">
                            <span className="text-ink font-semibold">
                              {o.entity_name} ({o.entity_code})
                            </span>
                            <span className="font-mono text-caution">
                              {o.level} · {o.datasource}
                              {o.drop_pct != null ? ` · -${o.drop_pct}%` : ''}
                            </span>
                          </div>
                          {o.drop_pct != null && (
                            <div className="h-1 w-full rounded-full bg-inset overflow-hidden">
                              <div className="h-full bg-caution" style={{ width: `${Math.min(100, Math.abs(o.drop_pct))}%` }} />
                            </div>
                          )}
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                <Card className="p-4 space-y-2.5">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">Global Disasters (GDACS &amp; UN)</h3>
                    <span className="text-micro font-mono text-ink-mute">
                      GDACS: {osintFeeds.data.counts.gdacs ?? 'not read'} · UN: {osintFeeds.data.counts.reliefweb ?? 'not read'}
                    </span>
                  </div>
                  {osintFeeds.data.gdacs_disasters.length === 0 && osintFeeds.data.reliefweb_disasters.length === 0 ? (
                    <p className="text-xs text-ink-mute">{feedProblem(osintFeeds.data, 'gdacs') ?? 'No orange or red disasters reported by GDACS.'}</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {osintFeeds.data.gdacs_disasters.slice(0, 5).map((g, idx) => (
                        <li key={`g-${idx}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                          <span className="text-ink">
                            {g.event_label}: {g.name}
                          </span>
                          <Badge variant={g.alert_level === 'red' ? 'anomaly' : 'warning'}>{g.alert_level}</Badge>
                        </li>
                      ))}
                      {osintFeeds.data.reliefweb_disasters.slice(0, 4).map((r, idx) => (
                        <li key={`rw-${idx}`} className="flex items-center justify-between gap-2 border-b border-line/50 pb-1.5 last:border-none">
                          <span className="text-ink-dim">{r.name}</span>
                          <span className="font-mono text-micro text-ink-mute shrink-0">{r.countries.slice(0, 2).join(', ')}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                <Card className="p-4 space-y-2.5">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">GPS Jamming Zones (Aircraft Reports)</h3>
                    <span className="text-micro font-mono text-ink-mute">{osintFeeds.data.gpsjam.date || 'pending'}</span>
                  </div>
                  {osintFeeds.data.gpsjam.elevated_hexes.length === 0 ? (
                    <p className="text-xs text-ink-mute">{feedProblem(osintFeeds.data, 'gpsjam') ?? 'No cell showed raised GPS interference.'}</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {osintFeeds.data.gpsjam.elevated_hexes.slice(0, 8).map((h) => (
                        // The zone is a map cell (H3) with no place name in the feed, so the share of flights hit
                        // carries the row and the cell id sits in the tooltip for anyone looking it up on gpsjam.org.
                        <li key={h.h3_index} className="space-y-0.5" title={`Map cell ${h.h3_index}`}>
                          <div className="flex justify-between gap-2">
                            <span className="text-ink-dim">
                              {h.bad_aircraft} of {h.total_aircraft} flights reported bad GPS
                            </span>
                            <span className={`font-mono ${h.tier === 'red' ? 'text-negative' : 'text-caution'}`}>
                              {formatNumber(h.bad_pct, { decimals: 0 })}%
                            </span>
                          </div>
                          <div className="h-1 w-full overflow-hidden rounded-full bg-inset">
                            <div
                              className={`h-full ${h.tier === 'red' ? 'bg-negative' : 'bg-caution'}`}
                              style={{ width: `${Math.min(100, Math.max(0, h.bad_pct))}%` }}
                            />
                          </div>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                <Card className="p-4 space-y-2.5">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">Active Natural Events (NASA EONET)</h3>
                    <span className="text-micro font-mono text-ink-mute">{osintFeeds.data.counts.eonet ?? 'not read'}{osintFeeds.data.counts.eonet != null && ' open'}</span>
                  </div>
                  {osintFeeds.data.eonet_events.length === 0 ? (
                    <p className="text-xs text-ink-mute">{feedProblem(osintFeeds.data, 'eonet') ?? 'No open wildfires, storms or volcanoes.'}</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {/* One storm is reported as many events (one per track point), so they are grouped by name. */}
                      {eventsByTitle(osintFeeds.data.eonet_events).slice(0, 8).map((e) => (
                        <li key={e.title} className="flex justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                          <span className="text-ink">
                            {e.title}
                            {e.count > 1 && <span className="ml-1 text-ink-mute">({e.count} reports)</span>}
                          </span>
                          <span className="text-micro text-ink-mute shrink-0">{e.categories.join(', ')}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>
              </div>
            </>
          )}
        </div>
      )}

      {/* 9. CORPORATE OSINT & WATCHLIGHT CIVIC ACCOUNTABILITY */}
      {tab === 'civic' && (
        <div className="space-y-5 fade-in">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <form
              onSubmit={(e) => {
                e.preventDefault();
                const clean = civicTickerInput.trim().toUpperCase().replace(/[^A-Z0-9.]/g, '');
                if (clean) setActiveCivicTicker(clean);
              }}
              className="flex flex-wrap items-center gap-2"
            >
              <Input
                label="Stock for the dossier"
                hideLabel
                size="sm"
                containerClassName="w-48"
                className="font-mono uppercase"
                type="text"
                value={civicTickerInput}
                onChange={(e) => setCivicTickerInput(e.target.value)}
                placeholder="Ticker (e.g. AXON, PLTR)"
              />
              <Button type="submit" size="sm" variant="secondary">
                Inspect Dossier
              </Button>
            </form>
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="text-micro uppercase tracking-wider text-ink-mute">Quick lookup</span>
              {['AXON', 'PLTR', 'MSI', 'XOM', 'NVDA', 'LMT'].map((sym) => (
                <Button variant="ghost"
                  key={sym}
                  type="button"
                  onClick={() => {
                    setCivicTickerInput(sym);
                    setActiveCivicTicker(sym);
                  }}
                  className={`cursor-pointer rounded-md border px-2 py-0.5 font-mono text-micro transition-colors ${
                    activeCivicTicker === sym
                      ? 'border-civic/50 bg-civic-dim text-civic font-semibold'
                      : 'border-line bg-inset text-ink-dim hover:text-ink'
                  }`}
                >
                  {sym}
                </Button>
              ))}
            </div>
          </div>

          <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
            <Card className="p-4 sm:p-5 space-y-3">
              <div className="flex items-center justify-between gap-2">
                <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                  Multi-Front Pressure Dossier (<StockLink ticker={activeCivicTicker} />)
                </h3>
                {civicDossier.data && (
                  <span className="font-mono text-sm font-semibold text-ink">
                    {civicDossier.data.profile.pressure_score}/100
                  </span>
                )}
              </div>
              {failedWithout(civicDossier.error, civicDossier.data) ? (
                <PanelError what="the Corporate OSINT Dossier" onRetry={() => void civicDossier.mutate()} />
              ) : !civicDossier.data ? (
                <LoadingLines lines={4} label="Loading Corporate Pressure Dossier" />
              ) : (
                <div className="space-y-3 text-xs">
                  <div className="h-2 w-full rounded-full bg-inset overflow-hidden">
                    <div
                      className={
                        civicDossier.data.profile.pressure_score >= 60
                          ? 'h-full bg-negative'
                          : civicDossier.data.profile.pressure_score >= 30
                            ? 'h-full bg-caution'
                            : 'h-full bg-positive'
                      }
                      style={{ width: `${Math.min(100, civicDossier.data.profile.pressure_score)}%` }}
                    />
                  </div>
                  <div className="flex flex-wrap items-center gap-2">
                    <Badge
                      variant={
                        civicDossier.data.profile.sanctions.legally_sanctioned
                          ? 'anomaly'
                          : civicDossier.data.profile.sanctions.highest_tier === 'linked'
                            ? 'warning'
                            : 'success'
                      }
                    >
                      Sanctions: {humanizeSlug(civicDossier.data.profile.sanctions.highest_tier)}
                    </Badge>
                    <Badge variant="neutral">
                      {civicDossier.data.profile.converging_fronts_count} converging pressure front
                      {civicDossier.data.profile.converging_fronts_count === 1 ? '' : 's'}
                    </Badge>
                  </div>
                  {civicDossier.data.profile.highlights.length === 0 ? (
                    <p className="text-ink-mute">
                      Clean slate — no adverse federal lawsuits, SEC enforcement, proposed rules, or sanctions hits recorded.
                    </p>
                  ) : (
                    <ul className="space-y-1.5 text-ink-dim list-disc pl-4">
                      {civicDossier.data.profile.highlights.map((h, i) => (
                        <li key={i}>{h}</li>
                      ))}
                    </ul>
                  )}
                </div>
              )}
            </Card>

            <Card className="p-4 sm:p-5 space-y-3">
              <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
                Watchlight Mapped Surveillance Growth
              </h3>
              {failedWithout(civicGrowth.error, civicGrowth.data) ? (
                <PanelError what="Watchlight device growth" onRetry={() => void civicGrowth.mutate()} />
              ) : !civicGrowth.data ? (
                <LoadingLines lines={4} label="Loading Watchlight mapped device velocity" />
              ) : (
                <div className="space-y-2.5 text-xs">
                  <p className="text-sm text-ink-dim">
                    <span className="font-mono text-ink">{formatNumber(civicGrowth.data.active, { decimals: 0 })}</span> mapped
                    devices are still up and{' '}
                    <span className="font-mono">{formatNumber(civicGrowth.data.stale_or_removed, { decimals: 0 })}</span> have been
                    removed or gone quiet, so{' '}
                    <span className="font-mono text-civic">
                      {formatPercent(civicGrowth.data.retention_rate, { from: 'ratio', decimals: 1 })}
                    </span>{' '}
                    of what was mapped is still there.
                  </p>
                  <ul className="space-y-1">
                    {civicGrowth.data.top_manufacturers.slice(0, 6).map((m) => (
                      <li key={m.manufacturer} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                        <Button variant="link" onClick={() => setVendor(m.manufacturer)} className="text-ink hover:text-civic">
                          {m.manufacturer}
                        </Button>
                        <span className="font-mono text-ink-dim">
                          {formatNumber(m.active, { decimals: 0 })} active / {formatNumber(m.stale_or_removed, { decimals: 0 })} stale
                        </span>
                      </li>
                    ))}
                  </ul>
                </div>
              )}
            </Card>
          </div>

          {vendor && <VendorFootprint vendor={vendor} />}

          {/* Full Surveillance Vendor Bridge + Local Agency A-F Scorecard */}
          {/* On /money the page already shows this bridge above, so a section shows it only inside the full hub. */}
          {!section && <SurveillanceAlphaBridge />}

          <Card className="p-4 sm:p-5 space-y-3">
            <h3 className="text-xs font-semibold uppercase tracking-wider text-ink">
              Companies Under Multi-Front Regulatory &amp; Legal Pressure
            </h3>
            {failedWithout(civicLeaders.error, civicLeaders.data) ? (
              <PanelError what="the Corporate OSINT Leaderboard" onRetry={() => void civicLeaders.mutate()} />
            ) : !civicLeaders.data ? (
              <LoadingLines lines={4} label="Loading multi-front pressure leaderboard" />
            ) : civicLeaders.data.leaders.length === 0 ? (
              <p className="text-xs text-ink-mute">No multi-front corporate pressure records ingested yet.</p>
            ) : (
              <ul className="space-y-1.5 text-xs">
                {civicLeaders.data.leaders.map((l) => (
                  <li
                    key={l.ticker}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-line/60 bg-inset/50 px-3 py-2"
                  >
                    <div className="flex items-center gap-2">
                      <StockLink ticker={l.ticker} />
                      <Button variant="ghost"
                        type="button"
                        onClick={() => {
                          setCivicTickerInput(l.ticker);
                          setActiveCivicTicker(l.ticker);
                        }}
                        className="cursor-pointer text-micro text-ink-mute hover:text-accent"
                      >
                        Load dossier →
                      </Button>
                    </div>
                    <span className="font-mono text-micro text-ink-dim">
                      {l.converging_fronts} fronts · {l.dockets} lawsuits · {l.sec_enforcements} SEC · {l.federal_rules} rules · {l.lobbying_spikes} lobby spikes
                    </span>
                  </li>
                ))}
              </ul>
            )}
          </Card>
        </div>
      )}
    </div>
  );
}
