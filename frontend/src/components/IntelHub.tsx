'use client';

import React, { useState } from 'react';
import useSWR from 'swr';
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
} from '../lib/intelHub';
import SourceFacts from './SourceFacts';
import { Card } from './ui/Card';
import { Badge } from './ui/Badge';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

const TABS: Array<{ key: HubTab; label: string }> = [
  { key: 'brief', label: 'Morning Brief' },
  { key: 'blast', label: 'My Blast Radius' },
  { key: 'ripple', label: 'What-If Ripple' },
  { key: 'timeline', label: 'Ticker Timeline' },
  { key: 'energy', label: 'Energy & Freight' },
  { key: 'catalysts', label: 'Catalyst Calendar' },
  { key: 'receipts', label: 'Receipts & Track Record' },
  { key: 'osint', label: 'Global OSINT' },
  { key: 'civic', label: 'Corporate & Civic' },
];

export default function IntelHub() {
  const [tab, setTab] = useState<HubTab>('brief');
  const [watchlistInput, setWatchlistInput] = useState('NVDA, XOM, TSM, AAPL, LMT');
  const [activeTickers, setActiveTickers] = useState('NVDA,XOM,TSM,AAPL,LMT');
  const [rippleNode, setRippleNode] = useState('fab:tsmc_hsinchu');
  const [timelineInput, setTimelineInput] = useState('NVDA');
  const [activeTicker, setActiveTicker] = useState('NVDA');
  const [civicTickerInput, setCivicTickerInput] = useState('NVDA');
  const [activeCivicTicker, setActiveCivicTicker] = useState('NVDA');
  const [includeContext, setIncludeContext] = useState(false);

  const brief = useSWR<MorningBriefResponse>(tab === 'brief' ? '/api/v1/intel/morning-brief' : null, fetcher);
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
  const catalysts = useSWR<CatalystCalendarResponse>(tab === 'catalysts' ? '/api/v1/intel/catalysts' : null, fetcher);
  const receipts = useSWR<ReceiptsResponse>(
    tab === 'receipts' ? `/api/v1/intel/receipts?include_context=${includeContext}` : null,
    fetcher,
  );
  const osintFeeds = useSWR<OsintFeedsResponse>(
    tab === 'osint' ? '/api/v1/intel/osint-feeds' : null,
    fetcher,
  );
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
  const civicGrowth = useSWR<CivicGrowthResponse>(
    tab === 'civic' ? '/api/v1/civic/growth' : null,
    fetcher,
  );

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

  return (
    <div className="space-y-4">
      {/* Sub-navigation tabs */}
      <div className="flex flex-wrap gap-1.5 border-b border-line pb-3">
        {TABS.map((t) => (
          <button
            key={t.key}
            type="button"
            onClick={() => setTab(t.key)}
            className={`px-3 py-1.5 rounded-md text-xs font-semibold border transition-colors cursor-pointer ${
              tab === t.key
                ? 'bg-accent/15 text-accent border-accent/40'
                : 'bg-raised text-ink-dim border-line hover:text-ink'
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>

      {/* 1. MORNING DESK BRIEF */}
      {tab === 'brief' && (
        <div className="space-y-4">
          {failedWithout(brief.error, brief.data) ? (
            <PanelError what="the Morning Desk Brief" onRetry={() => void brief.mutate()} />
          ) : !brief.data ? (
            <LoadingLines lines={5} label="Loading Morning Desk Brief" />
          ) : (
            <>
              <Card className="p-4 flex flex-wrap items-center justify-between gap-3">
                <div>
                  <div className="text-micro uppercase tracking-wider text-ink-mute">System Trust Strip</div>
                  <div className="text-xs text-ink mt-0.5">
                    Domains tracked: <span className="font-mono font-bold">{brief.data.trust_strip.domains_tracked}</span>
                    {' · '}
                    CUSUM drift:{' '}
                    <span className={brief.data.trust_strip.cusum_drift_detected ? 'text-caution font-bold' : 'text-positive font-bold'}>
                      {brief.data.trust_strip.cusum_drift_detected === null
                        ? 'Unmeasured'
                        : brief.data.trust_strip.cusum_drift_detected
                          ? 'Drift detected'
                          : 'Stable'}
                    </span>
                  </div>
                </div>
                <Badge variant={brief.data.trust_strip.cusum_drift_detected ? 'neutral' : 'live'}>
                  {brief.data.top_osint.length} A1-B2 OSINT · {brief.data.elevated_hotspots.length} Hotspots
                </Badge>
              </Card>

              <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
                <Card className="p-4 space-y-2">
                  <h3 className="text-xs font-bold uppercase tracking-wider text-ink">Top Verified OSINT (A1-B2)</h3>
                  {brief.data.top_osint.length === 0 ? (
                    <p className="text-xs text-ink-mute">No high-grade A1-B2 OSINT packets stored yet.</p>
                  ) : (
                    <ul className="space-y-2 text-xs">
                      {brief.data.top_osint.map((item, idx) => (
                        <li key={idx} className="border-b border-line/60 pb-2 last:border-none">
                          <div className="flex items-center justify-between gap-2">
                            <span className="font-mono font-bold text-accent">{item.ticker}</span>
                            <span className="text-micro font-mono text-positive">[{item.admiralty_code} · {item.horizon}]</span>
                          </div>
                          <div className="text-ink mt-0.5">{item.headline}</div>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                <Card className="p-4 space-y-2">
                  <h3 className="text-xs font-bold uppercase tracking-wider text-ink">Cross-Sector Hawkes & Hotspots</h3>
                  {brief.data.elevated_hotspots.map((h) => (
                    <div key={h.key} className="flex items-center justify-between text-xs bg-inset rounded px-2.5 py-1.5 border border-line/60">
                      <span className="text-ink font-semibold">{h.name}</span>
                      <span className="font-mono text-negative font-bold">{h.tier} · {h.composite_score}/100</span>
                    </div>
                  ))}
                  {brief.data.sector_excitations.length === 0 ? (
                    <p className="text-xs text-ink-mute">No active cross-sector Hawkes excitations cached.</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs pt-1">
                      {brief.data.sector_excitations.map((ex, i) => (
                        <li key={i} className="flex items-center justify-between text-ink-dim">
                          <span>{ex.source} → {ex.target}</span>
                          <span className="font-mono text-accent">η = {ex.ratio.toFixed(2)}</span>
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

      {/* 2. MY BLAST RADIUS WATCHLIST */}
      {tab === 'blast' && (
        <div className="space-y-4">
          <form onSubmit={applyWatchlist} className="flex flex-wrap gap-2">
            <input
              value={watchlistInput}
              onChange={(e) => setWatchlistInput(e.target.value)}
              placeholder="NVDA, XOM, TSM, AAPL, LMT"
              className="flex-1 min-w-[220px] rounded-md border border-line bg-inset px-3 py-1.5 text-xs text-ink font-mono"
            />
            <button
              type="submit"
              className="px-4 py-1.5 rounded-md bg-accent/15 text-accent border border-accent/40 text-xs font-semibold cursor-pointer"
            >
              Scan Blast Radius
            </button>
          </form>

          {failedWithout(blast.error, blast.data) ? (
            <PanelError what="your Blast Radius scan" onRetry={() => void blast.mutate()} />
          ) : !blast.data ? (
            <LoadingLines lines={4} label="Scanning physical and regulatory blast radius" />
          ) : (
            <div className="space-y-3">
              {blast.data.concentrated_nodes.length > 0 && (
                <Card className="p-3 border-caution/40 bg-caution/10">
                  <div className="text-micro uppercase tracking-wider text-caution font-bold">Shared Concentration Nodes</div>
                  <div className="flex flex-wrap gap-2 mt-1.5">
                    {blast.data.concentrated_nodes.map((cn) => (
                      <span key={cn.node} className="text-xs bg-raised border border-line rounded px-2 py-1 text-ink">
                        <span className="font-semibold">{cn.node}</span>: {cn.tickers.join(', ')}
                      </span>
                    ))}
                  </div>
                </Card>
              )}

              <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
                {blast.data.items.map((item) => (
                  <Card key={item.ticker} className="p-4 space-y-2">
                    <div className="flex items-center justify-between">
                      <span className="font-mono text-sm font-bold text-accent">{item.ticker}</span>
                      <Badge variant="neutral">{item.exposure_count} exposures</Badge>
                    </div>
                    {item.physical_assets.length > 0 && (
                      <div className="text-xs space-y-1">
                        <div className="text-micro uppercase text-ink-mute">Physical Assets & Chokepoints</div>
                        {item.physical_assets.map((a) => (
                          <div key={a.asset_id} className="flex justify-between text-ink-dim">
                            <span>{a.name} ({a.iso3})</span>
                            <span className="font-mono">{a.global_capacity_share_pct}% cap</span>
                          </div>
                        ))}
                      </div>
                    )}
                    {item.litigation.length > 0 && (
                      <div className="text-xs text-negative">
                        PACER: {item.litigation.length} recent docket(s) — {item.litigation[0].case_name}
                      </div>
                    )}
                    {item.regulatory_rules.length > 0 && (
                      <div className="text-xs text-caution">
                        Federal Register: {item.regulatory_rules[0].title}
                      </div>
                    )}
                    {item.federal_contracts.length > 0 && (
                      <div className="text-xs text-positive">
                        Contract: {item.federal_contracts[0].revenue_pct}% rev ({item.federal_contracts[0].agency})
                      </div>
                    )}
                    {item.supply_chain.length > 0 && (
                      <div className="text-micro text-ink-mute">
                        10-K Links: {item.supply_chain.map((s) => `${s.ticker} (${s.role})`).join(', ')}
                      </div>
                    )}
                  </Card>
                ))}
              </div>
            </div>
          )}
        </div>
      )}

      {/* 3. WHAT-IF SHOCK RIPPLE SIMULATOR */}
      {tab === 'ripple' && (
        <div className="space-y-4">
          <div className="flex flex-wrap gap-1.5">
            {RIPPLE_PRESETS.map((p) => (
              <button
                key={p.id}
                type="button"
                onClick={() => setRippleNode(p.id)}
                className={`px-2.5 py-1 rounded text-micro font-semibold border cursor-pointer ${
                  rippleNode === p.id
                    ? 'bg-accent/15 text-accent border-accent/40'
                    : 'bg-raised text-ink-dim border-line hover:text-ink'
                }`}
              >
                {p.label}
              </button>
            ))}
          </div>

          {failedWithout(ripple.error, ripple.data) ? (
            <PanelError what="the Shock Ripple simulator" onRetry={() => void ripple.mutate()} />
          ) : !ripple.data ? (
            <LoadingLines lines={4} label="Simulating shock propagation" />
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
              <Card className="p-4 space-y-2">
                <div className="text-micro uppercase text-ink-mute">1-Hop Direct Impact from {ripple.data.origin.label}</div>
                {ripple.data.commodities.length > 0 && (
                  <div className="text-xs text-caution font-mono">Commodities: {ripple.data.commodities.join(', ')}</div>
                )}
                {ripple.data.hop1.length === 0 ? (
                  <p className="text-xs text-ink-mute">No direct 1-hop links stored for this node.</p>
                ) : (
                  <ul className="space-y-1.5 text-xs">
                    {ripple.data.hop1.map((h, i) => (
                      <li key={i} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                        <span className="font-mono font-bold text-ink">{h.target}</span>
                        <span className="text-ink-dim">{h.basis}</span>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>

              <Card className="p-4 space-y-2">
                <div className="text-micro uppercase text-ink-mute">2-Hop Supply-Chain & Peer Contagion</div>
                {ripple.data.hop2.length === 0 ? (
                  <p className="text-xs text-ink-mute">No 2-hop contagion paths stored yet.</p>
                ) : (
                  <ul className="space-y-1.5 text-xs">
                    {ripple.data.hop2.map((h, i) => (
                      <li key={i} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                        <span className="font-mono text-ink">{h.via} → <span className="font-bold text-accent">{h.target}</span></span>
                        <span className="text-ink-dim">{h.basis}</span>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>
            </div>
          )}
        </div>
      )}

      {/* 4. PER-TICKER UNIFIED TIMELINE */}
      {tab === 'timeline' && (
        <div className="space-y-4">
          <form onSubmit={applyTicker} className="flex gap-2">
            <input
              value={timelineInput}
              onChange={(e) => setTimelineInput(e.target.value)}
              placeholder="NVDA"
              className="w-36 rounded-md border border-line bg-inset px-3 py-1.5 text-xs text-ink font-mono uppercase"
            />
            <button
              type="submit"
              className="px-4 py-1.5 rounded-md bg-accent/15 text-accent border border-accent/40 text-xs font-semibold cursor-pointer"
            >
              Load Timeline
            </button>
          </form>

          {stockSignals.data && (
            <Card className="p-4 space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="text-micro uppercase tracking-wider text-ink-mute">
                  {stockSignals.data.ticker} Stock Signal Pack &amp; Event Stack
                </span>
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
              </div>
              <div className="flex flex-wrap gap-4 text-xs font-mono text-ink-dim">
                <span>Squeeze: {stockSignals.data.squeeze.squeeze_score}/100 ({stockSignals.data.squeeze.regime})</span>
                <span>Skew: {stockSignals.data.options_skew.regime}</span>
                <span>13F Crowding: {stockSignals.data.crowding_13f.crowding_score}/100 ({stockSignals.data.crowding_13f.regime})</span>
                <span>Rev-at-Risk: {stockSignals.data.revenue_at_risk.revenue_at_risk_pct}%</span>
              </div>
            </Card>
          )}

          {failedWithout(timeline.error, timeline.data) ? (
            <PanelError what={`the timeline for ${activeTicker}`} onRetry={() => void timeline.mutate()} />
          ) : !timeline.data ? (
            <LoadingLines lines={4} label="Loading unified ticker timeline" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 space-y-3">
                <div className="flex items-center justify-between">
                  <h3 className="text-xs font-bold uppercase tracking-wider text-ink">
                    {timeline.data.ticker} Verified Events & Kalman Trend
                  </h3>
                  {timeline.data.series.length > 0 && (
                    <span className="text-micro font-mono text-ink-dim">
                      Close {formatNumber(timeline.data.series[timeline.data.series.length - 1].close, { decimals: 2 })}
                      {' · '}Kalman {formatNumber(timeline.data.series[timeline.data.series.length - 1].kalman, { decimals: 2 })}
                    </span>
                  )}
                </div>
                {timeline.data.markers.length === 0 ? (
                  <p className="text-xs text-ink-mute">No recent verified filings, dockets, rules, or OSINT markers for {timeline.data.ticker}.</p>
                ) : (
                  <ul className="space-y-2 text-xs">
                    {timeline.data.markers.map((m, idx) => (
                      <li key={idx} className="border-b border-line/60 pb-2 last:border-none">
                        <div className="flex items-center justify-between text-micro text-ink-mute">
                          <span>{m.day} · {categoryLabel(m.kind)}</span>
                          <span className="font-mono text-positive">[{m.admiralty_code}]</span>
                        </div>
                        <div className="text-ink mt-0.5">{m.headline}</div>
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
        <div className="space-y-4">
          {failedWithout(energy.error, energy.data) ? (
            <PanelError what="the Energy & Freight dashboard" onRetry={() => void energy.mutate()} />
          ) : !energy.data ? (
            <LoadingLines lines={5} label="Loading Energy & Freight Stress" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 space-y-2">
                <div className="flex items-center justify-between">
                  <h3 className="text-xs font-bold uppercase tracking-wider text-ink">IMF PortWatch Chokepoints (30d Z)</h3>
                  <Badge variant="neutral">{energy.data.stressed_chokepoint_count} stressed</Badge>
                </div>
                {energy.data.chokepoints.length === 0 ? (
                  <p className="text-xs text-ink-mute">Waiting for first PortWatch chokepoint poll.</p>
                ) : (
                  <ul className="space-y-1.5 text-xs">
                    {energy.data.chokepoints.map((c) => (
                      <li key={c.chokepoint} className="flex items-center justify-between border-b border-line/50 pb-1 last:border-none">
                        <span className="text-ink font-semibold">{c.chokepoint}</span>
                        <span className={`font-mono ${c.direction === 'normal' ? 'text-ink-dim' : 'text-caution font-bold'}`}>
                          z={c.transit_z_30d === null ? 'n/a' : c.transit_z_30d.toFixed(2)} ({c.direction})
                        </span>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>

              <Card className="p-4 space-y-2">
                <div className="flex items-center justify-between">
                  <h3 className="text-xs font-bold uppercase tracking-wider text-ink">NASA FIRMS Thermal & Energy Nodes</h3>
                  <Badge variant="neutral">{energy.data.thermal_alert_count} thermal alerts</Badge>
                </div>
                {energy.data.thermal_alerts.length > 0 ? (
                  <ul className="space-y-1.5 text-xs">
                    {energy.data.thermal_alerts.map((t, i) => (
                      <li key={i} className="text-negative">
                        [{t.reliability_grade}] {t.headline}
                      </li>
                    ))}
                  </ul>
                ) : (
                  <p className="text-xs text-ink-mute">Zero non-flare refinery/LNG thermal anomalies in the last 14 days.</p>
                )}
                <div className="pt-2 text-micro text-ink-mute">
                  Monitored capacity: {energy.data.energy_assets.length} refineries, LNG terminals, ports & straits · Commodities: {energy.data.exposed_commodities.join(', ')}
                </div>
              </Card>
            </div>
          )}
        </div>
      )}

      {/* 6. CONGRESSIONAL & REGULATORY CATALYST CALENDAR */}
      {tab === 'catalysts' && (
        <div className="space-y-4">
          {failedWithout(catalysts.error, catalysts.data) ? (
            <PanelError what="the Catalyst Calendar" onRetry={() => void catalysts.mutate()} />
          ) : !catalysts.data ? (
            <LoadingLines lines={5} label="Loading Catalyst Calendar" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 space-y-2">
                <h3 className="text-xs font-bold uppercase tracking-wider text-ink">
                  Upcoming Catalysts ({catalysts.data.upcoming_count})
                </h3>
                {catalysts.data.upcoming.length === 0 ? (
                  <p className="text-xs text-ink-mute">No upcoming Federal Register or macro catalysts cached.</p>
                ) : (
                  <ul className="space-y-2 text-xs">
                    {catalysts.data.upcoming.map((c, i) => (
                      <li key={i} className="border-b border-line/50 pb-1.5 last:border-none">
                        <div className="flex justify-between text-micro text-ink-mute">
                          <span className="font-mono text-accent">{c.date}</span>
                          <span>{categoryLabel(c.category)} [{c.admiralty_code}]</span>
                        </div>
                        <div className="text-ink mt-0.5">{c.title}</div>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>

              <Card className="p-4 space-y-2">
                <h3 className="text-xs font-bold uppercase tracking-wider text-ink">
                  Recent Regulatory, SEC & PACER Actions ({catalysts.data.recent_count})
                </h3>
                {catalysts.data.recent.length === 0 ? (
                  <p className="text-xs text-ink-mute">No recent regulatory or litigation filings in the last 30 days.</p>
                ) : (
                  <ul className="space-y-2 text-xs">
                    {catalysts.data.recent.map((c, i) => (
                      <li key={i} className="border-b border-line/50 pb-1.5 last:border-none">
                        <div className="flex justify-between text-micro text-ink-mute">
                          <span className="font-mono">{c.date}</span>
                          <span>{categoryLabel(c.category)} {c.tickers.length > 0 ? `· ${c.tickers.join(', ')}` : ''}</span>
                        </div>
                        <div className="text-ink mt-0.5">{c.title}</div>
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
        <div className="space-y-4">
          <label className="inline-flex items-center gap-2 text-xs text-ink-dim cursor-pointer">
            <input
              type="checkbox"
              checked={includeContext}
              onChange={(e) => setIncludeContext(e.target.checked)}
            />
            Include unproven / context & trial families
          </label>

          {failedWithout(receipts.error, receipts.data) ? (
            <PanelError what="the Track Record receipts" onRetry={() => void receipts.mutate()} />
          ) : !receipts.data ? (
            <LoadingLines lines={4} label="Loading Receipts & Track Record" />
          ) : (
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
              <Card className="p-4 space-y-2">
                <h3 className="text-xs font-bold uppercase tracking-wider text-ink">Agent Scorecards</h3>
                {receipts.data.agents.length === 0 ? (
                  <p className="text-xs text-ink-mute">No agents meet the current standing filter.</p>
                ) : (
                  <ul className="space-y-1.5 text-xs">
                    {receipts.data.agents.map((a) => (
                      <li key={a.agent_name} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                        <span className="text-ink font-semibold">{a.agent_name}</span>
                        <span className="font-mono text-ink-dim">
                          n={a.resolved} · acc {a.accuracy == null ? 'n/a' : formatPercent(a.accuracy, { from: 'ratio', decimals: 0 })} · {a.standing}
                        </span>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>

              <Card className="p-4 space-y-2">
                <h3 className="text-xs font-bold uppercase tracking-wider text-ink">Pattern Follow-Up Hit Rates</h3>
                {receipts.data.patterns.length === 0 ? (
                  <p className="text-xs text-ink-mute">No judged pattern follow-ups yet.</p>
                ) : (
                  <ul className="space-y-1.5 text-xs">
                    {receipts.data.patterns.map((p, idx) => (
                      <li key={idx} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                        <span className="text-ink">{p.family} ({p.sessions}d)</span>
                        <span className="font-mono text-ink-dim">
                          {p.held}/{p.n} ({p.hit_rate == null ? 'n/a' : formatPercent(p.hit_rate, { from: 'ratio', decimals: 0 })})
                        </span>
                      </li>
                    ))}
                  </ul>
                )}
              </Card>
            </div>
          )}
        </div>
      )}

      {/* 8. GLOBAL OSINT FEEDS + SOLAR-STORM EW CONFOUNDER */}
      {tab === 'osint' && (
        <div className="space-y-4">
          {failedWithout(osintFeeds.error, osintFeeds.data) ? (
            <PanelError what="Global OSINT Feeds" onRetry={() => void osintFeeds.mutate()} />
          ) : !osintFeeds.data ? (
            <LoadingLines lines={5} label="Loading Global OSINT Feeds" />
          ) : (
            <>
              <Card className="p-4 flex flex-wrap items-center justify-between gap-3">
                <div>
                  <div className="text-micro uppercase tracking-wider text-ink-mute">NOAA SWPC Space Weather &amp; GNSS Baseline</div>
                  <div className="text-xs text-ink mt-1 font-mono">
                    G{osintFeeds.data.space_weather.scales.G} · R{osintFeeds.data.space_weather.scales.R} · S{osintFeeds.data.space_weather.scales.S}
                    {osintFeeds.data.space_weather.kp.latest_kp != null
                      ? ` · Kp ${osintFeeds.data.space_weather.kp.latest_kp}`
                      : ''}
                  </div>
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  {osintFeeds.data.space_weather.geomagnetic_gnss_interference ? (
                    <Badge variant="warning">Solar Storm Active — Natural GNSS Confounder</Badge>
                  ) : (
                    <Badge variant="success">Quiet Sun — GNSS Degradation Likely EW</Badge>
                  )}
                  <Badge variant="neutral">
                    GPSJam: {osintFeeds.data.gpsjam.red_count} red / {osintFeeds.data.gpsjam.yellow_count} yellow
                  </Badge>
                </div>
              </Card>

              <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                <Card className="p-4 space-y-2">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-bold uppercase tracking-wider text-ink">IODA Internet Outages</h3>
                    <span className="text-micro font-mono text-ink-mute">{osintFeeds.data.counts.ioda} alerts</span>
                  </div>
                  {osintFeeds.data.ioda_outages.length === 0 ? (
                    <p className="text-xs text-ink-mute">No active warning/critical BGP or probing outages.</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {osintFeeds.data.ioda_outages.slice(0, 8).map((o, idx) => (
                        <li key={idx} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                          <span className="text-ink font-semibold">{o.entity_name} ({o.entity_code})</span>
                          <span className="font-mono text-caution">
                            {o.level} · {o.datasource}{o.drop_pct != null ? ` · -${o.drop_pct}%` : ''}
                          </span>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                <Card className="p-4 space-y-2">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-bold uppercase tracking-wider text-ink">GDACS Multi-Hazard &amp; ReliefWeb</h3>
                    <span className="text-micro font-mono text-ink-mute">
                      {osintFeeds.data.counts.gdacs} GDACS · {osintFeeds.data.counts.reliefweb} UN
                    </span>
                  </div>
                  {osintFeeds.data.gdacs_disasters.length === 0 && osintFeeds.data.reliefweb_disasters.length === 0 ? (
                    <p className="text-xs text-ink-mute">No elevated Orange/Red GDACS or ReliefWeb disasters cached.</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {osintFeeds.data.gdacs_disasters.slice(0, 5).map((g, idx) => (
                        <li key={`g-${idx}`} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                          <span className="text-ink">{g.event_label}: {g.name}</span>
                          <Badge variant={g.alert_level === 'red' ? 'anomaly' : 'warning'}>{g.alert_level}</Badge>
                        </li>
                      ))}
                      {osintFeeds.data.reliefweb_disasters.slice(0, 4).map((r, idx) => (
                        <li key={`rw-${idx}`} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                          <span className="text-ink-dim">{r.name}</span>
                          <span className="font-mono text-ink-mute">{r.countries.slice(0, 2).join(', ')}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                <Card className="p-4 space-y-2">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-bold uppercase tracking-wider text-ink">GPSJam GNSS Interference Zones</h3>
                    <span className="text-micro font-mono text-ink-mute">{osintFeeds.data.gpsjam.date || 'pending'}</span>
                  </div>
                  {osintFeeds.data.gpsjam.elevated_hexes.length === 0 ? (
                    <p className="text-xs text-ink-mute">No elevated H3 jamming hexes loaded yet.</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {osintFeeds.data.gpsjam.elevated_hexes.slice(0, 8).map((h) => (
                        <li key={h.h3_index} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                          <span className="font-mono text-ink">{h.h3_index}</span>
                          <span className="font-mono text-ink-dim">
                            {h.bad_aircraft}/{h.total_aircraft} ({h.bad_pct}%) · {h.tier}
                          </span>
                        </li>
                      ))}
                    </ul>
                  )}
                </Card>

                <Card className="p-4 space-y-2">
                  <div className="flex items-center justify-between">
                    <h3 className="text-xs font-bold uppercase tracking-wider text-ink">NASA EONET Active Natural Events</h3>
                    <span className="text-micro font-mono text-ink-mute">{osintFeeds.data.counts.eonet} open</span>
                  </div>
                  {osintFeeds.data.eonet_events.length === 0 ? (
                    <p className="text-xs text-ink-mute">No open NASA EONET events cached.</p>
                  ) : (
                    <ul className="space-y-1.5 text-xs">
                      {osintFeeds.data.eonet_events.slice(0, 8).map((e) => (
                        <li key={e.event_id} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                          <span className="text-ink">{e.title}</span>
                          <span className="font-mono text-ink-mute">{e.categories.join(', ')}</span>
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
        <div className="space-y-4">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              const clean = civicTickerInput.trim().toUpperCase().replace(/[^A-Z0-9.]/g, '');
              if (clean) setActiveCivicTicker(clean);
            }}
            className="flex flex-wrap items-center gap-2"
          >
            <input
              type="text"
              value={civicTickerInput}
              onChange={(e) => setCivicTickerInput(e.target.value)}
              placeholder="Ticker (e.g. NVDA, AXON, XOM)"
              className="px-3 py-1.5 rounded-md bg-raised border border-line text-xs text-ink font-mono w-48"
            />
            <button
              type="submit"
              className="px-3 py-1.5 rounded-md bg-accent/15 text-accent border border-accent/40 text-xs font-semibold cursor-pointer"
            >
              Inspect Dossier
            </button>
          </form>

          <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
            <Card className="p-4 space-y-2">
              <h3 className="text-xs font-bold uppercase tracking-wider text-ink">
                Multi-Front Pressure Dossier ({activeCivicTicker})
              </h3>
              {failedWithout(civicDossier.error, civicDossier.data) ? (
                <PanelError what="the Corporate OSINT Dossier" onRetry={() => void civicDossier.mutate()} />
              ) : !civicDossier.data ? (
                <LoadingLines lines={4} label="Loading Corporate OSINT Dossier" />
              ) : (
                <div className="space-y-2 text-xs">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-mono font-bold text-ink">
                      Pressure: {civicDossier.data.profile.pressure_score}/100
                    </span>
                    <Badge
                      variant={
                        civicDossier.data.profile.sanctions.legally_sanctioned
                          ? 'anomaly'
                          : civicDossier.data.profile.sanctions.highest_tier === 'linked'
                            ? 'warning'
                            : 'success'
                      }
                    >
                      Sanction Tier: {civicDossier.data.profile.sanctions.highest_tier}
                    </Badge>
                    <Badge variant="neutral">
                      {civicDossier.data.profile.converging_fronts_count} converging fronts
                    </Badge>
                  </div>
                  {civicDossier.data.profile.highlights.length === 0 ? (
                    <p className="text-ink-mute">No adverse court, SEC, FedReg, lobbying, or sanctions hits recorded.</p>
                  ) : (
                    <ul className="space-y-1 text-ink-dim list-disc pl-4">
                      {civicDossier.data.profile.highlights.map((h, i) => (
                        <li key={i}>{h}</li>
                      ))}
                    </ul>
                  )}
                </div>
              )}
            </Card>

            <Card className="p-4 space-y-2">
              <h3 className="text-xs font-bold uppercase tracking-wider text-ink">
                Watchlight Mapped Surveillance Velocity
              </h3>
              {failedWithout(civicGrowth.error, civicGrowth.data) ? (
                <PanelError what="Watchlight device growth" onRetry={() => void civicGrowth.mutate()} />
              ) : !civicGrowth.data ? (
                <LoadingLines lines={4} label="Loading Watchlight velocity" />
              ) : (
                <div className="space-y-2 text-xs">
                  <div className="font-mono text-ink">
                    Active: {formatNumber(civicGrowth.data.active)} · Stale/Removed:{' '}
                    {formatNumber(civicGrowth.data.stale_or_removed)} · Retention:{' '}
                    {formatPercent(civicGrowth.data.retention_rate, { from: 'ratio', decimals: 1 })}
                  </div>
                  <ul className="space-y-1">
                    {civicGrowth.data.top_manufacturers.slice(0, 6).map((m) => (
                      <li key={m.manufacturer} className="flex justify-between border-b border-line/50 pb-1 last:border-none">
                        <span className="text-ink">{m.manufacturer}</span>
                        <span className="font-mono text-ink-dim">
                          {formatNumber(m.active)} active / {formatNumber(m.stale_or_removed)} stale
                        </span>
                      </li>
                    ))}
                  </ul>
                </div>
              )}
            </Card>
          </div>

          <Card className="p-4 space-y-2">
            <h3 className="text-xs font-bold uppercase tracking-wider text-ink">
              Corporate OSINT Convergence Leaderboard
            </h3>
            {failedWithout(civicLeaders.error, civicLeaders.data) ? (
              <PanelError what="the Corporate OSINT Leaderboard" onRetry={() => void civicLeaders.mutate()} />
            ) : !civicLeaders.data ? (
              <LoadingLines lines={4} label="Loading Leaderboard" />
            ) : civicLeaders.data.leaders.length === 0 ? (
              <p className="text-xs text-ink-mute">No multi-front corporate OSINT rows ingested yet.</p>
            ) : (
              <ul className="space-y-1.5 text-xs">
                {civicLeaders.data.leaders.map((l) => (
                  <li key={l.ticker} className="flex flex-wrap items-center justify-between gap-2 border-b border-line/50 pb-1 last:border-none">
                    <button
                      type="button"
                      onClick={() => {
                        setCivicTickerInput(l.ticker);
                        setActiveCivicTicker(l.ticker);
                      }}
                      className="font-mono font-bold text-accent hover:underline cursor-pointer"
                    >
                      {l.ticker}
                    </button>
                    <span className="font-mono text-ink-dim">
                      {l.converging_fronts} fronts · {l.dockets} dockets · {l.sec_enforcements} SEC · {l.federal_rules} FedReg · {l.lobbying_spikes} lobby spikes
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
