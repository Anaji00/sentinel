'use client';

import React, { useMemo, useState } from 'react';
import { Input } from './ui/Input';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { PanelError } from './ui/PanelError';
import { fetcher } from '../lib/api';
import { ABSENT, formatCurrency, formatNumber, formatPercent } from '../lib/format';
import { Card } from './ui/Card';
import { Badge } from './ui/Badge';
import { Tabs } from './ui/Tabs';
import { NormalizedEvent, PredictionMarketData } from '../lib/types';
import { IconTarget } from '@/components/ui/icons';
import { ClockTime } from './ui/ClockTime';
import { useDialog } from './ui/useDialog';
import { POLL } from './ui/DataProvider';
import { NoteTile, StatTile } from './ui/StatTile';

// Scores arrive null on some rows; one null took the whole Macro page down.
function fixed(value: number | null | undefined, digits: number): string {
  return typeof value === 'number' && Number.isFinite(value) ? value.toFixed(digits) : '—';
}


const SPORTS_NOISE =
  /\b(odi|cricket|t20|premier league|nba|nfl|nhl|mlb|ufc|tennis|tour of west indies|world cup qualifier|match winner)\b/i;

export default function PredictionMarketPanel() {
  const [activeCategory, setActiveCategory] = useState<string>('all');
  const [liquidOnly, setLiquidOnly] = useState<boolean>(true);
  const [searchQuery, setSearchQuery] = useState<string>('');
  const [selectedEvent, setSelectedEvent] = useState<NormalizedEvent | null>(null);

  // Escape, focus trap, focus restore, backdrop dismiss. This overlay had
  // none of them: a keyboard user could tab out of it into the page behind,
  // which is still focusable and now invisible under the backdrop.
  const dialog = useDialog(Boolean(selectedEvent), () => setSelectedEvent(null), 'Contract detail');

  const { data: predEvents, error: predError, mutate: retryPred } = useSWR<NormalizedEvent[]>('/events/prediction?limit=100', fetcher, {
    refreshInterval: POLL.standard,
  });
  const { data: catalysts } = useSWR<{
    iv_divergences?: Array<{
      event_title?: string;
      event_prob?: number;
      ticker?: string;
      atm_iv?: number;
      divergence_label?: string;
      note?: string;
    }>;
  }>('/intel/catalysts', fetcher, { refreshInterval: POLL.slow, shouldRetryOnError: false });

  const categoryTabs = [
    { id: 'all', label: 'All' },
    { id: 'macro', label: 'Economy & the Fed' },
    { id: 'geopolitics', label: 'World events' },
    { id: 'tech', label: 'Tech & AI' },
  ];

  const filteredEvents = useMemo(() => {
    const base = (predEvents || []).filter((e) => {
      const headlineStr = (e.headline || e.summary || '').toLowerCase();
      const entityStr = (e.primary_entity_name || e.entity_name || '').toLowerCase();
      const q = searchQuery.toLowerCase();

      const matchesSearch = !q || headlineStr.includes(q) || entityStr.includes(q);
      if (!matchesSearch) return false;
      const vol = e.prediction_market_data?.total_volume ?? 0;
      if (liquidOnly && !q) {
        if (vol < 50_000) return false;
        if (SPORTS_NOISE.test(`${headlineStr} ${entityStr}`)) return false;
      }
      if (activeCategory === 'all') return true;

      const fullText = `${headlineStr} ${entityStr} ${(e.tags || []).join(' ')}`;
      if (activeCategory === 'macro')
        return (
          fullText.includes('rate') ||
          fullText.includes('fed') ||
          fullText.includes('cpi') ||
          fullText.includes('recession')
        );
      if (activeCategory === 'geopolitics')
        return (
          fullText.includes('election') ||
          fullText.includes('war') ||
          fullText.includes('sanction') ||
          fullText.includes('china') ||
          fullText.includes('taiwan') ||
          /\bcuba\b|cuban regime|cuban airspace|diaz-canel/.test(fullText)
        );
      if (activeCategory === 'tech')
        return (
          fullText.includes('ai') ||
          fullText.includes('gpt') ||
          fullText.includes('nvidia') ||
          fullText.includes('model')
        );
      return true;
    });
    return [...base].sort(
      (a, b) => (b.prediction_market_data?.total_volume ?? 0) - (a.prediction_market_data?.total_volume ?? 0),
    );
  }, [predEvents, activeCategory, searchQuery, liquidOnly]);

  const highVolumeCount = useMemo(() => {
    return (predEvents || []).filter((e) => (e.prediction_market_data?.total_volume || 0) >= 500000)
      .length;
  }, [predEvents]);

  return (
    <Card
      title="What prediction markets expect"
      badge={
        <Badge variant="live" pulse>
          Live odds
        </Badge>
      }
      headerAction={
        <Tabs tabs={categoryTabs} activeTab={activeCategory} onChange={setActiveCategory} />
      }
      noPadding
    >
      <div className="p-3.5 space-y-3">
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
          <StatTile value={predEvents ? formatNumber(predEvents.length, { decimals: 0 }) : predError ? 'Not read' : '…'} label="Betting markets followed" />
          <StatTile
            value={predEvents ? formatNumber(highVolumeCount, { decimals: 0 }) : predError ? 'Not read' : '…'}
            label="With over $500K bet on them"
          />
          <NoteTile title="What this shows">
            Real-money betting markets on elections, the Fed and world events. The odds are what bettors collectively
            think will happen; a jump of 10 points or more is flagged.
          </NoteTile>
        </div>

        {(catalysts?.iv_divergences?.length ?? 0) > 0 && (
          <div className="border-t border-ink py-3 space-y-2">
            <div className="flex items-baseline justify-between gap-2">
              <span className="stat-label text-accent">Betting odds against options prices</span>
              <span className="text-micro text-ink-mute">Kalshi / Polymarket vs. ATM IV</span>
            </div>
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
              {(catalysts?.iv_divergences ?? []).slice(0, 4).map((d, idx) => (
                <div key={idx} className="border-t border-line py-2 text-xs space-y-0.5">
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-mono font-semibold text-ink">{d.ticker || 'MACRO'}</span>
                    {d.divergence_label && (
                      <span className="text-micro font-semibold text-caution">{d.divergence_label}</span>
                    )}
                  </div>
                  <p className="text-ink-dim line-clamp-1">{d.event_title || d.note || 'Event volatility gap'}</p>
                  <div className="flex gap-3 font-mono text-micro text-ink-mute tabular-nums">
                    {d.event_prob != null && <span>Odds {formatPercent(d.event_prob <= 1 ? d.event_prob * 100 : d.event_prob, { decimals: 0 })}</span>}
                    {d.atm_iv != null && <span>IV {formatPercent(d.atm_iv <= 3 ? d.atm_iv * 100 : d.atm_iv, { decimals: 1 })}</span>}
                  </div>
                </div>
              ))}
            </div>
          </div>
        )}

        {/* Search Bar + Liquidity Filter */}
        <div className="flex flex-wrap items-center gap-2">
          <Input
            label="Search prediction markets"
            hideLabel
            size="sm"
            containerClassName="flex-1 min-w-[200px]"
            className="font-mono"
            type="text"
            placeholder="Search by question, stock or event"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
          />
          <button
            type="button"
            aria-pressed={liquidOnly}
            onClick={() => setLiquidOnly((v) => !v)}
            className="rounded-md border border-line bg-inset px-2.5 py-1.5 text-micro text-ink-dim hover:border-line-strong hover:text-ink cursor-pointer"
            title="Hide low-volume micro-bets and sports noise"
          >
            {liquidOnly ? 'Liquid ($50K+) · no sports' : 'Showing all contracts'}
          </button>
        </div>

        {/* Contract List */}
        <div className="space-y-2 max-h-[520px] overflow-y-auto pr-1">
          {filteredEvents.length > 0 ? (
            filteredEvents.map((e, i) => {
              const pd: Partial<PredictionMarketData> = e.prediction_market_data || {};
              // Probabilities and volume are reported only when quoted. A
              // defaulted 50/50 book or a "$120k Vol" placeholder is a market
              // claim the platform has not observed.
              const yesPct =
                typeof pd.yes_probability === 'number' ? pd.yes_probability * 100 : null;
              const noPct =
                typeof pd.no_probability === 'number'
                  ? pd.no_probability * 100
                  : yesPct !== null
                    ? 100 - yesPct
                    : null;
              const yesProb = formatPercent(yesPct, { decimals: 0 });
              const noProb = formatPercent(noPct, { decimals: 0 });
              const volumeStr =
                typeof pd.total_volume === 'number'
                  ? `${formatCurrency(pd.total_volume)} Vol`
                  : `${ABSENT} Vol`;

              return (
                <div
                  key={e.event_id || i}
                  onClick={() => setSelectedEvent(e)}
                  className="p-3 bg-raised/70 rounded-md border border-line hover:border-line-accent transition-all cursor-pointer hover:bg-raised/95 shadow-panel"
                >
                  <div className="flex justify-between items-center mb-1.5">
                    <div className="flex items-center gap-2">
                      <span className="text-accent font-bold text-xs flex items-center gap-1">
                        {pd.ticker || e.primary_entity_name || 'Prediction Contract'}
                      </span>
                      <span className="text-micro text-ink-dim bg-page px-1.5 py-0.5 rounded border border-line">
                        {e.source || 'PolyMarket API'}
                      </span>
                    </div>
                    <span className="text-micro font-bold px-2 py-0.5 rounded border bg-accent-dim text-accent border-line-accent">
                      {volumeStr}
                    </span>
                  </div>

                  <p className="text-ink text-xs font-sans font-semibold leading-snug">
                    {e.headline || e.summary}
                  </p>

                  {/* Probability Bar */}
                  <div className="mt-2.5 space-y-1">
                    <div className="flex justify-between text-micro font-bold">
                      <span className="text-positive">YES: {yesProb}</span>
                      <span className="text-negative">NO: {noProb}</span>
                    </div>
                    <div className="w-full h-1.5 bg-page rounded-full overflow-hidden flex border border-line">
                      <div className="bg-positive h-full" style={{ width: `${yesPct ?? 0}%` }} />
                      <div className="bg-negative h-full" style={{ width: `${noPct ?? 0}%` }} />
                    </div>
                  </div>

                  <div className="mt-2 text-micro text-ink-dim flex justify-between items-center pt-1 border-t border-line/80">
                    <span>
                      Category: <span className="text-ink">{pd.category || 'Geopolitics'}</span>
                    </span>
                    <span>
                      <ClockTime value={e.occurred_at} />
                    </span>
                  </div>
                </div>
              );
            })
          ) : failedWithout(predError, predEvents) ? (
            <PanelError what="prediction markets" onRetry={() => void retryPred()} />
          ) : (
            <div className="p-8 text-center border-t border-line text-ink-dim text-xs">
              No matching prediction market contracts found.
            </div>
          )}
        </div>
      </div>

      {/* Contract Inspector Modal */}
      {selectedEvent && (
        <div
          className="fixed inset-0 z-50 bg-black/80 flex items-center justify-center p-4"
          {...dialog.overlayProps}
        >
          <div
            className="bg-raised border border-line-accent rounded-md max-w-xl w-full p-5 space-y-4 shadow-panel text-xs text-ink"
            {...dialog.panelProps}
          >
            <div className="flex items-center justify-between border-b border-line pb-3">
              <div className="flex items-center gap-2">
                <span className="text-lg">
                  <IconTarget className="inline-block shrink-0" />
                </span>
                <span className="font-bold text-accent">
                  Contract detail
                </span>
              </div>
              <button
                onClick={() => setSelectedEvent(null)}
                className="text-ink-dim hover:text-ink text-xs font-bold px-2 py-0.5 rounded bg-overlay cursor-pointer"
              >
                CLOSE
              </button>
            </div>

            <div className="space-y-3">
              <div>
                <span className="text-ink-dim block mb-0.5 text-micro font-bold">
                  Contract title:
                </span>
                <p className="text-ink font-bold font-sans text-sm">
                  {selectedEvent.headline || selectedEvent.summary}
                </p>
              </div>

              <div className="grid grid-cols-2 gap-2 py-3 border-t border-line">
                <div>
                  <span className="text-ink-dim">Event ID:</span>{' '}
                  <span className="text-accent font-bold block truncate">
                    {selectedEvent.event_id}
                  </span>
                </div>
                <div>
                  <span className="text-ink-dim">Source:</span>{' '}
                  <span className="text-accent font-bold block">{selectedEvent.source}</span>
                </div>
                <div>
                  <span className="text-ink-dim">Anomaly score:</span>{' '}
                  <span className="text-accent font-bold block">
                    {fixed(selectedEvent.anomaly_score, 2)}
                  </span>
                </div>
                <div>
                  <span className="text-ink-dim">Time:</span>{' '}
                  <span className="text-ink block">
                    {new Date(selectedEvent.occurred_at).toUTCString()}
                  </span>
                </div>
              </div>

              {selectedEvent.prediction_market_data && (
                <div className="py-3 border-t border-line space-y-2">
                  <span className="text-accent font-bold block text-micro">
                    Odds and volume
                  </span>
                  <div className="grid grid-cols-2 gap-2 text-micro">
                    <div>
                      <span className="text-ink-dim block">YES Bid Probability:</span>{' '}
                      <span className="text-positive font-bold">
                        {formatPercent(selectedEvent.prediction_market_data.yes_probability, {
                          from: 'ratio',
                          decimals: 1,
                        })}
                      </span>
                    </div>
                    <div>
                      <span className="text-ink-dim block">NO Bid Probability:</span>{' '}
                      <span className="text-negative font-bold">
                        {formatPercent(selectedEvent.prediction_market_data.no_probability, {
                          from: 'ratio',
                          decimals: 1,
                        })}
                      </span>
                    </div>
                    <div>
                      <span className="text-ink-dim block">Total Volume:</span>{' '}
                      <span className="text-accent font-bold">
                        {selectedEvent.prediction_market_data.total_volume
                          ? formatCurrency(selectedEvent.prediction_market_data.total_volume, {
                              decimals: 0,
                            })
                          : 'N/A'}
                      </span>
                    </div>
                    <div>
                      <span className="text-ink-dim block">Resolution Date:</span>{' '}
                      <span className="text-ink font-bold">
                        {selectedEvent.prediction_market_data.resolution_date || 'N/A'}
                      </span>
                    </div>
                  </div>
                </div>
              )}
            </div>

            <button
              onClick={() => setSelectedEvent(null)}
              className="w-full py-2 bg-raised text-accent border border-line-accent rounded-md text-xs font-bold hover:bg-overlay transition-colors cursor-pointer"
            >
              DISMISS
            </button>
          </div>
        </div>
      )}
    </Card>
  );
}
