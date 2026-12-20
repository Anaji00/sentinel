'use client';

import React, { useMemo, useState } from 'react';
import useSWR from 'swr';
import { describeApiError } from '../../lib/api';
import { fetcher } from '../../lib/api';
import { Card } from '../ui/Card';
import { Badge } from '../ui/Badge';
import { Radio } from 'lucide-react';

import { useLiveEvents } from '../../lib/useLiveEvents';
import { formatPercent } from '../../lib/format';
import { mergeLiveSeries } from '../../lib/liveSeries';
import { PALETTE } from '../../lib/palette';
import { POLL } from '../ui/DataProvider';

interface SeriesPoint {
  timestamp: string;
  price: number;
  // Nullable, because the backend stopped inventing one. A Treasury par
  // yield and a cached quote report no volume, and the gateway now says so
  // instead of sending 1000.
  volume: number | null;
  anomaly_score: number;
}

interface MarketSeriesResponse {
  symbols: string[];
  series: Record<string, SeriesPoint[]>;
}

export default function EquitiesFlowChart() {
  const [hoverIndex, setHoverIndex] = useState<number | null>(null);
  const [activeSeries, setActiveSeries] = useState<'both' | 'spy' | 'qqq'>('both');

  // Real-time WebSocket stream ticks
  const liveTradfiEvents = useLiveEvents('tradfi');

  const { data, error } = useSWR<MarketSeriesResponse>(
    '/radar/market-series?symbols=SPY,QQQ&limit=60',
    fetcher,
    { refreshInterval: POLL.standard },
  );

  const baseSPY = useMemo(() => data?.series?.['SPY'] || [], [data]);
  const baseQQQ = useMemo(() => data?.series?.['QQQ'] || [], [data]);

  const spySeries = useMemo(() => {
    const ticks: SeriesPoint[] = [];
    liveTradfiEvents.forEach((e) => {
      const sym = (
        e.financial_data?.ticker ||
        e.primary_entity?.id ||
        e.primary_entity?.name ||
        ''
      ).toUpperCase();
      if (sym === 'SPY') {
        const p = e.financial_data?.underlying_price || e.financial_data?.close_price;
        if (p)
          ticks.push({
            timestamp: e.occurred_at,
            price: p,
            volume: null,
            anomaly_score: e.anomaly_score,
          });
      }
    });
    return mergeLiveSeries(baseSPY, ticks, 60);
  }, [baseSPY, liveTradfiEvents]);

  const qqqSeries = useMemo(() => {
    const ticks: SeriesPoint[] = [];
    liveTradfiEvents.forEach((e) => {
      const sym = (
        e.financial_data?.ticker ||
        e.primary_entity?.id ||
        e.primary_entity?.name ||
        ''
      ).toUpperCase();
      if (sym === 'QQQ') {
        const p = e.financial_data?.underlying_price || e.financial_data?.close_price;
        if (p)
          ticks.push({
            timestamp: e.occurred_at,
            price: p,
            volume: null,
            anomaly_score: e.anomaly_score,
          });
      }
    });
    return mergeLiveSeries(baseQQQ, ticks, 60);
  }, [baseQQQ, liveTradfiEvents]);

  const hasData = spySeries.length > 0 || qqqSeries.length > 0;

  const latestSPY = spySeries[spySeries.length - 1]?.price ?? null;
  const startSPY = spySeries[0]?.price ?? null;
  const spyPct =
    latestSPY !== null && startSPY !== null && startSPY > 0
      ? ((latestSPY - startSPY) / startSPY) * 100
      : null;

  const latestQQQ = qqqSeries[qqqSeries.length - 1]?.price ?? null;
  const startQQQ = qqqSeries[0]?.price ?? null;
  const qqqPct =
    latestQQQ !== null && startQQQ !== null && startQQQ > 0
      ? ((latestQQQ - startQQQ) / startQQQ) * 100
      : null;

  const pointsCount = Math.max(spySeries.length, qqqSeries.length);

  // Normalize Relative Performance % Coordinates with dynamic domain and exact 0% baseline
  const { pathSPY, pathQQQ, pointsData, zeroY, domainMin, domainMax } = useMemo(() => {
    if (!hasData) {
      return { pathSPY: '', pathQQQ: '', pointsData: [], zeroY: 90, domainMin: -1, domainMax: 1 };
    }
    const rawS: (number | null)[] = [];
    const rawQ: (number | null)[] = [];
    const combined: { time: string; spyPct: number | null; qqqPct: number | null }[] = [];
    let lo = 0;
    let hi = 0;

    for (let i = 0; i < pointsCount; i++) {
      const pS = spySeries[i]?.price ?? null;
      const pctS = pS !== null && startSPY !== null && startSPY > 0 ? ((pS - startSPY) / startSPY) * 100 : null;
      const pQ = qqqSeries[i]?.price ?? null;
      const pctQ = pQ !== null && startQQQ !== null && startQQQ > 0 ? ((pQ - startQQQ) / startQQQ) * 100 : null;
      rawS.push(pctS);
      rawQ.push(pctQ);
      if (pctS !== null) {
        lo = Math.min(lo, pctS);
        hi = Math.max(hi, pctS);
      }
      if (pctQ !== null) {
        lo = Math.min(lo, pctQ);
        hi = Math.max(hi, pctQ);
      }
      combined.push({
        time: spySeries[i]?.timestamp || qqqSeries[i]?.timestamp || new Date().toISOString(),
        spyPct: pctS,
        qqqPct: pctQ,
      });
    }

    const span = Math.max(0.5, hi - lo);
    const pad = span * 0.15;
    const minPct = lo - pad;
    const maxPct = hi + pad;
    const height = 180;
    const width = 600;
    const toY = (v: number) => height - ((v - minPct) / (maxPct - minPct)) * height;

    const pSPY: { x: number; y: number }[] = [];
    const pQQQ: { x: number; y: number }[] = [];
    for (let i = 0; i < pointsCount; i++) {
      const x = (i / Math.max(1, pointsCount - 1)) * width;
      if (rawS[i] !== null) pSPY.push({ x, y: toY(rawS[i]!) });
      if (rawQ[i] !== null) pQQQ.push({ x, y: toY(rawQ[i]!) });
    }

    const pathSStr = pSPY.reduce(
      (acc, pt, idx) => `${acc} ${idx === 0 ? 'M' : 'L'} ${pt.x.toFixed(1)} ${pt.y.toFixed(1)}`,
      '',
    );
    const pathQStr = pQQQ.reduce(
      (acc, pt, idx) => `${acc} ${idx === 0 ? 'M' : 'L'} ${pt.x.toFixed(1)} ${pt.y.toFixed(1)}`,
      '',
    );

    return {
      pathSPY: pathSStr,
      pathQQQ: pathQStr,
      pointsData: combined,
      zeroY: toY(0),
      domainMin: minPct,
      domainMax: maxPct,
    };
  }, [spySeries, qqqSeries, startSPY, startQQQ, pointsCount, hasData]);

  const activeHoverPoint =
    hoverIndex !== null && pointsData[hoverIndex] ? pointsData[hoverIndex] : null;

  return (
    <Card
      title="S&P 500 vs Nasdaq 100 today"
      badge={
        hasData ? (
          <Badge variant="live" pulse>
            Alpaca / SIP
          </Badge>
        ) : (
          <Badge variant="warning" pulse>
            {describeApiError(error) ?? 'Waiting for the stream…'}
          </Badge>
        )
      }
      noPadding
    >
      <div className="p-4 space-y-3">
        {/* Metric Summary Ribbon */}
        <div className="grid grid-cols-3 gap-3 bg-inset p-3 rounded-lg border border-line text-xs">
          <div>
            <span className="text-ink-dim block text-micro uppercase font-bold">
              SPY (S&P 500 ETF)
            </span>
            <div className="flex items-center gap-2 mt-0.5">
              <span className="text-accent font-extrabold text-base">
                {latestSPY !== null ? `$${latestSPY.toFixed(2)}` : 'AWAITING FEED...'}
              </span>
              {spyPct !== null && (
                <span
                  className={`font-bold text-xs ${spyPct >= 0 ? 'text-positive' : 'text-negative'}`}
                >
                  {formatPercent(spyPct, { decimals: 2, signed: true })}
                </span>
              )}
            </div>
          </div>

          <div>
            <span className="text-ink-dim block text-micro uppercase font-bold">
              QQQ (Nasdaq 100 ETF)
            </span>
            <div className="flex items-center gap-2 mt-0.5">
              <span className="text-positive font-extrabold text-base">
                {latestQQQ !== null ? `$${latestQQQ.toFixed(2)}` : 'AWAITING FEED...'}
              </span>
              {qqqPct !== null && (
                <span
                  className={`font-bold text-xs ${qqqPct >= 0 ? 'text-positive' : 'text-negative'}`}
                >
                  {formatPercent(qqqPct, { decimals: 2, signed: true })}
                </span>
              )}
            </div>
          </div>

          <div>
            <span className="text-ink-dim block text-micro uppercase font-bold">
              Show
            </span>
            <div className="flex items-center gap-1 mt-1">
              {(['both', 'spy', 'qqq'] as const).map((mode) => (
                <button
                  key={mode}
                  onClick={() => setActiveSeries(mode)}
                  aria-pressed={activeSeries === mode}
                  className={`px-2 py-0.5 rounded text-micro uppercase font-bold transition-all cursor-pointer ${
                    activeSeries === mode
                      ? 'bg-accent-dim text-accent border border-line-accent'
                      : 'bg-raised text-ink-dim hover:text-ink border border-line'
                  }`}
                >
                  {mode}
                </button>
              ))}
            </div>
          </div>
        </div>

        {/* Live SVG Dual Line Area Chart or Awaiting Live Stream State */}
        {hasData ? (
          <div className="relative bg-page p-3 rounded-lg border border-line overflow-hidden">
            <div className="flex items-center justify-between text-micro text-ink-dim mb-2 font-bold uppercase">
              <span className="flex items-center gap-3">
                <span className="flex items-center gap-1 text-accent">
                  <span className="h-2 w-2 rounded-full bg-accent" /> SPY RELATIVE %
                </span>
                <span className="flex items-center gap-1 text-positive">
                  <span className="h-2 w-2 rounded-full bg-positive" /> QQQ RELATIVE %
                </span>
              </span>
              <span>
                {activeHoverPoint
                  ? `HOVER: SPY=${activeHoverPoint.spyPct !== null ? activeHoverPoint.spyPct.toFixed(2) + '%' : 'N/A'} | QQQ=${activeHoverPoint.qqqPct !== null ? activeHoverPoint.qqqPct.toFixed(2) + '%' : 'N/A'}`
                  : `RELATIVE % CHANGE (${domainMin.toFixed(1)}% TO ${domainMax >= 0 ? '+' : ''}${domainMax.toFixed(1)}%)`}
              </span>
            </div>

            <svg viewBox="0 0 600 180" className="w-full h-44 overflow-hidden">
              <line
                x1="0"
                y1={zeroY.toFixed(1)}
                x2="600"
                y2={zeroY.toFixed(1)}
                stroke="var(--border-strong)"
                strokeDasharray="4 4"
                strokeWidth="1"
              />
              <text x="4" y={Math.max(11, zeroY - 4)} fill="var(--text-muted)" fontSize="9">
                0.0%
              </text>

              {(activeSeries === 'both' || activeSeries === 'spy') && pathSPY && (
                <path
                  d={pathSPY}
                  fill="none"
                  stroke={PALETTE.accent}
                  strokeWidth="2.2"
                  strokeLinecap="round"
                />
              )}

              {(activeSeries === 'both' || activeSeries === 'qqq') && pathQQQ && (
                <path
                  d={pathQQQ}
                  fill="none"
                  stroke={PALETTE.positive}
                  strokeWidth="2.2"
                  strokeLinecap="round"
                />
              )}

              {hoverIndex !== null && (
                <line
                  x1={(hoverIndex / Math.max(1, pointsCount - 1)) * 600}
                  y1="0"
                  x2={(hoverIndex / Math.max(1, pointsCount - 1)) * 600}
                  y2="180"
                  stroke={PALETTE.info}
                  strokeWidth="1.2"
                  strokeDasharray="2 2"
                />
              )}

              {pointsData.map((_, idx) => (
                <rect
                  key={idx}
                  x={(idx / Math.max(1, pointsCount - 1)) * 600 - 5}
                  y="0"
                  width="10"
                  height="180"
                  fill="transparent"
                  onMouseEnter={() => setHoverIndex(idx)}
                  onMouseLeave={() => setHoverIndex(null)}
                  className="cursor-pointer"
                />
              ))}
            </svg>
          </div>
        ) : (
          <div className="h-44 w-full bg-page rounded-lg border border-dashed border-caution/30 flex flex-col items-center justify-center text-center p-4 space-y-2">
            <Radio className="w-6 h-6 text-caution animate-pulse" />
            <span className="text-xs font-bold text-caution uppercase tracking-widest">
              {error
                ? `SPY / QQQ: ${describeApiError(error)}`
                : 'AWAITING LIVE DATA STREAM FOR SPY / QQQ EQUITIES'}
            </span>
            <p className="text-micro text-ink-mute max-w-sm">
              Finnhub & Alpaca WebSocket stream connections active. Ticks will render automatically
              upon database ingestion.
            </p>
          </div>
        )}
      </div>
    </Card>
  );
}
