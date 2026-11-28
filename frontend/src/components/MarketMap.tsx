'use client';

/**
 * The market as a map: a block per sector, sized by what its companies are worth and tinted by the day's move. Tapping a
 * sector opens its stocks the same way; tapping a stock opens it. The sentence above follows whatever you point at. Every
 * block also carries its move as a signed number, so colour is never the only cue.
 */

import React, { useEffect, useState } from 'react';
import { usePathname, useRouter } from 'next/navigation';
import useSWR from 'swr';
import { failedWithout } from '../lib/dataHealth';
import { fetcher } from '../lib/api';
import { groupSentence, isBuilding, sessionNote, signedPct, type HeatGroup, type Heatmap, type Screener } from '../lib/scan';
import { retryWhenWarm } from '../lib/scanRetry';
import { dayChange, daySentence, type SectorWeek } from '../lib/sectorWeek';
import { useReplay } from '../lib/useReplay';
import { TimeScrubber } from './ui/TimeScrubber';
import { squarify, tintStrength, type Rect } from '../lib/treemap';
import { drawerTicker } from './StockDrawer';
import { Button } from './ui/Button';
import { POLL } from './ui/DataProvider';
import { PanelError } from './ui/PanelError';
import { LoadingLines } from './ui/Skeleton';

interface Block {
  key: string;
  label: string;
  size: number;
  change: number | null;
}

const tint = (pct: number | null) => {
  const s = tintStrength(pct);
  return s === 0 ? 'var(--bg-inset)' : `color-mix(in srgb, var(${(pct ?? 0) >= 0 ? '--positive' : '--negative'}) ${s}%, var(--bg-inset))`;
};

function Blocks({ blocks, width, height, onPoint, onPick }: { blocks: Block[]; width: number; height: number; onPoint: (key: string | null) => void; onPick: (key: string) => void }) {
  const rects: Rect<Block>[] = squarify(blocks, width, height);
  return (
    <>
      {rects.map(({ item, x, y, w, h }) => {
        const roomy = w > 62 && h > 34;
        const tiny = w < 30 || h < 16;
        return (
          <Button
            key={item.key}
            variant="ghost"
            onClick={() => onPick(item.key)}
            onPointerEnter={() => onPoint(item.key)}
            onFocus={() => onPoint(item.key)}
            aria-label={`${item.label}${item.change == null ? ', move not available' : `, ${signedPct(item.change)}`}`}
            title={`${item.label}${item.change == null ? '' : ` ${signedPct(item.change)}`}`}
            className="absolute! flex flex-col items-start justify-start overflow-hidden rounded-none! border border-page p-1 text-left leading-tight hover:z-10 hover:outline hover:outline-2 hover:outline-ink focus-visible:z-10"
            style={{ left: `${(x / width) * 100}%`, top: `${(y / height) * 100}%`, width: `${(w / width) * 100}%`, height: `${(h / height) * 100}%`, background: tint(item.change) }}
          >
            {!tiny && <span className="max-w-full truncate text-xs font-semibold text-ink">{item.label}</span>}
            {roomy && item.change != null && <span className="font-mono text-xs tabular-nums text-ink">{signedPct(item.change)}</span>}
          </Button>
        );
      })}
    </>
  );
}

export function MarketMap() {
  const [open, setOpen] = useState<string | null>(null);
  const [point, setPoint] = useState<string | null>(null);
  const [equal, setEqual] = useState(false);
  const pathname = usePathname() || '/';
  const router = useRouter();
  // The same drawer every ticker opens, keeping the page where it is.
  const openStock = (ticker: string) => {
    const next = new URLSearchParams(window.location.search);
    next.set('t', drawerTicker(ticker));
    router.push(`${pathname}?${next.toString()}`, { scroll: false });
  };
  // The box is measured so the blocks are squarest at the shape actually on screen.
  const [box, setBox] = useState<HTMLDivElement | null>(null);
  const [dim, setDim] = useState({ w: 1000, h: 460 });
  useEffect(() => {
    if (!box || typeof ResizeObserver === 'undefined') return;
    const ro = new ResizeObserver(() => setDim({ w: Math.max(200, box.clientWidth), h: Math.max(200, box.clientHeight) }));
    ro.observe(box);
    return () => ro.disconnect();
  }, [box]);

  const map = useSWR<Heatmap>('/market/heatmap?by=sector', fetcher, { refreshInterval: POLL.standard, revalidateOnFocus: false, onErrorRetry: retryWhenWarm });
  const inside = useSWR<Screener>(open ? `/stocks/screener?sort=change_pct&limit=500&min_cap=1000000000&sector=${encodeURIComponent(open)}` : null, fetcher, { revalidateOnFocus: false });

  const week = useSWR<SectorWeek>('/market/sector-week', fetcher, { refreshInterval: POLL.rare, revalidateOnFocus: false, shouldRetryOnError: false });
  const weekDays = week.data?.days ?? [];
  const replay = useReplay(weekDays.length, 6_000);
  const replayDay = !open && week.data && replay.index !== null ? replay.index : null;
  const dayName = (iso: string) => new Date(`${iso}T12:00:00Z`).toLocaleDateString('en-GB', { weekday: 'long', day: 'numeric', month: 'short', timeZone: 'UTC' });

  const groups: HeatGroup[] = map.data?.groups ?? [];
  const sized = groups.map((g) => ({ g, cap: (g as HeatGroup & { market_cap?: number | null }).market_cap ?? 0 }));
  const sectorBlocks: Block[] = sized.map(({ g, cap }) => ({ key: g.key, label: g.label, size: equal ? 1 : cap, change: replayDay === null || !week.data ? g.change_pct : dayChange(week.data, g.key, replayDay) }));
  const stockBlocks: Block[] = (inside.data?.rows ?? []).map((r) => ({ key: r.ticker, label: r.ticker, size: equal ? 1 : (r.market_cap ?? 0), change: r.change_pct }));

  const pointedGroup = !open ? groups.find((g) => g.key === point) : undefined;
  const pointedStock = open ? stockBlocks.find((b) => b.key === point) : undefined;
  const openGroup = groups.find((g) => g.key === open);
  const replayedBlock = replayDay !== null && point ? sectorBlocks.find((b) => b.key === point) : undefined;
  const sentence = replayDay !== null && week.data
    ? replayedBlock
      ? `${replayedBlock.label} on ${dayName(week.data.days[replayDay])}: ${replayedBlock.change == null ? 'no figure stored' : signedPct(replayedBlock.change)}.`
      : daySentence(week.data, replayDay, dayName(week.data.days[replayDay]))
    : pointedGroup
    ? (groupSentence(pointedGroup) ?? `${pointedGroup.label}: no move to show.`)
    : pointedStock
      ? `${pointedStock.label} ${pointedStock.change == null ? 'has no move to show' : `${pointedStock.change >= 0 ? 'rose' : 'fell'} ${Math.abs(pointedStock.change).toFixed(2)}%`}. Tap to open it.`
      : openGroup
        ? (groupSentence(openGroup) ?? openGroup.label)
        : 'The market as a map. Point at a sector to read it, tap to look inside.';

  return (
    <section aria-label="Market map" className="space-y-2 rounded-md border border-line bg-raised p-3">
      <p aria-live="polite" className="min-h-[2.8em] text-lead font-semibold leading-snug text-ink">
        {sentence}
      </p>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <nav aria-label="Map level" className="flex items-center gap-2 text-sm">
          <Button variant="link" onClick={() => { setOpen(null); setPoint(null); }} disabled={!open} className={open ? 'text-sm' : 'text-sm text-ink! no-underline'}>
            All sectors
          </Button>
          {open && <span className="text-ink">/ {openGroup?.label ?? open}</span>}
        </nav>
        <div role="group" aria-label="Block size" className="flex gap-1.5">
          <Button size="sm" pressed={!equal} onClick={() => setEqual(false)}>
            Sized by company value
          </Button>
          <Button size="sm" pressed={equal} onClick={() => setEqual(true)}>
            All the same size
          </Button>
        </div>
      </div>
      {!open && groups.length > 0 && weekDays.length > 1 && (
        <div className="space-y-1">
          <TimeScrubber replay={replay} count={weekDays.length} label="Day of the last week" valueText={dayName(weekDays[replay.index ?? weekDays.length - 1])} playLabel="Play the week" resetLabel="Back to the latest" />
          {replayDay !== null && <p className="text-micro text-ink-mute">Closing prices, day on day. Block sizes use today&apos;s company values.</p>}
        </div>
      )}
      {failedWithout(map.error, map.data) && !isBuilding(map.error) ? (
        <PanelError what="the market map" inline />
      ) : !map.data ? (
        <LoadingLines lines={6} label="Drawing the market map. The first load can take about half a minute." />
      ) : groups.length === 0 ? (
        <p role="status" className="text-xs text-ink-mute">{map.data.note ?? 'No sector data yet.'}</p>
      ) : open && failedWithout(inside.error, inside.data) ? (
        <PanelError what={`the stocks in ${open}`} inline onRetry={() => void inside.mutate()} />
      ) : open && !inside.data ? (
        <LoadingLines lines={6} label={`Opening ${open}`} />
      ) : (
        <div ref={setBox} className="relative h-[62vh] min-h-80 w-full" onPointerLeave={() => setPoint(null)}>
          <Blocks
            blocks={open ? stockBlocks : sectorBlocks}
            width={dim.w}
            height={dim.h}
            onPoint={setPoint}
            onPick={(k) => {
              if (open) openStock(k);
              else {
                setOpen(k);
                setPoint(null);
              }
            }}
          />
        </div>
      )}
      {map.data && (
        <p className="text-micro text-ink-mute">
          {sessionNote(map.data.session)} Companies worth $1 billion or more. Sectors come from SEC industry codes, so a company can sit somewhere you would not expect.
          {open && inside.data ? ` Inside a sector you see the ${stockBlocks.length} stocks the model ranks, which can be fewer than the sector figure covers; one with no known value is left off when sized by value.` : ''}
        </p>
      )}
    </section>
  );
}

export default MarketMap;
