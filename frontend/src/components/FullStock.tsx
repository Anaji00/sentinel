'use client';

/**
 * One stock on its own page: price and chart first (drag across it or tap a mark), what changed beside it, then the signals
 * pulling each way, the two sides of the case and the facts behind them. The side drawer stays for a quick look.
 */

import React from 'react';
import Link from 'next/link';
import { useRouter } from 'next/navigation';
import { useCompare } from '../lib/useCompare';
import { AltDataStock } from './AltDataStock';
import ComparePanel from './ComparePanel';
import HeldBack from './HeldBack';
import { PeerCompare } from './PeerCompare';
import RelatedStocks from './RelatedStocks';
import { SignalTug } from './SignalTug';
import SourceFacts from './SourceFacts';
import SourceGaps from './SourceGaps';
import { drawerTicker, Owners } from './StockDrawer';
import { StockIntelHeader } from './StockIntelHeader';
import StockFilings from './StockFilings';
import StockNews from './StockNews';
import StockRecords from './StockRecords';
import StockStory from './StockStory';
import StockNumbers from './StockNumbers';
import OptionsHistory from './OptionsHistory';
import { VendorBridgeCard } from './SurveillanceAlphaBridge';
import { StockPublicData } from './PublicDataPack';
import ThesisPanel from './ThesisPanel';
import { TickerHero } from './TickerHero';
import WhatChanged from './WhatChanged';
import { Tabs } from './ui/Tabs';

type StockDockTab = 'story' | 'numbers' | 'options' | 'records';

const DOCK_TABS: { id: StockDockTab; label: string }[] = [
  { id: 'story', label: 'Story & Catalysts' },
  { id: 'numbers', label: 'Numbers & Peers' },
  { id: 'options', label: 'Options & Shorts' },
  { id: 'records', label: 'Ownership, Records & Civic' },
];

export function FullStock({ symbol }: { symbol: string }) {
  const ticker = drawerTicker(symbol);
  const cmp = useCompare();
  const router = useRouter();
  const [dockTab, setDockTab] = React.useState<StockDockTab>('story');

  if (!ticker) {
    return (
      <div className="space-y-3 p-2">
        <p className="text-sm text-ink">That is not a stock symbol.</p>
        <Link href="/calls" className="text-sm text-accent hover:underline">
          Look one up on Calls
        </Link>
      </div>
    );
  }
  const other = cmp.other && cmp.other !== ticker ? cmp.other : '';
  return (
    <div className="w-full space-y-5 pb-8">
      <h1 className="sr-only">{ticker}</h1>

      {/* Balanced War-Room Grid: Hero + Multi-Domain Intel beside Signal Tug & Thesis */}
      <div className="grid grid-cols-1 items-start gap-4 xl:grid-cols-[minmax(0,1.65fr)_minmax(20rem,1fr)]">
        <div className="min-w-0 space-y-4">
          <TickerHero symbol={ticker} />
          {other && (
            <ComparePanel
              a={ticker}
              b={other}
              onSwap={() => router.push(`/stock/${other}?c=${ticker}`)}
              onClear={cmp.clear}
            />
          )}
          <StockIntelHeader ticker={ticker} />
        </div>
        <div className="min-w-0 space-y-4">
          <section aria-label="Signals pulling each way" className="rounded-md border border-line bg-raised p-4">
            <SignalTug ticker={ticker} />
          </section>
          <div className="space-y-2">
            <WhatChanged ticker={ticker} />
            <SourceGaps section="What changed" />
          </div>
          <ThesisPanel ticker={ticker} />
          <HeldBack ticker={ticker} />
        </div>
      </div>

      {/* Lazy-mounted 4-tab Deep Dock: only active tab fetches its SWR endpoints */}
      <section aria-label={`${ticker} deep research`} className="space-y-4 border-t border-line pt-4">
        <Tabs
          tabs={DOCK_TABS}
          activeTab={dockTab}
          onChange={(id) => setDockTab(id as StockDockTab)}
        />

        {dockTab === 'story' && (
          <div role="tabpanel" className="space-y-4">
            <div className="space-y-2">
              <StockStory ticker={ticker} />
              <SourceGaps section="What happened around each move" />
            </div>
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-4 items-start">
              <div className="space-y-2">
                <StockNews ticker={ticker} />
                <SourceGaps section="News" />
                <StockFilings ticker={ticker} />
                <SourceGaps section="What the company filed" />
              </div>
              <div className="space-y-4">
                <SourceFacts ticker={ticker} />
                <RelatedStocks ticker={ticker} />
              </div>
            </div>
          </div>
        )}

        {dockTab === 'numbers' && (
          <div role="tabpanel" className="space-y-4">
            <div className="space-y-2">
              <StockNumbers ticker={ticker} />
              <SourceGaps section="The numbers" />
            </div>
            <PeerCompare ticker={ticker} />
            <div className="space-y-2">
              <AltDataStock ticker={ticker} />
              <SourceGaps section="Alternative data" />
            </div>
          </div>
        )}

        {dockTab === 'options' && (
          <div role="tabpanel">
            <div className="space-y-2">
              <OptionsHistory ticker={ticker} />
              <SourceGaps section="Options & Short Positioning" />
            </div>
          </div>
        )}

        {dockTab === 'records' && (
          <div role="tabpanel" className="space-y-4">
            <div className="space-y-2">
              <StockPublicData ticker={ticker} />
              <SourceGaps section="Public data" />
            </div>
            <VendorBridgeCard ticker={ticker} />
            <Owners ticker={ticker} />
            <div className="space-y-2">
              <StockRecords ticker={ticker} />
              <SourceGaps section="On record" />
            </div>
          </div>
        )}
      </section>
    </div>
  );
}

export default FullStock;
