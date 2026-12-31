'use client';

/**
 * One stock on its own page: name, price and which way the evidence leans, the chart (drag across it or tap a mark), the
 * signals pulling each way and what was not read, who owns it, then what changed, the two sides of the case and the detail. The side drawer stays for a quick look.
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
import SourceFacts from './SourceFacts';
import SourceGaps from './SourceGaps';
import { drawerTicker } from './StockDrawer';
import { OwnersBand, SignalColumns, StockTop } from './StockFront';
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
import { ModelAndCall, useStockHead } from './TickerHero';
import CandleChart from './CandleChart';
import KeyFacts from './KeyFacts';
import PriceAlerts from './PriceAlerts';
import StockRecord from './StockRecord';
import WhatChanged from './WhatChanged';
import EntityRosettaCard from './EntityRosettaCard';
import ShortSqueezeCockpit from './ShortSqueezeCockpit';
import { Tabs } from './ui/Tabs';

type StockDockTab = 'story' | 'numbers' | 'options' | 'records';

const DOCK_TABS: { id: StockDockTab; label: string }[] = [
  { id: 'story', label: 'The story' },
  { id: 'numbers', label: 'Numbers and peers' },
  { id: 'options', label: 'Options and shorts' },
  { id: 'records', label: 'Records and contracts' },
];

export function FullStock({ symbol }: { symbol: string }) {
  const ticker = drawerTicker(symbol);
  const cmp = useCompare();
  const router = useRouter();
  const head = useStockHead(ticker);
  const [dockTab, setDockTab] = React.useState<StockDockTab>('story');

  if (!ticker) {
    return (
      <div className="gutter py-14">
        <h1 className="title-2">That is not a stock symbol</h1>
        <Link href="/calls" className="prose-link mt-4 inline-block">
          Look one up on Calls
        </Link>
      </div>
    );
  }
  const other = cmp.other && cmp.other !== ticker ? cmp.other : '';
  return (
    <div className="w-full">
      <StockTop ticker={ticker} head={head} />
      <div className="gutter pt-6">
        <CandleChart ticker={ticker} wide />
        {other && <ComparePanel a={ticker} b={other} onSwap={() => router.push(`/stock/${other}?c=${ticker}`)} onClear={cmp.clear} />}
        <KeyFacts ticker={ticker} price={head.last} />
        <StockRecord ticker={ticker} />
      </div>
      <SignalColumns ticker={ticker} />
      <OwnersBand ticker={ticker} />

      <div className="gutter grid grid-cols-1 items-start gap-x-16 gap-y-6 pt-12 lg:grid-cols-2">
        <div className="min-w-0 space-y-2">
          <WhatChanged ticker={ticker} />
          <SourceGaps section="What changed" />
        </div>
        <div className="min-w-0 space-y-6">
          <ThesisPanel ticker={ticker} />
          <div className="@container">
            <ModelAndCall t={ticker} head={head} />
          </div>
          <PriceAlerts ticker={ticker} price={head.last} />
          <HeldBack ticker={ticker} />
        </div>
      </div>
      <div className="gutter pt-10">
        <StockIntelHeader ticker={ticker} />
      </div>

      {/* Lazy-mounted 4-tab Deep Dock: only active tab fetches its SWR endpoints */}
      <section aria-label={`${ticker} deep research`} className="gutter space-y-5 pb-14 pt-10">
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
          <div role="tabpanel" className="space-y-4">
            <div className="space-y-2">
              <OptionsHistory ticker={ticker} />
              <SourceGaps section="Options & Short Positioning" />
            </div>
            <ShortSqueezeCockpit ticker={ticker} />
          </div>
        )}

        {dockTab === 'records' && (
          <div role="tabpanel" className="space-y-4">
            <EntityRosettaCard ticker={ticker} />
            <div className="space-y-2">
              <StockPublicData ticker={ticker} />
              <SourceGaps section="Public data" />
            </div>
            <VendorBridgeCard ticker={ticker} />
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
