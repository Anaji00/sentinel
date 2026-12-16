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
import { drawerTicker, Owners } from './StockDrawer';
import StockSearch from './StockSearch';
import StockNews from './StockNews';
import StockRecords from './StockRecords';
import StockStory from './StockStory';
import StockNumbers from './StockNumbers';
import OptionsHistory from './OptionsHistory';
import ThesisPanel from './ThesisPanel';
import { TickerHero } from './TickerHero';
import WhatChanged from './WhatChanged';

export function FullStock({ symbol }: { symbol: string }) {
  const ticker = drawerTicker(symbol);
  const cmp = useCompare();
  const router = useRouter();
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
    <div className="h-full w-full space-y-4 overflow-y-auto p-2">
      <h1 className="sr-only">{ticker}</h1>
      <StockSearch />
      <div className="grid grid-cols-1 items-start gap-4 xl:grid-cols-[minmax(0,1.7fr)_minmax(20rem,1fr)]">
        <div className="min-w-0 space-y-4">
          <TickerHero symbol={ticker} />
          {other && <ComparePanel a={ticker} b={other} onSwap={() => router.push(`/stock/${other}?c=${ticker}`)} onClear={cmp.clear} />}
          <PeerCompare ticker={ticker} />
          <StockNews ticker={ticker} />
          <RelatedStocks ticker={ticker} />
          <SourceFacts ticker={ticker} />
          <StockNumbers ticker={ticker} />
          <StockStory ticker={ticker} />
          <OptionsHistory ticker={ticker} />
          <StockRecords ticker={ticker} />
          <AltDataStock ticker={ticker} />
        </div>
        <div className="min-w-0 space-y-4">
          <section aria-label="Signals pulling each way" className="rounded-md border border-line bg-raised p-4">
            <SignalTug ticker={ticker} />
          </section>
          <WhatChanged ticker={ticker} />
          <ThesisPanel ticker={ticker} />
          <Owners ticker={ticker} />
          <HeldBack ticker={ticker} />
        </div>
      </div>
    </div>
  );
}

export default FullStock;
