'use client';

/**
 * Lazy-loaded inner body of StockDrawer. Only downloaded when `?t=TICKER` is active,
 * keeping TickerHero, CandleChart, ComparePanel, and TickerInspector out of every page's initial JS.
 */

import React from 'react';
import Link from 'next/link';
import dynamic from 'next/dynamic';
import { Button } from './ui/Button';
import { Disclosure } from './ui/Disclosure';
import { IconClose } from './ui/icons';
import { LoadingLines } from './ui/Skeleton';
import { TickerHero } from './TickerHero';
import ComparePanel from './ComparePanel';
import HeldBack from './HeldBack';
import { useCompare } from '../lib/useCompare';
import RelatedStocks from './RelatedStocks';
import SourceFacts from './SourceFacts';
import ThesisPanel from './ThesisPanel';
import WhatChanged from './WhatChanged';
import TickerSurveillance from './TickerSurveillance';
import { useDialog } from './ui/useDialog';
import { Owners } from './StockDrawer';

const TickerInspector = dynamic(() => import('./TickerInspector'), {
  ssr: false,
  loading: () => <LoadingLines />,
});

export default function StockDrawerBody({ ticker, onClose }: { ticker: string; onClose: () => void }) {
  const dialog = useDialog(true, onClose, `${ticker} details`);
  const cmp = useCompare();
  const [detail, setDetail] = React.useState(false);

  return (
    <div className="fade-in fixed inset-0 z-50 bg-black/60" {...dialog.overlayProps}>
      <div
        className="drawer-in absolute inset-y-0 right-0 flex w-full max-w-[560px] flex-col gap-4 overflow-y-auto border-l border-line-strong bg-raised p-5 shadow-overlay"
        {...dialog.panelProps}
      >
        <div className="flex flex-wrap items-center justify-between gap-2">
          <Button
            variant="link"
            type="button"
            onClick={() => setDetail((v) => !v)}
            aria-expanded={detail}
            className="text-xs"
          >
            {detail ? 'Hide full detail' : 'Full detail: candles, funds, options'}
          </Button>
          <div className="ml-auto flex items-center gap-2">
            <Link
              href={`/stock/${encodeURIComponent(ticker)}`}
              className="rounded-md border border-line-accent bg-accent-dim px-2.5 py-1 text-xs font-medium text-accent hover:border-accent"
            >
              Open War-Room →
            </Link>
            <Button variant="outline" size="icon" onClick={onClose} aria-label="Close">
              <IconClose />
            </Button>
          </div>
        </div>
        <TickerHero symbol={ticker} />
        {cmp.other && <ComparePanel a={ticker} b={cmp.other} onSwap={cmp.swap} onClear={cmp.clear} />}
        <WhatChanged ticker={ticker} />
        <ThesisPanel ticker={ticker} />
        <Disclosure variant="row" label={`More about ${ticker}`} hint="owners, facts, related stocks" storageKey="drawer:more">
          <Owners ticker={ticker} />
          <SourceFacts ticker={ticker} />
          <RelatedStocks ticker={ticker} />
          <HeldBack ticker={ticker} />
        </Disclosure>
        {detail && (
          <>
            <TickerSurveillance symbol={ticker} />
            <TickerInspector symbol={ticker} embedded />
          </>
        )}
      </div>
    </div>
  );
}
