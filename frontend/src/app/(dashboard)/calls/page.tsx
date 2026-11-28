import React from 'react';
import { DataAge } from '@/components/ui/DataAge';
import CallsWorkspace from '@/components/CallsWorkspace';
import Desk from '@/components/Desk';
import SignalBoard from '@/components/SignalBoard';
import StockSearch from '@/components/StockSearch';
import StockPredictions from '@/components/StockPredictions';
import { CallsHeadline } from '@/components/PageHeadlines';
import { FreshnessStrip } from '@/components/TrackRecord';
import TradingSignals from '@/components/TradingSignals';
import { PageHeader } from '@/components/ui/PageHeader';
import { pickView, ViewTabs, type View } from '@/components/ui/ViewTabs';

/**
 * Calls: what were Stock calls, Signal board and Trade signals. The workspace
 * at the top answers "what now"; the views below hold each old page's depth.
 * The old addresses redirect here.
 */
const VIEWS: View[] = [
  { key: 'board', label: 'Every unusual stock', hint: 'The full board: every stock with unusual activity and its votes' },
  { key: 'signals', label: 'Proven signals', hint: 'Only patterns that have reliably moved prices across years of data' },
  { key: 'record', label: 'How the calls did', hint: 'Every call the analysts and the model made, and how often each was right' },
];

/** The two ways to work through unusual stocks: by the evidence, or by who has broken away from their peers. */
const MODES: View[] = [
  { key: 'evidence', label: 'By the evidence', hint: "The model's picks and every unusual stock, with the evidence behind each" },
  { key: 'peers', label: 'Moving against peers', hint: 'Stocks breaking away from similar ones: the list, the chart and both sides of the case' },
];

export default async function CallsPage({
  searchParams,
}: {
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  const params = await searchParams;
  const view = pickView(VIEWS, params.view);
  const mode = pickView(MODES, params.mode);
  const modeTabs = <ViewTabs base="/calls" views={MODES} active={mode.key} param="mode" />;
  if (mode.key === 'peers') {
    return (
      <div className="h-full w-full space-y-3 overflow-y-auto p-2">
        <PageHeader title="Calls" description="Stocks moving against their peers. Pick one on the left; its chart is in the middle and both sides of the case are on the right." related={[{ href: '/performance?view=record', label: 'How the calls did' }]}>
          {modeTabs}
        </PageHeader>
        <Desk />
      </div>
    );
  }
  return (
    <div className="h-full w-full space-y-5 overflow-y-auto p-2">
      <PageHeader
        title="Calls"
        description="Stocks where something unusual is happening, what the model thinks of each, and the evidence behind it. Pick one on the left, or look up any stock below, to see why it is moving. The calls cover companies worth $10 billion or more."
        related={[
          { href: '/performance', label: 'Performance' },
          { href: '/markets', label: 'Markets' },
          { href: '/methodology', label: 'How it works' },
        ]}
      >
        {modeTabs}
      </PageHeader>
      <CallsHeadline />
      <DataAge model uses={['signal board', 'model', 'trade ideas', 'news', 'filings', 'option chains']} />
      <StockSearch />
      <CallsWorkspace />
      <div className="flex flex-wrap items-center justify-between gap-3 border-t border-line pt-5">
        <h2 className="text-head font-semibold text-ink">{view.label}</h2>
        <ViewTabs base="/calls" views={VIEWS} active={view.key} />
      </div>
      {view.key === 'board' && (
        <>
          <FreshnessStrip />
          <SignalBoard />
        </>
      )}
      {view.key === 'signals' && <TradingSignals />}
      {view.key === 'record' && <StockPredictions withIdeas={false} />}
    </div>
  );
}
