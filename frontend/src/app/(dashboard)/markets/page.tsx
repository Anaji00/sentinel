import React from 'react';
import { DataAge } from '@/components/ui/DataAge';
import { BondYieldsChartIsland, MarketChartsIsland, PredictionMarketPanelIsland } from '../charts/islands';
import { CryptoAnalyticsIsland, CryptoPriceChartIsland } from '../crypto/islands';
import { EquitiesFlowIsland, QuantRadarIsland } from '../options/islands';
import AltDataBoard from '@/components/AltDataBoard';
import DarkPoolFlowPanel from '@/components/DarkPoolFlowPanel';
import ChipPrices from '@/components/ChipPrices';
import CommodityBoard from '@/components/CommodityBoard';
import { LiveTape } from '@/components/LiveTape';
import { MarketsHeadline } from '@/components/PageHeadlines';
import { MarketPulse } from '@/components/MarketPulse';
import { OilStocks } from '@/components/OilStocks';
import OilRoutes from '@/components/OilRoutes';
import { RegimeStrip } from '@/components/RegimeStrip';
import { NewsMovers } from '@/components/StockNews';
import { TopCalls } from '@/components/TopCalls';
import { MarketMood } from '@/components/ui/MarketMood';
import { PageHeader } from '@/components/ui/PageHeader';
import { pickView, ViewTabs, type View } from '@/components/ui/ViewTabs';
import { groupOf, MARKET_GROUPS } from '@/lib/marketGroups';
import IntelHub from '@/components/IntelHub';

/**
 * Markets: what were three pages (Markets & Economy, Crypto, Options & Flow),
 * which all read the same price series and the same live stream. One page,
 * one tape across the top, four groups of views. The old addresses redirect here.
 */
const VIEWS: View[] = [
  { key: 'prices', label: 'Prices', hint: 'Stocks, oil, gold, crypto and rates, refreshed every few seconds' },
  { key: 'economy', label: 'Economy', hint: 'Interest rates, oil, and what prediction markets expect' },
  { key: 'altdata', label: 'Shipping & retail', hint: 'Ship traffic at ports and chokepoints, official retail sales and supply-chain pressure' },
  { key: 'crypto', label: 'Crypto', hint: "Bitcoin's price, futures funding, open interest and large transfers" },
  { key: 'flow', label: 'Big-money trades', hint: 'Block trades of $200k or more and large option prints' },
  { key: 'radar', label: 'Unusual volume', hint: 'Over 11,000 stocks swept for unusual volume and options orders' },
  { key: 'commodities', label: 'Commodities', hint: 'Oil, gas, metals, grains, coffee, cattle and lumber, with the stocks each helps or hurts' },
  { key: 'chips', label: 'Chips & GPUs', hint: 'Memory-chip spot prices and what it costs to rent a GPU' },
  { key: 'indices', label: 'Index flow', hint: 'How the S&P 500 and Nasdaq 100 are moving today' },
];

const DESCRIPTION: Record<string, string> = {
  prices:
    'Stocks, oil, gold, crypto and interest rates side by side, refreshed every few seconds. Click any chart to open it full size.',
  economy: 'Interest rates, oil stockpiles, and what betting markets expect from the Fed, elections and world events.',
  altdata:
    'Ship traffic at chokepoints and US ports, official US retail sales by kind of store, and a supply-chain pressure index. Context only: none of it drives a call or a trade.',
  crypto:
    "Bitcoin's price as it trades, plus what the futures market is paying to stay long or short, open interest, order flow and large wallet transfers.",
  flow: 'Unusually large trades: block trades, and large option prints from a feed about 15 minutes late.',
  radar: 'A radar sweeping over 11,000 stocks for unusual volume and options orders.',
  indices: 'How the S&P 500 and Nasdaq 100 are moving today.',
  commodities:
    'Oil, gas, metals, grains, coffee, cocoa, sugar, livestock and lumber: price, how each moved over a day, week, month and year, and the stocks each helps or hurts.',
  chips:
    'Memory-chip spot prices (DRAM, NAND flash, graphics memory) and what it costs to rent a GPU by the hour, with the stocks each one helps or hurts.',
};

export default async function MarketsPage({
  searchParams,
}: {
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  const view = pickView(VIEWS, (await searchParams).view);
  const group = groupOf(view.key);
  const groupTabs: View[] = MARKET_GROUPS.map((g) => ({ key: g.views[0], label: g.label }));
  const inGroup = group.views.map((key) => VIEWS.find((v) => v.key === key)!);
  return (
    <div className="flex w-full flex-col gap-4 pb-8 text-ink">
      <PageHeader
        title={view.key === 'prices' ? 'Markets' : view.label}
        claim={view.key === 'prices' ? <MarketsHeadline /> : undefined}
        description={DESCRIPTION[view.key]}
        related={[
          { href: '/calls', label: 'Stock signals' },
          { href: '/money', label: 'Who owns it' },
        ]}
      >
        <div className="flex flex-col items-start gap-1.5">
          <ViewTabs base="/markets" views={groupTabs} active={group.views[0]} />
          {inGroup.length > 1 && <ViewTabs base="/markets" views={inGroup} active={view.key} bare={VIEWS[0].key} />}
        </div>
      </PageHeader>
      <MarketMood />
      <LiveTape />
      <DataAge uses={['live bars', 'daily history']} />
      {view.key === 'prices' && (
        <>
          <MarketChartsIsland />
          <MarketPulse />
          <RegimeStrip />
          <TopCalls />
          <NewsMovers />
        </>
      )}
      {view.key === 'economy' && (
        <>
          <BondYieldsChartIsland />
          <OilStocks />
          <OilRoutes />
          <div className="min-h-[450px]">
            <PredictionMarketPanelIsland />
          </div>
        </>
      )}
      {view.key === 'altdata' && (
        <div className="space-y-8">
          <AltDataBoard />
          <IntelHub section="energy" />
        </div>
      )}
      {view.key === 'crypto' && (
        <>
          <CryptoPriceChartIsland />
          <div className="flex min-h-[450px] flex-col overflow-hidden border-t border-line">
            <CryptoAnalyticsIsland />
          </div>
        </>
      )}
      {view.key === 'flow' && (
        <div className="h-[75vh] min-h-[520px]">
          <DarkPoolFlowPanel />
        </div>
      )}
      {view.key === 'radar' && (
        <div className="flex min-h-[450px] flex-col overflow-hidden border-t border-line">
          <QuantRadarIsland />
        </div>
      )}
      {view.key === 'indices' && <EquitiesFlowIsland />}
      {view.key === 'commodities' && <CommodityBoard />}
      {view.key === 'chips' && <ChipPrices />}
    </div>
  );
}
