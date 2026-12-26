import React from 'react';
import AiBook from '@/components/AiBook';
import { DataAge } from '@/components/ui/DataAge';
import AutoTradePanel from '@/components/AutoTradePanel';
import { BookLead } from '@/components/BookLead';
import BookExposure from '@/components/BookExposure';
import B1Exposure from '@/components/B1Exposure';
import ModelPortfolio from '@/components/ModelPortfolio';
import { ModelHealth } from '@/components/ModelHealth';
import PaperTradingBook from '@/components/PaperTradingBook';
import PortfolioLab from '@/components/PortfolioLab';
import SignalAttribution from '@/components/SignalAttribution';
import StrategyPerformance from '@/components/StrategyPerformance';
import { PaperLedger, ProducerGrades, TrackRecord } from '@/components/TrackRecord';
import { PageHeader } from '@/components/ui/PageHeader';
import RuleScorecard from '@/components/RuleScorecard';
import Scoreboard from '@/components/Scoreboard';
import Yardstick from '@/components/Yardstick';
import { pickView, ViewTabs, type View } from '@/components/ui/ViewTabs';
import IntelHub from '@/components/IntelHub';
import { Disclosure } from '@/components/ui/Disclosure';

/**
 * Performance, in four views so no one has to scroll through all of it: Now (the practice portfolio and the trader),
 * Record (were the calls right, led by the scoreboard), Research (how the methods did over years) and AI book (the AI calls on paper). The old addresses
 * redirect here.
 */
const VIEWS: View[] = [
  { key: 'now', label: 'Now', hint: 'The practice portfolio, what it holds and what the trader did' },
  { key: 'record', label: 'Record', hint: 'Were the calls right, and by whom' },
  { key: 'research', label: 'Research', hint: 'Backtests over years and what drives the signals' },
  { key: 'ai', label: 'AI book', hint: 'The AI analysts’ own calls as a paper portfolio; it places no orders' },
];

const DESCRIPTION: Record<string, string> = {
  now: 'Practice money only. How the model portfolio is doing against the S&P 500, what it holds, and what the auto-trader sent.',
  record: 'Were the calls right? Every closed idea against the S&P 500 after costs, and how that compares with luck.',
  research: 'How the methods did on past data after costs, and which signals drive the returns. Past data is not a forecast.',
  ai: 'The AI analysts’ own stock calls held as a paper portfolio. No orders are placed.',
};

const TITLE: Record<string, string> = {
  now: 'The practice account',
  record: 'Were we right?',
  research: 'How the methods did on past data',
  ai: 'The AI analysts’ own book',
};

export default async function PerformancePage({ searchParams }: { searchParams: Promise<Record<string, string | string[] | undefined>> }) {
  const view = pickView(VIEWS, (await searchParams).view);
  return (
    <div className="w-full space-y-4 pb-8">
      <PageHeader
        title={TITLE[view.key]}
        claim={view.key === 'now' ? <BookLead /> : undefined}
        description={DESCRIPTION[view.key]}
        related={[
          { href: '/calls', label: 'Stock signals' },
          { href: '/methodology', label: 'How it works' },
        ]}
      >
        <ViewTabs base="/performance" views={VIEWS} active={view.key} />
      </PageHeader>
      <DataAge model uses={['daily history', 'model', 'trade ideas']} />
      {view.key === 'now' && (
        <div className="space-y-4">
          <ModelPortfolio />
          <BookExposure />
          <B1Exposure />
          <Yardstick />
          <AutoTradePanel />
          <div className="max-h-[80vh] min-h-[320px] overflow-auto">
            <PaperTradingBook />
          </div>
        </div>
      )}
      {view.key === 'record' && (
        <div className="space-y-4">
          <Scoreboard />
          <TrackRecord />
          <PaperLedger />
          <ProducerGrades />
          <RuleScorecard />
          <ModelHealth />
          <Disclosure variant="row" label="every signal family graded against what happened" storageKey="performance:receipts">
            <IntelHub section="receipts" />
          </Disclosure>
        </div>
      )}
      {view.key === 'research' && (
        <div className="space-y-4">
          <StrategyPerformance />
          <SignalAttribution />
          <PortfolioLab />
        </div>
      )}
      {view.key === 'ai' && <AiBook />}
    </div>
  );
}
