import React from 'react';
import { PageHeader } from '@/components/ui/PageHeader';
import WhatsComing from '@/components/WhatsComing';
import HeadlineCheck from '@/components/HeadlineCheck';
import LocalMoney from '@/components/LocalMoney';

export const metadata = {
  title: 'Your morning | Sentinel',
  description: "What's coming this week, which headlines say more than the facts, and the money where you live.",
};

/** The page an ordinary reader opens each morning (reports/Everyday reader features - 16 Dec.md). Public data and rules; no AI. */
export default function MorningPage() {
  return (
    <div className="mx-auto flex w-full max-w-7xl flex-col gap-6 p-2">
      <PageHeader
        title="Your morning"
        description="What's coming this week, which market headlines say more than the facts behind them, and the money where you live."
        related={[
          { href: '/markets?view=economy', label: 'The economy' },
          { href: '/filings', label: 'Filings' },
          { href: '/money', label: 'Who owns whom' },
        ]}
      />
      <WhatsComing />
      <HeadlineCheck />
      <LocalMoney />
    </div>
  );
}
