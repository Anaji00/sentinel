import React from 'react';
import { DataAge } from '@/components/ui/DataAge';
import Institutional13FPanel from '@/components/Institutional13FPanel';
import FilingsStream from '@/components/FilingsStream';
import { PageHeader } from '@/components/ui/PageHeader';
import { InsiderIntent } from '@/components/InsiderIntent';

export const metadata = {
  title: 'Filings & fund holdings | Sentinel',
  description: 'Company filings as they reach the SEC, and what the big funds own.',
};

export default function FilingsPage() {
  return (
    <div className="flex flex-col gap-6 p-2 max-w-7xl mx-auto w-full">
      <PageHeader
        title="Filings & fund holdings"
        description="Company filings as they reach the SEC (big events, ownership stakes, insider sales), and what the largest funds own each quarter."
        related={[
          { href: '/markets?view=flow', label: 'Big-money flow' },
          { href: '/money', label: 'Who owns whom' },
          { href: '/calls', label: 'Look up a stock' },
        ]}
      />
      <DataAge uses={['filings', 'insider trades']} />

      {/* The page promised "8-K material events ... and regulatory disclosures"
          in its own subtitle and rendered only the 13F panel. `/filings/latest`
          serves the disclosure stream and had no caller. */}
      <div className="min-h-[24rem]">
        <FilingsStream />
      </div>

      <InsiderIntent />

      <Institutional13FPanel />
    </div>
  );
}
