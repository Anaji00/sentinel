import React from 'react';
import AutoTradePanel from '@/components/AutoTradePanel';
import B1Exposure from '@/components/B1Exposure';
import { PageHeader } from '@/components/ui/PageHeader';

/** The paper account, to look at only: what it holds, what was sent and how exposed it is. Nothing here places or cancels an order. */
export default function PortfolioPage() {
  return (
    <div className="h-full w-full space-y-4 overflow-y-auto p-2">
      <PageHeader
        title="Portfolio"
        description="The practice account: what the model holds, what it traded and how exposed it is. View only."
        related={[
          { href: '/performance', label: 'How it has done' },
          { href: '/calls', label: 'Calls' },
        ]}
      />
      <AutoTradePanel />
      <B1Exposure />
    </div>
  );
}
