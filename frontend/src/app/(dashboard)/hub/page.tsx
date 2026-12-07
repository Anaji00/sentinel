import React from 'react';
import IntelHub from '@/components/IntelHub';
import { PageHeader } from '@/components/ui/PageHeader';

export default function HubPage() {
  return (
    <div className="flex h-full w-full flex-col gap-4 overflow-y-auto p-2">
      <PageHeader
        title="Desk Hub"
        description="Morning brief, watchlist blast radius, supply-chain shock ripple simulator, unified ticker timeline, energy & freight stress, catalyst calendar, and track-record receipts."
        related={[
          { href: '/intel', label: 'Intel console' },
          { href: '/osint', label: 'Open-source intel' },
          { href: '/performance', label: 'Performance' },
        ]}
      />
      <IntelHub />
    </div>
  );
}
