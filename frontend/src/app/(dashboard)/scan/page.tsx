import React from 'react';
import { DataAge } from '@/components/ui/DataAge';
import ScanBoard from '@/components/ScanBoard';
import { PageHeader } from '@/components/ui/PageHeader';

export default function ScanPage() {
  return (
    <div className="w-full space-y-6">
      <PageHeader
        title="Scan the market"
        description="Where the market is moving and which stocks to look at: how broad today's move is, how each sector did, and a list you can sort by size of move, unusual volume or the model's view."
        related={[{ href: '/calls', label: 'Stock signals' }, { href: '/markets', label: 'Markets' }]}
      />
      <DataAge model uses={['daily history', 'model']} />
      <ScanBoard />
    </div>
  );
}
