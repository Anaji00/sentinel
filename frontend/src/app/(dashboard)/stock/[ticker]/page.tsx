import React, { Suspense } from 'react';
import FullStock from '@/components/FullStock';

export default async function StockPage({ params }: { params: Promise<{ ticker: string }> }) {
  const { ticker } = await params;
  // The compared stock lives in the address, which needs a Suspense boundary.
  return (
    <Suspense fallback={null}>
      <FullStock symbol={decodeURIComponent(ticker)} />
    </Suspense>
  );
}
