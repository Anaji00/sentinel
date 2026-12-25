import React, { Suspense } from 'react';
import { WhoIsWatching } from '@/components/WhoIsWatching';
import CivicWatch from '@/components/CivicWatch';

export default function WatchPage() {
  return (
    <div className="gutter w-full space-y-10 py-7">
      {/* CivicWatch reads ?town= from the URL, which needs a Suspense boundary. */}
      <Suspense fallback={null}>
        <CivicWatch />
      </Suspense>
      <WhoIsWatching />
    </div>
  );
}
