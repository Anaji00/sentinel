import React from 'react';
import PlacesIndex from '@/components/places/PlacesIndex';

/** The straits and coasts where trouble reaches everyone, each with one word on its state. */
export default function PlacesPage() {
  return (
    <div>
      <header className="gutter pb-6 pt-10">
        <h1 className="title-1 max-w-[12em] text-ink">Can ships get through?</h1>
        <p className="mt-4 max-w-[36em] text-[20px] leading-[1.45] text-ink-dim">Five waters the world depends on, and whether ships can use them today.</p>
      </header>
      <PlacesIndex />
    </div>
  );
}
