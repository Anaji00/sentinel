import React from 'react';
import PlacesIndex from '@/components/places/PlacesIndex';
import { PageHeader } from '@/components/ui/PageHeader';

/** The straits and coasts where trouble reaches everyone, each with one word on its state. */
export default function PlacesPage() {
  return (
    <div className="flex w-full flex-col gap-4 pb-8">
      <PageHeader
        title="Sensitive places"
        description="Five waters the world depends on, and whether ships can use them today."
        related={[
          { href: '/intel', label: 'World map and feed' },
          { href: '/osint', label: 'Open-source intel' },
        ]}
      />
      <PlacesIndex />
    </div>
  );
}
