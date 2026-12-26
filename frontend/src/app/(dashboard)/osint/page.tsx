import React from 'react';
import GeoRiskLine from '@/components/GeoRiskLine';
import OsintThreatMatrix from '@/components/OsintThreatMatrix';
import SituationalWatch from '@/components/SituationalWatch';
import IntelHub from '@/components/IntelHub';
import { PageHeader } from '@/components/ui/PageHeader';

/** Open-source intel for the world: public-source stories ranked by how unusual they are. */
export default function OsintPage() {
  return (
    <div className="flex w-full flex-col gap-4 pb-8">
      <PageHeader
        title="Open-source reports"
        description="Stories from public sources, ranked by how unusual they are: sanctions hits, ships switching off their transponders, and news no one else is reporting yet."
        related={[
          { href: '/intel', label: 'World map and feed' },
          { href: '/watch', label: 'Watchlight' },
        ]}
      />
      <GeoRiskLine />
      {/* The stories keep their height; the panels below them must not squeeze the list. */}
      <div className="h-[70vh] min-h-[28rem] shrink-0">
        <OsintThreatMatrix />
      </div>
      <SituationalWatch />
      <section aria-label="Space weather, GPS jamming and outages" className="space-y-3">
        <h2 className="font-serif text-2xl text-ink">Space weather, GPS jamming and outages</h2>
        <IntelHub section="osint" />
      </section>
    </div>
  );
}
