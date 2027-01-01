import React from 'react';
import AlertCheck from '@/components/AlertCheck';
import OperationsConsole from '@/components/OperationsConsole';
import ModelQuota from '@/components/ModelQuota';
import PlatformHealth from '@/components/PlatformHealth';
import ShipFeedAreas from '@/components/ShipFeedAreas';
import CollectorTransparencyStrip from '@/components/CollectorTransparencyStrip';
import { PageHeader } from '@/components/ui/PageHeader';

export default function OperationsPage() {
  return (
    <div className="w-full space-y-6">
      <PageHeader
        title="Operations"
        description="The jobs that need a person: events that failed to process, companies that may be the same entity, and rules waiting for feedback. Below them, whether the platform itself is working."
        related={[{ href: '/audit', label: 'Audit trail' }, { href: '/agents', label: 'AI analysts' }]}
      />
      <OperationsConsole />
      <AlertCheck />
      <ModelQuota />
      <PlatformHealth />
      <CollectorTransparencyStrip />
      <ShipFeedAreas />
    </div>
  );
}
