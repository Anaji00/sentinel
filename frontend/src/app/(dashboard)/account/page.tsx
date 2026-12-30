import React from 'react';
import SubscriptionPanel from '@/components/SubscriptionPanel';
import ActiveAlertsHub from '@/components/ActiveAlertsHub';

export default function AccountPage() {
  return (
    <div className="w-full">
      {/* One heading per page. The panel below carries its own chrome,
          so this is for the document outline and for anyone navigating
          by heading rather than by eye. */}
      <h1 className="sr-only">Account</h1>
      <SubscriptionPanel />
      <ActiveAlertsHub />
    </div>
  );
}
