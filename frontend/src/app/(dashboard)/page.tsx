import React from 'react';
import { redirect } from 'next/navigation';
import { OperatorConsole } from '@/components/OperatorConsole';
import { TodayOverview } from '@/components/TodayOverview';
import { Disclosure } from '@/components/ui/Disclosure';

/**
 * Home is Today: one clean starting screen for markets, ownership, and civic watch.
 * Live system plumbing sits collapsed at the bottom so everyday visitors aren't buried in ops metrics.
 */
export default async function DashboardOverviewPage({
  searchParams,
}: {
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  const params = await searchParams;
  if (params.view === 'desk') redirect('/calls?mode=peers');
  return (
    <div className="w-full space-y-6 pb-8">
      <TodayOverview />
      <div className="border-t border-line pt-4">
        <Disclosure
          variant="row"
          label="System status and live feeds"
          hint="Data pipeline health, queue lag, and collector status"
          storageKey="home:ops-console"
        >
          <OperatorConsole />
        </Disclosure>
      </div>
    </div>
  );
}
