import React from 'react';
import { redirect } from 'next/navigation';
import { OperatorConsole } from '@/components/OperatorConsole';
import { TodayOverview } from '@/components/TodayOverview';

/**
 * Home is Today: one page, one question. The desk of stocks moving against their peers moved to Calls, which does that
 * job; its old address redirects there.
 */
export default async function DashboardOverviewPage({ searchParams }: { searchParams: Promise<Record<string, string | string[] | undefined>> }) {
  const params = await searchParams;
  if (params.view === 'desk') redirect('/calls?mode=peers');
  return (
    <div className="h-full w-full space-y-6 overflow-y-auto pb-6">
      {/* Today first: what a person opens the app for. The live console follows for anyone checking the plumbing. */}
      <TodayOverview />
      <OperatorConsole />
    </div>
  );
}
