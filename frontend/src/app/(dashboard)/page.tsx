import React from 'react';
import { redirect } from 'next/navigation';
import { TodayOverview } from '@/components/TodayOverview';

/** The front page. The live system console that used to sit under it is on the workbench. */
export default async function DashboardOverviewPage({
  searchParams,
}: {
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  const params = await searchParams;
  if (params.view === 'desk') redirect('/calls?mode=peers');
  return <TodayOverview />;
}
