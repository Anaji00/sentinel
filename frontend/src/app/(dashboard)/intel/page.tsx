import React from 'react';
import { redirect } from 'next/navigation';
import CaseBoard from '@/components/CaseBoard';
import IntelConsole from '@/components/IntelConsole';
import IntelHub from '@/components/IntelHub';
import ReportBuilder from '@/components/ReportBuilder';
import { IntelHeadline } from '@/components/PageHeadlines';
import { PageHeader } from '@/components/ui/PageHeader';
import { pickView, ViewTabs, type View } from '@/components/ui/ViewTabs';

/**
 * Intel: what were News & intel, World map, Investigations and (18 Dec 2026) the Desk Hub. The console (map and feed
 * on one time window) is the page; today's situation, your stocks' exposure, what-if, cases and written briefs are
 * views of it. The hub's other sections moved to the pages they belong to (see HUB_SECTION_HREF). Old addresses redirect.
 */
const VIEWS: View[] = [
  { key: 'console', label: 'Map & feed', hint: 'Where and when, on one time window' },
  { key: 'brief', label: 'Situation', hint: 'What stands out today across world events, shipping and official filings' },
  { key: 'exposure', label: 'Your exposure', hint: 'Whether your stocks share a factory, a shipping lane, a lawsuit or a rule' },
  { key: 'whatif', label: 'What if', hint: 'What happens to stocks if a strait, a factory or a company takes a hit' },
  { key: 'cases', label: 'Cases', hint: 'Follow a story over time' },
  { key: 'briefs', label: 'Write a brief', hint: 'Turn a window of activity into a written brief' },
];

/** Addresses from before the merge, so saved links still land on the same content. */
const OLD_VIEW: Record<string, string> = { hub: 'brief', sim: 'whatif' };

const DESCRIPTION: Record<string, string> = {
  console:
    'Ships, aircraft, conflict zones and every event the platform noticed, on one map and one feed, narrowed by the same time window.',
  brief: 'What stands out today across world events, shipping and official filings, and how calm or tense it all is.',
  exposure: 'Type the stocks you own. See which of them lean on the same factory, shipping lane, lawsuit or rule.',
  whatif:
    'Pick a shock, such as the Strait of Hormuz closing or a Taiwan blockade, and see which stocks feel it first, second and third.',
  cases: 'Open a case to follow a story over time: attach events, add notes, and move it from open to resolved. Every change is recorded.',
  briefs:
    'Turn a window of activity into a written brief: pick a template and a time range. It only reports what the platform actually recorded.',
};

export default async function IntelPage({
  searchParams,
}: {
  searchParams: Promise<Record<string, string | string[] | undefined>>;
}) {
  const sp = await searchParams;
  const asked = sp.view;
  const caseParam = typeof sp.case === 'string' && sp.case.trim() ? sp.case.trim() : undefined;
  if (asked === 'osint') redirect('/osint');
  const requested =
    typeof asked === 'string' && OLD_VIEW[asked]
      ? OLD_VIEW[asked]
      : (asked ?? (caseParam ? 'cases' : undefined));
  const view = pickView(VIEWS, requested);
  return (
    <div className="flex w-full flex-col gap-4 pb-6">
      <PageHeader
        title={view.key === 'console' ? 'World map' : view.label}
        claim={view.key === 'console' ? <IntelHeadline /> : undefined}
        description={DESCRIPTION[view.key]}
        related={[
          { href: '/osint', label: 'Open-source reports' },
          { href: '/watch', label: 'Your town' },
          { href: '/money', label: 'Who owns it' },
        ]}
      >
        <ViewTabs base="/intel" views={VIEWS} active={view.key} />
      </PageHeader>
      {view.key === 'console' && <IntelConsole />}
      {view.key === 'brief' && <IntelHub section="brief" />}
      {view.key === 'exposure' && <IntelHub section="blast" />}
      {view.key === 'whatif' && (
        <IntelHub section="ripple" />
      )}
      {view.key === 'cases' && <CaseBoard initialCaseId={caseParam} />}
      {view.key === 'briefs' && <ReportBuilder />}
    </div>
  );
}
