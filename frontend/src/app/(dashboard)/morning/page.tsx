import React from 'react';
import { PageHeader } from '@/components/ui/PageHeader';
import WhatsComing from '@/components/WhatsComing';
import { SubjectBoard } from '@/components/SubjectBoard';
import HeadlineCheck from '@/components/HeadlineCheck';
import LocalMoney from '@/components/LocalMoney';
import IntelHub from '@/components/IntelHub';

export const metadata = {
  title: 'Your morning | Sentinel',
  description: "What's coming this week, which headlines say more than the facts, and the money where you live.",
};

const MORNING_BEATS = [
  { href: '#coming-up', label: 'What’s coming this week' },
  { href: '#rules-deadlines', label: 'Rules & court deadlines' },
  { href: '#headline-check', label: 'Headline fact-check' },
  { href: '#subjects', label: 'What the news is about' },
  { href: '#local-money', label: 'Money where you live' },
] as const;

/** The page an ordinary reader opens each morning (reports/Everyday reader features - 16 Dec.md). Public data and rules; no AI. */
export default function MorningPage() {
  return (
    <div className="mx-auto flex w-full max-w-5xl flex-col gap-10 pb-14">
      <PageHeader
        title="Your morning"
        description="Two minutes before the bell: scheduled market events, federal rule deadlines, overhyped headlines checked against filings, and public money flowing into your state."
        related={[
          { href: '/markets?view=economy', label: 'Economy' },
          { href: '/money#public-records', label: 'Congress & PACs' },
          { href: '/watch', label: 'Watchlight' },
        ]}
      />

      {/* What the page holds, as links down it */}
      <nav
        aria-label="Morning brief sections"
        className="flex flex-wrap gap-x-6 gap-y-1 border-y border-line py-3"
      >
        {MORNING_BEATS.map((b) => (
          <a
            key={b.href}
            href={b.href}
            className="prose-link text-sm"
          >
            {b.label}
          </a>
        ))}
      </nav>

      <div id="coming-up" className="scroll-mt-20">
        <WhatsComing />
      </div>

      <section id="rules-deadlines" aria-label="Rules, deadlines and court actions" className="scroll-mt-20 space-y-3 border-t border-line/60 pt-8">
        <h2 className="font-serif text-2xl sm:text-3xl font-normal text-ink">
          Rules, deadlines, and court actions
        </h2>
        <IntelHub section="catalysts" />
      </section>

      <div id="headline-check" className="scroll-mt-20 border-t border-line/60 pt-8">
        <HeadlineCheck />
      </div>

      <div id="subjects" className="scroll-mt-20 border-t border-line pt-8">
        <SubjectBoard />
      </div>

      <div id="local-money" className="scroll-mt-20 border-t border-line/60 pt-8">
        <LocalMoney />
      </div>
    </div>
  );
}
