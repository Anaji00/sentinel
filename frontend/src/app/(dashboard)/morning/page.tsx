import React from 'react';
import { PageHeader } from '@/components/ui/PageHeader';
import WhatsComing from '@/components/WhatsComing';
import HeadlineCheck from '@/components/HeadlineCheck';
import LocalMoney from '@/components/LocalMoney';
import IntelHub from '@/components/IntelHub';

export const metadata = {
  title: 'Your morning | Sentinel',
  description: "What's coming this week, which headlines say more than the facts, and the money where you live.",
};

const MORNING_BEATS = [
  { num: '01', href: '#coming-up', label: 'What’s coming this week' },
  { num: '02', href: '#rules-deadlines', label: 'Rules & court deadlines' },
  { num: '03', href: '#headline-check', label: 'Headline fact-check' },
  { num: '04', href: '#local-money', label: 'Money where you live' },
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

      {/* Crisp 4-Beat Rundown Strip */}
      <nav
        aria-label="Morning brief sections"
        className="grid grid-cols-2 lg:grid-cols-4 divide-y sm:divide-y-0 lg:divide-x divide-line/60 border-y border-line/60 py-2"
      >
        {MORNING_BEATS.map((b) => (
          <a
            key={b.num}
            href={b.href}
            className="group flex items-baseline gap-2.5 py-2 sm:px-3 sm:first:pl-0 sm:last:pr-0 text-xs transition-colors"
          >
            <span className="font-mono text-micro font-semibold text-accent">{b.num}</span>
            <span className="font-medium text-ink-dim group-hover:text-ink">{b.label}</span>
          </a>
        ))}
      </nav>

      <div id="coming-up" className="scroll-mt-20">
        <WhatsComing />
      </div>

      <section id="rules-deadlines" aria-label="Rules, deadlines and court actions" className="scroll-mt-20 space-y-3 border-t border-line/60 pt-8">
        <div className="font-mono text-micro font-semibold uppercase tracking-[0.14em] text-accent">
          02 · Regulatory &amp; Legal Calendar
        </div>
        <h2 className="font-serif text-2xl sm:text-3xl font-normal text-ink">
          Rules, deadlines, and court actions
        </h2>
        <IntelHub section="catalysts" />
      </section>

      <div id="headline-check" className="scroll-mt-20 border-t border-line/60 pt-8">
        <HeadlineCheck />
      </div>

      <div id="local-money" className="scroll-mt-20 border-t border-line/60 pt-8">
        <LocalMoney />
      </div>
    </div>
  );
}
