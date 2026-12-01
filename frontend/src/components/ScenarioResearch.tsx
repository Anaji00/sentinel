'use client';

/**
 * What the stored data says about a scenario, beside the model's account of it (shared/utils/research_pack.py). Every figure
 * was calculated when the scenario was written; the model did not see them. What could not be measured is listed as such.
 */

import React from 'react';
import type { ResearchPack, ResearchStock } from '../lib/types';
import { formatPercent } from '../lib/format';

const pct = (x: number | null | undefined, signed = true) => formatPercent(x, { from: 'ratio', decimals: 1, signed });

function contextWords(s: ResearchStock): string[] {
  const c = s.context ?? {};
  const out: string[] = [];
  if (c.next_earnings) out.push(`Earnings ${c.next_earnings.date}`);
  if (c.filings_8k) out.push(`8-K items ${[...c.filings_8k.adverse, ...c.filings_8k.other_catalysts].join(', ')}`);
  if (c.insider_cluster_14d) out.push(`Insiders ${c.insider_cluster_14d}`);
  if (typeof c.short_days_to_cover === 'number') out.push(`Short: ${c.short_days_to_cover} days to cover`);
  if (c.news_30d) out.push(`${c.news_30d.headlines} headlines in 30 days, mean read ${c.news_30d.mean_read}`);
  if (c.model_rank) out.push(`Model rank ${Math.round(c.model_rank.percentile * 100)}th percentile`);
  return out;
}

function Stock({ s }: { s: ResearchStock }) {
  const p = s.price;
  const extras = contextWords(s);
  return (
    <li className="space-y-1 rounded-sm border border-line bg-page p-2.5">
      <div className="flex flex-wrap items-baseline justify-between gap-x-2">
        <span className="font-mono text-xs font-semibold text-ink">{s.ticker}</span>
        <span className="text-micro text-ink-mute">{s.role === 'subject' ? 'Main stock' : s.role === 'linked' ? 'Linked stock' : 'Exposed to the events'}</span>
      </div>
      {p ? (
        <>
          <p className="text-micro text-ink-dim">
            Close {p.last_close} on {p.as_of}
            {p.stale ? ' (old)' : ''}. 1 day {pct(p.moves['1d'])}, 5 days {pct(p.moves['5d'])}, 21 days {pct(p.moves['21d'])}; against the market over
            5 days {pct(p.against_market['5d'])}.
          </p>
          <p className="text-micro text-ink-dim">
            Usually moves {pct(p.usual_daily_move, false)} a day. Over 5 sessions, below {p.usual_range_5d.below} or above {p.usual_range_5d.above} would
            be unusual for it.
          </p>
        </>
      ) : (
        <p className="text-micro text-ink-mute">Price behaviour: not measured.</p>
      )}
      {extras.length > 0 && <p className="text-micro text-ink-dim">{extras.join(' · ')}</p>}
    </li>
  );
}

export default function ScenarioResearch({ research }: { research?: ResearchPack | null }) {
  if (!research) return null;
  return (
    <section aria-label="What the data shows" className="space-y-2">
      <span className="block font-bold text-accent">What the data shows</span>
      <p className="text-micro text-ink-mute">{research.limits}</p>
      {research.findings.length > 0 && (
        <ul className="list-disc space-y-0.5 pl-4 text-micro text-ink">
          {research.findings.map((line) => (
            <li key={line}>{line}</li>
          ))}
        </ul>
      )}
      {research.peer_check.length > 0 && (
        <div className="overflow-x-auto">
          <table className="w-full text-micro text-ink-dim">
            <caption className="pb-1 text-left font-semibold text-ink">Do they move with {research.subject}?</caption>
            <thead>
              <tr className="text-left text-ink-mute">
                <th className="pr-2 font-normal">Stock</th>
                <th className="pr-2 font-normal">Last 60 sessions, market taken out</th>
                <th className="font-normal">5-day gap</th>
              </tr>
            </thead>
            <tbody>
              {research.peer_check.map((k) => (
                <tr key={k.ticker}>
                  <td className="pr-2 font-mono">{k.ticker}</td>
                  <td className="pr-2">
                    {k.verdict}
                    {typeof k.beyond_market === 'number' ? ` (${k.beyond_market.toFixed(2)})` : ''}
                  </td>
                  <td>{pct(k.five_day_gap)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {research.stocks.length > 0 && (
        <ul className="space-y-2">
          {research.stocks.map((s) => (
            <Stock key={s.ticker} s={s} />
          ))}
        </ul>
      )}
      {research.events && research.events.strongest.length > 0 && (
        <div>
          <span className="text-micro font-semibold text-ink">Strongest of the {research.events.count} events behind it</span>
          <ul className="mt-0.5 list-disc space-y-0.5 pl-4 text-micro text-ink-dim">
            {research.events.strongest.map((e) => (
              <li key={e.event_id}>{e.headline}</li>
            ))}
          </ul>
        </div>
      )}
      {research.not_measured.length > 0 && <p className="text-micro text-ink-mute">Not measured: {research.not_measured.join('; ')}.</p>}
    </section>
  );
}
